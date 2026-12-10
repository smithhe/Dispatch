//! Decode-and-reencode raster image sanitization for explicit [`super::ArtifactPayload::Binary`]
//! uploads.
//!
//! Because binary evidence artifacts bypass text secret redaction, container framing checks alone
//! cannot prevent plaintext smuggling inside opaque image payloads (`IDAT`, JPEG `SOS` scan bytes,
//! GIF LZW sub-blocks, or WebP `VP8 `/`VP8L` chunks) or oversized ancillary chunks.
//!
//! Every supported static raster format (`image/png`, `image/jpeg`, `image/gif`, `image/webp`) is:
//! 1. Checked against forbidden metadata chunks (`tEXt`/`zTXt`/`iTXt`/`eXIf`, JPEG `COM`/`APP1`–`APP15`,
//!    GIF Comment/Plain Text/Application extensions, WebP `EXIF`/`XMP `/`ICCP`), multi-frame
//!    animations (multi-descriptor GIFs and `ANIM`/`ANMF` WebP), and trailing bytes past EOF so
//!    hostile smuggling and silent frame truncation fail closed.
//! 2. Dimension-checked before pixel allocation (`width * height * 4 <= 64 MiB`), then decoded
//!    under strict [`image::Limits`] with the exact declared [`image::ImageFormat`].
//! 3. Consumed without unnecessary copies and re-encoded into a clean, metadata-free raster image
//!    through a bounded `Write + Seek` adapter that aborts immediately if output exceeds
//!    `max_binary_bytes`.

use std::io::{self, Cursor, Seek, SeekFrom, Write};

use image::{DynamicImage, ImageFormat, ImageReader, Limits};

use super::StorageError;

const MAX_IMAGE_WIDTH: u32 = 8_192;
const MAX_IMAGE_HEIGHT: u32 = 8_192;
const MAX_DECODE_ALLOC_BYTES: u64 = 64 * 1024 * 1024;

/// Bounded in-memory `Write + Seek` buffer that aborts image encoding immediately once output
/// would exceed `max_bytes`, avoiding unbounded memory growth during re-encoding.
struct BoundedBuffer {
    buf: Vec<u8>,
    pos: usize,
    max_bytes: usize,
    overflowed: bool,
}

impl BoundedBuffer {
    fn new(initial_capacity: usize, max_bytes: usize) -> Self {
        Self {
            buf: Vec::with_capacity(initial_capacity.min(max_bytes)),
            pos: 0,
            max_bytes,
            overflowed: false,
        }
    }

    fn into_inner(self) -> Vec<u8> {
        self.buf
    }
}

impl Write for BoundedBuffer {
    fn write(&mut self, data: &[u8]) -> io::Result<usize> {
        let Some(end) = self.pos.checked_add(data.len()) else {
            self.overflowed = true;
            return Err(io::Error::other("encoded image size overflow"));
        };
        if end > self.max_bytes {
            self.overflowed = true;
            return Err(io::Error::other("encoded image exceeds max_binary_bytes"));
        }
        if end > self.buf.len() {
            self.buf.resize(end, 0);
        }
        self.buf[self.pos..end].copy_from_slice(data);
        self.pos = end;
        Ok(data.len())
    }

    fn flush(&mut self) -> io::Result<()> {
        Ok(())
    }
}

impl Seek for BoundedBuffer {
    fn seek(&mut self, style: SeekFrom) -> io::Result<u64> {
        let new_pos: i128 = match style {
            SeekFrom::Start(offset) => i128::from(offset),
            SeekFrom::End(offset) => (self.buf.len() as i128) + i128::from(offset),
            SeekFrom::Current(offset) => (self.pos as i128) + i128::from(offset),
        };
        if new_pos < 0 {
            return Err(io::Error::new(
                io::ErrorKind::InvalidInput,
                "cannot seek before start of buffer",
            ));
        }
        let new_pos = usize::try_from(new_pos)
            .map_err(|_| io::Error::new(io::ErrorKind::InvalidInput, "seek position overflow"))?;
        if new_pos > self.max_bytes {
            self.overflowed = true;
            return Err(io::Error::other("seek exceeds max_binary_bytes"));
        }
        self.pos = new_pos;
        Ok(new_pos as u64)
    }
}

/// Validates, decodes under strict dimension/memory limits, and re-encodes a static raster image
/// into clean, metadata-free bytes bounded inline by `max_binary_bytes`.
pub(crate) fn sanitize_binary_image(
    bytes: &[u8],
    media_type: &str,
    max_binary_bytes: usize,
) -> Result<Vec<u8>, StorageError> {
    let format = match media_type {
        "image/png" => ImageFormat::Png,
        "image/jpeg" => ImageFormat::Jpeg,
        "image/gif" => ImageFormat::Gif,
        "image/webp" => ImageFormat::WebP,
        _ => {
            return Err(StorageError::UnsupportedContentType {
                payload_kind: "binary",
                content_type: media_type.to_string(),
            });
        }
    };

    // 1. Reject forbidden metadata chunks, multi-frame animations, and trailing bytes upfront.
    let container_clean = match format {
        ImageFormat::Png => check_png_no_metadata_or_trailing(bytes),
        ImageFormat::Jpeg => check_jpeg_no_metadata_or_trailing(bytes),
        ImageFormat::Gif => check_gif_no_metadata_or_trailing(bytes),
        ImageFormat::WebP => check_webp_no_metadata_or_trailing(bytes),
        _ => false,
    };
    if !container_clean {
        return Err(StorageError::BinarySignatureMismatch {
            content_type: media_type.to_string(),
        });
    }

    // 2. Check target worst-case RGBA pixel buffer size BEFORE decoding so Luma8/indexed images
    //    cannot decode under 64 MiB and then balloon to >250 MiB during conversion.
    let mut limits = Limits::default();
    limits.max_image_width = Some(MAX_IMAGE_WIDTH);
    limits.max_image_height = Some(MAX_IMAGE_HEIGHT);
    limits.max_alloc = Some(MAX_DECODE_ALLOC_BYTES);

    let mut dim_reader = ImageReader::with_format(Cursor::new(bytes), format);
    dim_reader.limits(limits.clone());
    let (width, height) =
        dim_reader
            .into_dimensions()
            .map_err(|_| StorageError::BinarySignatureMismatch {
                content_type: media_type.to_string(),
            })?;
    let target_rgba_bytes = u64::from(width)
        .checked_mul(u64::from(height))
        .and_then(|pixels| pixels.checked_mul(4));
    if width == 0
        || height == 0
        || width > MAX_IMAGE_WIDTH
        || height > MAX_IMAGE_HEIGHT
        || target_rgba_bytes.is_none_or(|b| b > MAX_DECODE_ALLOC_BYTES)
    {
        return Err(StorageError::BinarySignatureMismatch {
            content_type: media_type.to_string(),
        });
    }

    // 3. Decode pixel data strictly as the declared format under bounded dimensions/memory.
    let mut reader = ImageReader::with_format(Cursor::new(bytes), format);
    reader.limits(limits);
    let decoded = reader
        .decode()
        .map_err(|_| StorageError::BinarySignatureMismatch {
            content_type: media_type.to_string(),
        })?;

    if decoded.width() != width || decoded.height() != height {
        return Err(StorageError::BinarySignatureMismatch {
            content_type: media_type.to_string(),
        });
    }

    // 4. Consume `decoded` without redundant copies (preserving opaque Luma8/Rgb8 PNGs and Rgb8
    //    WebPs to avoid RGBA inflation) and write through a strictly bounded `Write + Seek` buffer.
    let mut bounded = BoundedBuffer::new(bytes.len(), max_binary_bytes);
    let encode_res = match format {
        ImageFormat::Png => match decoded {
            DynamicImage::ImageLuma8(img) => img.write_to(&mut bounded, ImageFormat::Png),
            DynamicImage::ImageLumaA8(img) => img.write_to(&mut bounded, ImageFormat::Png),
            DynamicImage::ImageRgb8(img) => img.write_to(&mut bounded, ImageFormat::Png),
            DynamicImage::ImageRgba8(img) => img.write_to(&mut bounded, ImageFormat::Png),
            other if !other.color().has_alpha() => {
                other.into_rgb8().write_to(&mut bounded, ImageFormat::Png)
            }
            other => other.into_rgba8().write_to(&mut bounded, ImageFormat::Png),
        },
        ImageFormat::Jpeg => decoded
            .into_rgb8()
            .write_to(&mut bounded, ImageFormat::Jpeg),
        ImageFormat::Gif => decoded
            .into_rgba8()
            .write_to(&mut bounded, ImageFormat::Gif),
        ImageFormat::WebP => {
            if !decoded.color().has_alpha() {
                decoded
                    .into_rgb8()
                    .write_to(&mut bounded, ImageFormat::WebP)
            } else {
                decoded
                    .into_rgba8()
                    .write_to(&mut bounded, ImageFormat::WebP)
            }
        }
        _ => unreachable!("handled above"),
    };

    if encode_res.is_err() {
        if bounded.overflowed {
            return Err(StorageError::PayloadTooLarge {
                actual_bytes: max_binary_bytes.saturating_add(1),
                max_bytes: max_binary_bytes,
            });
        }
        return Err(StorageError::BinarySignatureMismatch {
            content_type: media_type.to_string(),
        });
    }

    Ok(bounded.into_inner())
}

/// Checks PNG chunk framing, exact spec lengths on ancillary chunks, absence of text/metadata
/// chunks (`tEXt`, `zTXt`, `iTXt`, `eXIf`, `iCCP`, unknown chunks), and exact EOF after `IEND`.
fn check_png_no_metadata_or_trailing(bytes: &[u8]) -> bool {
    const PNG_SIG: &[u8; 8] = b"\x89PNG\r\n\x1a\n";
    if bytes.len() < 8 || &bytes[..8] != PNG_SIG {
        return false;
    }

    let mut pos = 8usize;
    let mut chunk_index = 0usize;
    let mut saw_idat = false;
    let mut saw_iend = false;

    while pos < bytes.len() {
        let Some(header_end) = pos.checked_add(8) else {
            return false;
        };
        if header_end > bytes.len() {
            return false;
        }
        let len = u32::from_be_bytes([bytes[pos], bytes[pos + 1], bytes[pos + 2], bytes[pos + 3]])
            as usize;
        let chunk_type = &bytes[pos + 4..pos + 8];
        let Some(data_end) = header_end.checked_add(len) else {
            return false;
        };
        let Some(crc_end) = data_end.checked_add(4) else {
            return false;
        };
        if crc_end > bytes.len() {
            return false;
        }

        if chunk_index == 0 {
            if chunk_type != b"IHDR" || len != 13 {
                return false;
            }
        } else {
            let allowed = match chunk_type {
                b"PLTE" => (3..=768).contains(&len) && len.is_multiple_of(3),
                b"tRNS" => len <= 256,
                b"gAMA" => len == 4,
                b"cHRM" => len == 32,
                b"sRGB" => len == 1,
                b"bKGD" => matches!(len, 1 | 2 | 6),
                b"pHYs" => len == 9,
                b"sBIT" => (1..=4).contains(&len),
                b"IDAT" => {
                    saw_idat = true;
                    true
                }
                b"IEND" => {
                    if len != 0 || crc_end != bytes.len() {
                        return false;
                    }
                    saw_iend = true;
                    true
                }
                _ => false,
            };
            if !allowed {
                return false;
            }
        }

        pos = crc_end;
        chunk_index += 1;
    }

    saw_idat && saw_iend
}

/// Checks JPEG marker structure, rejecting `COM` (`0xFE`), `APP1`–`APP15` (EXIF/XMP/ICC),
/// non-JFIF `APP0`, malformed segment lengths, and any trailing bytes after `EOI` (`0xFFD9`).
fn check_jpeg_no_metadata_or_trailing(bytes: &[u8]) -> bool {
    if bytes.len() < 4 || bytes[0] != 0xFF || bytes[1] != 0xD8 {
        return false;
    }

    let mut pos = 2usize;
    let mut saw_sof = false;
    let mut saw_sos = false;

    while pos < bytes.len() {
        if bytes[pos] != 0xFF {
            return false;
        }
        while pos < bytes.len() && bytes[pos] == 0xFF {
            pos += 1;
        }
        if pos >= bytes.len() {
            return false;
        }
        let marker = bytes[pos];
        pos += 1;

        match marker {
            0xD9 => return saw_sof && saw_sos && pos == bytes.len(),
            0x01 | 0xD0..=0xD7 | 0xD8 | 0x00 => return false,
            0xE1..=0xEF | 0xFE => return false,
            0xE0 => {
                let Some((seg_start, seg_end)) = read_jpeg_segment(bytes, pos) else {
                    return false;
                };
                let seg_data = &bytes[seg_start..seg_end];
                if seg_data.len() != 14 || !seg_data.starts_with(b"JFIF\0") {
                    return false;
                }
                pos = seg_end;
            }
            0xC0..=0xC3 => {
                let Some((seg_start, seg_end)) = read_jpeg_segment(bytes, pos) else {
                    return false;
                };
                if seg_end - seg_start < 6 {
                    return false;
                }
                let nf = bytes[seg_start + 5] as usize;
                if nf == 0 || seg_end - seg_start != 6 + 3 * nf {
                    return false;
                }
                saw_sof = true;
                pos = seg_end;
            }
            0xDD => {
                let Some((seg_start, seg_end)) = read_jpeg_segment(bytes, pos) else {
                    return false;
                };
                if seg_end - seg_start != 2 {
                    return false;
                }
                pos = seg_end;
            }
            0xC4 | 0xDB => {
                let Some((_, seg_end)) = read_jpeg_segment(bytes, pos) else {
                    return false;
                };
                pos = seg_end;
            }
            0xDA => {
                if !saw_sof {
                    return false;
                }
                let Some((seg_start, seg_end)) = read_jpeg_segment(bytes, pos) else {
                    return false;
                };
                if seg_end - seg_start < 4 {
                    return false;
                }
                let ns = bytes[seg_start] as usize;
                if ns == 0 || seg_end - seg_start != 4 + 2 * ns {
                    return false;
                }
                saw_sos = true;
                pos = seg_end;

                let mut found_next_marker = false;
                while pos < bytes.len() {
                    if bytes[pos] == 0xFF {
                        let mut next = pos + 1;
                        while next < bytes.len() && bytes[next] == 0xFF {
                            next += 1;
                        }
                        if next >= bytes.len() {
                            return false;
                        }
                        let code = bytes[next];
                        if code == 0x00 || (0xD0..=0xD7).contains(&code) {
                            pos = next + 1;
                            continue;
                        }
                        pos = next - 1;
                        found_next_marker = true;
                        break;
                    }
                    pos += 1;
                }
                if !found_next_marker {
                    return false;
                }
            }
            _ => return false,
        }
    }

    false
}

fn read_jpeg_segment(bytes: &[u8], pos: usize) -> Option<(usize, usize)> {
    let len_end = pos.checked_add(2)?;
    if len_end > bytes.len() {
        return None;
    }
    let seg_len = u16::from_be_bytes([bytes[pos], bytes[pos + 1]]) as usize;
    if seg_len < 2 {
        return None;
    }
    let seg_end = pos.checked_add(seg_len)?;
    if seg_end > bytes.len() {
        return None;
    }
    Some((len_end, seg_end))
}

/// Checks static single-frame GIF container structure, allowing only one image descriptor and
/// Graphic Control Extensions (`0xF9`), rejecting multi-frame GIFs, Comment/Plain Text/Application
/// extensions, and any trailing bytes after `0x3B`.
fn check_gif_no_metadata_or_trailing(bytes: &[u8]) -> bool {
    if bytes.len() < 14 || (!bytes.starts_with(b"GIF87a") && !bytes.starts_with(b"GIF89a")) {
        return false;
    }
    let packed = bytes[10];
    let mut pos: usize = 13;
    if packed & 0x80 != 0 {
        let gct_entries = 1usize << ((packed & 0x07) + 1);
        let Some(next) = pos.checked_add(gct_entries * 3) else {
            return false;
        };
        if next > bytes.len() {
            return false;
        }
        pos = next;
    }

    let mut saw_image = false;
    while pos < bytes.len() {
        match bytes[pos] {
            0x3B => return saw_image && pos + 1 == bytes.len(),
            0x2C => {
                // Reject multi-frame GIFs so pre-validation matches single-frame decoding.
                if saw_image {
                    return false;
                }
                let Some(desc_end) = pos.checked_add(10) else {
                    return false;
                };
                if desc_end > bytes.len() {
                    return false;
                }
                let frame_w = u16::from_le_bytes([bytes[pos + 5], bytes[pos + 6]]);
                let frame_h = u16::from_le_bytes([bytes[pos + 7], bytes[pos + 8]]);
                if frame_w == 0 || frame_h == 0 {
                    return false;
                }
                let local_packed = bytes[pos + 9];
                pos = desc_end;
                if local_packed & 0x80 != 0 {
                    let lct_entries = 1usize << ((local_packed & 0x07) + 1);
                    let Some(next) = pos.checked_add(lct_entries * 3) else {
                        return false;
                    };
                    if next > bytes.len() {
                        return false;
                    }
                    pos = next;
                }
                if pos >= bytes.len() || !(2..=12).contains(&bytes[pos]) {
                    return false;
                }
                pos += 1;
                let Some(after_subblocks) = skip_gif_subblocks(bytes, pos) else {
                    return false;
                };
                pos = after_subblocks;
                saw_image = true;
            }
            0x21 => {
                if pos + 2 >= bytes.len() || bytes[pos + 1] != 0xF9 {
                    return false;
                }
                let Some(ext_end) = pos.checked_add(8) else {
                    return false;
                };
                if ext_end > bytes.len() || bytes[pos + 2] != 4 || bytes[pos + 7] != 0 {
                    return false;
                }
                pos = ext_end;
            }
            _ => return false,
        }
    }

    false
}

fn skip_gif_subblocks(bytes: &[u8], mut pos: usize) -> Option<usize> {
    loop {
        if pos >= bytes.len() {
            return None;
        }
        let block_len = bytes[pos] as usize;
        pos += 1;
        if block_len == 0 {
            return Some(pos);
        }
        pos = pos.checked_add(block_len)?;
        if pos > bytes.len() {
            return None;
        }
    }
}

/// Checks static single-frame RIFF/WebP chunk structure, exact RIFF length == EOF, and absence
/// of animated (`ANIM`/`ANMF`), metadata (`EXIF`/`XMP `/`ICCP`), and unknown chunks.
fn check_webp_no_metadata_or_trailing(bytes: &[u8]) -> bool {
    if bytes.len() < 12 || &bytes[0..4] != b"RIFF" || &bytes[8..12] != b"WEBP" {
        return false;
    }
    let riff_size = u32::from_le_bytes([bytes[4], bytes[5], bytes[6], bytes[7]]) as usize;
    if riff_size.checked_add(8) != Some(bytes.len()) {
        return false;
    }

    let slice = &bytes[12..];
    let mut pos = 0usize;
    let mut saw_image_chunk = false;

    while pos < slice.len() {
        let Some(header_end) = pos.checked_add(8) else {
            return false;
        };
        if header_end > slice.len() {
            return false;
        }
        let fourcc = &slice[pos..pos + 4];
        let chunk_size = u32::from_le_bytes([
            slice[pos + 4],
            slice[pos + 5],
            slice[pos + 6],
            slice[pos + 7],
        ]) as usize;
        let Some(padded_size) = chunk_size.checked_add(chunk_size & 1) else {
            return false;
        };
        let Some(chunk_end) = header_end.checked_add(padded_size) else {
            return false;
        };
        if chunk_end > slice.len() {
            return false;
        }

        match fourcc {
            b"VP8 " | b"VP8L" => {
                if chunk_size == 0 || saw_image_chunk {
                    return false;
                }
                saw_image_chunk = true;
            }
            b"ALPH" => {
                if chunk_size == 0 {
                    return false;
                }
            }
            b"VP8X" => {
                if chunk_size != 10 {
                    return false;
                }
                let flags = slice[header_end];
                // Reject ICCP (0x20), EXIF (0x08), XMP (0x04), and Animation (0x02) flags.
                if flags & 0x2E != 0 {
                    return false;
                }
            }
            // Reject `ANIM`, `ANMF`, `EXIF`, `XMP `, `ICCP`, and unknown chunks.
            _ => return false,
        }

        pos = chunk_end;
    }

    saw_image_chunk && pos == slice.len()
}
