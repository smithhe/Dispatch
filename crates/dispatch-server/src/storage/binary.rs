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

use image::codecs::gif::GifEncoder;
use image::{DynamicImage, Frame, ImageFormat, ImageReader, Limits};

use super::StorageError;

const MAX_IMAGE_WIDTH: u32 = 8_192;
const MAX_IMAGE_HEIGHT: u32 = 8_192;
const MAX_DECODE_ALLOC_BYTES: u64 = 64 * 1024 * 1024;
const MAX_GIF_WIDTH: u32 = 2_048;
const MAX_GIF_HEIGHT: u32 = 2_048;
const MAX_GIF_PIXELS: u64 = 2_048 * 2_048;
const GIF_ENCODE_SPEED: i32 = 10;

fn dimensions_within_limits(
    width: u32,
    height: u32,
    max_w: u32,
    max_h: u32,
    max_rgba: u64,
) -> bool {
    if width == 0 || height == 0 || width > max_w || height > max_h {
        return false;
    }
    u64::from(width)
        .checked_mul(u64::from(height))
        .and_then(|pixels| pixels.checked_mul(4))
        .is_some_and(|bytes| bytes <= max_rgba)
}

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
    let (max_w, max_h, max_rgba) = if format == ImageFormat::Gif {
        (MAX_GIF_WIDTH, MAX_GIF_HEIGHT, MAX_GIF_PIXELS * 4)
    } else {
        (MAX_IMAGE_WIDTH, MAX_IMAGE_HEIGHT, MAX_DECODE_ALLOC_BYTES)
    };
    let mut limits = Limits::default();
    limits.max_image_width = Some(max_w);
    limits.max_image_height = Some(max_h);
    limits.max_alloc = Some(max_rgba);

    let mut dim_reader = ImageReader::with_format(Cursor::new(bytes), format);
    dim_reader.limits(limits.clone());
    let (width, height) =
        dim_reader
            .into_dimensions()
            .map_err(|_| StorageError::BinarySignatureMismatch {
                content_type: media_type.to_string(),
            })?;
    if !dimensions_within_limits(width, height, max_w, max_h, max_rgba) {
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
        ImageFormat::Gif => {
            let rgba = decoded.into_rgba8();
            let mut encoder = GifEncoder::new_with_speed(&mut bounded, GIF_ENCODE_SPEED);
            encoder.encode_frame(Frame::new(rgba))
        }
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

    if bounded.overflowed {
        return Err(StorageError::PayloadTooLarge {
            actual_bytes: max_binary_bytes.saturating_add(1),
            max_bytes: max_binary_bytes,
        });
    }
    if encode_res.is_err() {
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
    let screen_w = u32::from(u16::from_le_bytes([bytes[6], bytes[7]]));
    let screen_h = u32::from(u16::from_le_bytes([bytes[8], bytes[9]]));
    if !dimensions_within_limits(
        screen_w,
        screen_h,
        MAX_GIF_WIDTH,
        MAX_GIF_HEIGHT,
        MAX_GIF_PIXELS * 4,
    ) {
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
                let frame_w = u32::from(u16::from_le_bytes([bytes[pos + 5], bytes[pos + 6]]));
                let frame_h = u32::from(u16::from_le_bytes([bytes[pos + 7], bytes[pos + 8]]));
                if !dimensions_within_limits(
                    frame_w,
                    frame_h,
                    MAX_GIF_WIDTH,
                    MAX_GIF_HEIGHT,
                    MAX_GIF_PIXELS * 4,
                ) {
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

/// Checks static single-frame RIFF/WebP chunk structure, exact RIFF length == EOF, direct
/// `VP8X`/`VP8 `/`VP8L` bitstream dimension consistency against memory limits, `ALPH` flag
/// consistency, and absence of animated (`ANIM`/`ANMF`), metadata (`EXIF`/`XMP `/`ICCP`), and
/// unknown chunks.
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
    let mut saw_alph = false;
    let mut vp8x_dims: Option<(u32, u32)> = None;
    let mut vp8x_has_alpha = false;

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
        let payload = &slice[header_end..header_end + chunk_size];

        match fourcc {
            b"VP8X" => {
                // `VP8X` must be the very first chunk in the WebP container and appear at most once.
                if pos != 0 || vp8x_dims.is_some() || chunk_size != 10 {
                    return false;
                }
                let flags = payload[0];
                // Reject ICCP (0x20), EXIF (0x08), XMP (0x04), and Animation (0x02) flags.
                if flags & 0x2E != 0 {
                    return false;
                }
                vp8x_has_alpha = flags & 0x10 != 0;
                let canvas_w = (u32::from(payload[4])
                    | (u32::from(payload[5]) << 8)
                    | (u32::from(payload[6]) << 16))
                    + 1;
                let canvas_h = (u32::from(payload[7])
                    | (u32::from(payload[8]) << 8)
                    | (u32::from(payload[9]) << 16))
                    + 1;
                if !dimensions_within_limits(
                    canvas_w,
                    canvas_h,
                    MAX_IMAGE_WIDTH,
                    MAX_IMAGE_HEIGHT,
                    MAX_DECODE_ALLOC_BYTES,
                ) {
                    return false;
                }
                vp8x_dims = Some((canvas_w, canvas_h));
            }
            b"ALPH" => {
                // `ALPH` requires a preceding `VP8X` with the alpha flag (0x10), must appear at
                // most once, and must precede the lossy `VP8 ` image chunk.
                if chunk_size == 0 || saw_alph || saw_image_chunk || !vp8x_has_alpha {
                    return false;
                }
                saw_alph = true;
            }
            b"VP8 " => {
                if saw_image_chunk || chunk_size < 10 {
                    return false;
                }
                if vp8x_has_alpha && !saw_alph {
                    return false;
                }
                // RFC 6386 §9.1: bit 0 of frame tag must be 0 (keyframe) and start code 9D 01 2A.
                if payload[0] & 0x01 != 0 || payload[3..6] != [0x9D, 0x01, 0x2A] {
                    return false;
                }
                let frame_w = u32::from(u16::from_le_bytes([payload[6], payload[7]]) & 0x3FFF);
                let frame_h = u32::from(u16::from_le_bytes([payload[8], payload[9]]) & 0x3FFF);
                if !dimensions_within_limits(
                    frame_w,
                    frame_h,
                    MAX_IMAGE_WIDTH,
                    MAX_IMAGE_HEIGHT,
                    MAX_DECODE_ALLOC_BYTES,
                ) {
                    return false;
                }
                if let Some((vx_w, vx_h)) = vp8x_dims
                    && (frame_w != vx_w || frame_h != vx_h)
                {
                    return false;
                }
                saw_image_chunk = true;
            }
            b"VP8L" => {
                if saw_image_chunk || saw_alph || chunk_size < 5 {
                    return false;
                }
                // RFC 9649 lossless signature byte 0x2F + 14-bit width/height + version 0.
                if payload[0] != 0x2F {
                    return false;
                }
                let bits = u32::from_le_bytes([payload[1], payload[2], payload[3], payload[4]]);
                if (bits >> 29) != 0 {
                    return false;
                }
                let frame_w = (bits & 0x3FFF) + 1;
                let frame_h = ((bits >> 14) & 0x3FFF) + 1;
                if !dimensions_within_limits(
                    frame_w,
                    frame_h,
                    MAX_IMAGE_WIDTH,
                    MAX_IMAGE_HEIGHT,
                    MAX_DECODE_ALLOC_BYTES,
                ) {
                    return false;
                }
                if let Some((vx_w, vx_h)) = vp8x_dims
                    && (frame_w != vx_w || frame_h != vx_h)
                {
                    return false;
                }
                saw_image_chunk = true;
            }
            // Reject `ANIM`, `ANMF`, `EXIF`, `XMP `, `ICCP`, and unknown chunks.
            _ => return false,
        }

        pos = chunk_end;
    }

    saw_image_chunk && pos == slice.len()
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn rejects_48_byte_webp_vp8x_vp8_dimension_mismatch_oom_bomb() {
        // 48-byte WebP: VP8X advertises 1x1 canvas, while VP8 bitstream claims 16383x16383.
        let mut webp = Vec::with_capacity(48);
        webp.extend_from_slice(b"RIFF");
        webp.extend_from_slice(&40u32.to_le_bytes());
        webp.extend_from_slice(b"WEBP");
        // VP8X chunk (10 bytes): flags = 0, reserved = 0, width-1 = 0 (1), height-1 = 0 (1).
        webp.extend_from_slice(b"VP8X");
        webp.extend_from_slice(&10u32.to_le_bytes());
        webp.extend_from_slice(&[0u8; 10]);
        // VP8 chunk (10 bytes): keyframe tag = 0, start code 9D 01 2A, width = 16383, height = 16383.
        webp.extend_from_slice(b"VP8 ");
        webp.extend_from_slice(&10u32.to_le_bytes());
        webp.extend_from_slice(&[0x00, 0x00, 0x00, 0x9D, 0x01, 0x2A]);
        webp.extend_from_slice(&16_383u16.to_le_bytes());
        webp.extend_from_slice(&16_383u16.to_le_bytes());
        assert_eq!(webp.len(), 48);

        let err = sanitize_binary_image(&webp, "image/webp", 1024 * 1024)
            .expect_err("VP8X/VP8 dimension mismatch must fail closed immediately");
        assert!(matches!(err, StorageError::BinarySignatureMismatch { .. }));
    }

    #[test]
    fn rejects_duplicate_alph_and_alph_without_vp8x_alpha_flag() {
        let mut no_flag = Vec::new();
        no_flag.extend_from_slice(b"RIFF");
        no_flag.extend_from_slice(&50u32.to_le_bytes());
        no_flag.extend_from_slice(b"WEBP");
        no_flag.extend_from_slice(b"VP8X");
        no_flag.extend_from_slice(&10u32.to_le_bytes());
        no_flag.extend_from_slice(&[0u8; 10]); // alpha flag 0x10 NOT set
        no_flag.extend_from_slice(b"ALPH");
        no_flag.extend_from_slice(&2u32.to_le_bytes());
        no_flag.extend_from_slice(&[0x00, 0x00]);
        no_flag.extend_from_slice(b"VP8 ");
        no_flag.extend_from_slice(&10u32.to_le_bytes());
        no_flag.extend_from_slice(&[0x00, 0x00, 0x00, 0x9D, 0x01, 0x2A, 1, 0, 1, 0]);
        assert!(!check_webp_no_metadata_or_trailing(&no_flag));

        let mut dup_alph = Vec::new();
        dup_alph.extend_from_slice(b"RIFF");
        dup_alph.extend_from_slice(&60u32.to_le_bytes());
        dup_alph.extend_from_slice(b"WEBP");
        dup_alph.extend_from_slice(b"VP8X");
        dup_alph.extend_from_slice(&10u32.to_le_bytes());
        dup_alph.extend_from_slice(&[0x10, 0, 0, 0, 0, 0, 0, 0, 0, 0]);
        dup_alph.extend_from_slice(b"ALPH");
        dup_alph.extend_from_slice(&2u32.to_le_bytes());
        dup_alph.extend_from_slice(&[0x00, 0x00]);
        dup_alph.extend_from_slice(b"ALPH");
        dup_alph.extend_from_slice(&2u32.to_le_bytes());
        dup_alph.extend_from_slice(&[0x00, 0x00]);
        dup_alph.extend_from_slice(b"VP8 ");
        dup_alph.extend_from_slice(&10u32.to_le_bytes());
        dup_alph.extend_from_slice(&[0x00, 0x00, 0x00, 0x9D, 0x01, 0x2A, 1, 0, 1, 0]);
        assert!(!check_webp_no_metadata_or_trailing(&dup_alph));
    }

    #[test]
    fn gif_trailer_overflow_at_exact_max_binary_bytes_returns_payload_too_large() {
        let img = image::RgbaImage::from_pixel(1, 1, image::Rgba([10, 20, 30, 255]));
        let mut valid_gif = Vec::new();
        {
            let mut enc = GifEncoder::new_with_speed(&mut valid_gif, GIF_ENCODE_SPEED);
            enc.encode_frame(Frame::new(img)).expect("encode 1x1 gif");
        }
        // Full re-encoded 1x1 GIF ends with the 1-byte `0x3B` trailer written in `Drop`.
        let full = sanitize_binary_image(&valid_gif, "image/gif", 4096).expect("sanitize gif");
        assert_eq!(full.last().copied(), Some(0x3B));
        // Capping at `full.len() - 1` makes `encode_frame` succeed while `Drop`'s `0x3B` write
        // sets `bounded.overflowed = true`, which must return `PayloadTooLarge` (never truncated Ok).
        let err = sanitize_binary_image(&valid_gif, "image/gif", full.len() - 1)
            .expect_err("GIF trailer overflow must fail with PayloadTooLarge");
        assert!(matches!(err, StorageError::PayloadTooLarge { .. }));
    }
}
