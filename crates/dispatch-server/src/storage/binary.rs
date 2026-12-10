//! Decode-and-reencode raster image sanitization for explicit [`super::ArtifactPayload::Binary`]
//! uploads.
//!
//! Because binary evidence artifacts bypass text secret redaction, container framing checks alone
//! cannot prevent plaintext smuggling inside opaque image payloads (`IDAT`, JPEG `SOS` scan bytes,
//! GIF LZW sub-blocks, or WebP `VP8 `/`VP8L`/`ANMF` chunks) or oversized ancillary chunks.
//!
//! Every supported raster format (`image/png`, `image/jpeg`, `image/gif`, `image/webp`) is:
//! 1. Checked against forbidden metadata chunks (`tEXt`/`zTXt`/`iTXt`/`eXIf`, JPEG `COM`/`APP1`–`APP15`,
//!    GIF Comment/Plain Text/Application extensions, WebP `EXIF`/`XMP `/`ICCP`) and trailing bytes
//!    past container EOF so hostile smuggling attempts fail closed.
//! 2. Decoded under strict dimension and decoded-allocation limits via the pure-Rust `image` crate
//!    with the exact declared [`image::ImageFormat`], rejecting malformed or smuggled pixel streams.
//! 3. Re-encoded into a clean, metadata-free raster image bounded by `max_binary_bytes` so zero
//!    non-pixel bytes or hidden container metadata can ever reach object storage.

use std::io::Cursor;

use image::{ImageFormat, ImageReader, Limits};

use super::StorageError;

const MAX_IMAGE_WIDTH: u32 = 8_192;
const MAX_IMAGE_HEIGHT: u32 = 8_192;
const MAX_DECODE_ALLOC_BYTES: u64 = 64 * 1024 * 1024;

/// Validates, decodes under strict limits, and re-encodes a permitted raster image into clean,
/// metadata-free bytes bounded by `max_binary_bytes`.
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

    // 1. Reject forbidden metadata chunks, non-spec ancillary chunks, and trailing bytes upfront.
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

    // 2. Decode pixel data strictly as the declared format under bounded dimensions/memory.
    let mut limits = Limits::default();
    limits.max_image_width = Some(MAX_IMAGE_WIDTH);
    limits.max_image_height = Some(MAX_IMAGE_HEIGHT);
    limits.max_alloc = Some(MAX_DECODE_ALLOC_BYTES);

    let mut reader = ImageReader::with_format(Cursor::new(bytes), format);
    reader.limits(limits);
    let decoded = reader
        .decode()
        .map_err(|_| StorageError::BinarySignatureMismatch {
            content_type: media_type.to_string(),
        })?;

    if decoded.width() == 0 || decoded.height() == 0 {
        return Err(StorageError::BinarySignatureMismatch {
            content_type: media_type.to_string(),
        });
    }

    // 3. Re-encode pixels into a fresh metadata-free container so no non-pixel bytes survive.
    let mut sanitized = Vec::with_capacity(bytes.len().min(max_binary_bytes));
    {
        let mut cursor = Cursor::new(&mut sanitized);
        let encode_res = match format {
            ImageFormat::Jpeg => decoded.to_rgb8().write_to(&mut cursor, ImageFormat::Jpeg),
            ImageFormat::Png => decoded.to_rgba8().write_to(&mut cursor, ImageFormat::Png),
            ImageFormat::Gif => decoded.to_rgba8().write_to(&mut cursor, ImageFormat::Gif),
            ImageFormat::WebP => decoded.to_rgba8().write_to(&mut cursor, ImageFormat::WebP),
            _ => unreachable!("handled above"),
        };
        encode_res.map_err(|_| StorageError::BinarySignatureMismatch {
            content_type: media_type.to_string(),
        })?;
    }

    if sanitized.len() > max_binary_bytes {
        return Err(StorageError::PayloadTooLarge {
            actual_bytes: sanitized.len(),
            max_bytes: max_binary_bytes,
        });
    }

    Ok(sanitized)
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

/// Checks GIF container structure, allowing only image descriptors and Graphic Control Extensions
/// (`0xF9`), rejecting Comment/Plain Text/Application extensions and any trailing bytes after `0x3B`.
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

/// Checks RIFF/WebP chunk structure, exact RIFF length == EOF, nested `ANMF` sub-chunks, `ANIM`
/// 6-byte length, and absence of `EXIF`/`XMP `/`ICCP`/unknown chunks.
fn check_webp_no_metadata_or_trailing(bytes: &[u8]) -> bool {
    if bytes.len() < 12 || &bytes[0..4] != b"RIFF" || &bytes[8..12] != b"WEBP" {
        return false;
    }
    let riff_size = u32::from_le_bytes([bytes[4], bytes[5], bytes[6], bytes[7]]) as usize;
    if riff_size.checked_add(8) != Some(bytes.len()) {
        return false;
    }

    check_webp_chunks(&bytes[12..], false)
}

fn check_webp_chunks(slice: &[u8], inside_anmf: bool) -> bool {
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
        let Some(data_end) = header_end.checked_add(chunk_size) else {
            return false;
        };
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
                if chunk_size == 0 {
                    return false;
                }
                saw_image_chunk = true;
            }
            b"ALPH" => {
                if chunk_size == 0 {
                    return false;
                }
            }
            b"VP8X" if !inside_anmf => {
                if chunk_size != 10 {
                    return false;
                }
                let flags = slice[header_end];
                if flags & 0x2C != 0 {
                    return false;
                }
            }
            b"ANIM" if !inside_anmf => {
                if chunk_size != 6 {
                    return false;
                }
            }
            b"ANMF" if !inside_anmf => {
                // ANMF header is 16 bytes followed by nested RIFF sub-chunks (`ALPH`, `VP8 `, `VP8L`).
                if chunk_size <= 16 {
                    return false;
                }
                if !check_webp_chunks(&slice[header_end + 16..data_end], true) {
                    return false;
                }
                saw_image_chunk = true;
            }
            _ => return false,
        }

        pos = chunk_end;
    }

    saw_image_chunk && pos == slice.len()
}
