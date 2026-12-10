//! Structural raster-image validation for explicit [`super::ArtifactPayload::Binary`] uploads.
//!
//! Because binary evidence artifacts bypass text secret redaction, a leading magic-byte check alone
//! is insufficient: a caller could smuggle plaintext logs after a PNG/JPEG header or embed secrets
//! inside metadata chunks (`tEXt`/`iTXt`/`zTXt`/`eXIf`, JPEG `COM`/`APP1` EXIF/XMP, GIF comments,
//! or WebP `EXIF`/`XMP ` chunks) or trailing data after EOF.
//!
//! Each supported raster format (`image/png`, `image/jpeg`, `image/gif`, `image/webp`) is parsed
//! structurally from header to exact EOF, rejecting malformed frames, forbidden text/metadata
//! chunks, and any trailing bytes.

use super::StorageError;

/// Validates that `bytes` is a structurally well-formed, metadata-free raster image matching
/// `media_type` with zero trailing data after EOF.
pub(crate) fn validate_binary_image(bytes: &[u8], media_type: &str) -> Result<(), StorageError> {
    let ok = match media_type {
        "image/png" => validate_png(bytes),
        "image/jpeg" => validate_jpeg(bytes),
        "image/gif" => validate_gif(bytes),
        "image/webp" => validate_webp(bytes),
        _ => false,
    };

    if !ok {
        return Err(StorageError::BinarySignatureMismatch {
            content_type: media_type.to_string(),
        });
    }
    Ok(())
}

/// Validates PNG chunk structure, IEEE CRC-32 checksums, strict safe-chunk allowlist (blocking
/// `tEXt`, `zTXt`, `iTXt`, `eXIf`, `iCCP`, and unknown ancillary chunks), required `IHDR`/`IDAT`/
/// `IEND` chunks, and exact EOF after `IEND`.
fn validate_png(bytes: &[u8]) -> bool {
    const PNG_SIG: &[u8; 8] = b"\x89PNG\r\n\x1a\n";
    if bytes.len() < 8 || &bytes[..8] != PNG_SIG {
        return false;
    }

    let mut pos = 8;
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

        let stored_crc = u32::from_be_bytes([
            bytes[data_end],
            bytes[data_end + 1],
            bytes[data_end + 2],
            bytes[data_end + 3],
        ]);
        let computed_crc = crc32_ieee(&bytes[pos + 4..data_end]);
        if stored_crc != computed_crc {
            return false;
        }

        if chunk_index == 0 {
            if chunk_type != b"IHDR" || len != 13 {
                return false;
            }
            let width = u32::from_be_bytes([
                bytes[header_end],
                bytes[header_end + 1],
                bytes[header_end + 2],
                bytes[header_end + 3],
            ]);
            let height = u32::from_be_bytes([
                bytes[header_end + 4],
                bytes[header_end + 5],
                bytes[header_end + 6],
                bytes[header_end + 7],
            ]);
            if width == 0 || height == 0 {
                return false;
            }
        } else {
            match chunk_type {
                b"PLTE" | b"tRNS" | b"gAMA" | b"cHRM" | b"sRGB" | b"bKGD" | b"pHYs" | b"sBIT" => {}
                b"IDAT" => saw_idat = true,
                b"IEND" => {
                    if len != 0 || crc_end != bytes.len() {
                        return false;
                    }
                    saw_iend = true;
                }
                // Reject `tEXt`, `zTXt`, `iTXt`, `eXIf`, `iCCP`, duplicate `IHDR`, and any
                // unknown chunk that could carry unredacted metadata or smuggled text.
                _ => return false,
            }
        }

        pos = crc_end;
        chunk_index += 1;
    }

    saw_idat && saw_iend
}

fn crc32_ieee(data: &[u8]) -> u32 {
    let mut crc = 0xFFFF_FFFFu32;
    for &byte in data {
        crc ^= u32::from(byte);
        for _ in 0..8 {
            let mask = (crc & 1).wrapping_neg();
            crc = (crc >> 1) ^ (0xEDB8_8320 & mask);
        }
    }
    !crc
}

/// Validates JPEG marker structure from `SOI` (`0xFFD8`) through frame/scan headers and entropy
/// data to exact `EOI` (`0xFFD9`), rejecting `COM` (`0xFE`), `APP1`–`APP15` (EXIF/XMP/ICC),
/// non-JFIF `APP0`, and trailing bytes after `EOI`.
fn validate_jpeg(bytes: &[u8]) -> bool {
    if bytes.len() < 4 || bytes[0] != 0xFF || bytes[1] != 0xD8 {
        return false;
    }

    let mut pos = 2;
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
            // EOI: must be at exact EOF after at least one frame and scan.
            0xD9 => return saw_sof && saw_sos && pos == bytes.len(),
            // Standalone markers without length prefix (TEM, RST0..RST7) are invalid outside scans.
            0x01 | 0xD0..=0xD7 | 0xD8 | 0x00 => return false,
            // Reject comments (`COM`), EXIF/XMP (`APP1`), ICC (`APP2`), and all other `APPn`.
            0xE1..=0xEF | 0xFE => return false,
            // Allow only a minimal standard JFIF `APP0` header (16 bytes including length).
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
            // Start of Frame (baseline / extended / progressive / lossless).
            0xC0..=0xC3 => {
                let Some((seg_start, seg_end)) = read_jpeg_segment(bytes, pos) else {
                    return false;
                };
                if seg_end - seg_start < 6 {
                    return false;
                }
                let height = u16::from_be_bytes([bytes[seg_start + 1], bytes[seg_start + 2]]);
                let width = u16::from_be_bytes([bytes[seg_start + 3], bytes[seg_start + 4]]);
                if width == 0 || height == 0 {
                    return false;
                }
                saw_sof = true;
                pos = seg_end;
            }
            // Huffman tables, quantization tables, restart interval.
            0xC4 | 0xDB | 0xDD => {
                let Some((_, seg_end)) = read_jpeg_segment(bytes, pos) else {
                    return false;
                };
                pos = seg_end;
            }
            // Start of Scan: skip header then scan entropy-coded data to next marker.
            0xDA => {
                if !saw_sof {
                    return false;
                }
                let Some((_, seg_end)) = read_jpeg_segment(bytes, pos) else {
                    return false;
                };
                saw_sos = true;
                pos = seg_end;

                let mut found_next_marker = false;
                while pos < bytes.len() {
                    if bytes[pos] == 0xFF {
                        // Skip fill `0xFF` bytes.
                        let mut next = pos + 1;
                        while next < bytes.len() && bytes[next] == 0xFF {
                            next += 1;
                        }
                        if next >= bytes.len() {
                            return false;
                        }
                        let code = bytes[next];
                        // `0xFF 0x00` is byte-stuffed literal 0xFF; `0xD0..=0xD7` are restart markers.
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

/// Validates GIF87a/GIF89a container structure, allowing only image descriptors and Graphic
/// Control Extensions (`0xF9`) while rejecting Comment (`0xFE`), Plain Text (`0x01`), and
/// Application (`0xFF`) extensions as well as any trailing bytes after the `0x3B` trailer.
fn validate_gif(bytes: &[u8]) -> bool {
    if bytes.len() < 14 || (!bytes.starts_with(b"GIF87a") && !bytes.starts_with(b"GIF89a")) {
        return false;
    }
    let width = u16::from_le_bytes([bytes[6], bytes[7]]);
    let height = u16::from_le_bytes([bytes[8], bytes[9]]);
    if width == 0 || height == 0 {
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
            // Trailer: must be exact EOF with at least one image frame.
            0x3B => return saw_image && pos + 1 == bytes.len(),
            // Image Descriptor.
            0x2C => {
                let Some(desc_end) = pos.checked_add(10) else {
                    return false;
                };
                if desc_end > bytes.len() {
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
                // LZW minimum code size byte + image data sub-blocks.
                if pos >= bytes.len() || bytes[pos] > 12 {
                    return false;
                }
                pos += 1;
                let Some(after_subblocks) = skip_gif_subblocks(bytes, pos) else {
                    return false;
                };
                pos = after_subblocks;
                saw_image = true;
            }
            // Extension block: allow ONLY Graphic Control Extension (`0xF9`).
            0x21 => {
                if pos + 2 >= bytes.len() {
                    return false;
                }
                let label = bytes[pos + 1];
                if label != 0xF9 {
                    // Reject Comment (`0xFE`), Plain Text (`0x01`), Application (`0xFF`), etc.
                    return false;
                }
                // Graphic Control Extension is always 1 byte block size (4) + 4 bytes + 0x00.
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

/// Validates RIFF/WebP chunk structure, exact RIFF length == EOF, allowlisted image chunks only
/// (`VP8 `, `VP8L`, `VP8X` without EXIF/XMP/ICCP flags, `ALPH`, `ANIM`, `ANMF`), and rejects
/// `EXIF`, `XMP `, `ICCP`, and unknown chunks.
fn validate_webp(bytes: &[u8]) -> bool {
    if bytes.len() < 12 || &bytes[0..4] != b"RIFF" || &bytes[8..12] != b"WEBP" {
        return false;
    }
    let riff_size = u32::from_le_bytes([bytes[4], bytes[5], bytes[6], bytes[7]]) as usize;
    if riff_size.checked_add(8) != Some(bytes.len()) {
        return false;
    }

    let mut pos = 12;
    let mut saw_image_chunk = false;

    while pos < bytes.len() {
        let Some(header_end) = pos.checked_add(8) else {
            return false;
        };
        if header_end > bytes.len() {
            return false;
        }
        let fourcc = &bytes[pos..pos + 4];
        let chunk_size = u32::from_le_bytes([
            bytes[pos + 4],
            bytes[pos + 5],
            bytes[pos + 6],
            bytes[pos + 7],
        ]) as usize;
        let padded_size = match chunk_size.checked_add(chunk_size & 1) {
            Some(v) => v,
            None => return false,
        };
        let Some(chunk_end) = header_end.checked_add(padded_size) else {
            return false;
        };
        if chunk_end > bytes.len() {
            return false;
        }

        match fourcc {
            b"VP8 " | b"VP8L" | b"ANMF" => {
                if chunk_size == 0 {
                    return false;
                }
                saw_image_chunk = true;
            }
            b"VP8X" => {
                if chunk_size != 10 {
                    return false;
                }
                let flags = bytes[header_end];
                // Reject ICCP (0x20), EXIF (0x08), or XMP (0x04) metadata flags.
                if flags & 0x2C != 0 {
                    return false;
                }
            }
            b"ALPH" | b"ANIM" => {}
            // Reject `EXIF`, `XMP `, `ICCP`, and any unknown FourCC.
            _ => return false,
        }

        pos = chunk_end;
    }

    saw_image_chunk && pos == bytes.len()
}
