//! Multipart codec used by the Events transport.
//!
//! A frame is a sequence of parts; each part is a 4-byte big-endian length prefix
//! followed by that many bytes.

/// Pack parts into one frame: for each part, u32_be(len) ++ part.
pub fn encode(parts: &[&[u8]]) -> Vec<u8> {
    let total: usize = parts.iter().map(|p| p.len() + 4).sum();
    let mut out = Vec::with_capacity(total);
    for part in parts {
        out.extend_from_slice(&(part.len() as u32).to_be_bytes());
        out.extend_from_slice(part);
    }
    out
}

/// Inverse of `encode`; each part is copied out.
///
/// # Errors
///
/// Returns `Err(MultipartError::TruncatedPrefix)` if the frame ends before a
/// complete 4-byte length prefix, or `Err(MultipartError::PartOverrunsFrame)`
/// if a part's declared length exceeds the remaining bytes in the frame.
pub fn decode_owned(frame: &[u8]) -> Result<Vec<Vec<u8>>, MultipartError> {
    let mut parts: Vec<Vec<u8>> = Vec::new();
    let mut offset: usize = 0;

    while offset < frame.len() {
        let prefix_end = offset
            .checked_add(4)
            .ok_or(MultipartError::TruncatedPrefix)?;
        if prefix_end > frame.len() {
            return Err(MultipartError::TruncatedPrefix);
        }

        let len = u32::from_be_bytes([
            frame[offset],
            frame[offset + 1],
            frame[offset + 2],
            frame[offset + 3],
        ]) as usize;

        let part_end = prefix_end
            .checked_add(len)
            .ok_or(MultipartError::PartOverrunsFrame)?;
        if part_end > frame.len() {
            return Err(MultipartError::PartOverrunsFrame);
        }

        parts.push(frame[prefix_end..part_end].to_vec());
        offset = part_end;
    }
    Ok(parts)
}

/// Inverse of `encode`. Zero-copy: returned slices borrow from `frame`.
///
/// # Errors
///
/// Returns `Err(MultipartError::TruncatedPrefix)` if the frame ends before a
/// complete 4-byte length prefix, or `Err(MultipartError::PartOverrunsFrame)`
/// if a part's declared length exceeds the remaining bytes in the frame.
pub fn decode<'a>(frame: &'a [u8]) -> Result<Vec<&'a [u8]>, MultipartError> {
    let mut parts: Vec<&'a [u8]> = Vec::new();
    let mut offset: usize = 0;

    while offset < frame.len() {
        let prefix_end = offset
            .checked_add(4)
            .ok_or(MultipartError::TruncatedPrefix)?;
        if prefix_end > frame.len() {
            return Err(MultipartError::TruncatedPrefix);
        }

        let len = u32::from_be_bytes([
            frame[offset],
            frame[offset + 1],
            frame[offset + 2],
            frame[offset + 3],
        ]) as usize;

        let part_end = prefix_end
            .checked_add(len)
            .ok_or(MultipartError::PartOverrunsFrame)?;
        if part_end > frame.len() {
            return Err(MultipartError::PartOverrunsFrame);
        }

        parts.push(&frame[prefix_end..part_end]);
        offset = part_end;
    }
    Ok(parts)
}

/// Error returned by the multipart codec when a frame is malformed.
#[derive(Debug, thiserror::Error, PartialEq, Eq)]
pub enum MultipartError {
    /// The frame ended before a complete 4-byte length prefix was read.
    #[error("truncated multipart frame: incomplete length prefix")]
    TruncatedPrefix,
    /// A part's declared length exceeds the bytes remaining in the frame.
    #[error("truncated multipart frame: part exceeds frame length")]
    PartOverrunsFrame,
}
