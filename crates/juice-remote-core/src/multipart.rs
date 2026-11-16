/// Pack parts into one frame: for each part, u32_be(len) ++ part.
// pub fn encode(parts: &[&[u8]]) -> Vec<u8>;

/// Inverse of `encode`. Zero-copy: returned slices borrow from `frame`.
pub fn decode<'a>(frame: &'a [u8]) -> Result<Vec<&'a [u8]>, MultipartError> {
    let mut i = 0;
    let mut decoded = Vec::<&[u8]>::new();
    let length = frame.len();

    while i < length {
        if length - i < 4 {
            return Err(MultipartError::TruncatedPrefix)
        }

        let part_option = &frame[i..i+4].try_into().map(u32::from_be_bytes).ok();
        if part_option.is_none() {
            return Err(MultipartError::TruncatedPrefix)
        }
        let part_length = part_option.unwrap() as usize;

        decoded.push(&frame[i..i+4]);
        i += 4;

        if length - i < part_length {
            return Err(MultipartError::TruncatedPrefix)
        }

        decoded.push(&frame[i..i+part_length]);
        i += part_length;
    }

    return Ok(decoded)
}

#[derive(Debug, thiserror::Error, PartialEq, Eq)]
pub enum MultipartError {
    #[error("truncated multipart frame: incomplete length prefix")]
    TruncatedPrefix,
    #[error("truncated multipart frame: part exceeds frame length")]
    PartOverrunsFrame,
}

#[cfg(test)]
mod tests {
    // Note this useful idiom: importing names from outer (for mod tests) scope.
    use super::*;


    #[test]
    fn test_decode() {
        let d = decode::<>(&[0x00, 0x00, 0x00, 0x01, 0x00]).unwrap();
        assert_eq!(d.len(), 2);
    }

    #[test]
    fn test_decode_2() {
        let d = decode::<>(&[0x00, 0x00, 0x00, 0x02, 0x01, 0x01]).unwrap();
        assert_eq!(d.len(), 2);
    }

    #[test]
    fn test_decode_3() {
        let d = decode::<>(&[0x00, 0x00, 0x00, 0x01, 0x00, 0x00, 0x00, 0x00, 0x02, 0x01, 0x01]).unwrap();
        assert_eq!(d.len(), 4);
    }
}

