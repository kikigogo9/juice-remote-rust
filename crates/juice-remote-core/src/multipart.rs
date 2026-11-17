// Pack parts into one frame: for each part, u32_be(len) ++ part.
pub fn encode(parts: &[&[u8]]) -> Vec<u8> {
    let mut encoded = Vec::<u8>::new();

    for part in parts {
        let size = part.len().to_be_bytes();

        encoded.push(size[4]);
        encoded.push(size[5]);
        encoded.push(size[6]);
        encoded.push(size[7]);

        for subpart in *part {
            encoded.push(*subpart);
        }
    }

    encoded
}
/// # Errors
///
/// Returns error on invalid message length
/// Inverse of `encode`. Zero-copy: returned slices borrow from `frame`.
pub fn decode(frame: &[u8]) -> Result<Vec<&[u8]>, MultipartError> {
    let mut i = 0;
    let mut decoded = Vec::<&[u8]>::new();
    let length = frame.len();

    while i < length {
        if length - i < 4 {
            return Err(MultipartError::PartOverrunsFrame)
        }
        
        let part_length = u32::from_be_bytes([frame[i], frame[i+1], frame[i+2], frame[i+3]]) as usize;

        i += 4;

        if length - i < part_length {
            return Err(MultipartError::TruncatedPrefix)
        }

        decoded.push(&frame[i..i+part_length]);
        i += part_length;
    }

    Ok(decoded)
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
        assert_eq!(d.len(), 1);
    }

    #[test]
    fn test_decode_2() {
        let d = decode::<>(&[0x00, 0x00, 0x00, 0x02, 0x01, 0x01]).unwrap();
        assert_eq!(d.len(), 1);
    }

    #[test]
    fn test_decode_3() {
        let d = decode::<>(&[0x00, 0x00, 0x00, 0x01, 0x00, 0x00, 0x00, 0x00, 0x02, 0x01, 0x01]).unwrap();
        assert_eq!(d.len(), 2);
    }

    #[test]
    fn test_decode_4() {
        let d = decode::<>(b"").unwrap();
        assert_eq!(d.len(), 0);
        
    }

    #[test]
    fn encode_two_parts() {
        let frame = encode(&[b"AB", b"CDE"]);
        assert_eq!(frame, [0, 0, 0, 2, b'A', b'B', 0, 0, 0, 3, b'C', b'D', b'E']);
    }

    #[test]
    fn decode_round_trip() {
        let frame = encode(&[b"", b"hi there"]);
        let expected: &[&[u8]] = &[b"", b"hi there"];
        assert_eq!(decode(&frame).unwrap(), expected);
    }
}

