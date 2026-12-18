//! M1 multipart codec integration tests.

#![allow(clippy::unwrap_used, clippy::expect_used)]

use juice_remote_core::multipart::{MultipartError, decode, decode_owned, encode};

#[test]
fn encode_two_parts() {
    let frame = encode(&[b"AB", b"CDE"]);
    assert_eq!(
        frame,
        [0, 0, 0, 2, b'A', b'B', 0, 0, 0, 3, b'C', b'D', b'E']
    );
}

#[test]
fn decode_round_trip() {
    let frame = encode(&[b"", b"hi there"]);
    assert_eq!(decode(&frame).unwrap(), vec![&b""[..], &b"hi there"[..]]);
}

#[test]
fn empty_frame_zero_parts() {
    let frame = b"";
    assert_eq!(decode(frame).unwrap(), Vec::<&[u8]>::new());
    assert_eq!(decode_owned(frame).unwrap(), Vec::<Vec<u8>>::new());
}

#[test]
fn single_empty_part() {
    let frame = [0, 0, 0, 0];
    assert_eq!(decode(&frame).unwrap(), vec![b""]);
    assert_eq!(decode_owned(&frame).unwrap(), vec![b""]);
}

#[test]
fn truncated_prefix() {
    let frame = [0, 0, 2];
    assert_eq!(decode_owned(&frame), Err(MultipartError::TruncatedPrefix));
}

#[test]
fn part_overruns_frame() {
    let frame = [0, 0, 0, 5, b'A', b'B', b'C'];
    assert_eq!(decode_owned(&frame), Err(MultipartError::PartOverrunsFrame));
}

#[test]
fn four_gib_prefix() {
    let frame = [0xFF, 0xFF, 0xFF, 0xFF];
    assert_eq!(decode_owned(&frame), Err(MultipartError::PartOverrunsFrame));
}

#[test]
fn round_trip_5mb_part() {
    let data = vec![0xABu8; 5 * 1024 * 1024];
    let frame = encode(&[&data]);
    let decoded = decode(&frame).unwrap();
    assert_eq!(decoded.len(), 1);
    assert_eq!(decoded[0], data.as_slice());
}
