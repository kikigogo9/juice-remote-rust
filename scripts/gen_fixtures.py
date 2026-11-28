import os
import struct
import json

def encode_multipart(parts):
    out = bytearray()
    for part in parts:
        out.extend(struct.pack(">I", len(part)))
        out.extend(part)
    return bytes(out)

def decode_multipart(frame):
    parts = []
    offset = 0
    while offset < len(frame):
        if offset + 4 > len(frame):
            raise ValueError("truncated multipart frame: incomplete length prefix")
        length = struct.unpack(">I", frame[offset:offset+4])[0]
        offset += 4
        if offset + length > len(frame):
            raise ValueError("truncated multipart frame: part exceeds frame length")
        parts.append(frame[offset:offset+length])
        offset += length
    return parts

def main():
    parts = [b"", b"hello", b"x"*1024*1024]
    frame = encode_multipart(parts)
    os.makedirs("tests/data", exist_ok=True)
    with open("tests/data/multipart.fixture.bin", "wb") as f:
        f.write(frame)
    with open("tests/data/multipart.fixture.json", "w") as f:
        json.dump([p.hex() for p in parts], f)

if __name__ == "__main__":
    main()
