//! QuickLZ level-1 decompression — mirrors `teamspeak-js/src/client/transport/quicklz.ts`.

use crate::core::errors::QuickLZError;

const TABLE_SIZE: usize = 4096;

/// Largest decompressed command payload accepted (1 MiB), matching `teamspeak-js` `MAX_DECOMPRESSED_SIZE`.
pub const MAX_DECOMPRESSED_SIZE: usize = 1 << 20;

const MAX_EXPANSION: usize = 128;

struct QlzState {
    control: u32,
    source_pos: usize,
    dest_pos: usize,
    next_hashed: usize,
}

pub struct Qlz {
    hashtable: Box<[i32; TABLE_SIZE]>,
}

impl Qlz {
    pub fn new() -> Self {
        Self {
            hashtable: Box::new([0i32; TABLE_SIZE]),
        }
    }

    /// Decompress a QuickLZ level-1 block, failing fast with [`QuickLZError`] on any truncation,
    /// overrun, or invalid back-reference.
    pub fn decompress(&mut self, data: &[u8]) -> Result<Vec<u8>, QuickLZError> {
        let (header_len, decompressed_size, flags) = parse_qlz_header(data)?;

        if flags & 0x01 == 0 {
            if header_len
                .checked_add(decompressed_size)
                .is_none_or(|end| end > data.len())
            {
                return Err(QuickLZError::new(
                    "QuickLZ: stored block is shorter than its declared size",
                ));
            }
            return Ok(data[header_len..header_len + decompressed_size].to_vec());
        }

        let compressed_body = data.len() - header_len;
        if decompressed_size > compressed_body.saturating_mul(MAX_EXPANSION) {
            return Err(QuickLZError::new(format!(
                "QuickLZ: declared size {decompressed_size} is more than {compressed_body} bytes can expand to"
            )));
        }

        let mut dest = vec![0u8; decompressed_size];
        self.hashtable.fill(0);

        let mut state = QlzState {
            control: 1,
            source_pos: header_len,
            dest_pos: 0,
            next_hashed: 0,
        };

        while state.dest_pos < decompressed_size {
            self.ensure_control(data, &mut state)?;
            if state.control & 1 != 0 {
                self.process_reference(data, &mut dest, &mut state)?;
            } else if self.process_literal(data, &mut dest, decompressed_size, &mut state)? {
                break;
            }
        }

        if state.dest_pos != decompressed_size {
            return Err(QuickLZError::new("QuickLZ: block ends early"));
        }

        Ok(dest)
    }

    fn ensure_control(&self, data: &[u8], st: &mut QlzState) -> Result<(), QuickLZError> {
        if st.control != 1 {
            return Ok(());
        }
        if st.source_pos + 4 > data.len() {
            return Err(QuickLZError::new("QuickLZ: block ends early"));
        }
        st.control = data[st.source_pos] as u32
            | (data[st.source_pos + 1] as u32) << 8
            | (data[st.source_pos + 2] as u32) << 16
            | (data[st.source_pos + 3] as u32) << 24;
        st.source_pos += 4;
        Ok(())
    }

    fn process_reference(
        &mut self,
        data: &[u8],
        dest: &mut [u8],
        st: &mut QlzState,
    ) -> Result<(), QuickLZError> {
        st.control >>= 1;
        if st.source_pos + 2 > data.len() {
            return Err(QuickLZError::new("QuickLZ: block ends early"));
        }

        let b1 = data[st.source_pos];
        let b2 = data[st.source_pos + 1];
        st.source_pos += 2;

        let hash = (b1 as usize >> 4) | (b2 as usize) << 4;
        let mut matchlen = (b1 & 0x0f) as usize;
        if matchlen != 0 {
            matchlen += 2;
        } else {
            if st.source_pos >= data.len() {
                return Err(QuickLZError::new("QuickLZ: block ends early"));
            }
            matchlen = data[st.source_pos] as usize;
            st.source_pos += 1;
        }

        let offset = self.hashtable[hash] as usize;
        if offset >= st.dest_pos {
            return Err(QuickLZError::new(
                "QuickLZ: back-reference points ahead of the output",
            ));
        }
        if st
            .dest_pos
            .checked_add(matchlen)
            .is_none_or(|end| end > dest.len())
        {
            return Err(QuickLZError::new(
                "QuickLZ: back-reference overruns the declared size",
            ));
        }
        for i in 0..matchlen {
            dest[st.dest_pos] = dest[offset + i];
            st.dest_pos += 1;
        }

        let end = st.dest_pos + 1 - matchlen;
        self.update_hashtable(dest, st, end);
        st.next_hashed = st.dest_pos;

        Ok(())
    }

    fn process_literal(
        &mut self,
        data: &[u8],
        dest: &mut [u8],
        decompressed_size: usize,
        st: &mut QlzState,
    ) -> Result<bool, QuickLZError> {
        let threshold = decompressed_size.max(10) - 10;
        if st.dest_pos >= threshold {
            while st.dest_pos < decompressed_size {
                if st.control == 1 {
                    if st.source_pos + 4 > data.len() {
                        return Err(QuickLZError::new("QuickLZ: block ends early"));
                    }
                    st.control = data[st.source_pos] as u32
                        | (data[st.source_pos + 1] as u32) << 8
                        | (data[st.source_pos + 2] as u32) << 16
                        | (data[st.source_pos + 3] as u32) << 24;
                    st.source_pos += 4;
                }
                if st.source_pos >= data.len() {
                    return Err(QuickLZError::new("QuickLZ: block ends early"));
                }
                dest[st.dest_pos] = data[st.source_pos];
                st.dest_pos += 1;
                st.source_pos += 1;
                st.control >>= 1;
            }
            return Ok(true);
        }

        if st.source_pos >= data.len() {
            return Err(QuickLZError::new("QuickLZ: block ends early"));
        }

        dest[st.dest_pos] = data[st.source_pos];
        st.dest_pos += 1;
        st.source_pos += 1;
        st.control >>= 1;

        let end = st.dest_pos.saturating_sub(2);
        self.update_hashtable(dest, st, end);
        if st.next_hashed < end {
            st.next_hashed = end;
        }

        Ok(false)
    }

    fn update_hashtable(&mut self, dest: &[u8], st: &mut QlzState, end: usize) {
        while st.next_hashed < end {
            if st.next_hashed + 3 > dest.len() {
                break;
            }
            let v = dest[st.next_hashed] as u32
                | (dest[st.next_hashed + 1] as u32) << 8
                | (dest[st.next_hashed + 2] as u32) << 16;
            let hash = ((v >> 12) ^ v) & 0xfff;
            self.hashtable[hash as usize] = st.next_hashed as i32;
            st.next_hashed += 1;
        }
    }
}

fn parse_qlz_header(data: &[u8]) -> Result<(usize, usize, u8), QuickLZError> {
    if data.len() < 3 {
        return Err(QuickLZError::new("QuickLZ: data too short"));
    }

    let flags = data[0];
    let level = (flags >> 2) & 0x03;
    if level != 1 {
        return Err(QuickLZError::new("QuickLZ: only level 1 is supported"));
    }

    let long = flags & 0x02 != 0;
    let header_len = if long { 9 } else { 3 };
    if data.len() < header_len {
        return Err(QuickLZError::new("QuickLZ: data too short for header"));
    }

    let decompressed_size = if long {
        (data[5] as u32 | (data[6] as u32) << 8 | (data[7] as u32) << 16 | (data[8] as u32) << 24)
            as usize
    } else {
        data[2] as usize
    };

    if decompressed_size > MAX_DECOMPRESSED_SIZE {
        return Err(QuickLZError::new(format!(
            "QuickLZ: declared size {decompressed_size} exceeds {MAX_DECOMPRESSED_SIZE}"
        )));
    }

    Ok((header_len, decompressed_size, flags))
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn rejects_truncated_blocks_and_ahead_back_references_without_panic() {
        let mut qlz = Qlz::new();

        // Stored block declared larger than buffer.
        assert!(qlz.decompress(&[0x04, 10, 10, 1, 2]).is_err());

        // Compressed block whose first token is a back-reference (offset=0 >= dest_pos=0):
        // previously panicked with integer underflow in `st.dest_pos + 1 - matchlen`.
        let malformed_ref = [
            0x05, 16, 16, // flags=compressed+level1, comp=16, decomp=16
            0xff, 0x00, 0x00, 0x80, // control with bit 0 = 1 (back-reference)
            0x03, 0x00, // matchlen=5, hash=0 -> offset=0 >= dest_pos=0
        ];
        assert!(qlz.decompress(&malformed_ref).is_err());

        // Truncated compressed block must error instead of returning zero-padded output.
        let truncated = [
            0x05, 20, 20, // flags=compressed+level1, decomp=20
            0x00, 0x00, 0x00, 0x80, // literals
            b'a', b'b', b'c', // ends early
        ];
        assert!(qlz.decompress(&truncated).is_err());

        // Valid stored block succeeds.
        let stored = [0x04, 8, 5, b'h', b'e', b'l', b'l', b'o'];
        assert_eq!(qlz.decompress(&stored).unwrap(), b"hello");
    }
}
