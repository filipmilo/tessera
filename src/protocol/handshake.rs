use std::io;

use super::constants::HANDSHAKE_MESSAGE;

pub const HANDSHAKE_LENGTH: usize = 68;
const PROTOCOL_LENGTH: u8 = HANDSHAKE_MESSAGE.len() as u8;

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct Handshake {
    pub reserved: [u8; 8],
    pub info_hash: [u8; 20],
    pub peer_id: [u8; 20],
}

fn field<const N: usize>(bytes: &[u8; HANDSHAKE_LENGTH], start: usize) -> [u8; N] {
    std::array::from_fn(|offset| bytes[start + offset])
}

fn invalid(reason: &str) -> io::Error {
    io::Error::new(io::ErrorKind::InvalidData, reason)
}

impl Handshake {
    pub fn plain(info_hash: [u8; 20], peer_id: [u8; 20]) -> Self {
        Self {
            reserved: [0; 8],
            info_hash,
            peer_id,
        }
    }

    pub fn encode(&self) -> [u8; HANDSHAKE_LENGTH] {
        let mut bytes = [0; HANDSHAKE_LENGTH];
        bytes[0] = PROTOCOL_LENGTH;
        bytes[1..20].copy_from_slice(HANDSHAKE_MESSAGE);
        bytes[20..28].copy_from_slice(&self.reserved);
        bytes[28..48].copy_from_slice(&self.info_hash);
        bytes[48..].copy_from_slice(&self.peer_id);
        bytes
    }

    pub fn parse(bytes: &[u8; HANDSHAKE_LENGTH], info_hash: &[u8; 20]) -> io::Result<Self> {
        if bytes[0] != PROTOCOL_LENGTH || &bytes[1..20] != HANDSHAKE_MESSAGE {
            return Err(invalid("invalid BitTorrent peer handshake"));
        }
        let handshake = Self {
            reserved: field(bytes, 20),
            info_hash: field(bytes, 28),
            peer_id: field(bytes, 48),
        };
        if &handshake.info_hash != info_hash {
            return Err(invalid("peer handshake info hash mismatch"));
        }
        Ok(handshake)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    const HASH: [u8; 20] = [7; 20];

    fn sample() -> Handshake {
        Handshake {
            reserved: [1, 2, 3, 4, 5, 6, 7, 8],
            info_hash: HASH,
            peer_id: [9; 20],
        }
    }

    #[test]
    fn an_encoded_handshake_parses_back() {
        let bytes = sample().encode();

        assert_eq!(&bytes[..20], b"\x13BitTorrent protocol");
        assert_eq!(Handshake::parse(&bytes, &HASH).unwrap(), sample());
    }

    #[test]
    fn a_wrong_length_protocol_or_info_hash_is_rejected() {
        let corrupted = |index: usize| {
            let mut bytes = sample().encode();
            bytes[index] ^= 1;
            Handshake::parse(&bytes, &HASH).unwrap_err().kind()
        };

        [0, 1, 19, 28, 47]
            .into_iter()
            .for_each(|index| assert_eq!(corrupted(index), io::ErrorKind::InvalidData, "{index}"));
    }
}
