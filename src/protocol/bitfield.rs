use super::utils::hex;

#[derive(Debug)]
pub struct Bitfield {
    value: Vec<u8>,
    piece_count: usize,
}

impl Bitfield {
    pub fn new(piece_count: usize) -> Self {
        Self {
            value: vec![0; piece_count.div_ceil(8)],
            piece_count,
        }
    }

    // A peer's bitfield is padded to a byte boundary and arrives from the
    // network, so it is read through `piece_count` rather than trusted for its
    // length: spare bits cannot invent pieces and a short one cannot panic.
    pub fn from(pieces: Vec<u8>, piece_count: usize) -> Self {
        Self {
            value: pieces,
            piece_count,
        }
    }

    pub fn check_piece(&self, piece_index: u32) -> bool {
        let byte_index = (piece_index / 8) as usize;
        let mask = 1 << (7 - piece_index % 8);

        self.value
            .get(byte_index)
            .is_some_and(|byte| byte & mask != 0)
    }

    pub fn set_downloaded(&mut self, piece_index: usize) {
        let byte_index = piece_index / 8;
        let mask = 1 << (7 - piece_index % 8);

        self.value[byte_index] |= mask;
    }

    fn indexes(&self) -> impl Iterator<Item = u32> {
        0..self.piece_count as u32
    }

    pub fn get_available_pieces(&self) -> Vec<u32> {
        self.indexes()
            .filter(|index| self.check_piece(*index))
            .collect()
    }

    pub fn is_completed(&self) -> bool {
        self.indexes().all(|index| self.check_piece(index))
    }

    pub fn count(&self) -> usize {
        self.indexes()
            .filter(|index| self.check_piece(*index))
            .count()
    }

    pub fn to_hex(&self) -> String {
        hex(&self.value)
    }

    pub fn from_hex(hex: &str, piece_count: usize) -> Result<Self, String> {
        let digits = hex
            .bytes()
            .map(|byte| {
                (byte as char)
                    .to_digit(16)
                    .map(|digit| digit as u8)
                    .ok_or_else(|| "bitfield hex contains a non-hex character".to_string())
            })
            .collect::<Result<Vec<u8>, String>>()?;

        let (pairs, remainder) = digits.as_chunks::<2>();
        if !remainder.is_empty() {
            return Err("bitfield hex has an odd length".to_string());
        }

        let value = pairs
            .iter()
            .map(|pair| pair[0] << 4 | pair[1])
            .collect::<Vec<u8>>();

        if value.len() != piece_count.div_ceil(8) {
            return Err(format!(
                "bitfield hex holds {} bytes but {} pieces need {}",
                value.len(),
                piece_count,
                piece_count.div_ceil(8)
            ));
        }

        Ok(Self::from(value, piece_count))
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn completed(piece_count: usize) -> Bitfield {
        let mut bitfield = Bitfield::new(piece_count);

        (0..piece_count).for_each(|index| bitfield.set_downloaded(index));

        bitfield
    }

    #[test]
    fn a_fresh_bitfield_holds_no_pieces() {
        let bitfield = Bitfield::new(21754);

        assert!(!bitfield.is_completed());
        assert!(bitfield.get_available_pieces().is_empty());
    }

    #[test]
    fn a_downloaded_piece_reads_back() {
        let mut bitfield = Bitfield::new(20);

        bitfield.set_downloaded(0);
        bitfield.set_downloaded(7);
        bitfield.set_downloaded(19);

        assert_eq!(bitfield.get_available_pieces(), vec![0, 7, 19]);
    }

    // The Debian torrent has 3136 pieces and passed on the old byte-wise check
    // by luck; the Ubuntu torrent has 21754, leaving six spare bits that could
    // never be set, so the download could never report itself finished.
    #[test]
    fn a_piece_count_that_is_not_a_multiple_of_eight_can_still_complete() {
        assert_ne!(21754 % 8, 0);

        assert!(completed(21754).is_completed());
    }

    #[test]
    fn a_piece_count_that_fills_its_last_byte_can_still_complete() {
        assert_eq!(3136 % 8, 0);

        assert!(completed(3136).is_completed());
    }

    #[test]
    fn one_missing_piece_keeps_a_download_incomplete() {
        let mut bitfield = completed(21754);

        bitfield.value[0] &= 0b0111_1111;

        assert!(!bitfield.is_completed());
        assert!(!bitfield.check_piece(0));
    }

    #[test]
    fn spare_bits_in_a_peers_bitfield_do_not_invent_pieces() {
        let bitfield = Bitfield::from(vec![0xFF, 0xFF], 10);

        assert_eq!(
            bitfield.get_available_pieces(),
            (0..10).collect::<Vec<u32>>()
        );
    }

    #[test]
    fn a_peer_bitfield_shorter_than_the_torrent_reports_what_it_has() {
        let bitfield = Bitfield::from(vec![0xFF], 21754);

        assert_eq!(
            bitfield.get_available_pieces(),
            (0..8).collect::<Vec<u32>>()
        );
        assert!(!bitfield.check_piece(21753));
    }

    #[test]
    fn hex_round_trips() {
        let mut field = Bitfield::new(12);
        [0, 5, 11].iter().for_each(|&i| field.set_downloaded(i));

        let back = Bitfield::from_hex(&field.to_hex(), 12).unwrap();

        assert_eq!(back.get_available_pieces(), vec![0, 5, 11]);
        assert_eq!(back.count(), 3);
    }

    #[test]
    fn hex_that_is_not_plain_ascii_hex_is_rejected_without_panicking() {
        assert!(Bitfield::from_hex("é0", 8).is_err());
        assert!(Bitfield::from_hex("0é", 8).is_err());
        assert!(Bitfield::from_hex("日本", 8).is_err());
        assert!(Bitfield::from_hex("+f", 8).is_err());
        assert!(Bitfield::from_hex("", 8).is_err());
    }

    #[test]
    fn an_empty_torrent_round_trips_through_empty_hex() {
        let back = Bitfield::from_hex("", 0).unwrap();

        assert_eq!(back.count(), 0);
        assert_eq!(back.to_hex(), "");
    }

    #[test]
    fn hex_of_the_wrong_length_is_rejected() {
        assert!(Bitfield::from_hex("ff", 12).is_err());
        assert!(Bitfield::from_hex("fff", 12).is_err());
        assert!(Bitfield::from_hex("zz00", 12).is_err());
    }
}
