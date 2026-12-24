use std::{collections::HashMap, ops::Range};

#[derive(Clone, Debug)]
pub enum BencodeState {
    String(Vec<u8>),
    Dictionary(BencodedDictionary, Range<usize>),
    List(Vec<BencodeState>),
    Int(i128),
}

pub type BencodedDictionary = HashMap<String, BencodeState>;

impl BencodeState {
    pub fn try_into_string(&self) -> Result<String, String> {
        match self {
            BencodeState::String(value) => {
                Ok(value.iter().map(|&it| char::from(it)).collect::<String>())
            }
            _ => Err(String::from("Error parsing string!")),
        }
    }
    pub fn try_into_string_vec(&self) -> Result<Vec<u8>, String> {
        match self {
            BencodeState::String(value) => Ok(value.clone()),
            _ => Err(String::from("Error parsing string vec!")),
        }
    }

    pub fn try_into_int(&self) -> Result<u64, String> {
        match self {
            BencodeState::Int(value) => {
                u64::try_from(*value).map_err(|_| String::from("Integer is out of range for u64"))
            }
            _ => Err(String::from("Error parsing integer!")),
        }
    }

    pub fn try_into_list(&self) -> Result<Vec<BencodeState>, String> {
        match self {
            BencodeState::List(value) => Ok(value.clone()),
            _ => Err(String::from("Error parsing list!")),
        }
    }
}

pub struct Bencode {}

const MAX_NESTING_DEPTH: usize = 64;

type Parsed<T> = Result<(usize, T), String>;

impl Bencode {
    fn ensure_depth_within_limit(depth: usize) -> Result<(), String> {
        if depth < MAX_NESTING_DEPTH {
            Ok(())
        } else {
            Err(String::from("invalid bencode: nesting too deep"))
        }
    }

    fn parse_string(slice: &[u8], offset: usize) -> Parsed<Vec<u8>> {
        let tail = slice
            .get(offset..)
            .ok_or_else(|| String::from("invalid bencode: string starts past the end of input"))?;

        let digit_count = tail.iter().take_while(|byte| byte.is_ascii_digit()).count();

        let length = tail
            .iter()
            .take(digit_count)
            .map(|&digit| char::from(digit))
            .collect::<String>()
            .parse::<usize>()
            .map_err(|_| String::from("invalid bencode: string length is not a valid number"))?;

        tail.get(digit_count)
            .filter(|&&byte| byte == b':')
            .ok_or_else(|| String::from("invalid bencode: string length is not followed by ':'"))?;

        let value_start = offset + digit_count + 1;

        let value_end = value_start
            .checked_add(length)
            .ok_or_else(|| String::from("invalid bencode: string runs past the end of input"))?;

        let value = slice
            .get(value_start..value_end)
            .ok_or_else(|| String::from("invalid bencode: string runs past the end of input"))?;

        Ok((value_end, value.to_vec()))
    }

    fn parse_int(slice: &[u8], offset: usize) -> Parsed<i128> {
        let value_start = offset + 1;

        let tail = slice
            .get(value_start..)
            .ok_or_else(|| String::from("invalid bencode: integer starts past the end of input"))?;

        let value_length = tail
            .iter()
            .position(|&byte| byte == b'e')
            .ok_or_else(|| String::from("invalid bencode: integer is not terminated"))?;

        let (negative, digits) = match &tail[..value_length] {
            [b'-', digits @ ..] => (true, digits),
            digits => (false, digits),
        };
        let invalid_integer = || String::from("invalid bencode: integer is not a valid number");
        match (negative, digits) {
            (false, b"0") | (_, [b'1'..=b'9', ..]) => {}
            _ => return Err(invalid_integer()),
        }
        let magnitude = str::from_utf8(digits)
            .ok()
            .and_then(|digits| digits.parse::<u64>().ok())
            .map(i128::from)
            .ok_or_else(invalid_integer)?;
        let value = if negative { -magnitude } else { magnitude };

        Ok((value_start + value_length + 1, value))
    }

    fn parse_value(slice: &[u8], offset: usize, depth: usize) -> Parsed<BencodeState> {
        match slice.get(offset) {
            None => Err(String::from("invalid bencode: unexpected end of input")),
            Some(b'd') => {
                let (end, value) = Self::parse_dictionary(slice, offset, depth)?;

                Ok((end, BencodeState::Dictionary(value, offset..end)))
            }
            Some(b'i') => {
                let (end, value) = Self::parse_int(slice, offset)?;

                Ok((end, BencodeState::Int(value)))
            }
            Some(b'l') => {
                let (end, value) = Self::parse_list(slice, offset, depth)?;

                Ok((end, BencodeState::List(value)))
            }
            Some(_) => {
                let (end, value) = Self::parse_string(slice, offset)?;

                Ok((end, BencodeState::String(value)))
            }
        }
    }

    fn parse_list(slice: &[u8], offset: usize, depth: usize) -> Parsed<Vec<BencodeState>> {
        Self::ensure_depth_within_limit(depth)?;

        let mut list: Vec<BencodeState> = vec![];

        let mut new_offset = offset + 1;

        loop {
            match slice.get(new_offset) {
                None => return Err(String::from("invalid bencode: list is not terminated")),
                Some(b'e') => {
                    new_offset += 1;
                    break;
                }
                Some(_) => {
                    let (value_end, value) = Self::parse_value(slice, new_offset, depth + 1)?;

                    new_offset = value_end;

                    list.push(value);
                }
            }
        }

        Ok((new_offset, list))
    }

    fn parse_dictionary(slice: &[u8], offset: usize, depth: usize) -> Parsed<BencodedDictionary> {
        Self::ensure_depth_within_limit(depth)?;

        let mut dictionary: BencodedDictionary = HashMap::new();

        let mut new_offset = offset + 1;

        loop {
            match slice.get(new_offset) {
                None => {
                    return Err(String::from(
                        "invalid bencode: dictionary is not terminated",
                    ));
                }
                Some(b'e') => {
                    new_offset += 1;
                    break;
                }
                Some(_) => {
                    let (key_end, key) = Self::parse_string(slice, new_offset)?;

                    let (value_end, value) = Self::parse_value(slice, key_end, depth + 1)?;

                    new_offset = value_end;

                    dictionary.insert(
                        key.iter().map(|&it| char::from(it)).collect::<String>(),
                        value,
                    );
                }
            }
        }

        Ok((new_offset, dictionary))
    }

    pub fn decode_dict(slice: Vec<u8>) -> Result<BencodedDictionary, String> {
        Self::decode_dict_prefix(&slice).map(|(dictionary, _)| dictionary)
    }

    pub fn decode_dict_prefix(slice: &[u8]) -> Result<(BencodedDictionary, usize), String> {
        match slice.first() {
            Some(b'd') => Self::parse_dictionary(slice, 0, 0)
                .map(|(consumed, dictionary)| (dictionary, consumed)),
            _ => Err(String::from("invalid bencode: input is not a dictionary")),
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn empty_input_is_an_error() {
        assert!(Bencode::decode_dict(vec![]).is_err());
    }

    #[test]
    fn truncated_dictionary_is_an_error() {
        assert!(Bencode::decode_dict(b"d4:name3:ab".to_vec()).is_err());
    }

    #[test]
    fn string_length_past_the_end_is_an_error() {
        assert!(Bencode::decode_dict(b"d4:name99:abce".to_vec()).is_err());
    }

    #[test]
    fn non_numeric_integer_is_an_error() {
        assert!(Bencode::decode_dict(b"d1:ai1x2ee".to_vec()).is_err());
    }

    #[test]
    fn signed_integers_preserve_the_unsigned_range() {
        let (dictionary, _) = Bencode::decode_dict_prefix(
            b"d8:negativei-1e8:positivei18446744073709551615e4:zeroi0ee",
        )
        .unwrap();
        assert!(matches!(dictionary["negative"], BencodeState::Int(-1)));
        assert!(dictionary["negative"].try_into_int().is_err());
        assert_eq!(dictionary["positive"].try_into_int(), Ok(u64::MAX));
        assert_eq!(dictionary["zero"].try_into_int(), Ok(0));
    }

    #[test]
    fn malformed_or_out_of_range_integers_are_an_error() {
        for input in [
            b"d1:aiee".as_slice(),
            b"d1:ai-ee",
            b"d1:ai+1ee",
            b"d1:ai01ee",
            b"d1:ai-0ee",
            b"d1:ai-01ee",
            b"d1:ai18446744073709551616ee",
            b"d1:ai-18446744073709551616ee",
        ] {
            assert!(Bencode::decode_dict_prefix(input).is_err(), "{input:?}");
        }
    }

    #[test]
    fn arbitrary_binary_is_an_error() {
        assert!(Bencode::decode_dict(vec![0x7f, 0x45, 0x4c, 0x46, 0x02]).is_err());
    }

    #[test]
    fn a_valid_dictionary_still_decodes() {
        let dict = Bencode::decode_dict(b"d4:name3:abc6:lengthi42ee".to_vec()).unwrap();
        assert_eq!(dict.get("length").unwrap().try_into_int().unwrap(), 42);
    }

    #[test]
    fn unterminated_list_is_an_error() {
        assert!(Bencode::decode_dict(b"d1:ali1ei2e".to_vec()).is_err());
    }

    #[test]
    fn unterminated_integer_is_an_error() {
        assert!(Bencode::decode_dict(b"d1:ai42".to_vec()).is_err());
    }

    #[test]
    fn dictionary_key_that_is_not_a_string_is_an_error() {
        assert!(Bencode::decode_dict(b"di1ei2ee".to_vec()).is_err());
    }

    #[test]
    fn dictionary_value_with_unknown_type_is_an_error() {
        assert!(Bencode::decode_dict(b"d1:a?e".to_vec()).is_err());
    }

    #[test]
    fn missing_dictionary_value_is_an_error() {
        assert!(Bencode::decode_dict(b"d1:a".to_vec()).is_err());
    }

    #[test]
    fn string_length_that_overflows_is_an_error() {
        assert!(Bencode::decode_dict(b"d1:a99999999999999999999999:xe".to_vec()).is_err());
        assert!(Bencode::decode_dict(b"d1:a18446744073709551615:xe".to_vec()).is_err());
    }

    #[test]
    fn string_without_a_colon_is_an_error() {
        assert!(Bencode::decode_dict(b"d1:a3abce".to_vec()).is_err());
    }

    #[test]
    fn trailing_bytes_after_the_dictionary_are_ignored() {
        let dict = Bencode::decode_dict(b"d1:ai1eejunk".to_vec()).unwrap();
        assert_eq!(dict.get("a").unwrap().try_into_int().unwrap(), 1);
    }

    #[test]
    fn dictionary_prefix_reports_where_binary_payload_begins() {
        let input = b"d1:ai1ee\xffe\x00";
        let (dictionary, consumed) = Bencode::decode_dict_prefix(input).unwrap();
        assert_eq!(dictionary["a"].try_into_int().unwrap(), 1);
        assert_eq!(&input[consumed..], b"\xffe\x00");
    }

    #[test]
    fn extremely_deep_nesting_is_an_error_not_a_crash() {
        let hostile = [
            b"d1:a".to_vec(),
            vec![b'l'; 200_000],
            vec![b'e'; 200_000],
            b"e".to_vec(),
        ]
        .concat();

        assert!(Bencode::decode_dict(hostile).is_err());
    }

    #[test]
    fn nesting_beyond_the_limit_is_an_error() {
        let nested = [
            b"d1:a".to_vec(),
            vec![b'l'; MAX_NESTING_DEPTH],
            vec![b'e'; MAX_NESTING_DEPTH],
            b"e".to_vec(),
        ]
        .concat();

        assert!(Bencode::decode_dict(nested).is_err());
    }

    #[test]
    fn nesting_within_the_limit_still_decodes() {
        let nested = [
            b"d1:a".to_vec(),
            vec![b'l'; MAX_NESTING_DEPTH - 2],
            vec![b'e'; MAX_NESTING_DEPTH - 2],
            b"e".to_vec(),
        ]
        .concat();

        assert!(Bencode::decode_dict(nested).is_ok());
    }

    #[test]
    fn nested_lists_and_dictionaries_decode() {
        let dict = Bencode::decode_dict(b"d1:ald1:bi1eei2eee".to_vec()).unwrap();
        let list = dict.get("a").unwrap().try_into_list().unwrap();
        assert_eq!(list.len(), 2);
        assert_eq!(list[1].try_into_int().unwrap(), 2);
    }
}
