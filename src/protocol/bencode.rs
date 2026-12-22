use std::collections::HashMap;

#[derive(Clone, Debug)]
pub enum BencodeState {
    String(Vec<u8>),
    Dictionary(HashMap<String, BencodeState>, Vec<u8>),
    List(Vec<BencodeState>),
    Int(u64),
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
            BencodeState::Int(value) => Ok(*value),
            _ => Err(String::from("Error parsing integer!")),
        }
    }

    pub fn try_into_list(&self) -> Result<Vec<BencodeState>, String> {
        match self {
            BencodeState::List(value) => Ok(value.clone()),
            _ => Err(String::from("Error parsing list!")),
        }
    }

    pub fn try_into_dict(&self) -> Result<(HashMap<String, BencodeState>, Vec<u8>), String> {
        match self {
            BencodeState::Dictionary(value, raw) => Ok((value.clone(), raw.clone())),
            _ => Err(String::from("Error parsing dictionary")),
        }
    }
}

pub struct Bencode {}

const MAX_NESTING_DEPTH: usize = 64;

type Parsed<T> = Result<(usize, T, Vec<u8>), String>;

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

        let raw = slice
            .get(offset..value_end)
            .ok_or_else(|| String::from("invalid bencode: string runs past the end of input"))?
            .to_vec();

        let value = raw
            .iter()
            .skip(digit_count + 1)
            .copied()
            .collect::<Vec<u8>>();

        Ok((value_end, value, raw))
    }

    fn parse_int(slice: &[u8], offset: usize) -> Parsed<u64> {
        let digits_start = offset + 1;

        let tail = slice
            .get(digits_start..)
            .ok_or_else(|| String::from("invalid bencode: integer starts past the end of input"))?;

        let digits_length = tail
            .iter()
            .position(|&byte| byte == b'e')
            .ok_or_else(|| String::from("invalid bencode: integer is not terminated"))?;

        let digits = tail
            .iter()
            .take(digits_length)
            .copied()
            .collect::<Vec<u8>>();

        let value = String::from_utf8_lossy(&digits)
            .parse::<u64>()
            .map_err(|_| String::from("invalid bencode: integer is not a valid number"))?;

        let raw = std::iter::once(b'i')
            .chain(digits.iter().copied())
            .chain(std::iter::once(b'e'))
            .collect::<Vec<u8>>();

        Ok((digits_start + digits_length + 1, value, raw))
    }

    fn parse_value(slice: &[u8], offset: usize, depth: usize) -> Parsed<BencodeState> {
        match slice.get(offset) {
            None => Err(String::from("invalid bencode: unexpected end of input")),
            Some(b'd') => {
                let (end, value, raw) = Self::parse_dictionary(slice, offset, depth)?;

                Ok((end, BencodeState::Dictionary(value, raw.clone()), raw))
            }
            Some(b'i') => {
                let (end, value, raw) = Self::parse_int(slice, offset)?;

                Ok((end, BencodeState::Int(value), raw))
            }
            Some(b'l') => {
                let (end, value, raw) = Self::parse_list(slice, offset, depth)?;

                Ok((end, BencodeState::List(value), raw))
            }
            Some(_) => {
                let (end, value, raw) = Self::parse_string(slice, offset)?;

                Ok((end, BencodeState::String(value), raw))
            }
        }
    }

    fn parse_list(slice: &[u8], offset: usize, depth: usize) -> Parsed<Vec<BencodeState>> {
        Self::ensure_depth_within_limit(depth)?;

        let mut list: Vec<BencodeState> = vec![];
        let mut raw: Vec<u8> = vec![b'l'];

        let mut new_offset = offset + 1;

        loop {
            match slice.get(new_offset) {
                None => return Err(String::from("invalid bencode: list is not terminated")),
                Some(b'e') => {
                    raw.push(b'e');
                    new_offset += 1;
                    break;
                }
                Some(_) => {
                    let (value_end, value, raw_value) =
                        Self::parse_value(slice, new_offset, depth + 1)?;

                    new_offset = value_end;

                    raw.extend(raw_value);
                    list.push(value);
                }
            }
        }

        Ok((new_offset, list, raw))
    }

    fn parse_dictionary(slice: &[u8], offset: usize, depth: usize) -> Parsed<BencodedDictionary> {
        Self::ensure_depth_within_limit(depth)?;

        let mut dictionary: BencodedDictionary = HashMap::new();
        let mut raw: Vec<u8> = vec![b'd'];

        let mut new_offset = offset + 1;

        loop {
            match slice.get(new_offset) {
                None => {
                    return Err(String::from(
                        "invalid bencode: dictionary is not terminated",
                    ));
                }
                Some(b'e') => {
                    raw.push(b'e');
                    new_offset += 1;
                    break;
                }
                Some(_) => {
                    let (key_end, key, raw_key) = Self::parse_string(slice, new_offset)?;

                    let (value_end, value, raw_value) =
                        Self::parse_value(slice, key_end, depth + 1)?;

                    new_offset = value_end;

                    raw.extend(raw_key);
                    raw.extend(raw_value);

                    dictionary.insert(
                        key.iter().map(|&it| char::from(it)).collect::<String>(),
                        value,
                    );
                }
            }
        }

        Ok((new_offset, dictionary, raw))
    }

    pub fn decode_dict(slice: Vec<u8>) -> Result<BencodedDictionary, String> {
        Self::decode_dict_prefix(&slice).map(|(dictionary, _)| dictionary)
    }

    pub fn decode_dict_prefix(slice: &[u8]) -> Result<(BencodedDictionary, usize), String> {
        match slice.first() {
            Some(b'd') => Self::parse_dictionary(slice, 0, 0)
                .map(|(consumed, dictionary, _)| (dictionary, consumed)),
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
