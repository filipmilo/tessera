use super::bencode::{BencodeState, BencodedDictionary};

#[derive(Debug)]
pub struct TorrentFile {
    pub announce: String,
    pub info: Info,
    pub info_raw: Vec<u8>,
}

impl TryFrom<BencodedDictionary> for TorrentFile {
    type Error = String;

    fn try_from(value: BencodedDictionary) -> Result<Self, Self::Error> {
        if !value.contains_key("announce") || !value.contains_key("info") {
            return Err(String::from("Error parsing TorrentFile, not valid."));
        }

        let (info, raw) = value.get("info").unwrap().try_into_dict()?;

        Ok(TorrentFile {
            announce: value.get("announce").unwrap().try_into_string()?,
            info: Info::try_from(info)?,
            info_raw: raw,
        })
    }
}

#[derive(Debug)]
pub struct Info {
    pub name: String,
    pub piece_length: u64,
    pub length: Option<u64>,
    pub pieces: Vec<u8>,
    pub files: Option<Vec<BencodeState>>,
}

impl TryFrom<BencodedDictionary> for Info {
    type Error = String;

    fn try_from(value: BencodedDictionary) -> Result<Self, Self::Error> {
        if !value.contains_key("name")
            || !value.contains_key("piece length")
            || !value.contains_key("pieces")
        {
            return Err(String::from("Error parsing Info, not valid."));
        }

        Ok(Info {
            name: value.get("name").unwrap().try_into_string()?,
            piece_length: value.get("piece length").unwrap().try_into_int()?,
            pieces: value.get("pieces").unwrap().try_into_string_vec()?,
            length: match value.get("length") {
                Some(val) => Some(val.try_into_int()?),
                None => None,
            },
            files: value
                .get("files")
                .map(BencodeState::try_into_list)
                .transpose()?,
        })
    }
}
