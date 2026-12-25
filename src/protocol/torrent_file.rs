use super::{
    bencode::{BencodeState, BencodedDictionary},
    tracker::tracker_url,
};

const PIECE_HASH_LENGTH: usize = 20;

#[derive(Debug)]
pub struct TorrentFile {
    pub trackers: Vec<Vec<String>>,
    pub info: Info,
    pub info_raw: Vec<u8>,
}

impl TorrentFile {
    pub(super) fn from_dictionary(
        mut value: BencodedDictionary,
        bytes: &[u8],
    ) -> Result<Self, String> {
        let info = value
            .remove("info")
            .ok_or("Error parsing TorrentFile, missing \"info\".")?;
        let BencodeState::Dictionary(info, raw) = info else {
            return Err("Error parsing dictionary".into());
        };

        Ok(TorrentFile {
            trackers: tracker_tiers(&value)?,
            info: Info::try_from(info)?,
            info_raw: bytes
                .get(raw)
                .ok_or("invalid info dictionary range")?
                .to_vec(),
        })
    }
}

fn tracker_tiers(torrent: &BencodedDictionary) -> Result<Vec<Vec<String>>, String> {
    let tiers: Vec<Vec<String>> = torrent
        .get("announce-list")
        .and_then(|tiers| tiers.try_into_list().ok())
        .unwrap_or_default()
        .iter()
        .filter_map(|tier| tier.try_into_list().ok())
        .map(|tier| {
            tier.iter()
                .filter_map(|url| url.try_into_string().ok())
                .filter(|url| !url.is_empty())
                .collect()
        })
        .filter(|tier: &Vec<String>| !tier.is_empty())
        .collect();

    let has_supported_tracker = tiers.iter().flatten().any(|url| tracker_url(url).is_some());
    let needs_announce =
        tiers.is_empty() || (!has_supported_tracker && torrent.contains_key("announce"));

    if needs_announce {
        let announce = required(torrent, "announce", "TorrentFile")?.try_into_string()?;
        Ok(vec![vec![announce]])
    } else {
        Ok(tiers)
    }
}

#[derive(Debug, Clone, PartialEq)]
pub struct FileEntry {
    pub length: u64,
    pub path: Vec<String>,
}

#[derive(Debug, Clone)]
pub enum Layout {
    Single { length: u64 },
    Multi { files: Vec<FileEntry> },
}

#[derive(Debug, Clone)]
pub struct Info {
    pub name: String,
    pub piece_length: u64,
    pub pieces: Vec<u8>,
    pub layout: Layout,
    pub private: bool,
}

impl Info {
    pub fn total_length(&self) -> u64 {
        match &self.layout {
            Layout::Single { length } => *length,
            Layout::Multi { files } => files.iter().map(|file| file.length).sum(),
        }
    }

    pub fn validated_length(&self) -> Result<u64, String> {
        let total_length = self.total_length();
        let (hashes, remainder) = self.pieces.as_chunks::<PIECE_HASH_LENGTH>();

        match total_length {
            0 => Err("the torrent has no content".into()),
            _ if self.piece_length.min(total_length) > u64::from(u32::MAX) => {
                Err("the piece length exceeds the supported range".into())
            }
            _ if !remainder.is_empty()
                || !u32::try_from(hashes.len()).is_ok_and(|count| {
                    u64::from(count) == total_length.div_ceil(self.piece_length)
                }) =>
            {
                Err("the piece hashes do not match the torrent length".into())
            }
            _ => Ok(total_length),
        }
    }

    pub fn files(&self) -> Vec<FileEntry> {
        match &self.layout {
            Layout::Single { length } => vec![FileEntry {
                length: *length,
                path: vec![self.name.clone()],
            }],
            Layout::Multi { files } => files
                .iter()
                .map(|file| FileEntry {
                    length: file.length,
                    path: std::iter::once(self.name.clone())
                        .chain(file.path.iter().cloned())
                        .collect(),
                })
                .collect(),
        }
    }
}

pub fn validate_segment(segment: &str) -> Result<(), String> {
    let is_unsafe = segment.is_empty()
        || segment == "."
        || segment == ".."
        || segment.contains(['/', '\\', '\0']);

    if is_unsafe {
        Err(format!("Unsafe path segment {segment:?} in torrent."))
    } else {
        Ok(())
    }
}

fn required<'a>(
    dictionary: &'a BencodedDictionary,
    key: &str,
    context: &str,
) -> Result<&'a BencodeState, String> {
    dictionary
        .get(key)
        .ok_or_else(|| format!("Error parsing {context}, missing \"{key}\"."))
}

fn validate_file_paths(files: &[FileEntry]) -> Result<(), String> {
    let mut paths: Vec<_> = files.iter().map(|file| &file.path).collect();
    paths.sort_unstable();
    paths.windows(2).try_for_each(|pair| {
        let first = pair[0];
        let second = pair[1];
        if first == second {
            Err(format!(
                "Error parsing Info, duplicate file path {:?}.",
                first.join("/")
            ))
        } else if second.starts_with(first) {
            Err(format!(
                "Error parsing Info, file path {:?} is also a directory.",
                first.join("/")
            ))
        } else {
            Ok(())
        }
    })
}

fn safe_segment(value: &BencodeState) -> Result<String, String> {
    let segment = String::from_utf8(value.try_into_string_vec()?)
        .map_err(|error| format!("Torrent path is not valid UTF-8: {error}"))?;

    validate_segment(&segment)?;

    Ok(segment)
}

impl TryFrom<BencodedDictionary> for Info {
    type Error = String;

    fn try_from(value: BencodedDictionary) -> Result<Self, Self::Error> {
        let layout = match (value.get("length"), value.get("files")) {
            (Some(length), None) => Layout::Single {
                length: length.try_into_int()?,
            },
            (None, Some(files)) => Layout::Multi {
                files: files
                    .try_into_list()?
                    .iter()
                    .map(FileEntry::try_from)
                    .collect::<Result<Vec<_>, _>>()?,
            },
            (Some(_), Some(_)) => {
                return Err(String::from(
                    "Error parsing Info, both \"length\" and \"files\" present.",
                ));
            }
            (None, None) => {
                return Err(String::from(
                    "Error parsing Info, neither \"length\" nor \"files\" present.",
                ));
            }
        };

        if let Layout::Multi { files } = &layout {
            files
                .iter()
                .try_fold(0u64, |total, file| total.checked_add(file.length))
                .ok_or_else(|| String::from("Error parsing Info, file lengths overflow."))?;

            validate_file_paths(files)?;
        }

        let piece_length = required(&value, "piece length", "Info")?.try_into_int()?;

        if piece_length == 0 {
            return Err(String::from("Error parsing Info, piece length is zero."));
        }

        let pieces = required(&value, "pieces", "Info")?.try_into_string_vec()?;

        if pieces.len() % PIECE_HASH_LENGTH != 0 {
            return Err(String::from(
                "Error parsing Info, pieces is not a whole number of hashes.",
            ));
        }

        Ok(Info {
            name: safe_segment(required(&value, "name", "Info")?)?,
            piece_length,
            pieces,
            layout,
            private: value
                .get("private")
                .and_then(|flag| flag.try_into_int().ok())
                == Some(1),
        })
    }
}

impl TryFrom<&BencodeState> for FileEntry {
    type Error = String;

    fn try_from(value: &BencodeState) -> Result<Self, Self::Error> {
        let BencodeState::Dictionary(entry, _) = value else {
            return Err("Error parsing dictionary".into());
        };

        let path = required(entry, "path", "file entry")?
            .try_into_list()?
            .iter()
            .map(safe_segment)
            .collect::<Result<Vec<_>, _>>()?;

        if path.is_empty() {
            return Err(String::from("Error parsing file entry, empty path."));
        }

        Ok(FileEntry {
            length: required(entry, "length", "file entry")?.try_into_int()?,
            path,
        })
    }
}

#[cfg(test)]
pub(crate) mod tests {
    use super::*;
    use crate::protocol::bencode::Bencode;

    pub(crate) const MULTI: &[u8] =
        b"d5:filesld6:lengthi3e4:pathl1:a5:x.txteed6:lengthi5e4:pathl5:y.binee\
e4:name4:root12:piece lengthi4e6:pieces40:aaaaaaaaaaaaaaaaaaaabbbbbbbbbbbbbbbbbbbbe";

    pub(crate) fn parse_info(bytes: &[u8]) -> Result<Info, String> {
        Info::try_from(Bencode::decode_dict(bytes.to_vec())?)
    }

    fn parse_trackers(entries: &str) -> Result<Vec<Vec<String>>, String> {
        let info = "4:infod6:lengthi1e4:name1:a12:piece lengthi4e6:pieces20:aaaaaaaaaaaaaaaaaaaae";
        let torrent = format!("d{entries}{info}e").into_bytes();
        TorrentFile::from_dictionary(Bencode::decode_dict_prefix(&torrent)?.0, &torrent)
            .map(|torrent| torrent.trackers)
    }

    #[test]
    fn an_announce_list_replaces_announce_and_keeps_its_tiers() {
        let trackers =
            parse_trackers("8:announce1:a13:announce-listll8:http://b8:http://cel7:udp://dee")
                .unwrap();
        assert_eq!(trackers, [vec!["http://b", "http://c"], vec!["udp://d"]]);
    }

    #[test]
    fn an_announce_list_is_enough_without_announce() {
        let trackers = parse_trackers("13:announce-listll1:bee").unwrap();
        assert_eq!(trackers, [["b"]]);
    }

    #[test]
    fn a_udp_only_announce_list_takes_precedence_over_announce() {
        let trackers =
            parse_trackers("8:announce8:http://a13:announce-listll12:udp://b:1337ee").unwrap();
        assert_eq!(trackers, [["udp://b:1337"]]);
    }

    #[test]
    fn an_unusable_announce_list_falls_back_to_announce() {
        [
            "",
            "13:announce-listle",
            "13:announce-listllee",
            "13:announce-list1:b",
            "13:announce-listll7:udp://bee",
            "13:announce-listll12:http://b:badee",
            "13:announce-listll8:https://ee",
        ]
        .iter()
        .for_each(|list| {
            let trackers = parse_trackers(&format!("8:announce8:http://a{list}")).unwrap();
            assert_eq!(trackers, [["http://a"]], "{list}");
        });
    }

    #[test]
    fn a_torrent_without_any_tracker_is_rejected() {
        assert!(parse_trackers("").unwrap_err().contains("announce"));
    }

    #[test]
    fn multi_file_info_lists_files_under_the_root_name() {
        let info = parse_info(MULTI).unwrap();
        assert_eq!(info.total_length(), 8);
        assert_eq!(
            info.files(),
            vec![
                FileEntry {
                    length: 3,
                    path: vec!["root".into(), "a".into(), "x.txt".into()]
                },
                FileEntry {
                    length: 5,
                    path: vec!["root".into(), "y.bin".into()]
                },
            ]
        );
    }

    #[test]
    fn single_file_info_is_one_file_named_after_the_torrent() {
        let info = parse_info(
            b"d6:lengthi8e4:name3:iso12:piece lengthi4e6:pieces40:aaaaaaaaaaaaaaaaaaaabbbbbbbbbbbbbbbbbbbbe",
        )
        .unwrap();
        assert_eq!(
            info.files(),
            vec![FileEntry {
                length: 8,
                path: vec!["iso".into()]
            }]
        );
    }

    fn info_with(entry: &str) -> Vec<u8> {
        format!("d6:lengthi1e4:name1:a12:piece lengthi4e6:pieces20:aaaaaaaaaaaaaaaaaaaa{entry}e")
            .into_bytes()
    }

    #[test]
    fn only_a_private_integer_of_one_marks_a_torrent_private() {
        assert!(parse_info(&info_with("7:privatei1e")).unwrap().private);
        [
            "",
            "7:privatei0e",
            "7:privatei2e",
            "7:privatei-1e",
            "7:private1:1",
            "7:privateli1ee",
            "7:privatede",
        ]
        .iter()
        .for_each(|entry| {
            assert!(!parse_info(&info_with(entry)).unwrap().private, "{entry}");
        });
    }

    #[test]
    fn the_private_flag_leaves_the_info_bytes_as_they_were() {
        let info = info_with("7:privatei1e");
        let torrent = [b"d8:announce1:a4:info".as_slice(), &info, b"e"].concat();

        let parsed = TorrentFile::from_dictionary(
            Bencode::decode_dict_prefix(&torrent).unwrap().0,
            &torrent,
        )
        .unwrap();

        assert!(parsed.info.private);
        assert_eq!(parsed.info_raw, info);
    }

    #[test]
    fn unsafe_segments_are_rejected() {
        ["", ".", "..", "a/b", "a\\b", "a\0b", "/etc"]
            .iter()
            .for_each(|bad| assert!(validate_segment(bad).is_err(), "{bad:?} accepted"));
        assert!(validate_segment("Season 1").is_ok());
    }

    #[test]
    fn a_torrent_with_a_dotdot_path_is_rejected_naming_the_entry() {
        let evil = b"d5:filesld6:lengthi1e4:pathl2:..6:passwdeee4:name4:root12:piece lengthi4e6:pieces20:aaaaaaaaaaaaaaaaaaaae";
        assert!(parse_info(evil).unwrap_err().contains(".."));
    }

    #[test]
    fn non_ascii_names_are_decoded_as_utf8() {
        let info = parse_info(
            "d6:lengthi1e4:name5:\u{e9}t\u{e9}12:piece lengthi4e6:pieces20:aaaaaaaaaaaaaaaaaaaae"
                .as_bytes(),
        )
        .unwrap();
        assert_eq!(info.name, "\u{e9}t\u{e9}");
    }

    #[test]
    fn a_torrent_with_neither_length_nor_files_is_rejected() {
        assert!(
            parse_info(b"d4:name1:a12:piece lengthi4e6:pieces20:aaaaaaaaaaaaaaaaaaaae").is_err()
        );
    }

    #[test]
    fn a_torrent_with_both_length_and_files_is_rejected() {
        assert!(
            parse_info(
                b"d5:filesle6:lengthi1e4:name1:a12:piece lengthi4e6:pieces20:aaaaaaaaaaaaaaaaaaaae"
            )
            .is_err()
        );
    }

    #[test]
    fn a_torrent_whose_file_lengths_overflow_is_rejected() {
        let overflowing = b"d5:filesld6:lengthi18446744073709551615e4:pathl1:aeed6:lengthi1e4:pathl1:beee4:name4:root12:piece lengthi4e6:pieces20:aaaaaaaaaaaaaaaaaaaae";
        assert!(parse_info(overflowing).is_err());
    }

    #[test]
    fn a_torrent_with_zero_piece_length_is_rejected() {
        assert!(
            parse_info(b"d6:lengthi8e4:name1:a12:piece lengthi0e6:pieces20:aaaaaaaaaaaaaaaaaaaae")
                .is_err()
        );
    }

    #[test]
    fn a_torrent_whose_pieces_are_not_whole_hashes_is_rejected() {
        assert!(
            parse_info(b"d6:lengthi8e4:name1:a12:piece lengthi4e6:pieces19:aaaaaaaaaaaaaaaaaaae")
                .is_err()
        );
    }

    #[test]
    fn a_path_segment_containing_a_slash_is_rejected() {
        let nested = b"d5:filesld6:lengthi1e4:pathl3:a/beee4:name4:root12:piece lengthi4e6:pieces20:aaaaaaaaaaaaaaaaaaaae";
        assert!(parse_info(nested).is_err());
    }

    #[test]
    fn a_file_entry_with_an_empty_path_is_rejected() {
        let pathless = b"d5:filesld6:lengthi1e4:pathleee4:name4:root12:piece lengthi4e6:pieces20:aaaaaaaaaaaaaaaaaaaae";
        assert!(parse_info(pathless).is_err());
    }

    #[test]
    fn a_torrent_with_duplicate_file_paths_is_rejected_naming_the_path() {
        let duplicated = b"d5:filesld6:lengthi1e4:pathl1:a5:x.txteed6:lengthi1e4:pathl1:a5:x.txteee4:name4:root12:piece lengthi4e6:pieces20:aaaaaaaaaaaaaaaaaaaae";
        let error = parse_info(duplicated).unwrap_err();
        assert!(error.contains("a/x.txt"), "{error}");
    }
}
