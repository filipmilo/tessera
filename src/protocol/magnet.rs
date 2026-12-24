use std::{collections::HashSet, path::Path};

use super::tracker::tracker_url;

const MAGNET_SCHEME: &[u8] = b"magnet:";
const MAGNET_PREFIX: &str = "magnet:?";
const BTIH_PREFIX: &str = "urn:btih:";
const INFO_HASH_LENGTH: usize = 20;
pub(crate) const MAX_URI_BYTES: usize = 64 * 1024;
const MAX_NAME_CHARS: usize = 200;

pub enum TorrentSource<'a> {
    File(&'a Path),
    Magnet(Magnet),
}

impl<'a> TorrentSource<'a> {
    pub fn from_path(path: &'a Path) -> Result<Self, String> {
        let has_magnet_scheme = path
            .as_os_str()
            .as_encoded_bytes()
            .get(..MAGNET_SCHEME.len())
            .is_some_and(|prefix| prefix.eq_ignore_ascii_case(MAGNET_SCHEME));
        if has_magnet_scheme {
            let uri = path.to_str().ok_or("magnet URI must be valid UTF-8")?;
            Magnet::parse(uri).map(Self::Magnet)
        } else {
            Ok(Self::File(path))
        }
    }
}

pub struct Magnet {
    pub info_hash: [u8; INFO_HASH_LENGTH],
    pub display_name: Option<String>,
    pub trackers: Vec<String>,
    pub has_tracker_parameters: bool,
    pub uri: String,
}

impl Magnet {
    pub fn parse(uri: &str) -> Result<Self, String> {
        if uri.len() > MAX_URI_BYTES {
            return Err(format!("magnet URI exceeds {MAX_URI_BYTES} bytes"));
        }
        if uri.bytes().any(|byte| byte.is_ascii_control()) {
            return Err("magnet URI contains an unescaped control character".into());
        }
        let query = strip_prefix_ignore_ascii_case(uri, MAGNET_PREFIX)
            .ok_or("magnet URI must start with magnet:?")?;
        let query = query.split('#').next().unwrap_or_default();
        let mut info_hash = None;
        let mut display_name = None;
        let mut trackers = Vec::new();
        let mut has_tracker_parameters = false;
        let mut seen_trackers = HashSet::new();

        for (key, value) in query
            .split('&')
            .map(|parameter| parameter.split_once('=').unwrap_or((parameter, "")))
            .filter_map(|(key, value)| Some((decode_parameter(key)?, value)))
        {
            match key.as_str() {
                "xt" => {
                    let topic = decode_parameter(value).ok_or("invalid magnet exact topic")?;
                    if let Some(hash) = strip_prefix_ignore_ascii_case(&topic, BTIH_PREFIX) {
                        let hash = decode_info_hash(hash)
                            .ok_or("invalid BitTorrent v1 info hash in magnet URI")?;
                        if info_hash.is_some_and(|previous| previous != hash) {
                            return Err(
                                "magnet URI contains conflicting BitTorrent v1 info hashes".into(),
                            );
                        }
                        info_hash = Some(hash);
                    }
                }
                "dn" if display_name.is_none() => {
                    display_name = decode_parameter(value).and_then(sanitize_name);
                }
                "tr" => {
                    has_tracker_parameters = true;
                    if let Some(tracker) = decode_parameter(value)
                        .filter(|value| !value.chars().any(char::is_control))
                        .and_then(|value| tracker_url(&value))
                        .map(|url| url.to_string())
                        .filter(|url| seen_trackers.insert(url.clone()))
                    {
                        trackers.push(tracker);
                    }
                }
                _ => {}
            }
        }

        Ok(Self {
            info_hash: info_hash
                .ok_or("magnet URI requires a BitTorrent v1 exact topic (xt=urn:btih:...)")?,
            display_name,
            trackers,
            has_tracker_parameters,
            uri: uri.to_owned(),
        })
    }
}

fn strip_prefix_ignore_ascii_case<'a>(value: &'a str, prefix: &str) -> Option<&'a str> {
    value
        .split_at_checked(prefix.len())
        .filter(|(head, _)| head.eq_ignore_ascii_case(prefix))
        .map(|(_, tail)| tail)
}

fn decode_parameter(encoded: &str) -> Option<String> {
    let mut bytes = encoded.bytes();
    let mut decoded = Vec::with_capacity(encoded.len());
    while let Some(byte) = bytes.next() {
        decoded.push(match byte {
            b'%' => (hex_digit(bytes.next()?)? << 4) | hex_digit(bytes.next()?)?,
            b'+' => b' ',
            _ => byte,
        });
    }
    String::from_utf8(decoded).ok()
}

fn hex_digit(byte: u8) -> Option<u8> {
    (byte as char).to_digit(16).map(|digit| digit as u8)
}

fn base32_digit(byte: u8) -> Option<u8> {
    match byte.to_ascii_uppercase() {
        digit @ b'A'..=b'Z' => Some(digit - b'A'),
        digit @ b'2'..=b'7' => Some(digit - b'2' + 26),
        _ => None,
    }
}

fn decode_info_hash(encoded: &str) -> Option<[u8; INFO_HASH_LENGTH]> {
    let mut hash = [0; INFO_HASH_LENGTH];
    let encoded = encoded.as_bytes();
    match encoded.len() {
        40 => {
            let (pairs, _) = encoded.as_chunks::<2>();
            for (byte, [high, low]) in hash.iter_mut().zip(pairs) {
                *byte = (hex_digit(*high)? << 4) | hex_digit(*low)?;
            }
        }
        32 => {
            let (groups, _) = encoded.as_chunks::<8>();
            let (chunks, _) = hash.as_chunks_mut::<5>();
            for (bytes, group) in chunks.iter_mut().zip(groups) {
                let value = group.iter().try_fold(0u64, |value, &digit| {
                    Some((value << 5) | u64::from(base32_digit(digit)?))
                })?;
                bytes.copy_from_slice(&value.to_be_bytes()[3..]);
            }
        }
        _ => return None,
    }
    Some(hash)
}

fn sanitize_name(name: String) -> Option<String> {
    let name: String = name
        .trim()
        .chars()
        .filter_map(|character| match character {
            space if space.is_whitespace() => Some(' '),
            control if control.is_control() => None,
            '\u{061c}'
            | '\u{200e}'..='\u{200f}'
            | '\u{202a}'..='\u{202e}'
            | '\u{2066}'..='\u{2069}' => None,
            printable => Some(printable),
        })
        .take(MAX_NAME_CHARS)
        .collect();
    let name = name.trim();
    (!name.is_empty()).then(|| name.to_owned())
}

#[cfg(test)]
mod tests {
    use super::*;

    const HEX_HASH: &str = "000102030405060708090a0b0c0d0e0f10111213";
    const BASE32_HASH: &str = "AAAQEAYEAUDAOCAJBIFQYDIOB4IBCEQT";
    const HASH: [u8; INFO_HASH_LENGTH] = [
        0, 1, 2, 3, 4, 5, 6, 7, 8, 9, 10, 11, 12, 13, 14, 15, 16, 17, 18, 19,
    ];

    #[test]
    fn decodes_hex_and_base32_exact_topics_case_insensitively() {
        for hash in [HEX_HASH.to_uppercase(), BASE32_HASH.to_lowercase()] {
            let uri = format!("MAGNET:?%78t=URN%3Abtih%3a{hash}");
            let magnet = Magnet::parse(&uri).unwrap();
            assert_eq!(magnet.info_hash, HASH);
            assert_eq!(magnet.uri, uri);
        }
    }

    #[test]
    fn accepts_matching_exact_topics_and_ignores_v2_topics() {
        let uri =
            format!("magnet:?xt=urn:btmh:1234&xt=urn:btih:{HEX_HASH}&xt=urn:btih:{BASE32_HASH}");
        assert_eq!(Magnet::parse(&uri).unwrap().info_hash, HASH);
    }

    #[test]
    fn rejects_conflicting_exact_topics_without_echoing_parameters() {
        let uri = format!(
            "magnet:?dn=secret&xt=urn:btih:{HEX_HASH}&xt=urn:btih:{}",
            "f".repeat(40)
        );
        let error = Magnet::parse(&uri).err().unwrap();
        assert!(error.contains("conflicting"));
        assert!(!error.contains("secret"));
        assert!(!error.contains(HEX_HASH));
    }

    #[test]
    fn rejects_missing_and_malformed_v1_exact_topics() {
        for query in [
            "dn=Name",
            "xt=urn:btmh:1234",
            "xt=urn:btih:",
            "xt=urn:btih:bad%ZZ",
            "xt=urn:btih:000102030405060708090a0b0c0d0e0f1011121z",
            "xt=urn:btih:AAAQEAYEAUDAOCAJBIFQYDIOB4IBCEQ0",
            "xt=urn:btih:AAAQEAYEAUDAOCAJBIFQYDIOB4IBCEQT=",
        ] {
            assert!(
                Magnet::parse(&format!("magnet:?{query}")).is_err(),
                "{query}"
            );
        }
    }

    #[test]
    fn decodes_and_deduplicates_supported_trackers_in_order() {
        let uri = format!(
            "magnet:?xt=urn:btih:{HEX_HASH}&tr=udp%3A%2F%2Ftracker.example%3A6969%2Fannounce&tr=ftp://tracker.example&tr=udp://missing-port.example/announce&tr=https%3A%2F%2Ftracker.example%2Fannounce%3Fpass%3Da%252Bb%26mode%3Dfull&tr=http://tracker.example/announce&tr=HTTP://tracker.example/announce&tr=https%ZZ"
        );
        let magnet = Magnet::parse(&uri).unwrap();
        assert_eq!(
            magnet.trackers,
            [
                "udp://tracker.example:6969/announce",
                "https://tracker.example/announce?pass=a%2Bb&mode=full",
                "http://tracker.example/announce",
            ]
        );
    }

    #[test]
    fn accepts_links_with_no_discovery_hints_for_cached_metadata() {
        let uri =
            format!("magnet:?xt=urn:btih:{HEX_HASH}&tr=ftp://tracker.example&x.pe=127.0.0.1:9000");
        assert!(Magnet::parse(&uri).unwrap().trackers.is_empty());
    }

    #[test]
    fn sanitizes_untrusted_display_names() {
        let uri = format!(
            "magnet:?xt=urn:btih:{HEX_HASH}&dn=%00&dn=+Tess%C3%A9ra%0D%0A%E2%80%AE%1B+Part+1+&dn=ignored"
        );
        let magnet = Magnet::parse(&uri).unwrap();
        assert_eq!(magnet.display_name.as_deref(), Some("Tesséra   Part 1"));

        let uri = format!("magnet:?xt=urn:btih:{HEX_HASH}&dn={}", "x".repeat(201));
        let magnet = Magnet::parse(&uri).unwrap();
        assert_eq!(magnet.display_name.unwrap().chars().count(), MAX_NAME_CHARS);
    }

    #[test]
    fn fragments_do_not_add_trackers_or_conflicting_hashes() {
        let uri =
            format!("magnet:?xt=urn:btih:{HEX_HASH}#&xt=urn:btih:bad&tr=http://tracker.example");
        let magnet = Magnet::parse(&uri).unwrap();
        assert!(magnet.trackers.is_empty());
        assert_eq!(magnet.info_hash, HASH);
    }

    #[test]
    fn rejects_oversized_magnets_and_unescaped_controls() {
        let uri = format!(
            "magnet:?xt=urn:btih:{HEX_HASH}&dn={}",
            "x".repeat(MAX_URI_BYTES)
        );
        assert!(Magnet::parse(&uri).is_err());
        assert!(Magnet::parse(&format!("magnet:?xt=urn:btih:{HEX_HASH}\n")).is_err());
    }

    #[test]
    fn classifies_magnets_and_paths_without_rewriting_the_arguments() {
        let uri = format!("magnet:?xt=urn:btih:{HEX_HASH}&tr=https://tracker.example/a//b");
        assert!(matches!(
            TorrentSource::from_path(Path::new(&uri)),
            Ok(TorrentSource::Magnet(magnet)) if magnet.uri == uri
        ));
        assert!(TorrentSource::from_path(Path::new("magnet:invalid")).is_err());

        let path = Path::new("./magnet:archive.torrent");
        assert!(
            matches!(TorrentSource::from_path(path), Ok(TorrentSource::File(file)) if file == path)
        );
    }

    #[cfg(unix)]
    #[test]
    fn accepts_non_utf8_torrent_paths_and_rejects_non_utf8_magnet_uris() {
        use std::{ffi::OsStr, os::unix::ffi::OsStrExt};

        let path = Path::new(OsStr::from_bytes(b"my-\xff.torrent"));
        assert!(
            matches!(TorrentSource::from_path(path), Ok(TorrentSource::File(file)) if file == path)
        );

        let path = Path::new(OsStr::from_bytes(b"magnet:?xt=\xff"));
        assert!(TorrentSource::from_path(path).is_err());
    }
}
