use std::{
    io::{self, Write},
    path::Path,
};

use tokio::io::AsyncReadExt;

use super::{
    bencode::Bencode, magnet::Magnet, metadata, torrent_file::TorrentFile, tracker::tracker_url,
    utils::sha1,
};

const MAX_CACHE_BYTES: usize = 17 * 1024 * 1024;

pub(super) async fn resolve(
    magnet: &Magnet,
    cache_path: &Path,
    port: u16,
    progress: impl Fn(usize, usize),
) -> Result<Vec<u8>, String> {
    if magnet.has_tracker_parameters && magnet.trackers.is_empty() {
        return Err("magnet lists no supported tracker (HTTP, HTTPS or UDP with a port)".into());
    }

    match read_verified(cache_path, &magnet.info_hash).await {
        Ok(Some((bytes, torrent))) if magnet.trackers.is_empty() => {
            return if torrent
                .trackers
                .iter()
                .flatten()
                .any(|url| tracker_url(url).is_some())
            {
                Ok(bytes)
            } else {
                Err(
                    "cached metainfo has no supported tracker and DHT discovery is unavailable"
                        .into(),
                )
            };
        }
        Ok(Some((_, torrent))) => {
            return Ok(wrap(&torrent.info_raw, &magnet.trackers));
        }
        Ok(None) => {}
        Err(error) => tracing::debug!(%error, "Ignoring invalid cached metainfo"),
    }

    if magnet.trackers.is_empty() {
        return Err(
            "uncached magnet requires an HTTP, HTTPS or UDP tracker in the link. DHT discovery is unavailable"
                .into(),
        );
    }

    let info = metadata::fetch(magnet, port, progress).await?;
    let bytes = wrap(&info, &magnet.trackers);
    verified_metainfo(&bytes, &magnet.info_hash)
        .map_err(|error| format!("invalid magnet metainfo: {error}"))?;
    Ok(bytes)
}

async fn read_verified(
    path: &Path,
    info_hash: &[u8; 20],
) -> Result<Option<(Vec<u8>, TorrentFile)>, String> {
    let metadata = match tokio::fs::symlink_metadata(path).await {
        Ok(metadata) => metadata,
        Err(error) if error.kind() == io::ErrorKind::NotFound => return Ok(None),
        Err(error) => return Err(error.to_string()),
    };
    if !metadata.is_file() {
        return Err("cached metainfo is not a regular file".into());
    }
    if metadata.len() > MAX_CACHE_BYTES as u64 {
        return Err("cached metainfo exceeds the size limit".into());
    }

    let mut bytes = Vec::with_capacity(metadata.len() as usize);
    tokio::fs::File::open(path)
        .await
        .map_err(|error| error.to_string())?
        .take(MAX_CACHE_BYTES as u64 + 1)
        .read_to_end(&mut bytes)
        .await
        .map_err(|error| error.to_string())?;
    let torrent = verified_metainfo(&bytes, info_hash)?;
    Ok(Some((bytes, torrent)))
}

fn verified_metainfo(bytes: &[u8], info_hash: &[u8; 20]) -> Result<TorrentFile, String> {
    if bytes.len() > MAX_CACHE_BYTES {
        return Err("metainfo exceeds the size limit".into());
    }

    let (dictionary, consumed) = Bencode::decode_dict_prefix(bytes)?;
    if consumed != bytes.len() {
        return Err("metainfo has trailing data".into());
    }
    let torrent = TorrentFile::from_dictionary(dictionary, bytes)?;
    if sha1(&torrent.info_raw) != *info_hash {
        return Err("metainfo does not match the magnet info hash".into());
    }
    torrent.info.validated_length()?;
    Ok(torrent)
}

fn wrap(info: &[u8], trackers: &[String]) -> Vec<u8> {
    let mut bytes = Vec::with_capacity(info.len());
    bytes.extend_from_slice(b"d8:announce");
    encode_string(&mut bytes, trackers[0].as_bytes());
    bytes.extend_from_slice(b"13:announce-listl");
    trackers.iter().for_each(|url| {
        bytes.push(b'l');
        encode_string(&mut bytes, url.as_bytes());
        bytes.push(b'e');
    });
    bytes.extend_from_slice(b"e4:info");
    bytes.extend_from_slice(info);
    bytes.push(b'e');
    bytes
}

fn encode_string(bytes: &mut Vec<u8>, value: &[u8]) {
    bytes.extend_from_slice(value.len().to_string().as_bytes());
    bytes.push(b':');
    bytes.extend_from_slice(value);
}

pub(super) fn store(cache_path: &Path, bytes: &[u8]) -> Result<(), String> {
    let parent = cache_path
        .parent()
        .filter(|parent| !parent.as_os_str().is_empty())
        .unwrap_or(Path::new("."));
    let error = |error| format!("cannot cache metainfo {}: {error}", cache_path.display());
    let mut temporary = tempfile::NamedTempFile::new_in(parent).map_err(error)?;
    temporary.write_all(bytes).map_err(error)?;
    temporary.as_file().sync_all().map_err(error)?;
    temporary
        .persist(cache_path)
        .map(|_| ())
        .map_err(|persist| error(persist.error))
}

#[cfg(test)]
mod tests {
    use std::fs;

    use super::*;
    use crate::protocol::utils::hex;

    const INFO: &[u8] =
        b"d4:name1:a6:lengthi5e12:piece lengthi4e6:pieces40:aaaaaaaaaaaaaaaaaaaa\xffbbbbbbbbbbbbbbbbbbbe";
    const SAVED_TRACKER: &str = "https://tracker.example/private-passkey/announce";
    const FRESH_TRACKER: &str = "udp://tracker.example:1234/announce";

    fn magnet(info: &[u8], tracker: &str) -> Magnet {
        let info_hash = hex(&sha1(info));
        Magnet::parse(&format!("magnet:?xt=urn:btih:{info_hash}{tracker}")).unwrap()
    }

    fn verified(info: &[u8]) -> Result<TorrentFile, String> {
        verified_metainfo(&wrap(info, &[SAVED_TRACKER.into()]), &sha1(info))
    }

    #[tokio::test]
    async fn a_trackerless_magnet_reuses_verified_cached_metainfo() {
        let directory = tempfile::tempdir().unwrap();
        let path = directory.path().join("cached.torrent");
        let magnet = magnet(INFO, "");
        let bytes = wrap(INFO, &[SAVED_TRACKER.into()]);
        store(&path, &bytes).unwrap();

        let hit = resolve(&magnet, &path, 6881, |_, _| {
            panic!("unexpected metadata fetch")
        })
        .await
        .unwrap();
        assert_eq!(hit, bytes);
        let torrent = verified_metainfo(&hit, &magnet.info_hash).unwrap();
        assert_eq!(torrent.info_raw, INFO);
        assert_eq!(torrent.trackers, [[SAVED_TRACKER]]);
    }

    const PRIVATE_INFO: &[u8] =
        b"d4:name1:a6:lengthi4e12:piece lengthi4e6:pieces20:aaaaaaaaaaaaaaaaaaaa7:privatei1ee";

    #[test]
    fn wrapped_metainfo_keeps_the_private_flag_and_the_info_hash() {
        let torrent = verified(PRIVATE_INFO).unwrap();

        assert!(torrent.info.private);
        assert_eq!(torrent.info_raw, PRIVATE_INFO);
    }

    #[tokio::test]
    async fn cached_metainfo_keeps_the_private_flag_and_the_info_hash() {
        let directory = tempfile::tempdir().unwrap();
        let path = directory.path().join("cached.torrent");
        store(&path, &wrap(PRIVATE_INFO, &[SAVED_TRACKER.into()])).unwrap();

        for tracker in ["", &format!("&tr={FRESH_TRACKER}")] {
            let magnet = magnet(PRIVATE_INFO, tracker);
            let hit = resolve(&magnet, &path, 6881, |_, _| {
                panic!("unexpected metadata fetch")
            })
            .await
            .unwrap();
            let torrent = verified_metainfo(&hit, &magnet.info_hash).unwrap();

            assert!(torrent.info.private);
            assert_eq!(torrent.info_raw, PRIVATE_INFO);
        }
    }

    #[tokio::test]
    async fn explicit_trackers_replace_the_cached_trackers() {
        let directory = tempfile::tempdir().unwrap();
        let path = directory.path().join("cached.torrent");
        let magnet = magnet(INFO, &format!("&tr={FRESH_TRACKER}"));
        let bytes = wrap(INFO, &[SAVED_TRACKER.into()]);
        store(&path, &bytes).unwrap();

        let hit = resolve(&magnet, &path, 6881, |_, _| {
            panic!("unexpected metadata fetch")
        })
        .await
        .unwrap();
        let torrent = verified_metainfo(&hit, &magnet.info_hash).unwrap();
        assert_eq!(torrent.info_raw, INFO);
        assert_eq!(torrent.trackers, [[FRESH_TRACKER]]);
        assert_eq!(fs::read(&path).unwrap(), bytes);
        store(&path, &hit).unwrap();
        assert_eq!(fs::read(&path).unwrap(), hit);
        assert_eq!(fs::read_dir(directory.path()).unwrap().count(), 1);
    }

    #[tokio::test]
    async fn malformed_explicit_trackers_do_not_reuse_a_cached_tracker() {
        let directory = tempfile::tempdir().unwrap();
        let path = directory.path().join("cached.torrent");
        store(&path, &wrap(INFO, &[SAVED_TRACKER.into()])).unwrap();

        for unsupported in ["&tr", "&tr=ftp://invalid.example"] {
            let magnet = magnet(INFO, unsupported);
            let error = resolve(&magnet, &path, 6881, |_, _| {
                panic!("unexpected metadata fetch")
            })
            .await
            .unwrap_err();
            assert!(error.contains("no supported tracker"), "{error}");
        }
    }

    #[tokio::test]
    async fn trackerless_cache_misses_report_the_discovery_requirement() {
        let directory = tempfile::tempdir().unwrap();
        let path = directory.path().join("cached.torrent");
        let magnet = magnet(INFO, "");
        let different = b"d6:lengthi2e4:name1:b12:piece lengthi4e6:pieces20:bbbbbbbbbbbbbbbbbbbbe";

        for bytes in [
            None,
            Some(b"corrupt".to_vec()),
            Some(wrap(different, &[SAVED_TRACKER.into()])),
        ] {
            if let Some(bytes) = bytes {
                fs::write(&path, bytes).unwrap();
            }
            let error = resolve(&magnet, &path, 6881, |_, _| {
                panic!("unexpected metadata fetch")
            })
            .await
            .unwrap_err();
            assert!(error.contains("requires an HTTP"), "{error}");
            assert!(error.contains("DHT discovery is unavailable"), "{error}");
        }
    }

    #[tokio::test]
    async fn cache_read_rejects_oversized_files_and_symlinks() {
        use std::os::unix::fs::symlink;

        let directory = tempfile::tempdir().unwrap();
        let oversized = directory.path().join("oversized.torrent");
        fs::File::create(&oversized)
            .unwrap()
            .set_len(MAX_CACHE_BYTES as u64 + 1)
            .unwrap();
        let linked = directory.path().join("linked.torrent");
        let valid = directory.path().join("valid.torrent");
        store(&valid, &wrap(INFO, &[SAVED_TRACKER.into()])).unwrap();
        symlink(valid, &linked).unwrap();

        let info_hash = sha1(INFO);
        for (path, expected) in [(oversized, "size limit"), (linked, "regular file")] {
            let error = read_verified(&path, &info_hash).await.unwrap_err();
            assert!(error.contains(expected), "{error}");
        }
    }

    #[test]
    fn hash_matching_metadata_still_requires_safe_paths_and_a_valid_piece_layout() {
        let cases: [(&[u8], &str); 4] = [
            (
                b"d5:filesld6:lengthi1e4:pathl2:..1:aeee4:name4:root12:piece lengthi4e6:pieces20:aaaaaaaaaaaaaaaaaaaae",
                "Unsafe path segment",
            ),
            (
                b"d5:filesld6:lengthi1e4:pathl1:aeed6:lengthi1e4:pathl1:a1:beee4:name4:root12:piece lengthi4e6:pieces20:aaaaaaaaaaaaaaaaaaaae",
                "also a directory",
            ),
            (
                b"d6:lengthi5e4:name1:a12:piece lengthi4e6:pieces20:aaaaaaaaaaaaaaaaaaaae",
                "piece hashes do not match",
            ),
            (
                b"d6:lengthi4294967296e4:name1:a12:piece lengthi4294967296e6:pieces20:aaaaaaaaaaaaaaaaaaaae",
                "piece length exceeds",
            ),
        ];
        for (info, expected) in cases {
            let error = verified(info).unwrap_err();
            assert!(error.contains(expected), "{error}");
        }
    }

    #[test]
    fn verified_metainfo_rejects_excessive_nesting_and_trailing_bytes() {
        let nested = [
            b"d1:a".as_slice(),
            &vec![b'l'; 100_000],
            &vec![b'e'; 100_001],
        ]
        .concat();
        assert!(verified(&nested).unwrap_err().contains("nesting too deep"));

        let mut bytes = wrap(INFO, &[SAVED_TRACKER.into()]);
        bytes.extend_from_slice(b"trailing");
        let error = verified_metainfo(&bytes, &sha1(INFO)).unwrap_err();
        assert!(error.contains("trailing data"), "{error}");
    }
}
