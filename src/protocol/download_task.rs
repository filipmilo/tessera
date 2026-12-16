use std::fmt::Display;
use std::path::{Path, PathBuf};
use std::sync::mpsc::Sender;

use super::{
    bencode::Bencode,
    connection_manager::{ConnectionManager, Dialer},
    piece_layout::PieceLayout,
    storage::Storage,
    torrent_file::{Info, TorrentFile},
    tracker::{TrackerRequest, TrackerResponse},
    utils::sha1,
};
use crate::tui::ProgressEvent;
use nanoid::nanoid;

const HASH_LENGTH: usize = 20;

pub struct DownloadTask;

#[derive(Debug)]
pub struct PreparedDownload {
    torrent: TorrentFile,
    total_length: u64,
    output_path: PathBuf,
    storage: Storage,
}

impl DownloadTask {
    pub fn prepare(torrent_path: &Path, dest: &Path) -> Result<PreparedDownload, String> {
        let naming_torrent = |reason: &dyn Display| format!("{}: {reason}", torrent_path.display());

        let bytes = std::fs::read(torrent_path).map_err(|error| naming_torrent(&error))?;
        let torrent = Self::parse_file(bytes).map_err(|error| naming_torrent(&error))?;
        let total_length = Self::validated_length(&torrent.info).map_err(|e| naming_torrent(&e))?;

        Self::ensure_directory(dest)?;

        let output_path = Storage::root(dest, &torrent.info);
        let storage = Storage::create(dest, &torrent.info)
            .map_err(|error| format!("{}: {error}", output_path.display()))?;

        Ok(PreparedDownload {
            torrent,
            total_length,
            output_path,
            storage,
        })
    }

    fn parse_file(file: Vec<u8>) -> Result<TorrentFile, String> {
        let decoded_dictionary = Bencode::decode_dict(file)?;

        TorrentFile::try_from(decoded_dictionary)
    }

    fn validated_length(info: &Info) -> Result<u64, String> {
        let total_length = info.total_length();

        match total_length {
            0 => Err("the torrent has no content".to_string()),
            _ if !Self::has_matching_piece_hashes(info, total_length) => {
                Err("the piece hashes do not match the torrent length".to_string())
            }
            _ => Ok(total_length),
        }
    }

    fn has_matching_piece_hashes(info: &Info, total_length: u64) -> bool {
        let hashes = info.pieces.chunks_exact(HASH_LENGTH);
        let expected_count = total_length.div_ceil(info.piece_length);
        hashes.remainder().is_empty()
            && u32::try_from(hashes.len()).is_ok_and(|count| u64::from(count) == expected_count)
    }

    fn ensure_directory(dest: &Path) -> Result<(), String> {
        match std::fs::create_dir(dest) {
            Err(error) if error.kind() != std::io::ErrorKind::AlreadyExists => Err(format!(
                "cannot create destination {}: {error}",
                dest.display()
            )),
            _ => Ok(()),
        }
    }
}

impl PreparedDownload {
    pub async fn run(self, progress_tx: Sender<ProgressEvent>) {
        let Self {
            torrent,
            total_length,
            output_path,
            storage,
        } = self;

        tracing::info!(
            "Piece Length for this torrent :{:?}",
            torrent.info.piece_length
        );

        let layout = PieceLayout::new(torrent.info.piece_length, total_length);

        let pieces = torrent
            .info
            .pieces
            .chunks(HASH_LENGTH)
            .map(|chunk| {
                chunk
                    .iter()
                    .map(|&byte| format!("%{:02x}", byte))
                    .collect::<String>()
            })
            .collect::<Vec<String>>();

        let _ = progress_tx.send(ProgressEvent::Started {
            total_pieces: pieces.len(),
            piece_length: torrent.info.piece_length,
            output_path: output_path.display().to_string(),
        });

        let (raw_info_hash, info_hash) = sha1(&torrent.info_raw);

        let peer_id = format!("-RS0001-{}", nanoid!(12));

        let tracker_request = TrackerRequest::from(
            torrent.announce,
            info_hash,
            peer_id.clone(),
            6881,
            total_length,
        );

        let _ = progress_tx.send(ProgressEvent::TrackerQuery);

        match tracker_request.fetch_peer_info().await {
            Ok(TrackerResponse::Success(peer_info)) => {
                let ip_v4_peers = peer_info.ip_v4_peers();

                let _ = progress_tx.send(ProgressEvent::TrackerPeers {
                    count: ip_v4_peers.len(),
                });

                ConnectionManager::new(
                    Dialer::new(layout, raw_info_hash, peer_id),
                    &ip_v4_peers,
                    pieces,
                    peer_info.interval,
                    tracker_request,
                    storage,
                    progress_tx,
                )
                .download()
                .await;
            }
            Ok(TrackerResponse::Failure(reason)) => {
                tracing::info!("{:?}", reason);
                let _ = progress_tx.send(ProgressEvent::Failed {
                    reason: format!("tracker refused the announce: {reason}"),
                });
            }
            Err(error) => {
                tracing::info!("{:?}", error);
                let _ = progress_tx.send(ProgressEvent::Failed {
                    reason: format!("could not reach the tracker: {}", error.without_url()),
                });
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    const PIECE_LENGTH: u64 = 16_384;

    struct TorrentBytes {
        name: &'static str,
        piece_length: u64,
        length: Option<u64>,
        files: bool,
        hash_bytes: usize,
    }

    impl Default for TorrentBytes {
        fn default() -> Self {
            Self {
                name: "payload.bin",
                piece_length: PIECE_LENGTH,
                length: Some(40_000),
                files: false,
                hash_bytes: 3 * HASH_LENGTH,
            }
        }
    }

    impl TorrentBytes {
        fn encode(&self) -> Vec<u8> {
            let length = self
                .length
                .map(|length| format!("6:lengthi{length}e"))
                .unwrap_or_default();
            let files = if self.files {
                "5:filesld6:lengthi5e4:pathl1:aeee"
            } else {
                ""
            };
            let head = format!(
                "d8:announce3:url4:infod{files}{length}4:name{}:{}12:piece lengthi{}e6:pieces{}:",
                self.name.len(),
                self.name,
                self.piece_length,
                self.hash_bytes
            );

            [
                head.into_bytes(),
                vec![b'x'; self.hash_bytes],
                b"ee".to_vec(),
            ]
            .concat()
        }
    }

    fn prepare(torrent: TorrentBytes) -> (tempfile::TempDir, Result<PreparedDownload, String>) {
        let dir = tempfile::tempdir().unwrap();
        let torrent_path = dir.path().join("sample.torrent");
        std::fs::write(&torrent_path, torrent.encode()).unwrap();
        let result = DownloadTask::prepare(&torrent_path, &dir.path().join("out"));

        (dir, result)
    }

    fn rejection(torrent: TorrentBytes) -> String {
        let (_dir, result) = prepare(torrent);
        result.unwrap_err()
    }

    #[test]
    #[ignore = "requires VERIFY_TORRENT and VERIFY_DEST for a completed download"]
    fn rehash_downloaded_torrent() {
        let torrent_path = PathBuf::from(std::env::var_os("VERIFY_TORRENT").unwrap());
        let dest = PathBuf::from(std::env::var_os("VERIFY_DEST").unwrap());
        let torrent = DownloadTask::parse_file(std::fs::read(torrent_path).unwrap()).unwrap();
        DownloadTask::validated_length(&torrent.info).unwrap();

        assert!(
            Storage::files_match(&dest, &torrent.info),
            "downloaded files are missing or have the wrong length"
        );
        let mut storage = Storage::create(&dest, &torrent.info).unwrap();
        torrent
            .info
            .pieces
            .chunks_exact(HASH_LENGTH)
            .enumerate()
            .for_each(|(index, expected)| {
                let piece = storage
                    .read_piece(index as u32)
                    .unwrap_or_else(|error| panic!("cannot read piece {index}: {error}"));
                let (actual, _) = sha1(&piece);
                assert_eq!(actual, expected, "piece {index} has the wrong SHA-1");
            });
    }

    #[test]
    fn preparing_a_missing_torrent_names_the_path() {
        let err = DownloadTask::prepare(Path::new("/nope/x.torrent"), Path::new(".")).unwrap_err();

        assert!(err.contains("/nope/x.torrent"));
    }

    #[test]
    fn preparing_a_non_torrent_is_an_error() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("fake.torrent");
        std::fs::write(&path, b"\x7fELF not a torrent").unwrap();

        assert!(DownloadTask::prepare(&path, dir.path()).is_err());
    }

    #[test]
    fn a_parse_failure_names_the_torrent_path() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("fake.torrent");
        std::fs::write(&path, b"\x7fELF not a torrent").unwrap();

        let err = DownloadTask::prepare(&path, dir.path()).err().unwrap();

        assert!(err.contains(&path.display().to_string()), "{err}");
    }

    #[test]
    fn a_valid_torrent_creates_the_destination_and_a_sized_output_file() {
        let (dir, result) = prepare(TorrentBytes::default());
        let prepared = result.unwrap();

        assert_eq!(prepared.output_path, dir.path().join("out/payload.bin"));
        assert_eq!(
            std::fs::metadata(&prepared.output_path).unwrap().len(),
            40_000
        );
    }

    #[test]
    fn an_existing_destination_directory_is_reused() {
        let dir = tempfile::tempdir().unwrap();
        let torrent_path = dir.path().join("sample.torrent");
        std::fs::write(&torrent_path, TorrentBytes::default().encode()).unwrap();

        assert!(DownloadTask::prepare(&torrent_path, dir.path()).is_ok());
        assert!(dir.path().join("payload.bin").is_file());
    }

    #[test]
    fn a_missing_destination_parent_is_an_error_naming_the_destination() {
        let dir = tempfile::tempdir().unwrap();
        let torrent_path = dir.path().join("sample.torrent");
        std::fs::write(&torrent_path, TorrentBytes::default().encode()).unwrap();
        let dest = dir.path().join("missing/child");

        let err = DownloadTask::prepare(&torrent_path, &dest).err().unwrap();

        assert!(err.contains(&dest.display().to_string()), "{err}");
        assert!(!dest.exists());
    }

    #[test]
    fn an_unwritable_output_file_is_an_error_naming_it() {
        let dir = tempfile::tempdir().unwrap();
        let torrent_path = dir.path().join("sample.torrent");
        std::fs::write(&torrent_path, TorrentBytes::default().encode()).unwrap();
        std::fs::create_dir(dir.path().join("payload.bin")).unwrap();

        let err = DownloadTask::prepare(&torrent_path, dir.path())
            .err()
            .unwrap();

        assert!(err.contains("payload.bin"), "{err}");
    }

    #[test]
    fn a_torrent_without_a_file_layout_is_rejected_with_the_path() {
        let err = rejection(TorrentBytes {
            length: None,
            ..TorrentBytes::default()
        });

        assert!(err.contains("sample.torrent"), "{err}");
        assert!(err.contains(r#"neither "length" nor "files""#), "{err}");
    }

    #[test]
    fn a_multi_file_torrent_creates_its_files_under_the_output_root() {
        let (dir, result) = prepare(TorrentBytes {
            length: None,
            files: true,
            hash_bytes: HASH_LENGTH,
            ..TorrentBytes::default()
        });

        let prepared = result.unwrap();
        assert_eq!(prepared.output_path, dir.path().join("out/payload.bin"));
        assert_eq!(
            std::fs::metadata(prepared.output_path.join("a"))
                .unwrap()
                .len(),
            5
        );
    }

    #[test]
    fn preparing_into_an_unwritable_destination_is_an_error() {
        use std::os::unix::fs::PermissionsExt;

        let dir = tempfile::tempdir().unwrap();
        let dest = dir.path().join("ro");
        std::fs::create_dir(&dest).unwrap();
        std::fs::set_permissions(&dest, PermissionsExt::from_mode(0o500)).unwrap();
        if std::fs::File::create(dest.join("probe")).is_ok() {
            return;
        }

        let torrent_path = dir.path().join("sample.torrent");
        std::fs::write(&torrent_path, TorrentBytes::default().encode()).unwrap();
        let error = DownloadTask::prepare(&torrent_path, &dest).unwrap_err();

        assert!(error.contains(&dest.display().to_string()), "{error}");
    }

    #[test]
    fn a_zero_length_torrent_is_rejected() {
        let err = rejection(TorrentBytes {
            length: Some(0),
            hash_bytes: 0,
            ..TorrentBytes::default()
        });

        assert!(err.contains("sample.torrent"), "{err}");
    }

    #[test]
    fn a_zero_piece_length_is_rejected() {
        let err = rejection(TorrentBytes {
            piece_length: 0,
            ..TorrentBytes::default()
        });

        assert!(err.contains("piece length"), "{err}");
    }

    #[test]
    fn a_name_that_escapes_the_destination_is_rejected() {
        ["../escape", "a/b", "/abs", "..", "."]
            .iter()
            .for_each(|name| {
                let err = rejection(TorrentBytes {
                    name,
                    ..TorrentBytes::default()
                });

                assert!(err.contains("Unsafe path segment"), "{name}: {err}");
                assert!(err.contains(name), "{name}: {err}");
            });
    }

    #[test]
    fn an_oversized_piece_count_is_rejected_without_overflow() {
        let err = rejection(TorrentBytes {
            length: Some(1 << 62),
            piece_length: 1,
            hash_bytes: 0,
            ..TorrentBytes::default()
        });

        assert!(err.contains("piece hashes"), "{err}");
    }

    #[test]
    fn piece_hashes_that_do_not_cover_the_length_are_rejected() {
        let err = rejection(TorrentBytes {
            hash_bytes: HASH_LENGTH,
            ..TorrentBytes::default()
        });

        assert!(err.contains("piece hashes"), "{err}");
    }
}
