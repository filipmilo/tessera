use std::fs::{self, File};
use std::path::{Path, PathBuf};
use std::sync::Arc;
use std::time::Instant;

use super::{
    bencode::Bencode,
    bitfield::Bitfield,
    connection_manager::{ConnectionManager, Dialer, Swarm},
    control::{SocketGuard, serve},
    hub::Hub,
    piece_layout::PieceLayout,
    resume::{Expected, ResumePlan, plan_resume, recheck},
    state::{
        Live, STATE_VERSION, STATE_WRITE_INTERVAL, StatePaths, StateRecorder, Status, TorrentState,
        acquire_lock, load, now_rfc3339, save_atomic,
    },
    storage::Storage,
    torrent_file::{Info, TorrentFile},
    tracker::{Event, TrackerRequest, TrackerResponse},
    utils::{hex, sha1},
};
use crate::{cli::DownloadArgs, tui::ProgressEvent};
use nanoid::nanoid;
use tokio::sync::{mpsc::UnboundedSender, watch};

const HASH_LENGTH: usize = 20;

pub struct DownloadTask;

pub struct LockedDownload {
    bytes: Vec<u8>,
    torrent: TorrentFile,
    total_length: u64,
    info_hash: String,
    paths: StatePaths,
    lock: File,
}

#[derive(Debug, PartialEq)]
pub enum Outcome {
    Completed,
    Stopped,
    Failed(String),
}

impl Outcome {
    pub(super) fn finish(
        self,
        progress_tx: &UnboundedSender<ProgressEvent>,
        record: impl FnOnce(Status) -> Result<(), String>,
    ) -> Self {
        let status = match &self {
            Outcome::Completed => Status::Completed,
            Outcome::Stopped => Status::Stopped,
            Outcome::Failed(_) => Status::Failed,
        };
        let outcome = match record(status) {
            Ok(()) => self,
            Err(error) => Outcome::Failed(match self {
                Outcome::Failed(reason) => format!("{reason}; {error}"),
                Outcome::Completed | Outcome::Stopped => error,
            }),
        };

        let event = match &outcome {
            Outcome::Completed => Some(ProgressEvent::Completed),
            Outcome::Stopped => None,
            Outcome::Failed(reason) => Some(ProgressEvent::Failed {
                reason: reason.clone(),
            }),
        };
        if let Some(event) = event {
            let _ = progress_tx.send(event);
        }

        outcome
    }
}

#[derive(Debug)]
pub struct PreparedDownload {
    session: DownloadSession,
    socket_path: PathBuf,
    lock: File,
}

pub struct RunningDownload {
    socket: SocketGuard,
    prepared: PreparedDownload,
}

#[derive(Debug)]
struct DownloadSession {
    torrent: TorrentFile,
    total_length: u64,
    output_path: PathBuf,
    storage: Storage,
    pieces: Vec<String>,
    have: Bitfield,
    recorder: StateRecorder,
}

impl DownloadTask {
    pub fn lock(torrent_path: &Path, state_dir: &Path) -> Result<LockedDownload, String> {
        let (bytes, torrent, total_length) = Self::read_torrent(torrent_path)?;
        let info_hash = hex(&sha1(&torrent.info_raw).0);
        let paths = StatePaths::new(state_dir, &info_hash);
        let lock = acquire_lock(&paths.lock)?;
        Ok(LockedDownload {
            bytes,
            torrent,
            total_length,
            info_hash,
            paths,
            lock,
        })
    }
}

impl LockedDownload {
    pub fn prepare(self, args: &DownloadArgs) -> Result<PreparedDownload, String> {
        let Self {
            bytes,
            torrent,
            total_length,
            info_hash,
            paths,
            lock,
        } = self;
        let dest = &args.dest;
        DownloadTask::ensure_directory(dest)?;
        let destination = fs::canonicalize(dest)
            .map_err(|error| format!("cannot resolve destination {}: {error}", dest.display()))?;
        let output_path = Storage::root(dest, &torrent.info);
        let pieces = DownloadTask::piece_hashes(&torrent.info);
        let piece_count = pieces.len();
        let pending = paths.json.with_extension("recheck");
        let interrupted = pending
            .try_exists()
            .map_err(|error| format!("{}: {error}", pending.display()))?;
        let saved = load(&paths.json);
        let checkpoint = match &saved {
            Ok(Some(state)) if state.status != Status::Downloading => fs::metadata(&paths.json)
                .and_then(|file| file.modified())
                .ok(),
            _ => None,
        };
        let resume = plan_resume(
            saved,
            &Expected {
                info_hash: &info_hash,
                destination: &destination,
                piece_count,
            },
            Storage::matches_checkpoint(dest, &torrent.info, checkpoint),
            args.recheck || interrupted,
        );
        let rechecking = resume == ResumePlan::Recheck;
        if rechecking && !interrupted {
            File::create_new(&pending)
                .map_err(|error| format!("{}: {error}", pending.display()))?;
        }
        let mut storage = Storage::create(dest, &torrent.info)
            .map_err(|error| format!("{}: {error}", output_path.display()))?;

        let have = match resume {
            ResumePlan::Fresh => Bitfield::new(piece_count),
            ResumePlan::Trust(indices) => {
                let mut have = Bitfield::new(piece_count);
                indices
                    .into_iter()
                    .for_each(|index| have.set_downloaded(index as usize));
                have
            }
            ResumePlan::Recheck => {
                tracing::info!(piece_count, "Rechecking pieces on disk");
                recheck(&mut storage, &pieces)
            }
        };

        if fs::read(&paths.torrent).as_deref().ok() != Some(bytes.as_slice()) {
            fs::write(&paths.torrent, bytes).map_err(|error| {
                format!("cannot cache metainfo {}: {error}", paths.torrent.display())
            })?;
        }

        let state = TorrentState {
            version: STATE_VERSION,
            info_hash,
            name: torrent.info.name.clone(),
            destination,
            total_length,
            piece_length: torrent.info.piece_length,
            piece_count,
            have: have.to_hex(),
            status: Status::Stopped,
            updated_at: now_rfc3339(),
            download_rate: None,
            peers_live: None,
            pid: None,
        };
        if rechecking {
            save_atomic(&state, &paths)
                .map_err(|error| format!("{}: {error}", paths.json.display()))?;
            fs::remove_file(&pending).map_err(|error| format!("{}: {error}", pending.display()))?;
        }
        Ok(PreparedDownload {
            socket_path: paths.sock.clone(),
            session: DownloadSession {
                torrent,
                total_length,
                output_path,
                storage,
                pieces,
                have,
                recorder: StateRecorder::new(state, paths, STATE_WRITE_INTERVAL),
            },
            lock,
        })
    }
}

impl DownloadTask {
    pub fn describe(path: &Path) -> Result<(String, String), String> {
        let (_, torrent, _) = Self::read_torrent(path)?;
        let info_hash = hex(&sha1(&torrent.info_raw).0);
        Ok((torrent.info.name, info_hash))
    }

    fn read_torrent(path: &Path) -> Result<(Vec<u8>, TorrentFile, u64), String> {
        let bytes = fs::read(path).map_err(|error| format!("{}: {error}", path.display()))?;
        let torrent = Self::parse_file(bytes.clone())
            .map_err(|error| format!("{}: {error}", path.display()))?;
        let total_length = Self::validated_length(&torrent.info)
            .map_err(|error| format!("{}: {error}", path.display()))?;
        Ok((bytes, torrent, total_length))
    }

    fn piece_hashes(info: &Info) -> Vec<String> {
        info.pieces
            .as_chunks::<HASH_LENGTH>()
            .0
            .iter()
            .map(|chunk| chunk.iter().map(|byte| format!("%{byte:02x}")).collect())
            .collect()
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
        let (hashes, remainder) = info.pieces.as_chunks::<HASH_LENGTH>();
        let expected_count = total_length.div_ceil(info.piece_length);
        remainder.is_empty()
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
    pub async fn serve(self, hub: Arc<Hub>) -> Result<RunningDownload, String> {
        let path = &self.socket_path;
        let socket = serve(path.clone(), hub)
            .await
            .map_err(|error| format!("cannot listen on {}: {error}", path.display()))?;
        Ok(RunningDownload {
            socket,
            prepared: self,
        })
    }
}

impl RunningDownload {
    pub fn publish_startup(&mut self) -> Result<(), String> {
        let session = &mut self.prepared.session;
        let status = if session.have.count() == session.pieces.len() {
            Status::Completed
        } else {
            Status::Downloading
        };
        session.recorder.record_startup(&session.have, status)
    }

    pub async fn run(
        self,
        progress_tx: UnboundedSender<ProgressEvent>,
        shutdown: watch::Receiver<bool>,
    ) -> Outcome {
        let PreparedDownload {
            session,
            lock: _lock,
            ..
        } = self.prepared;
        let socket = self.socket;
        let outcome = session.run(progress_tx, shutdown).await;
        socket.finish().await;
        outcome
    }
}

impl DownloadSession {
    async fn run(
        self,
        progress_tx: UnboundedSender<ProgressEvent>,
        mut shutdown: watch::Receiver<bool>,
    ) -> Outcome {
        let Self {
            torrent,
            total_length,
            output_path,
            storage,
            pieces,
            have,
            mut recorder,
        } = self;
        let layout = PieceLayout::new(torrent.info.piece_length, total_length);
        let already_have = have.count();
        tracing::info!(
            already_have,
            total_pieces = pieces.len(),
            "Starting download"
        );
        let _ = progress_tx.send(ProgressEvent::Started {
            total_pieces: pieces.len(),
            piece_length: torrent.info.piece_length,
            output_path: output_path.display().to_string(),
            already_have,
        });

        let finish = |recorder: &mut StateRecorder, outcome: Outcome| {
            outcome.finish(&progress_tx, |status| {
                recorder.record(&have, status, Live::default(), Instant::now())
            })
        };
        if already_have == pieces.len() {
            return finish(&mut recorder, Outcome::Completed);
        }

        let _ = recorder.record(&have, Status::Downloading, Live::default(), Instant::now());
        let left = total_length
            - have
                .get_available_pieces()
                .into_iter()
                .map(|index| layout.piece_size(index) as u64)
                .sum::<u64>();

        let (raw_info_hash, info_hash) = sha1(&torrent.info_raw);

        let peer_id = format!("-RS0001-{}", nanoid!(12));

        let tracker_request =
            TrackerRequest::from(torrent.announce, info_hash, peer_id.clone(), 6881, left);

        let _ = progress_tx.send(ProgressEvent::TrackerQuery);

        let response = {
            let started_request = tracker_request.with_event(Event::Started);
            let mut started = std::pin::pin!(started_request.fetch_peer_info());
            loop {
                tokio::select! {
                    biased;
                    _ = shutdown.wait_for(|&stop| stop) => break None,
                    response = &mut started => break Some(response),
                    _ = tokio::time::sleep_until(recorder.next_write().into()) => {
                        let _ = recorder.record(&have, Status::Downloading, Live::default(), Instant::now());
                    }
                }
            }
        };
        let Some(response) = response else {
            let outcome = finish(&mut recorder, Outcome::Stopped);
            tracker_request
                .announce_terminal(Event::Stopped, 0, left)
                .await;
            return outcome;
        };

        match response {
            Ok(TrackerResponse::Success(peer_info)) => {
                let ip_v4_peers = peer_info.ip_v4_peers();

                let _ = progress_tx.send(ProgressEvent::TrackerPeers {
                    count: ip_v4_peers.len(),
                });

                let mut manager = ConnectionManager::new(
                    Swarm {
                        dialer: Dialer::new(layout, raw_info_hash, peer_id),
                        peers: &ip_v4_peers,
                        tracker_interval: peer_info.interval,
                        tracker_request: tracker_request.clone(),
                    },
                    pieces,
                    storage,
                    progress_tx,
                    have,
                    recorder,
                    shutdown,
                );
                let outcome = manager.download().await;
                let downloaded = manager.downloaded_bytes();
                drop(manager);
                let event = match outcome {
                    Outcome::Completed => Some(Event::Completed),
                    Outcome::Stopped => Some(Event::Stopped),
                    Outcome::Failed(_) => None,
                };
                if let Some(event) = event {
                    tracker_request
                        .announce_terminal(event, downloaded, left - downloaded)
                        .await;
                }
                outcome
            }
            Ok(TrackerResponse::Failure(reason)) => {
                let reason = format!("tracker refused the announce: {reason}");
                finish(&mut recorder, Outcome::Failed(reason))
            }
            Err(error) => {
                let reason = format!("could not reach the tracker: {}", error.without_url());
                finish(&mut recorder, Outcome::Failed(reason))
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

    fn prepare_paths(torrent: &Path, dest: &Path) -> Result<PreparedDownload, String> {
        let state_dir = tempfile::tempdir().unwrap();
        let args = DownloadArgs {
            torrent: torrent.into(),
            dest: dest.into(),
            state_dir: None,
            log_file: None,
            recheck: false,
            headless: false,
            detach: false,
        };
        DownloadTask::lock(torrent, state_dir.path())?.prepare(&args)
    }

    fn prepare(torrent: TorrentBytes) -> (tempfile::TempDir, Result<PreparedDownload, String>) {
        let dir = tempfile::tempdir().unwrap();
        let torrent_path = dir.path().join("sample.torrent");
        std::fs::write(&torrent_path, torrent.encode()).unwrap();
        let result = prepare_paths(&torrent_path, &dir.path().join("out"));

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
            .as_chunks::<HASH_LENGTH>()
            .0
            .iter()
            .enumerate()
            .for_each(|(index, expected)| {
                let piece = storage
                    .read_piece(index as u32)
                    .unwrap_or_else(|error| panic!("cannot read piece {index}: {error}"));
                let (actual, _) = sha1(&piece);
                assert_eq!(
                    actual.as_slice(),
                    expected,
                    "piece {index} has the wrong SHA-1"
                );
            });
    }

    fn check_recovery_after_change(change: impl FnOnce(&Path)) {
        let dir = tempfile::tempdir().unwrap();
        let args = DownloadArgs {
            torrent: dir.path().join("sample.torrent"),
            dest: dir.path().join("out"),
            state_dir: None,
            log_file: None,
            recheck: false,
            headless: true,
            detach: false,
        };
        fs::write(&args.torrent, TorrentBytes::default().encode()).unwrap();
        let prepare = || {
            DownloadTask::lock(&args.torrent, dir.path())
                .unwrap()
                .prepare(&args)
                .unwrap()
        };
        let mut before = prepare();
        let mut old = Bitfield::new(3);
        (0..3).for_each(|index| old.set_downloaded(index));
        before
            .session
            .recorder
            .record_startup(&old, Status::Completed)
            .unwrap();
        let output = before.session.output_path.clone();
        drop(before);
        change(&output);
        let interrupted = prepare();
        assert_eq!(interrupted.session.have.count(), 0);
        drop(interrupted);
        assert_eq!(fs::metadata(output).unwrap().len(), 40_000);
        assert_eq!(prepare().session.have.count(), 0);
    }

    #[test]
    fn replacing_a_completed_file_with_same_length_requires_recheck() {
        check_recovery_after_change(|output| {
            let replacement = File::create(output).unwrap();
            replacement.set_len(40_000).unwrap();
            replacement
                .set_modified(std::time::SystemTime::now() + std::time::Duration::from_secs(2))
                .unwrap();
        });
    }

    #[test]
    fn failed_startup_after_resizing_never_restores_old_completion() {
        check_recovery_after_change(|output| {
            File::create(output).unwrap();
        });
    }

    #[test]
    fn preparing_a_missing_torrent_names_the_path() {
        let err = prepare_paths(Path::new("/nope/x.torrent"), Path::new(".")).unwrap_err();

        assert!(err.contains("/nope/x.torrent"));
    }

    #[test]
    fn preparing_a_non_torrent_is_an_error() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("fake.torrent");
        std::fs::write(&path, b"\x7fELF not a torrent").unwrap();

        assert!(prepare_paths(&path, dir.path()).is_err());
    }

    #[test]
    fn a_parse_failure_names_the_torrent_path() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("fake.torrent");
        std::fs::write(&path, b"\x7fELF not a torrent").unwrap();

        let err = prepare_paths(&path, dir.path()).err().unwrap();

        assert!(err.contains(&path.display().to_string()), "{err}");
    }

    #[test]
    fn a_valid_torrent_creates_the_destination_and_a_sized_output_file() {
        let (dir, result) = prepare(TorrentBytes::default());
        let prepared = result.unwrap();

        assert_eq!(
            prepared.session.output_path,
            dir.path().join("out/payload.bin")
        );
        assert_eq!(
            std::fs::metadata(&prepared.session.output_path)
                .unwrap()
                .len(),
            40_000
        );
    }

    #[test]
    fn an_existing_destination_directory_is_reused() {
        let dir = tempfile::tempdir().unwrap();
        let torrent_path = dir.path().join("sample.torrent");
        std::fs::write(&torrent_path, TorrentBytes::default().encode()).unwrap();

        assert!(prepare_paths(&torrent_path, dir.path()).is_ok());
        assert!(dir.path().join("payload.bin").is_file());
    }

    #[test]
    fn a_missing_destination_parent_is_an_error_naming_the_destination() {
        let dir = tempfile::tempdir().unwrap();
        let torrent_path = dir.path().join("sample.torrent");
        std::fs::write(&torrent_path, TorrentBytes::default().encode()).unwrap();
        let dest = dir.path().join("missing/child");

        let err = prepare_paths(&torrent_path, &dest).err().unwrap();

        assert!(err.contains(&dest.display().to_string()), "{err}");
        assert!(!dest.exists());
    }

    #[test]
    fn an_unwritable_output_file_is_an_error_naming_it() {
        let dir = tempfile::tempdir().unwrap();
        let torrent_path = dir.path().join("sample.torrent");
        std::fs::write(&torrent_path, TorrentBytes::default().encode()).unwrap();
        std::fs::create_dir(dir.path().join("payload.bin")).unwrap();

        let err = prepare_paths(&torrent_path, dir.path()).err().unwrap();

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
        assert_eq!(
            prepared.session.output_path,
            dir.path().join("out/payload.bin")
        );
        assert_eq!(
            std::fs::metadata(prepared.session.output_path.join("a"))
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
        let error = prepare_paths(&torrent_path, &dest).unwrap_err();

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
