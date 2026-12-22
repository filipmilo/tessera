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
    magnet::{Magnet, TorrentSource},
    magnet_cache,
    piece_layout::PieceLayout,
    resume::{Expected, ResumePlan, plan_resume, recheck},
    state::{
        Live, STATE_VERSION, STATE_WRITE_INTERVAL, StatePaths, StateRecorder, Status, TorrentState,
        acquire_lock, load, now_rfc3339, save_atomic,
    },
    storage::{OutputMode, Storage},
    torrent_file::{Info, TorrentFile},
    tracker::{Event, TrackerRequest},
    tracker_tiers::TrackerTiers,
    utils::{hex, percent_encode, sha1},
};
use crate::detach::{Started, Startup};
use crate::{cli::DownloadArgs, tui::ProgressEvent};
use nanoid::nanoid;
use tokio::sync::{mpsc::UnboundedSender, watch};

const HASH_LENGTH: usize = 20;

pub struct DownloadTask;

pub struct LockedDownload {
    source: LockedSource,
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

enum LockedSource {
    File(Metainfo),
    Magnet(Magnet),
}

struct Metainfo {
    bytes: Vec<u8>,
    torrent: TorrentFile,
    total_length: u64,
}

#[derive(Debug)]
#[cfg(test)]
struct PreparedDownload {
    session: DownloadSession,
    _lock: File,
}

pub struct RunningDownload {
    socket: SocketGuard,
    stage: DownloadStage,
    started: Started,
    paths: StatePaths,
    lock: File,
}

enum DownloadStage {
    Ready(Box<DownloadSession>),
    Resolving(Box<MetadataSession>),
}

struct MetadataSession {
    magnet: Magnet,
    args: DownloadArgs,
    state: TorrentState,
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
    resumed: bool,
}

impl DownloadTask {
    pub fn lock(torrent_path: &Path, state_dir: &Path) -> std::io::Result<LockedDownload> {
        let source = Self::read_source(torrent_path).map_err(std::io::Error::other)?;
        let (_, info_hash) = source.identity();
        let paths = StatePaths::new(state_dir, &info_hash);
        let lock = acquire_lock(&paths.lock)?;
        Ok(LockedDownload {
            source,
            info_hash,
            paths,
            lock,
        })
    }

    fn read_source(path: &Path) -> Result<LockedSource, String> {
        match TorrentSource::from_path(path)? {
            TorrentSource::File(path) => Self::read_torrent(path).map(LockedSource::File),
            TorrentSource::Magnet(magnet) => Ok(LockedSource::Magnet(magnet)),
        }
    }
}

impl LockedSource {
    fn identity(&self) -> (String, String) {
        match self {
            Self::File(meta) => (
                meta.torrent.info.name.clone(),
                hex(&sha1(&meta.torrent.info_raw).0),
            ),
            Self::Magnet(magnet) => {
                let hash = hex(&magnet.info_hash);
                let name = magnet.display_name.clone().unwrap_or_else(|| hash.clone());
                (name, hash)
            }
        }
    }
}

impl LockedDownload {
    pub async fn serve(self, args: DownloadArgs, hub: Arc<Hub>) -> Result<RunningDownload, String> {
        let Self {
            source,
            info_hash,
            paths,
            lock,
        } = self;
        let socket_path = &paths.sock;
        let stage = match source {
            LockedSource::File(meta) => {
                DownloadStage::Ready(Box::new(meta.prepare(&args, &info_hash, &paths)?))
            }
            LockedSource::Magnet(magnet) => {
                let name = magnet
                    .display_name
                    .clone()
                    .unwrap_or_else(|| info_hash.clone());
                let destination = pending_destination(&args, &paths, &info_hash)?;
                let state = TorrentState {
                    output_id: None,
                    version: STATE_VERSION,
                    info_hash,
                    name,
                    destination,
                    total_length: 0,
                    piece_length: 0,
                    piece_count: 0,
                    have: String::new(),
                    status: Status::Resolving,
                    updated_at: now_rfc3339(),
                    download_rate: None,
                    peers_live: None,
                    pid: Some(std::process::id()),
                    error: None,
                };
                DownloadStage::Resolving(Box::new(MetadataSession {
                    magnet,
                    args,
                    state,
                }))
            }
        };

        let socket = serve(socket_path.clone(), hub)
            .await
            .map_err(|error| format!("cannot listen on {}: {error}", socket_path.display()))?;
        let mut stage = stage;
        let started = match &mut stage {
            DownloadStage::Ready(session) => session.publish_startup(&paths)?,
            DownloadStage::Resolving(session) => {
                paths.record_resolution(&session.state)?;
                started(&session.state, Startup::Resolving)
            }
        };
        Ok(RunningDownload {
            socket,
            stage,
            started,
            paths,
            lock,
        })
    }

    #[cfg(test)]
    fn prepare(self, args: &DownloadArgs) -> Result<PreparedDownload, String> {
        let LockedSource::File(meta) = self.source else {
            return Err("magnet metainfo requires resolution".into());
        };
        Ok(PreparedDownload {
            session: meta.prepare(args, &self.info_hash, &self.paths)?,
            _lock: self.lock,
        })
    }
}

fn requested_destination(args: &DownloadArgs) -> Result<PathBuf, String> {
    match &args.dest {
        Some(dest) => Ok(dest.clone()),
        None if args.origin == crate::cli::Origin::Cli => Err("missing destination".into()),
        None => crate::config::destination(true),
    }
}

fn pending_destination(
    args: &DownloadArgs,
    paths: &StatePaths,
    info_hash: &str,
) -> Result<PathBuf, String> {
    let saved = if args.origin == crate::cli::Origin::Cli {
        None
    } else {
        load(&paths.json)?
            .filter(|state| state.version == STATE_VERSION && state.info_hash == info_hash)
    };
    let dest = match saved {
        Some(state) => state.destination,
        None => requested_destination(args)?,
    };
    std::path::absolute(&dest)
        .map_err(|error| format!("cannot resolve destination {}: {error}", dest.display()))
}

impl Metainfo {
    fn output(
        &self,
        args: &DownloadArgs,
        saved: &Result<Option<TorrentState>, String>,
        info_hash: &str,
    ) -> Result<(PathBuf, OutputMode), String> {
        if args.origin == crate::cli::Origin::Cli {
            return Ok((requested_destination(args)?, OutputMode::Manual));
        }
        let Some(state) = saved.as_ref().map_err(Clone::clone)? else {
            return Ok((requested_destination(args)?, OutputMode::Exclusive));
        };
        let info = &self.torrent.info;
        let path = &state.destination;
        if state.version != STATE_VERSION
            || state.info_hash != info_hash
            || state.name != info.name
            || state.total_length != self.total_length
            || state.piece_length != info.piece_length
            || state.piece_count != info.pieces.len() / HASH_LENGTH
        {
            return Err(format!(
                "cannot verify saved ownership for {}",
                path.display()
            ));
        }
        if !path.is_absolute()
            || fs::canonicalize(path).as_ref().ok() != Some(path)
            || !Storage::matches_checkpoint(path, info, None)
        {
            return Err(format!(
                "saved download unavailable or resized at {}. Check the files before resuming manually",
                path.display()
            ));
        }
        Ok((path.clone(), OutputMode::Existing))
    }

    fn prepare(
        self,
        args: &DownloadArgs,
        info_hash: &str,
        paths: &StatePaths,
    ) -> Result<DownloadSession, String> {
        let saved = load(&paths.json);
        let (selected, mode) = self.output(args, &saved, info_hash)?;
        let Self {
            bytes,
            torrent,
            total_length,
        } = self;
        let dest = selected.as_path();
        match mode {
            OutputMode::Exclusive => fs::create_dir_all(dest),
            OutputMode::Manual if !dest.is_dir() => fs::create_dir(dest),
            _ => Ok(()),
        }
        .map_err(|e| format!("cannot create destination {}: {e}", dest.display()))?;
        let destination = fs::canonicalize(dest)
            .map_err(|error| format!("cannot resolve destination {}: {error}", dest.display()))?;
        let output_path = Storage::root(&destination, &torrent.info);
        let pieces = DownloadTask::piece_hashes(&torrent.info);
        let piece_count = pieces.len();
        let pending = paths.json.with_extension("recheck");
        let interrupted = pending
            .try_exists()
            .map_err(|error| format!("{}: {error}", pending.display()))?;
        let resumed = matches!(&saved, Ok(Some(state)) if state.info_hash == info_hash && state.destination == destination);
        let checkpoint = match &saved {
            Ok(Some(state)) if state.status != Status::Downloading => fs::metadata(&paths.json)
                .and_then(|file| file.modified())
                .ok(),
            _ => None,
        };
        let previous_id = saved
            .as_ref()
            .ok()
            .and_then(Option::as_ref)
            .and_then(|s| s.output_id.clone());
        let was_complete = matches!(&saved, Ok(Some(state)) if state.status == Status::Completed);
        let legacy_reopen = mode == OutputMode::Existing && previous_id.is_none();
        let resume = plan_resume(
            saved,
            &Expected {
                info_hash,
                destination: &destination,
                piece_count,
            },
            Storage::matches_checkpoint(dest, &torrent.info, checkpoint),
            args.recheck || interrupted || legacy_reopen,
        );
        let rechecking = resume == ResumePlan::Recheck;
        if rechecking && !interrupted {
            File::create_new(&pending)
                .map_err(|error| format!("{}: {error}", pending.display()))?;
        }
        magnet_cache::store(&paths.torrent, &bytes)?;

        let mut storage = Storage::open(dest, &torrent.info, mode).map_err(|error| {
            if mode == OutputMode::Exclusive && error.kind() == std::io::ErrorKind::AlreadyExists {
                format!(
                    "{}: output occupied, choose a different --dest",
                    output_path.display()
                )
            } else {
                format!("{}: {error}", output_path.display())
            }
        })?;

        let output_id = storage
            .output_id()
            .map_err(|e| format!("{}: {e}", output_path.display()))?;
        let replaced = previous_id.is_some_and(|previous| previous != output_id);
        if mode == OutputMode::Existing && replaced {
            return Err(format!(
                "saved output was replaced at {}. Check the files before resuming manually",
                output_path.display()
            ));
        }
        let have = match resume {
            ResumePlan::Trust(_) if replaced => recheck(&mut storage, &pieces),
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

        if mode == OutputMode::Existing && (was_complete || legacy_reopen) && !have.is_completed() {
            return Err(format!(
                "cannot verify the saved files at {}. Inspect them before resuming with download --recheck",
                output_path.display()
            ));
        }

        let state = TorrentState {
            output_id: Some(output_id),
            version: STATE_VERSION,
            info_hash: info_hash.to_string(),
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
            error: None,
        };
        if rechecking || mode == OutputMode::Exclusive {
            save_atomic(&state, paths)
                .map_err(|error| format!("{}: {error}", paths.json.display()))?;
        }
        storage.commit_reservation();
        if rechecking {
            fs::remove_file(&pending).map_err(|error| format!("{}: {error}", pending.display()))?;
        }
        Ok(DownloadSession {
            torrent,
            total_length,
            output_path,
            storage,
            pieces,
            have,
            resumed,
            recorder: StateRecorder::new(state, paths.clone(), STATE_WRITE_INTERVAL),
        })
    }

    fn from_bytes(bytes: Vec<u8>) -> Result<Self, String> {
        let torrent = DownloadTask::parse_file(bytes.clone())?;
        let total_length = DownloadTask::validated_length(&torrent.info)?;
        Ok(Self {
            bytes,
            torrent,
            total_length,
        })
    }
}

impl DownloadTask {
    pub fn describe(path: &Path) -> Result<(String, String), String> {
        Self::read_source(path).map(|source| source.identity())
    }

    fn read_torrent(path: &Path) -> Result<Metainfo, String> {
        let bytes = fs::read(path).map_err(|error| format!("{}: {error}", path.display()))?;
        Metainfo::from_bytes(bytes).map_err(|error| format!("{}: {error}", path.display()))
    }

    fn piece_hashes(info: &Info) -> Vec<String> {
        info.pieces
            .as_chunks::<HASH_LENGTH>()
            .0
            .iter()
            .map(|chunk| percent_encode(chunk))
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
}

fn started(state: &TorrentState, outcome: Startup) -> Started {
    Started {
        outcome,
        name: state.name.clone(),
        info_hash: state.info_hash.clone(),
        destination: state.destination.clone(),
        pid: std::process::id(),
    }
}

impl RunningDownload {
    pub fn startup(&self) -> &Started {
        &self.started
    }

    pub fn stop_sender(&self) -> watch::Sender<bool> {
        self.socket.download_stop.clone()
    }

    pub async fn run(self, progress_tx: UnboundedSender<ProgressEvent>) -> Outcome {
        let Self {
            socket,
            stage,
            paths,
            lock: _lock,
            ..
        } = self;
        let mut shutdown = socket.download_stop.subscribe();
        let outcome = match stage {
            DownloadStage::Ready(session) => {
                session.run(progress_tx.clone(), shutdown, false).await
            }
            DownloadStage::Resolving(session) => {
                let MetadataSession {
                    magnet,
                    args,
                    state,
                } = *session;
                run_magnet(state, &magnet, &args, &paths, &progress_tx, &mut shutdown).await
            }
        };
        if outcome == Outcome::Stopped {
            let _ = progress_tx.send(ProgressEvent::Stopped);
        }
        drop(progress_tx);
        socket.finish().await;
        outcome
    }
}

async fn run_magnet(
    mut state: TorrentState,
    magnet: &Magnet,
    args: &DownloadArgs,
    paths: &StatePaths,
    progress_tx: &UnboundedSender<ProgressEvent>,
    shutdown: &mut watch::Receiver<bool>,
) -> Outcome {
    let _ = progress_tx.send(ProgressEvent::Resolving {
        name: state.name.clone(),
    });
    let resolved = {
        let mut fetch = std::pin::pin!(magnet_cache::resolve(
            magnet,
            &paths.torrent,
            |received, total| {
                let _ = progress_tx.send(ProgressEvent::MetadataProgress { received, total });
            }
        ));
        let interval = STATE_WRITE_INTERVAL;
        let mut heartbeat =
            tokio::time::interval_at(tokio::time::Instant::now() + interval, interval);
        loop {
            tokio::select! {
                biased;
                _ = shutdown.wait_for(|&stop| stop) => break None,
                resolved = &mut fetch => break Some(resolved),
                _ = heartbeat.tick() => {
                    state.updated_at = now_rfc3339();
                    if let Err(error) = paths.record_resolution(&state) {
                        tracing::warn!("{error}");
                    }
                }
            }
        }
    };
    let Some(resolved) = resolved else {
        return finish_resolution(state, paths, progress_tx, Outcome::Stopped);
    };
    let prepared = resolved.and_then(Metainfo::from_bytes).and_then(|meta| {
        if sha1(&meta.torrent.info_raw).0 != magnet.info_hash {
            return Err("metainfo does not match the magnet info hash".into());
        }
        let mut session = meta.prepare(args, &state.info_hash, paths)?;
        session.publish_startup(paths)?;
        Ok(session)
    });
    match prepared {
        Ok(session) => {
            session
                .run(progress_tx.clone(), shutdown.clone(), true)
                .await
        }
        Err(error) => finish_resolution(state, paths, progress_tx, Outcome::Failed(error)),
    }
}

fn finish_resolution(
    mut state: TorrentState,
    paths: &StatePaths,
    progress_tx: &UnboundedSender<ProgressEvent>,
    outcome: Outcome,
) -> Outcome {
    if let Outcome::Failed(reason) = &outcome {
        state.error = Some(reason.clone());
    }
    outcome.finish(progress_tx, |status| {
        state.status = status;
        state.updated_at = now_rfc3339();
        paths.record_resolution(&state)
    })
}

impl DownloadSession {
    fn publish_startup(&mut self, paths: &StatePaths) -> Result<Started, String> {
        let status = if self.have.count() == self.pieces.len() {
            Status::Completed
        } else {
            Status::Downloading
        };
        self.recorder.record_startup(&self.have, status)?;
        paths.clear_resolution()?;
        Ok(started(
            self.recorder.state(),
            if status == Status::Completed {
                Startup::Complete
            } else if self.resumed {
                Startup::Resumed
            } else {
                Startup::Started
            },
        ))
    }

    async fn run(
        self,
        progress_tx: UnboundedSender<ProgressEvent>,
        mut shutdown: watch::Receiver<bool>,
        is_magnet: bool,
    ) -> Outcome {
        let Self {
            torrent,
            total_length,
            output_path,
            storage,
            pieces,
            have,
            mut recorder,
            ..
        } = self;
        let layout = PieceLayout::new(torrent.info.piece_length, total_length);
        let already_have = have.count();
        tracing::info!(
            already_have,
            total_pieces = pieces.len(),
            output = %output_path.display(),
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

        let (info_hash, _) = sha1(&torrent.info_raw);

        let peer_id = format!("-RS0001-{}", nanoid!(12));

        let trackers = TrackerTiers::new(
            TrackerRequest::from(info_hash, peer_id.clone(), 6881, left),
            torrent.trackers,
        );
        let trackers = if is_magnet {
            trackers.with_public_discovery()
        } else {
            trackers
        };

        let _ = progress_tx.send(ProgressEvent::TrackerQuery);

        let response = {
            let mut started = std::pin::pin!(trackers.announce());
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
            trackers.announce_terminal(Event::Stopped, 0, left).await;
            return outcome;
        };

        match response {
            Ok(peer_info) => {
                let ip_v4_peers = peer_info.ip_v4_peers();

                let _ = progress_tx.send(ProgressEvent::TrackerPeers {
                    count: ip_v4_peers.len(),
                });

                let mut manager = ConnectionManager::new(
                    Swarm {
                        dialer: Dialer::new(layout, info_hash, peer_id),
                        peers: &ip_v4_peers,
                        tracker_interval: peer_info.interval,
                        trackers: trackers.clone(),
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
                    trackers
                        .announce_terminal(event, downloaded, left - downloaded)
                        .await;
                }
                outcome
            }
            Err(reason) => finish(&mut recorder, Outcome::Failed(reason)),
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
            dest: Some(dest.into()),
            state_dir: None,
            log_file: None,
            recheck: false,
            headless: false,
            detach: false,
            origin: Default::default(),
        };
        DownloadTask::lock(torrent, state_dir.path())
            .map_err(|e| e.to_string())?
            .prepare(&args)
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

    #[tokio::test]
    async fn stopping_resolution_preserves_the_checkpoint_and_uses_the_shared_lock() {
        let dir = tempfile::tempdir().unwrap();
        let torrent_path = dir.path().join("sample.torrent");
        fs::write(&torrent_path, TorrentBytes::default().encode()).unwrap();
        let (_, hash) = DownloadTask::describe(&torrent_path).unwrap();
        let magnet = PathBuf::from(format!("magnet:?xt=urn:btih:{hash}&dn=Pending"));
        let args = DownloadArgs {
            torrent: magnet.clone(),
            dest: Some(dir.path().join("out")),
            state_dir: None,
            log_file: None,
            recheck: false,
            headless: true,
            detach: false,
            origin: Default::default(),
        };
        let paths = StatePaths::new(dir.path(), &hash);
        let checkpoint = b"previous checkpoint";
        fs::write(&paths.json, checkpoint).unwrap();
        let (tx, rx) = tokio::sync::mpsc::unbounded_channel();
        let hub = Arc::new(Hub::spawn(rx));
        let mut events = hub.forward();
        let running = DownloadTask::lock(&magnet, dir.path())
            .unwrap()
            .serve(args, hub)
            .await
            .unwrap();

        assert_eq!(running.startup().outcome, Startup::Resolving);
        assert_eq!(
            load(&paths.resolution).unwrap().unwrap().status,
            Status::Resolving
        );
        assert_eq!(
            DownloadTask::lock(&torrent_path, dir.path())
                .err()
                .unwrap()
                .kind(),
            std::io::ErrorKind::WouldBlock
        );
        running.stop_sender().send_replace(true);
        assert_eq!(running.run(tx).await, Outcome::Stopped);
        assert!(matches!(
            events.recv().await,
            Some(ProgressEvent::Resolving { .. })
        ));
        assert!(matches!(events.recv().await, Some(ProgressEvent::Stopped)));
        assert_eq!(
            load(&paths.resolution).unwrap().unwrap().status,
            Status::Stopped
        );
        assert_eq!(fs::read(paths.json).unwrap(), checkpoint);
        assert!(!dir.path().join("out").exists());
        assert!(DownloadTask::lock(&torrent_path, dir.path()).is_ok());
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
            dest: Some(dir.path().join("out")),
            state_dir: None,
            log_file: None,
            recheck: false,
            headless: true,
            detach: false,
            origin: Default::default(),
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
