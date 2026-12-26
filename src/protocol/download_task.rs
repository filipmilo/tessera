use std::fs::{self, File};
use std::future::Future;
use std::path::{Path, PathBuf};
use std::sync::Arc;
use std::time::{Instant, SystemTime, UNIX_EPOCH};

use super::{
    bencode::Bencode,
    bitfield::Bitfield,
    connection_manager::{ConnectionManager, Dialer, Swarm},
    constants::DEFAULT_LISTEN_PORT,
    control::{SocketGuard, serve},
    hub::Hub,
    listener::Incoming,
    magnet::{Magnet, TorrentSource},
    magnet_cache,
    piece_layout::PieceLayout,
    resume::{Expected, ResumePlan, plan_resume, recheck},
    state::{
        Live, STATE_VERSION, STATE_WRITE_INTERVAL, StatePaths, StateRecorder, Status, TorrentState,
        acquire_lock, load, now_rfc3339, rfc3339, save_atomic,
    },
    storage::{OutputMode, Storage},
    torrent_file::{Info, TorrentFile},
    tracker::{Event, TrackerRequest, Transfer},
    tracker_tiers::TrackerTiers,
    utils::{hex, sha1},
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
    SeedingStopped,
    Failed(String),
}

impl Outcome {
    pub(super) fn finish(
        self,
        progress_tx: &UnboundedSender<ProgressEvent>,
        record: impl FnOnce(Status) -> Result<(), String>,
    ) -> Self {
        let status = match &self {
            Outcome::Completed | Outcome::SeedingStopped => Status::Completed,
            Outcome::Stopped => Status::Stopped,
            Outcome::Failed(_) => Status::Failed,
        };
        let outcome = match record(status) {
            Ok(()) => self,
            Err(error) => Outcome::Failed(match self {
                Outcome::Failed(reason) => format!("{reason}; {error}"),
                Outcome::Completed | Outcome::Stopped | Outcome::SeedingStopped => error,
            }),
        };

        let event = match &outcome {
            Outcome::Completed => Some(ProgressEvent::Completed),
            Outcome::Stopped | Outcome::SeedingStopped => None,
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
    port: u16,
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
    pieces: Vec<[u8; HASH_LENGTH]>,
    have: Bitfield,
    recorder: StateRecorder,
    resumed: bool,
    seed: bool,
}

struct Preparation {
    session: DownloadSession,
    pending_recheck: Option<PathBuf>,
    needs_checkpoint: bool,
}

impl Preparation {
    fn publish(mut self, paths: &StatePaths) -> Result<DownloadSession, String> {
        self.session.record_startup()?;
        let session = self.commit()?;
        paths.clear_resolution()?;
        Ok(session)
    }

    fn commit(mut self) -> Result<DownloadSession, String> {
        self.session.storage.commit_reservation();
        if let Some(pending) = self.pending_recheck {
            fs::remove_file(&pending).map_err(|error| format!("{}: {error}", pending.display()))?;
        }
        Ok(self.session)
    }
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
                hex(&sha1(&meta.torrent.info_raw)),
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
        let port = args.port.unwrap_or(DEFAULT_LISTEN_PORT);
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
                    upload_rate: None,
                    seeding: false,
                    pid: Some(std::process::id()),
                    error: None,
                    verified_at: None,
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
            port,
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
        let prepared = self
            .prepare_cancellable(args, info_hash, paths, &|| false)?
            .ok_or("download preparation stopped")?;
        if prepared.needs_checkpoint {
            save_atomic(prepared.session.recorder.state(), paths)
                .map_err(|error| format!("{}: {error}", paths.json.display()))?;
        }
        prepared.commit()
    }

    fn prepare_cancellable(
        self,
        args: &DownloadArgs,
        info_hash: &str,
        paths: &StatePaths,
        should_stop: &impl Fn() -> bool,
    ) -> Result<Option<Preparation>, String> {
        if should_stop() {
            return Ok(None);
        }
        let saved = load(&paths.json);
        let (selected, mode) = self.output(args, &saved, info_hash)?;
        if should_stop() {
            return Ok(None);
        }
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
        let pending = paths.recheck_marker();
        let interrupted = pending
            .try_exists()
            .map_err(|error| format!("{}: {error}", pending.display()))?;
        let resumed = matches!(&saved, Ok(Some(state)) if state.info_hash == info_hash && state.destination == destination);
        let checkpoint = match &saved {
            Ok(Some(state)) if state.status != Status::Downloading => {
                unchanged_until(state, &paths.json)
            }
            _ => None,
        };
        let previous_id = saved
            .as_ref()
            .ok()
            .and_then(Option::as_ref)
            .and_then(|s| s.output_id.clone());
        let was_complete = matches!(&saved, Ok(Some(state)) if state.status == Status::Completed
            || Bitfield::from_hex(&state.have, piece_count).is_ok_and(|have| have.is_completed()));
        let legacy_reopen = mode == OutputMode::Existing && previous_id.is_none();
        let mut resume = plan_resume(
            saved,
            &Expected {
                info_hash,
                destination: &destination,
                piece_count,
            },
            Storage::matches_checkpoint(dest, &torrent.info, checkpoint),
            args.recheck || interrupted || legacy_reopen,
        );
        if should_stop() {
            return Ok(None);
        }
        if resume == ResumePlan::Recheck && !interrupted {
            File::create_new(&pending)
                .map_err(|error| format!("{}: {error}", pending.display()))?;
        }
        magnet_cache::store(&paths.torrent, &bytes)?;
        if should_stop() {
            return Ok(None);
        }

        let storage = Storage::open(dest, &torrent.info, mode).map_err(|error| {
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
        if replaced && matches!(resume, ResumePlan::Trust(_)) {
            File::create_new(&pending)
                .map_err(|error| format!("{}: {error}", pending.display()))?;
            resume = ResumePlan::Recheck;
        }
        if should_stop() {
            return Ok(None);
        }
        let rechecking = resume == ResumePlan::Recheck;
        let verified_at = match resume {
            ResumePlan::Recheck => Some(SystemTime::now()),
            ResumePlan::Trust(_) => checkpoint,
            ResumePlan::Fresh => None,
        };
        let have = match resume {
            ResumePlan::Recheck => {
                tracing::info!(piece_count, "Rechecking pieces on disk");
                let Some(have) = recheck(&storage, &pieces, should_stop) else {
                    return Ok(None);
                };
                have
            }
            ResumePlan::Fresh => Bitfield::new(piece_count),
            ResumePlan::Trust(indices) => {
                let mut have = Bitfield::new(piece_count);
                indices
                    .into_iter()
                    .for_each(|index| have.set_downloaded(index as usize));
                have
            }
        };
        if should_stop() {
            return Ok(None);
        }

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
            upload_rate: None,
            seeding: false,
            verified_at: verified_at.filter(|_| have.is_completed()).map(rfc3339),
            pid: None,
            error: None,
        };
        Ok(Some(Preparation {
            session: DownloadSession {
                torrent,
                total_length,
                output_path,
                storage,
                pieces,
                have,
                resumed,
                seed: args.seed,
                recorder: StateRecorder::new(state, paths.clone(), STATE_WRITE_INTERVAL),
            },
            pending_recheck: rechecking.then_some(pending),
            needs_checkpoint: rechecking || mode == OutputMode::Exclusive,
        }))
    }

    fn from_bytes(bytes: Vec<u8>) -> Result<Self, String> {
        let torrent = DownloadTask::parse_file(&bytes)?;
        let total_length = torrent.info.validated_length()?;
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

    fn piece_hashes(info: &Info) -> Vec<[u8; HASH_LENGTH]> {
        info.pieces.as_chunks::<HASH_LENGTH>().0.to_vec()
    }

    fn parse_file(file: &[u8]) -> Result<TorrentFile, String> {
        let (decoded_dictionary, _) = Bencode::decode_dict_prefix(file)?;

        TorrentFile::from_dictionary(decoded_dictionary, file)
    }
}

fn unchanged_until(saved: &TorrentState, state_file: &Path) -> Option<SystemTime> {
    match &saved.verified_at {
        Some(verified_at) if saved.status == Status::Completed => {
            Some(humantime::parse_rfc3339(verified_at).unwrap_or(UNIX_EPOCH))
        }
        _ => fs::metadata(state_file)
            .and_then(|file| file.modified())
            .ok(),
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
            lock,
            port,
            ..
        } = self;
        let lock = Arc::new(lock);
        let shutdown = socket.download_stop.subscribe();
        let outcome = match stage {
            DownloadStage::Ready(session) if session.is_complete() && !session.seed => {
                let network = Network::closed(port);
                session
                    .run(progress_tx.clone(), shutdown, false, network)
                    .await
            }
            DownloadStage::Ready(session) => {
                let network = Network::open(port).await;
                session
                    .run(progress_tx.clone(), shutdown, false, network)
                    .await
            }
            DownloadStage::Resolving(session) => {
                let network = Network::open(port).await;
                if let Some(line) = network.event.as_ref().and_then(ProgressEvent::log_line) {
                    tracing::info!("{line}");
                }
                run_magnet(
                    *session,
                    &paths,
                    &progress_tx,
                    shutdown,
                    Arc::clone(&lock),
                    network,
                )
                .await
            }
        };
        let stopped = match outcome {
            Outcome::Stopped => Some(ProgressEvent::Stopped),
            Outcome::SeedingStopped => Some(ProgressEvent::SeedingStopped),
            Outcome::Completed | Outcome::Failed(_) => None,
        };
        if let Some(event) = stopped {
            let _ = progress_tx.send(event);
        }
        drop(progress_tx);
        socket.finish().await;
        outcome
    }
}

struct Network {
    incoming: Incoming,
    event: Option<ProgressEvent>,
}

impl Network {
    fn closed(port: u16) -> Self {
        Self {
            incoming: Incoming::closed(port),
            event: None,
        }
    }

    async fn open(port: u16) -> Self {
        let (incoming, event) = Incoming::open(port).await;
        Self {
            incoming,
            event: Some(event),
        }
    }
}

async fn run_magnet(
    metadata: MetadataSession,
    paths: &StatePaths,
    progress_tx: &UnboundedSender<ProgressEvent>,
    mut shutdown: watch::Receiver<bool>,
    lock: Arc<File>,
    network: Network,
) -> Outcome {
    let MetadataSession {
        magnet,
        args,
        mut state,
    } = metadata;
    let _ = progress_tx.send(ProgressEvent::Resolving {
        name: state.name.clone(),
    });

    let worker_shutdown = shutdown.clone();
    let worker_paths = paths.clone();
    let info_hash = state.info_hash.clone();
    let preparation_lock = Arc::clone(&lock);
    let preparation = async {
        let resolved = tokio::select! {
            biased;
            _ = shutdown.wait_for(|&stop| stop) => return Ok(None),
            resolved = magnet_cache::resolve(
                &magnet,
                &paths.torrent,
                network.incoming.port,
                |received, total| {
                    let _ = progress_tx.send(ProgressEvent::MetadataProgress { received, total });
                }
            ) => resolved?,
        };
        prepare_on_disk(preparation_lock, move || {
            let should_stop =
                || *worker_shutdown.borrow() || worker_shutdown.has_changed().is_err();
            if should_stop() {
                return Ok(None);
            }
            let meta = Metainfo::from_bytes(resolved)?;
            if sha1(&meta.torrent.info_raw) != magnet.info_hash {
                return Err("metainfo does not match the magnet info hash".into());
            }
            meta.prepare_cancellable(&args, &info_hash, &worker_paths, &should_stop)
        })
        .await?
    };
    let prepared = while_resolving(&mut state, paths, preparation).await;
    if *shutdown.borrow() {
        return finish_resolution(state, paths, progress_tx, Outcome::Stopped);
    }

    match prepared {
        Ok(Some(prepared)) => {
            let worker_paths = paths.clone();
            let worker_shutdown = shutdown.clone();
            let session = prepare_on_disk(lock, move || {
                if *worker_shutdown.borrow() {
                    return Ok(None);
                }
                prepared.publish(&worker_paths).map(Some)
            })
            .await
            .and_then(|result| result);
            match session {
                Ok(Some(session)) => {
                    session
                        .run(progress_tx.clone(), shutdown, true, network)
                        .await
                }
                Ok(None) => finish_resolution(state, paths, progress_tx, Outcome::Stopped),
                Err(error) => finish_resolution(state, paths, progress_tx, Outcome::Failed(error)),
            }
        }
        Ok(None) => finish_resolution(state, paths, progress_tx, Outcome::Stopped),
        Err(error) => finish_resolution(state, paths, progress_tx, Outcome::Failed(error)),
    }
}

async fn prepare_on_disk<T: Send + 'static>(
    lock: Arc<File>,
    prepare: impl FnOnce() -> T + Send + 'static,
) -> Result<T, String> {
    tokio::task::spawn_blocking(move || (prepare(), lock))
        .await
        .map(|(prepared, _lock)| prepared)
        .map_err(|error| format!("download preparation failed: {error}"))
}

async fn while_resolving<T>(
    state: &mut TorrentState,
    paths: &StatePaths,
    preparation: impl Future<Output = T>,
) -> T {
    let mut preparation = std::pin::pin!(preparation);
    let interval = STATE_WRITE_INTERVAL;
    let mut heartbeat = tokio::time::interval_at(tokio::time::Instant::now() + interval, interval);
    loop {
        tokio::select! {
            biased;
            prepared = &mut preparation => return prepared,
            _ = heartbeat.tick() => {
                state.updated_at = now_rfc3339();
                if let Err(error) = paths.record_resolution(state) {
                    tracing::warn!("{error}");
                }
            }
        }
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
        let started = self.record_startup()?;
        paths.clear_resolution()?;
        Ok(started)
    }

    fn record_startup(&mut self) -> Result<Started, String> {
        let status = if self.have.count() == self.pieces.len() {
            Status::Completed
        } else {
            Status::Downloading
        };
        let seeding = self.seed && status == Status::Completed;
        let live = Live {
            seeding,
            ..Live::default()
        };
        self.recorder.record_startup(&self.have, status, live)?;
        Ok(started(
            self.recorder.state(),
            if seeding {
                Startup::Seeding
            } else if status == Status::Completed {
                Startup::Complete
            } else if self.resumed {
                Startup::Resumed
            } else {
                Startup::Started
            },
        ))
    }

    fn is_complete(&self) -> bool {
        self.have.count() == self.pieces.len()
    }

    async fn run(
        self,
        progress_tx: UnboundedSender<ProgressEvent>,
        shutdown: watch::Receiver<bool>,
        is_magnet: bool,
        network: Network,
    ) -> Outcome {
        let Self {
            torrent,
            total_length,
            output_path,
            storage,
            pieces,
            have,
            mut recorder,
            seed,
            ..
        } = self;
        let layout = PieceLayout::new(torrent.info.piece_length, total_length);
        let already_have = have.count();
        tracing::info!(
            already_have,
            total_pieces = pieces.len(),
            output = %output_path.display(),
            private = torrent.info.private,
            "Starting download"
        );
        let _ = progress_tx.send(ProgressEvent::Started {
            total_pieces: pieces.len(),
            piece_length: torrent.info.piece_length,
            output_path: output_path.display().to_string(),
            already_have,
        });
        let Network { incoming, event } = network;
        if let Some(event) = event {
            let _ = progress_tx.send(event);
        }

        if already_have == pieces.len() && !seed {
            return Outcome::Completed.finish(&progress_tx, |status| {
                recorder.record(&have, status, Live::default(), Instant::now())
            });
        }

        if already_have < pieces.len() {
            let _ = recorder.record(&have, Status::Downloading, Live::default(), Instant::now());
        }
        let left = total_length
            - have
                .get_available_pieces()
                .into_iter()
                .map(|index| layout.piece_size(index) as u64)
                .sum::<u64>();

        let info_hash = sha1(&torrent.info_raw);

        let peer_id = format!("-RS0001-{}", nanoid!(12));

        let trackers = TrackerTiers::new(
            TrackerRequest::from(info_hash, peer_id.clone(), incoming.port),
            torrent.trackers,
        );
        let trackers = if is_magnet {
            trackers.with_public_discovery()
        } else {
            trackers
        };

        let _ = progress_tx.send(ProgressEvent::TrackerQuery);
        let starting = Transfer::starting(left);

        let mut manager = ConnectionManager::new(
            Swarm {
                dialer: Dialer::new(layout, info_hash, peer_id),
                trackers: trackers.clone(),
                transfer: starting,
            },
            pieces,
            storage,
            progress_tx,
            have,
            recorder,
            shutdown,
        );
        if seed {
            manager.keep_seeding();
        }
        if let Some(listener) = incoming.socket {
            manager.listen(listener);
        }
        let outcome = manager.download().await;
        let transfer = manager.transfer();
        drop(manager);
        let event = match outcome {
            Outcome::Completed => Event::Completed,
            Outcome::Stopped | Outcome::SeedingStopped | Outcome::Failed(_) => Event::Stopped,
        };
        trackers.announce_terminal(event, transfer).await;
        outcome
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    const PIECE_LENGTH: u64 = 16_384;

    struct TorrentBytes {
        announce: String,
        name: &'static str,
        piece_length: u64,
        length: Option<u64>,
        files: bool,
        hash_bytes: usize,
    }

    impl Default for TorrentBytes {
        fn default() -> Self {
            Self {
                announce: "url".into(),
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
                "d8:announce{}:{}4:infod{files}{length}4:name{}:{}12:piece lengthi{}e6:pieces{}:",
                self.announce.len(),
                self.announce,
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
        prepare_with_state(torrent, dest, state_dir.path())
    }

    fn prepare_with_state(
        torrent: &Path,
        dest: &Path,
        state_dir: &Path,
    ) -> Result<PreparedDownload, String> {
        let args = DownloadArgs {
            torrent: torrent.into(),
            dest: Some(dest.into()),
            state_dir: None,
            log_file: None,
            recheck: false,
            port: None,
            seed: false,
            headless: false,
            detach: false,
            origin: Default::default(),
        };
        DownloadTask::lock(torrent, state_dir)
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

    struct RunningSession {
        dir: tempfile::TempDir,
        stop: watch::Sender<bool>,
        events: tokio::sync::mpsc::UnboundedReceiver<ProgressEvent>,
        task: tokio::task::JoinHandle<Outcome>,
    }

    impl RunningSession {
        fn start(announce: String) -> Self {
            let dir = tempfile::tempdir().unwrap();
            let torrent = dir.path().join("sample.torrent");
            let bytes = TorrentBytes {
                announce,
                ..TorrentBytes::default()
            };
            fs::write(&torrent, bytes.encode()).unwrap();
            let PreparedDownload { session, _lock } =
                prepare_with_state(&torrent, &dir.path().join("out"), dir.path()).unwrap();
            let (stop, shutdown) = watch::channel(false);
            let (progress_tx, events) = tokio::sync::mpsc::unbounded_channel();
            let task = tokio::spawn(async move {
                let _lock = _lock;
                let network = Network::closed(DEFAULT_LISTEN_PORT);
                session.run(progress_tx, shutdown, false, network).await
            });
            Self {
                dir,
                stop,
                events,
                task,
            }
        }

        fn saved_status(&self) -> Status {
            let (_, info_hash) =
                DownloadTask::describe(&self.dir.path().join("sample.torrent")).unwrap();
            load(&StatePaths::new(self.dir.path(), &info_hash).json)
                .unwrap()
                .unwrap()
                .status
        }

        async fn finish(&mut self) -> Outcome {
            tokio::time::timeout(std::time::Duration::from_secs(5), &mut self.task)
                .await
                .expect("the download did not end promptly")
                .unwrap()
        }
    }

    async fn silent_tracker() -> (tokio::net::TcpListener, String) {
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let url = format!("http://{}/announce", listener.local_addr().unwrap());
        (listener, url)
    }

    async fn request_line(listener: &tokio::net::TcpListener) -> (String, tokio::net::TcpStream) {
        use tokio::io::AsyncReadExt;

        let (mut stream, _) =
            tokio::time::timeout(std::time::Duration::from_secs(5), listener.accept())
                .await
                .expect("the tracker was not asked")
                .unwrap();
        let mut buffer = [0; 4096];
        let length = stream.read(&mut buffer).await.unwrap();
        (
            String::from_utf8_lossy(&buffer[..length]).into_owned(),
            stream,
        )
    }

    #[tokio::test]
    async fn stopping_a_hung_first_announce_records_stopped_and_tells_the_tracker() {
        let (tracker, url) = silent_tracker().await;
        let mut running = RunningSession::start(url);
        let (first, _hung) = request_line(&tracker).await;
        assert!(first.contains("event=started"), "{first}");

        running.stop.send_replace(true);
        let (last, stream) = request_line(&tracker).await;
        drop(stream);

        assert!(last.contains("event=stopped"), "{last}");
        assert_eq!(running.finish().await, Outcome::Stopped);
        assert_eq!(running.saved_status(), Status::Stopped);
    }

    #[tokio::test]
    async fn stopping_while_waiting_to_retry_is_prompt() {
        let mut running = RunningSession::start("http://127.0.0.1:1/announce".into());
        loop {
            match running.events.recv().await.unwrap() {
                ProgressEvent::AnnounceFailed { retry_in_secs, .. } => {
                    assert_eq!(retry_in_secs, 10);
                    break;
                }
                ProgressEvent::Failed { reason } => panic!("{reason}"),
                _ => {}
            }
        }

        running.stop.send_replace(true);

        assert_eq!(running.finish().await, Outcome::Stopped);
        assert_eq!(running.saved_status(), Status::Stopped);
    }

    #[tokio::test]
    async fn a_torrent_without_a_supported_tracker_fails() {
        let mut running = RunningSession::start("ws://tracker/announce".into());

        let outcome = running.finish().await;

        assert!(
            matches!(&outcome, Outcome::Failed(reason) if reason.contains("no supported tracker")),
            "{outcome:?}"
        );
    }

    #[tokio::test]
    async fn the_tracker_is_told_the_port_that_is_really_listening() {
        let (tracker, url) = silent_tracker().await;
        let dir = tempfile::tempdir().unwrap();
        let torrent = dir.path().join("sample.torrent");
        let bytes = TorrentBytes {
            announce: url,
            ..TorrentBytes::default()
        };
        fs::write(&torrent, bytes.encode()).unwrap();
        let args = DownloadArgs {
            dest: Some(dir.path().join("out")),
            port: Some(0),
            ..Default::default()
        };
        let (_, hub_events) = tokio::sync::mpsc::unbounded_channel();
        let hub = Arc::new(Hub::spawn(hub_events));
        let running = DownloadTask::lock(&torrent, dir.path())
            .unwrap()
            .serve(args, hub)
            .await
            .unwrap();
        let stop = running.stop_sender();
        let (tx, mut events) = tokio::sync::mpsc::unbounded_channel();
        let download = tokio::spawn(running.run(tx));

        assert!(matches!(
            events.recv().await,
            Some(ProgressEvent::Started { .. })
        ));
        let Some(ProgressEvent::Listening {
            port,
            instead_of: None,
        }) = events.recv().await
        else {
            panic!("expected to be listening");
        };
        let (request, _stream) = request_line(&tracker).await;

        assert!(request.contains(&format!("&port={port}&")), "{request}");
        assert!(
            tokio::net::TcpStream::connect(("127.0.0.1", port))
                .await
                .is_ok()
        );
        stop.send_replace(true);
        drop(request_line(&tracker).await);
        assert_eq!(download.await.unwrap(), Outcome::Stopped);
    }

    #[tokio::test]
    async fn the_dashboard_keeps_the_listening_line_of_a_real_download() {
        let (tracker, url) = silent_tracker().await;
        let dir = tempfile::tempdir().unwrap();
        let torrent = dir.path().join("sample.torrent");
        let bytes = TorrentBytes {
            announce: url,
            ..TorrentBytes::default()
        };
        fs::write(&torrent, bytes.encode()).unwrap();
        let args = DownloadArgs {
            dest: Some(dir.path().join("out")),
            port: Some(0),
            ..Default::default()
        };
        let (_, hub_events) = tokio::sync::mpsc::unbounded_channel();
        let running = DownloadTask::lock(&torrent, dir.path())
            .unwrap()
            .serve(args, Arc::new(Hub::spawn(hub_events)))
            .await
            .unwrap();
        let stop = running.stop_sender();
        let (tx, events) = tokio::sync::mpsc::unbounded_channel();
        let download = tokio::spawn(running.run(tx));
        let _hung = request_line(&tracker).await;
        let now = Instant::now();
        let mut app = crate::tui::app::App::new(events, now);

        app.apply_pending_events(now);

        let mut terminal =
            ratatui::Terminal::new(ratatui::backend::TestBackend::new(100, 30)).unwrap();
        terminal
            .draw(|frame| crate::tui::app::render(frame, &app, now))
            .unwrap();
        let screen: String = terminal
            .backend()
            .buffer()
            .content()
            .iter()
            .map(|cell| cell.symbol())
            .collect();
        assert!(screen.contains("Listening for peers on port"), "{screen}");
        stop.send_replace(true);
        drop(request_line(&tracker).await);
        assert_eq!(download.await.unwrap(), Outcome::Stopped);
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
            port: None,
            seed: false,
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

    #[tokio::test(start_paused = true)]
    async fn resolution_heartbeat_continues_until_a_stopped_disk_worker_drains() {
        let dir = tempfile::tempdir().unwrap();
        let paths = StatePaths::new(dir.path(), "test");
        let old = b"previous checkpoint";
        fs::write(&paths.json, old).unwrap();
        let lock = Arc::new(acquire_lock(&paths.lock).unwrap());
        let (stop_tx, stop_rx) = watch::channel(false);
        let (ready_tx, ready_rx) = tokio::sync::oneshot::channel();
        let (release_tx, release_rx) = std::sync::mpsc::channel();
        let (progress_tx, _progress_rx) = tokio::sync::mpsc::unbounded_channel();
        let task_paths = paths.clone();
        let mut state = TorrentState {
            version: STATE_VERSION,
            info_hash: "test".into(),
            name: "pending".into(),
            destination: dir.path().into(),
            total_length: 0,
            piece_length: 0,
            piece_count: 0,
            have: String::new(),
            status: Status::Resolving,
            updated_at: "2000-01-01T00:00:00Z".into(),
            download_rate: None,
            peers_live: None,
            upload_rate: None,
            seeding: false,
            pid: Some(std::process::id()),
            output_id: None,
            error: None,
            verified_at: None,
        };
        paths.record_resolution(&state).unwrap();

        let task = tokio::spawn(async move {
            let stopped = while_resolving(
                &mut state,
                &task_paths,
                prepare_on_disk(lock, move || {
                    ready_tx.send(()).unwrap();
                    release_rx
                        .recv_timeout(std::time::Duration::from_secs(5))
                        .unwrap();
                    *stop_rx.borrow()
                }),
            )
            .await
            .unwrap();
            assert!(stopped);
            finish_resolution(state, &task_paths, &progress_tx, Outcome::Stopped)
        });
        ready_rx.await.unwrap();
        tokio::time::advance(STATE_WRITE_INTERVAL * 4).await;
        tokio::task::yield_now().await;
        let heartbeat = load(&paths.resolution).unwrap().unwrap();
        assert_eq!(heartbeat.status, Status::Resolving);
        assert_ne!(heartbeat.updated_at, "2000-01-01T00:00:00Z");
        assert_eq!(fs::read(&paths.json).unwrap(), old);

        stop_tx.send_replace(true);
        assert!(!task.is_finished());
        assert_eq!(
            acquire_lock(&paths.lock).unwrap_err().kind(),
            std::io::ErrorKind::WouldBlock
        );
        tokio::time::advance(STATE_WRITE_INTERVAL).await;
        tokio::task::yield_now().await;
        let draining = load(&paths.resolution).unwrap().unwrap();
        assert_eq!(draining.status, Status::Resolving);
        assert_ne!(draining.updated_at, heartbeat.updated_at);

        release_tx.send(()).unwrap();
        assert_eq!(task.await.unwrap(), Outcome::Stopped);
        assert_eq!(
            load(&paths.resolution).unwrap().unwrap().status,
            Status::Stopped
        );
        assert_eq!(fs::read(&paths.json).unwrap(), old);
        assert!(acquire_lock(&paths.lock).is_ok());
    }

    #[test]
    fn cancelling_a_recheck_preserves_the_checkpoint_and_marks_it_for_verification() {
        let dir = tempfile::tempdir().unwrap();
        let torrent_path = dir.path().join("sample.torrent");
        let args = DownloadArgs {
            torrent: torrent_path.clone(),
            dest: Some(dir.path().join("out")),
            state_dir: None,
            log_file: None,
            recheck: true,
            port: None,
            seed: false,
            headless: true,
            detach: false,
            origin: Default::default(),
        };
        let bytes = TorrentBytes::default().encode();
        fs::write(&torrent_path, &bytes).unwrap();
        let mut initial = DownloadTask::lock(&torrent_path, dir.path())
            .unwrap()
            .prepare(&args)
            .unwrap();
        let mut have = Bitfield::new(3);
        (0..3).for_each(|index| have.set_downloaded(index));
        initial
            .session
            .recorder
            .record_startup(&have, Status::Completed, Live::default())
            .unwrap();
        let output = initial.session.output_path.clone();
        drop(initial);
        let (_, info_hash) = DownloadTask::describe(&torrent_path).unwrap();
        let paths = StatePaths::new(dir.path(), &info_hash);
        let checkpoint = fs::read(&paths.json).unwrap();
        let pending = paths.json.with_extension("recheck");
        let lock = acquire_lock(&paths.lock).unwrap();
        let prepared = Metainfo::from_bytes(bytes)
            .unwrap()
            .prepare_cancellable(&args, &info_hash, &paths, &|| pending.exists())
            .unwrap();
        assert!(prepared.is_none());
        assert!(pending.exists());
        assert_eq!(fs::read(&paths.json).unwrap(), checkpoint);
        assert!(output.is_file());
        drop(lock);

        let resumed = DownloadTask::lock(&torrent_path, dir.path())
            .unwrap()
            .prepare(&DownloadArgs {
                recheck: false,
                port: None,
                ..args
            })
            .unwrap();
        assert_eq!(resumed.session.have.count(), 0);
        assert!(!pending.exists());
    }

    #[test]
    #[ignore = "requires VERIFY_TORRENT and VERIFY_DEST for a completed download"]
    fn rehash_downloaded_torrent() {
        let torrent_path = PathBuf::from(std::env::var_os("VERIFY_TORRENT").unwrap());
        let dest = PathBuf::from(std::env::var_os("VERIFY_DEST").unwrap());
        let torrent = DownloadTask::parse_file(&std::fs::read(torrent_path).unwrap()).unwrap();
        torrent.info.validated_length().unwrap();

        assert!(
            Storage::files_match(&dest, &torrent.info),
            "downloaded files are missing or have the wrong length"
        );
        let storage = Storage::create(&dest, &torrent.info).unwrap();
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
                let actual = sha1(&piece);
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
            port: None,
            seed: false,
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
            .record_startup(&old, Status::Completed, Live::default())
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

    fn seeding() -> Live {
        Live {
            seeding: true,
            ..Live::default()
        }
    }

    fn restart_after_seeding(
        while_seeding: impl FnOnce(&Path),
        before_restart: impl FnOnce(&Path),
    ) -> (usize, Option<String>, Option<String>) {
        let dir = tempfile::tempdir().unwrap();
        let args = DownloadArgs {
            torrent: dir.path().join("sample.torrent"),
            dest: Some(dir.path().join("out")),
            state_dir: None,
            log_file: None,
            recheck: false,
            port: None,
            seed: true,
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
        let mut session = prepare().session;
        let mut have = Bitfield::new(3);
        (0..3).for_each(|index| have.set_downloaded(index));
        session
            .recorder
            .record_startup(&have, Status::Completed, seeding())
            .unwrap();
        let first_completed = session.recorder.state().verified_at.clone();
        while_seeding(&session.output_path);
        session
            .recorder
            .record(
                &have,
                Status::Completed,
                seeding(),
                Instant::now() + STATE_WRITE_INTERVAL,
            )
            .unwrap();
        session
            .recorder
            .record(&have, Status::Completed, Live::default(), Instant::now())
            .unwrap();
        drop(session);
        let (_, info_hash) = DownloadTask::describe(&args.torrent).unwrap();
        before_restart(&StatePaths::new(dir.path(), &info_hash).json);
        let resumed = prepare().session;

        (
            resumed.have.count(),
            first_completed,
            resumed.recorder.state().verified_at.clone(),
        )
    }

    fn let_file_timestamps_advance() {
        std::thread::sleep(std::time::Duration::from_millis(50));
    }

    #[test]
    fn a_same_size_edit_made_while_seeding_is_caught_on_restart() {
        let (trusted, _, verified_at) = restart_after_seeding(
            |output| {
                let_file_timestamps_advance();
                let file = File::options().write(true).open(output).unwrap();
                std::os::unix::fs::FileExt::write_all_at(&file, b"edit", 100).unwrap();
                let_file_timestamps_advance();
            },
            |_| {},
        );

        assert_eq!(trusted, 0);
        assert_eq!(verified_at, None);
    }

    #[test]
    fn an_untouched_seeded_file_is_not_rechecked() {
        let (trusted, first_completed, verified_at) = restart_after_seeding(|_| {}, |_| {});

        assert_eq!(trusted, 3);
        assert!(first_completed.is_some());
        assert_eq!(verified_at, first_completed);
    }

    #[test]
    fn a_state_saved_without_a_verification_time_is_trusted_by_its_own_age() {
        let (trusted, first_completed, verified_at) = restart_after_seeding(
            |_| {},
            |state_file| {
                let mut state = load(state_file).unwrap().unwrap();
                state.verified_at = None;
                fs::write(state_file, serde_json::to_vec(&state).unwrap()).unwrap();
            },
        );

        assert_eq!(trusted, 3);
        assert!(verified_at > first_completed);
    }

    #[test]
    fn an_unreadable_verification_time_forces_a_recheck() {
        let (trusted, ..) = restart_after_seeding(
            |_| {},
            |state_file| {
                let mut state = load(state_file).unwrap().unwrap();
                state.verified_at = Some("yesterday-ish".into());
                fs::write(state_file, serde_json::to_vec(&state).unwrap()).unwrap();
            },
        );

        assert_eq!(trusted, 0);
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
