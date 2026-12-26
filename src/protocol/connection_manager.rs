use std::cmp::Reverse;
use std::collections::{HashMap, HashSet};
use std::io;
use std::net::{IpAddr, SocketAddr};
use std::sync::Arc;
use std::sync::atomic::Ordering;
use std::time::{Duration, Instant};

use tokio::{
    net::{TcpListener, TcpStream},
    sync::{mpsc, watch},
    task::{JoinError, JoinSet},
    time,
};

use crate::{
    protocol::piece_selection::PieceSelection,
    tui::{PeerRow, ProgressEvent, stats::Throughput},
};

use super::bitfield::Bitfield;
use super::{
    choker::{PeerSnapshot, peers_to_unchoke},
    connection::{
        BlockReader, Connection, ConnectionHandle, ConnectionMessage, QueuedPiece, Share, Source,
    },
    constants::{
        ANNOUNCE_RETRY_BASE_DELAY, ANNOUNCE_RETRY_MAX_DELAY, CROSSING_DIAL_WINDOW,
        END_GAME_BYTE_BUDGET, END_GAME_MAX_OWNERS, END_GAME_MIN_OWNERS, END_GAME_PIECE_THRESHOLD,
        FAREWELL_TIMEOUT, MAX_BAD_PIECES, MIN_ANNOUNCE_GAP, PEER_FLOOR, REQUEST_WINDOW_BYTES,
        ROSTER_CAP, TARGET_LIVE_PEERS,
    },
    download_task::Outcome,
    listener::accept_peers,
    peer_roster::Roster,
    piece_layout::PieceLayout,
    state::{Live, STATE_WRITE_INTERVAL, StateRecorder, Status},
    storage::Storage,
    tracker::{Peer, PeerInfo, Transfer},
    tracker_tiers::{AnnounceFailure, TrackerTiers},
    utils::{hex, sha1},
};

#[derive(Debug, Clone)]
pub(super) struct Dialer {
    layout: PieceLayout,
    raw_info_hash: [u8; 20],
    peer_id: [u8; 20],
}

impl Dialer {
    pub(super) fn new(layout: PieceLayout, raw_info_hash: [u8; 20], peer_id: String) -> Self {
        Self {
            layout,
            raw_info_hash,
            peer_id: std::array::from_fn(|index| {
                peer_id.as_bytes().get(index).copied().unwrap_or_default()
            }),
        }
    }

    pub(super) async fn answer(
        self,
        stream: TcpStream,
        peer: Peer,
        tx: mpsc::Sender<ManagerMessage>,
        share: Share,
    ) {
        let accepted = Connection::accept(
            stream,
            self.layout,
            &self.raw_info_hash,
            &self.peer_id,
            peer,
            tx.clone(),
            share,
        )
        .await;

        match accepted {
            Ok(Some((mut conn, handle))) => {
                let incoming = ManagerMessage::Incoming(peer, handle);

                if tx.send(incoming).await.is_ok() && conn.admitted().await {
                    tokio::spawn(async move { conn.serve().await });
                }
            }
            Ok(None) => tracing::debug!("Refused our own connection"),
            Err(error) => {
                tracing::debug!("Incoming peer {} -> Failure ({error})", peer.address());
            }
        }
    }

    fn dial(&self, peer: Peer, tx: mpsc::Sender<ManagerMessage>, share: Share) {
        let dialer = self.clone();

        tokio::spawn(async move {
            let address = peer.address();

            match Connection::initialize(
                dialer.layout,
                &dialer.raw_info_hash,
                &dialer.peer_id,
                peer,
                tx.clone(),
                share,
            )
            .await
            {
                Ok((_, handle)) if handle.remote_id == Some(dialer.peer_id) => {
                    let _ = tx.send(ManagerMessage::DialledSelf(address)).await;
                }
                Ok((mut conn, handle)) => {
                    let connected = ManagerMessage::Connected(address, handle);

                    if tx.send(connected).await.is_ok() {
                        conn.serve().await;
                    }
                }
                Err(error) => {
                    tracing::info!("Peer: {} -> Failure ({})", address, error);

                    let _ = tx.send(ManagerMessage::ConnectionFailed(address)).await;
                }
            }
        });
    }
}

fn end_game_owner_cap(piece_size: usize) -> usize {
    (END_GAME_BYTE_BUDGET / piece_size.max(1)).clamp(END_GAME_MIN_OWNERS, END_GAME_MAX_OWNERS)
}

fn host_of(address: &str) -> Option<IpAddr> {
    address
        .parse::<SocketAddr>()
        .ok()
        .map(|address| address.ip())
}

fn widened_gap(gap: Duration, interval: Duration) -> Duration {
    gap.saturating_mul(2).min(interval.max(MIN_ANNOUNCE_GAP))
}

#[derive(Clone, Copy)]
enum AnnounceTrigger {
    PeerShortage,
    TrackerInterval,
}

impl AnnounceTrigger {
    fn gap_after_nobody_new(self, gap: Duration, interval: Duration) -> Duration {
        match self {
            Self::PeerShortage => widened_gap(gap, interval),
            Self::TrackerInterval => MIN_ANNOUNCE_GAP,
        }
    }
}

pub enum ManagerMessage {
    Announced(Vec<Peer>),
    AnnounceFailed {
        failure: AnnounceFailure,
        retry_in: Duration,
    },
    PeersDiscovered(Vec<Peer>),
    Handshaking(String),
    Connected(String, ConnectionHandle),
    ConnectionFailed(String),
    DialledSelf(String),
    Incoming(Peer, ConnectionHandle),
    Disconnected(Source),
    DataUnreadable {
        reason: String,
        is_truncated: bool,
    },
    PieceRecieved(Source, u32, Vec<u8>),
    PieceAvailable(Source, u32),
    BitfieldReceived(Source, Bitfield),
    ChokeState(Source, bool),
    InterestChanged(Source, bool),
    QueueRunningLow,
}

impl ManagerMessage {
    fn source(&self) -> Option<&Source> {
        match self {
            Self::Disconnected(source)
            | Self::PieceRecieved(source, ..)
            | Self::PieceAvailable(source, _)
            | Self::BitfieldReceived(source, _)
            | Self::ChokeState(source, _)
            | Self::InterestChanged(source, _) => Some(source),
            _ => None,
        }
    }
}

type PieceWriter = Arc<dyn Fn(u32, &[u8]) -> io::Result<()> + Send + Sync>;
const MAX_PENDING_PIECES: usize = 8;
const MAX_PENDING_BYTES: usize = 64 * 1024 * 1024;

struct FinishedTask {
    index: u32,
    verdict: Verdict,
}

enum Verdict {
    Verified(Source, Vec<u8>),
    Mismatch(Source, [u8; 20]),
    Stored(u64),
    Unwritable(io::Error),
}

pub(super) struct Swarm {
    pub dialer: Dialer,
    pub trackers: TrackerTiers,
    pub transfer: Transfer,
}

pub struct ConnectionManager {
    piece_hashes: Vec<[u8; 20]>,
    bitfield: Bitfield,
    have: watch::Sender<Bitfield>,
    read_block: BlockReader,
    state: StateRecorder,
    throughput: Throughput,
    upload: Throughput,
    transfer: watch::Sender<Transfer>,
    trackers: TrackerTiers,
    seed: bool,
    seeding: bool,
    owes_completed: bool,
    has_unreadable_data: bool,
    is_damaged: bool,
    completed_announce: Option<tokio::task::JoinHandle<()>>,
    replenisher: tokio::task::JoinHandle<()>,
    shutdown: watch::Receiver<bool>,

    connections: HashMap<String, ConnectionHandle>,
    next_sequence: u64,
    roster: Roster,
    dialer: Dialer,
    announce_tx: mpsc::Sender<()>,

    rx: mpsc::Receiver<ManagerMessage>,
    tx: mpsc::Sender<ManagerMessage>,

    write_piece: PieceWriter,
    piece_tasks: JoinSet<FinishedTask>,
    pending_pieces: HashSet<u32>,
    checkpoints: JoinSet<()>,
    incoming: JoinSet<()>,

    progress_tx: mpsc::UnboundedSender<ProgressEvent>,
    published: Vec<PeerRow>,

    piece_availability: PieceSelection,
    requested_pieces: Bitfield,
    piece_owners: HashMap<u32, HashSet<String>>,
    end_game: bool,
}

impl ConnectionManager {
    pub(super) fn new(
        swarm: Swarm,
        piece_hashes: Vec<[u8; 20]>,
        storage: Storage,
        progress_tx: mpsc::UnboundedSender<ProgressEvent>,
        have: Bitfield,
        state: StateRecorder,
        shutdown: watch::Receiver<bool>,
    ) -> Self {
        let Swarm {
            dialer,
            trackers,
            transfer,
        } = swarm;
        let (tx, rx) = mpsc::channel::<ManagerMessage>(100);
        let (announce_tx, announce_rx) = mpsc::channel::<()>(1);

        let transfer = watch::Sender::new(transfer);
        let announcer = trackers.clone();
        let replenisher = tokio::spawn(Self::keep_announcing(
            async move |current| announcer.announce(current).await,
            transfer.subscribe(),
            announce_rx,
            tx.clone(),
        ));

        let piece_count = piece_hashes.len();
        let piece_availability = PieceSelection::with_downloaded(piece_count, have.count());
        let storage = Arc::new(storage);
        let readable = Arc::downgrade(&storage);
        let read_block: BlockReader = Arc::new(move |index, begin, length| {
            readable
                .upgrade()
                .ok_or_else(|| io::Error::other("storage is closed"))?
                .read_block(index, begin, length)
        });

        ConnectionManager {
            rx,
            tx,
            dialer,
            announce_tx,
            replenisher,
            throughput: Throughput::new(STATE_WRITE_INTERVAL, Instant::now()),
            upload: Throughput::new(STATE_WRITE_INTERVAL, Instant::now()),
            transfer,
            trackers,
            seed: false,
            seeding: false,
            owes_completed: false,
            has_unreadable_data: false,
            is_damaged: false,
            completed_announce: None,
            piece_hashes,
            write_piece: Arc::new(move |index, piece: &[u8]| storage.write_piece(index, piece)),
            piece_tasks: JoinSet::new(),
            pending_pieces: HashSet::new(),
            checkpoints: JoinSet::new(),
            incoming: JoinSet::new(),
            progress_tx,
            published: Vec::new(),
            have: watch::Sender::new(have.clone()),
            read_block,
            bitfield: have,
            state,
            shutdown,
            roster: Roster::default(),
            connections: HashMap::new(),
            next_sequence: 0,
            piece_availability,
            requested_pieces: Bitfield::new(piece_count),
            piece_owners: HashMap::new(),
            end_game: false,
        }
    }

    pub(super) fn keep_seeding(&mut self) {
        self.seed = true;
        self.owes_completed = !self.bitfield.is_completed();
    }

    pub(super) fn listen(&mut self, listener: TcpListener) {
        let dialer = self.dialer.clone();
        let tx = self.tx.clone();
        let have = self.have.subscribe();
        let read_block = self.read_block.clone();

        self.incoming.spawn(accept_peers(
            async move || listener.accept().await,
            move |stream, peer| {
                let share = Share {
                    have: have.clone(),
                    read_block: read_block.clone(),
                };

                dialer.clone().answer(stream, peer, tx.clone(), share)
            },
        ));
    }

    async fn keep_announcing(
        announce: impl AsyncFn(Transfer) -> Result<PeerInfo, AnnounceFailure>,
        transfer: watch::Receiver<Transfer>,
        wake: mpsc::Receiver<()>,
        tx: mpsc::Sender<ManagerMessage>,
    ) {
        let Some(first) = Self::first_announce(&announce, &transfer, &tx).await else {
            return;
        };
        let interval = Duration::from_secs(first.interval);
        let listed = first.peers.iter().copied().collect();

        if tx
            .send(ManagerMessage::Announced(first.peers))
            .await
            .is_ok()
        {
            Self::replenish(announce, transfer, interval, wake, tx, listed).await;
        }
    }

    async fn first_announce(
        announce: &impl AsyncFn(Transfer) -> Result<PeerInfo, AnnounceFailure>,
        transfer: &watch::Receiver<Transfer>,
        tx: &mpsc::Sender<ManagerMessage>,
    ) -> Option<PeerInfo> {
        let mut retry_in = ANNOUNCE_RETRY_BASE_DELAY;

        loop {
            let current = *transfer.borrow();
            let failure = match announce(current).await {
                Ok(info) => return Some(info),
                Err(failure) => failure,
            };

            tx.send(ManagerMessage::AnnounceFailed { failure, retry_in })
                .await
                .ok()?;
            time::sleep(retry_in).await;
            retry_in = retry_in.saturating_mul(2).min(ANNOUNCE_RETRY_MAX_DELAY);
        }
    }

    // The tracker hands back a near-identical pool each time, so a re-announce
    // earns its keep by replacing peers that died rather than by finding many
    // new ones -- and never sooner than MIN_ANNOUNCE_GAP, so a burst of deaths
    // cannot become a burst of announces.
    async fn replenish(
        announce: impl AsyncFn(Transfer) -> Result<PeerInfo, AnnounceFailure>,
        transfer: watch::Receiver<Transfer>,
        mut interval: Duration,
        mut wake: mpsc::Receiver<()>,
        tx: mpsc::Sender<ManagerMessage>,
        mut listed: HashSet<Peer>,
    ) {
        let mut announced_at = time::Instant::now();
        let mut gap = MIN_ANNOUNCE_GAP;

        loop {
            let trigger = tokio::select! {
                biased;
                woken = wake.recv() => match woken {
                    Some(()) => AnnounceTrigger::PeerShortage,
                    None => return,
                },
                _ = time::sleep(interval) => AnnounceTrigger::TrackerInterval,
            };

            time::sleep(gap.saturating_sub(announced_at.elapsed())).await;
            let started_at = time::Instant::now();
            let current = *transfer.borrow();

            let discovered = match announce(current).await {
                Ok(info) => {
                    announced_at = time::Instant::now();
                    interval = Duration::from_secs(info.interval);
                    let current = info.peers.iter().copied().collect::<HashSet<_>>();
                    gap = if current.is_subset(&listed) {
                        trigger.gap_after_nobody_new(gap, interval)
                    } else {
                        MIN_ANNOUNCE_GAP
                    };
                    listed = current;
                    info.peers
                }
                Err(failure) => {
                    announced_at = started_at;
                    gap = trigger.gap_after_nobody_new(gap, interval);
                    tracing::info!(
                        definitive = failure.is_definitive,
                        "Re-announce failed: {}",
                        failure.reason
                    );
                    continue;
                }
            };

            if tx
                .send(ManagerMessage::PeersDiscovered(discovered))
                .await
                .is_err()
            {
                return;
            }
        }
    }

    fn live_peers(&self) -> usize {
        self.connections
            .values()
            .filter(|conn| !conn.tx.is_closed())
            .count()
    }

    fn dialled_peers(&self) -> usize {
        self.connections
            .values()
            .filter(|conn| conn.is_alive() && !conn.inbound)
            .count()
    }

    fn incoming_peers(&self) -> usize {
        self.connections
            .values()
            .filter(|conn| conn.is_alive() && conn.inbound)
            .count()
    }

    fn request_peers_if_short(&self) {
        let room_for_dials = TARGET_LIVE_PEERS - self.incoming_peers().min(TARGET_LIVE_PEERS);

        if !self.seeding && self.dialled_peers() < PEER_FLOOR.min(room_for_dials) {
            let _ = self.announce_tx.try_send(());
        }
    }

    fn rotate_unhelpful_peer(&mut self) {
        let now = time::Instant::now();
        let working = self
            .connections
            .values()
            .filter(|conn| !conn.queue.is_empty() || (self.seeding && conn.interested))
            .map(|conn| conn.address.as_str())
            .collect::<HashSet<_>>();

        self.roster.helpful(&working, now);

        if let Some(address) = self.roster.peer_to_rotate_out(TARGET_LIVE_PEERS, now) {
            tracing::info!("Rotating out unhelpful peer {address} for a waiting one");
            self.release_peer(&address);
        }
    }

    fn dial_due_peers(&mut self) -> bool {
        let due = self
            .roster
            .claim_due(TARGET_LIVE_PEERS, time::Instant::now());

        due.iter().for_each(|&peer| {
            let share = Share {
                have: self.have.subscribe(),
                read_block: self.read_block.clone(),
            };

            self.dialer.dial(peer, self.tx.clone(), share);
        });

        !due.is_empty()
    }

    pub async fn download(&mut self) -> Outcome {
        self.dial_due_peers();
        self.publish_peers();
        let mut sample = tokio::time::interval(Duration::from_millis(500));

        let outcome = loop {
            if self.seed
                && !self.seeding
                && self.bitfield.is_completed()
                && let Err(error) = self.begin_seeding().await
            {
                break Outcome::Failed(error);
            }

            tokio::select! {
                biased;
                _ = async { let _ = self.shutdown.wait_for(|&stop| stop).await; } => break Outcome::Stopped,
                _ = sample.tick() => self.on_sample_tick(),
                _ = time::sleep_until(self.state.next_write().into()), if self.checkpoints.is_empty() => {
                    self.begin_checkpoint();
                }
                Some(_) = self.checkpoints.join_next(), if !self.checkpoints.is_empty() => {}
                Some(finished) = self.piece_tasks.join_next(), if !self.piece_tasks.is_empty() => {
                    if let Some(outcome) = self.advance(finished) {
                        break outcome;
                    }
                }
                message = self.rx.recv(), if self.accepts_pieces() => {
                    let Some(message) = message else { break Outcome::Stopped };
                    if let Some(outcome) = self.handle_message(message) {
                        break outcome;
                    }
                    if self.dial_due_peers() {
                        self.publish_peers();
                    }
                    self.request_peers_if_short();
                }
            }
        };

        self.incoming.shutdown().await;
        self.sample_transfer();
        let outcome = self.drain_piece_tasks(outcome).await;
        while self.checkpoints.join_next().await.is_some() {}
        let holds_everything = self.seed && self.bitfield.is_completed();
        if holds_everything {
            self.announce_completion_before_leaving();
        }
        self.seeding = false;
        let stays_completed = holds_everything && !self.is_damaged;
        if let Outcome::Failed(reason) = &outcome
            && !stays_completed
        {
            self.state.explain_failure(reason);
        }
        let tx = self.progress_tx.clone();
        let outcome = outcome.finish(&tx, |status| {
            self.record_state(if stays_completed {
                Status::Completed
            } else {
                status
            })
        });
        self.replenisher.abort();
        let _ = (&mut self.replenisher).await;
        if let Some(mut announce) = self.completed_announce.take()
            && time::timeout(FAREWELL_TIMEOUT, &mut announce)
                .await
                .is_err()
        {
            announce.abort();
        }
        outcome
    }

    async fn begin_seeding(&mut self) -> Result<(), String> {
        while self.checkpoints.join_next().await.is_some() {}
        self.seeding = true;
        let connected = self.connections.keys().cloned().collect::<Vec<_>>();
        connected.iter().for_each(|address| {
            self.drop_if_complete(address);
        });
        self.record_state(Status::Completed)?;
        let _ = self.progress_tx.send(ProgressEvent::Seeding);
        self.trackers.download_finished(self.transfer());
        self.announce_completion();
        self.publish_peers();

        Ok(())
    }

    fn is_announcing_completion(&self) -> bool {
        self.completed_announce
            .as_ref()
            .is_some_and(|announce| !announce.is_finished())
    }

    fn announce_completion(&mut self) {
        if !self.owes_completed
            || !self.seeding
            || self.is_announcing_completion()
            || !self.trackers.owes_completed()
        {
            return;
        }

        let trackers = self.trackers.clone();
        let transfer = self.transfer();
        self.completed_announce = Some(tokio::spawn(async move {
            trackers.announce_completed(transfer).await;
        }));
    }

    fn announce_completion_before_leaving(&mut self) {
        if !self.owes_completed || self.is_announcing_completion() {
            return;
        }

        let trackers = self.trackers.clone();
        let transfer = self.transfer();
        trackers.download_finished(transfer);
        self.completed_announce = Some(tokio::spawn(async move {
            trackers.announce_completed_before_leaving(transfer).await;
        }));
    }

    pub fn transfer(&self) -> Transfer {
        *self.transfer.borrow()
    }

    fn on_sample_tick(&mut self) {
        self.sample_transfer();
        self.refresh_peer_rates();
        self.settle_interest();
        self.settle_unchokes();
        self.announce_completion();
        self.rotate_unhelpful_peer();
        self.dial_due_peers();
        self.publish_changed_peers();
        self.request_peers_if_short();
    }

    fn sample_transfer(&mut self) {
        let now = time::Instant::now();
        let mut served = HashSet::new();
        let (received, sent) = self
            .connections
            .values_mut()
            .map(|peer| {
                let received = peer.pending_bytes.swap(0, Ordering::Relaxed);
                let sent = peer.uploaded.swap(0, Ordering::Relaxed);
                peer.traffic.record(now.into_std(), received, sent);
                if sent > 0 {
                    served.insert(peer.address.as_str());
                }
                (received, sent)
            })
            .fold((0, 0), |(received, sent), (more_received, more_sent)| {
                (received + more_received, sent + more_sent)
            });
        self.roster.helpful(&served, now);

        if sent > 0 {
            self.upload.record(Instant::now(), sent);
            self.transfer
                .send_modify(|transfer| *transfer = transfer.after_uploading(sent));
            let _ = self.progress_tx.send(ProgressEvent::BytesSent(sent));
        }

        if received > 0 {
            self.throughput.record(Instant::now(), received);
            let _ = self
                .progress_tx
                .send(ProgressEvent::BytesReceived(received));
        }
    }

    fn settle_interest(&mut self) {
        let settled = self
            .connections
            .values_mut()
            .filter(|conn| conn.interest_changed_this_tick)
            .map(|conn| conn.interest_changed_this_tick = false)
            .count();

        if settled > 0 {
            self.rechoke();
        }
    }

    fn settle_unchokes(&mut self) {
        let settled = self
            .connections
            .values_mut()
            .filter_map(|conn| {
                conn.unchoked_us_this_tick = false;
                std::mem::take(&mut conn.unchoke_is_due).then(|| conn.choked = false)
            })
            .count();

        if settled > 0 {
            self.fill_request_slots();
        }
    }

    fn refresh_peer_rates(&mut self) {
        let now = time::Instant::now().into_std();
        self.connections
            .values_mut()
            .for_each(|peer| peer.traffic.refresh(now));
    }

    fn live(&mut self, now: Instant) -> Live {
        Live {
            download_rate: self.throughput.bytes_per_sec(now).map(|rate| rate as u64),
            peers_live: self.live_peers(),
            upload_rate: self
                .seeding
                .then(|| self.upload.bytes_per_sec(now).unwrap_or_default() as u64),
            seeding: self.seeding,
        }
    }

    fn record_state(&mut self, status: Status) -> Result<(), String> {
        let now = Instant::now();
        let live = self.live(now);
        self.state.record(&self.bitfield, status, live, now)
    }

    fn begin_checkpoint(&mut self) {
        let now = Instant::now();
        let live = self.live(now);
        let status = if self.seeding {
            Status::Completed
        } else {
            Status::Downloading
        };
        if let Some(checkpoint) = self.state.checkpoint(&self.bitfield, status, live, now) {
            self.checkpoints.spawn_blocking(move || checkpoint.save());
        }
    }

    fn accepts_pieces(&self) -> bool {
        let pending_bytes: usize = self
            .pending_pieces
            .iter()
            .map(|&index| self.dialer.layout.piece_size(index))
            .sum();

        self.pending_pieces.len() < MAX_PENDING_PIECES && pending_bytes < MAX_PENDING_BYTES
    }

    fn may_be_complete(&self) -> bool {
        !self.pending_pieces.is_empty()
            && self.bitfield.count() + self.pending_pieces.len() == self.piece_hashes.len()
    }

    fn begin_verification(&mut self, sender: Source, index: u32, piece: Vec<u8>) {
        if self.bitfield.check_piece(index) || !self.pending_pieces.insert(index) {
            return;
        }

        let expected_hash = self.piece_hashes[index as usize];
        self.piece_tasks.spawn_blocking(move || {
            let digest = sha1(&piece);
            let verdict = if digest == expected_hash {
                Verdict::Verified(sender, piece)
            } else {
                Verdict::Mismatch(sender, digest)
            };

            FinishedTask { index, verdict }
        });
    }

    fn begin_write(&mut self, index: u32, piece: Vec<u8>) {
        let write_piece = self.write_piece.clone();
        self.piece_tasks.spawn_blocking(move || {
            let verdict = write_piece(index, &piece).map_or_else(Verdict::Unwritable, |()| {
                Verdict::Stored(piece.len() as u64)
            });

            FinishedTask { index, verdict }
        });
    }

    fn advance(&mut self, finished: Result<FinishedTask, JoinError>) -> Option<Outcome> {
        let outcome = self.settle(finished);

        if outcome.is_none() {
            self.fill_request_slots();
            self.publish_peers();
        }

        outcome
    }

    fn settle(&mut self, finished: Result<FinishedTask, JoinError>) -> Option<Outcome> {
        let FinishedTask { index, verdict } = match finished {
            Ok(finished) => finished,
            Err(error) => return Some(Outcome::Failed(format!("cannot write piece: {error}"))),
        };

        match verdict {
            Verdict::Verified(sender, piece) => {
                self.roster.delivered(&sender.address, time::Instant::now());
                self.finalize_piece(index);
                self.begin_write(index, piece);

                None
            }
            Verdict::Stored(length) => {
                self.pending_pieces.remove(&index);
                self.transfer
                    .send_modify(|transfer| *transfer = transfer.after_storing(length));
                self.bitfield.set_downloaded(index as usize);
                self.have
                    .send_modify(|have| have.set_downloaded(index as usize));
                self.requested_pieces.remove(index);
                self.piece_availability.increment_download_count();
                let _ = self.progress_tx.send(ProgressEvent::PieceDownloaded);

                (self.bitfield.is_completed() && !self.seed).then_some(Outcome::Completed)
            }
            Verdict::Mismatch(sender, digest) => {
                self.pending_pieces.remove(&index);
                tracing::info!(
                    "Piece Hash Validation Failed -> {}: {} != {}, discarding and re-requesting",
                    index,
                    hex(&self.piece_hashes[index as usize]),
                    hex(&digest)
                );

                let _ = self.progress_tx.send(ProgressEvent::HashMismatch { index });

                self.penalise(&sender);
                self.release_if_unowned(index);

                None
            }
            Verdict::Unwritable(error) => {
                self.pending_pieces.remove(&index);

                Some(Outcome::Failed(format!(
                    "cannot write piece {index}: {error}"
                )))
            }
        }
    }

    async fn drain_piece_tasks(&mut self, mut outcome: Outcome) -> Outcome {
        while let Some(finished) = self.piece_tasks.join_next().await {
            if let Some(failure @ Outcome::Failed(_)) = self.settle(finished)
                && !matches!(outcome, Outcome::Failed(_))
            {
                outcome = failure;
            }
        }

        match outcome {
            Outcome::Stopped if self.bitfield.is_completed() && self.seed => {
                Outcome::SeedingStopped
            }
            Outcome::Stopped if self.bitfield.is_completed() => Outcome::Completed,
            outcome => outcome,
        }
    }

    fn is_current(&self, source: &Source) -> bool {
        self.connections
            .get(&source.address)
            .is_some_and(|conn| conn.id == source.id)
    }

    fn handle_message(&mut self, message: ManagerMessage) -> Option<Outcome> {
        if message
            .source()
            .is_some_and(|source| !self.is_current(source))
        {
            return None;
        }

        match message {
            ManagerMessage::Announced(peers) => {
                let _ = self
                    .progress_tx
                    .send(ProgressEvent::TrackerPeers { count: peers.len() });
                self.roster.absorb(&peers, ROSTER_CAP, time::Instant::now());
                self.publish_peers();

                None
            }
            ManagerMessage::AnnounceFailed { failure, retry_in } => {
                if failure.is_definitive && self.live_peers() == 0 && !self.may_be_complete() {
                    return Some(Outcome::Failed(failure.reason));
                }

                tracing::debug!(
                    definitive = failure.is_definitive,
                    "Announce will be retried"
                );
                let _ = self.progress_tx.send(ProgressEvent::AnnounceFailed {
                    reason: failure.reason,
                    retry_in_secs: retry_in.as_secs(),
                });

                None
            }
            ManagerMessage::PeersDiscovered(peers) => {
                let count = self.roster.absorb(&peers, ROSTER_CAP, time::Instant::now());

                let _ = self
                    .progress_tx
                    .send(ProgressEvent::PeersDiscovered { count });

                self.publish_peers();

                None
            }
            ManagerMessage::Handshaking(peer_ip) => {
                self.roster.handshaking(&peer_ip);
                self.publish_peers();

                None
            }
            ManagerMessage::Connected(peer_ip, handle) => {
                self.admit_dialled(peer_ip, handle);

                None
            }
            ManagerMessage::Incoming(peer, handle) => {
                self.admit_incoming(peer, handle);

                None
            }
            ManagerMessage::ConnectionFailed(peer_ip) => {
                self.release_peer(&peer_ip);
                self.publish_peers();

                None
            }
            ManagerMessage::DialledSelf(peer_ip) => {
                tracing::info!("Forgetting {peer_ip}: it is our own address");
                self.roster.dismiss(&peer_ip);
                self.publish_peers();

                None
            }
            ManagerMessage::DataUnreadable {
                reason,
                is_truncated,
            } => {
                if !std::mem::replace(&mut self.has_unreadable_data, true) {
                    tracing::warn!("{reason}");
                }

                is_truncated.then(|| {
                    self.is_damaged = true;
                    self.state.require_recheck();
                    Outcome::Failed(reason)
                })
            }
            ManagerMessage::Disconnected(Source {
                address: peer_ip, ..
            }) => {
                self.release_peer(&peer_ip);
                self.fill_request_slots();
                self.publish_peers();

                None
            }
            ManagerMessage::ChokeState(
                Source {
                    address: peer_ip, ..
                },
                choked,
            ) => {
                self.sample_transfer();
                let conn = self.connections.get_mut(&peer_ip)?;
                let was_choked = conn.choked;
                let must_wait = !choked && std::mem::replace(&mut conn.unchoked_us_this_tick, true);
                conn.unchoke_is_due = must_wait && was_choked;

                if must_wait || (choked && was_choked) {
                    return None;
                }
                conn.choked = choked;

                if choked {
                    conn.queue.clear();
                    self.release_requests(&peer_ip);
                }

                self.fill_request_slots();
                self.publish_peers();

                None
            }
            ManagerMessage::InterestChanged(
                Source {
                    address: peer_ip, ..
                },
                interested,
            ) => {
                let conn = self.connections.get_mut(&peer_ip)?;

                conn.interested = interested;
                tracing::debug!("Peer {peer_ip} interested: {}", conn.interested);
                let is_flapping = std::mem::replace(&mut conn.interest_changed_this_tick, true);

                if !is_flapping {
                    self.rechoke();
                    self.publish_peers();
                }

                None
            }
            ManagerMessage::PieceAvailable(
                Source {
                    address: peer_ip, ..
                },
                piece,
            ) => {
                self.record_announcement(&peer_ip, std::iter::once(piece));

                None
            }
            ManagerMessage::BitfieldReceived(
                Source {
                    address: peer_ip, ..
                },
                offered,
            ) => {
                self.record_announcement(&peer_ip, offered.pieces());

                None
            }
            ManagerMessage::QueueRunningLow => {
                self.sample_transfer();
                self.fill_request_slots();

                None
            }
            ManagerMessage::PieceRecieved(from, index, piece) => {
                self.sample_transfer();
                let conn = self.connections.get_mut(&from.address)?;

                conn.unqueue(index);

                self.disown(index, &from.address);
                self.begin_verification(from, index, piece);
                self.fill_request_slots();
                self.publish_peers();

                None
            }
        }
    }

    fn admit_dialled(&mut self, address: String, handle: ConnectionHandle) {
        let duplicate = self.duplicate_of(&handle);
        let kept = duplicate
            .as_deref()
            .filter(|existing| !self.supersedes(&handle, existing));

        if let Some(existing) = kept {
            tracing::debug!("Already connected to the peer at {address}");
            self.roster.already_reached(&address, existing);
            self.publish_peers();
        } else if self.roster.connected(&address, time::Instant::now()) {
            if let Some(existing) = duplicate {
                self.release_peer(&existing);
            }
            self.register(address, handle);
        }
    }

    fn admit_incoming(&mut self, peer: Peer, handle: ConnectionHandle) {
        let address = peer.address();
        let now = time::Instant::now();
        let duplicate = self.duplicate_of(&handle);
        let replaced = match duplicate.clone() {
            Some(existing) => (self.supersedes(&handle, &existing)
                && self.roster.allows_incoming(peer, Some(&existing)))
            .then_some(Some(existing)),
            None if self.roster.allows_incoming(peer, None) => Some(None),
            None => self.roster.incoming_peer_to_replace(peer, now).map(Some),
        };
        let Some(replaced) = replaced else {
            tracing::debug!("Refusing incoming peer {address}");
            return;
        };

        if let Some(existing) = replaced {
            tracing::info!("Replacing peer {existing} with incoming peer {address}");
            self.release_peer(&existing);
        }
        if let Some(existing) = duplicate {
            self.roster.already_reached(&existing, &address);
        }
        self.roster.admit_incoming(peer, now);
        tracing::debug!("Peer: {address} -> Incoming");
        self.register(address, handle);
    }

    fn register(&mut self, address: String, mut handle: ConnectionHandle) {
        if let Some(admission) = handle.admission.take() {
            let _ = admission.send(());
        }
        handle.admitted_at = time::Instant::now();
        handle.sequence = self.next_sequence;
        self.next_sequence += 1;
        self.connections.insert(address, handle);
        self.rechoke();
        self.publish_peers();
    }

    fn duplicate_of(&self, newcomer: &ConnectionHandle) -> Option<String> {
        let remote_id = newcomer.remote_id?;
        let host = host_of(&newcomer.address)?;

        self.connections
            .values()
            .find(|conn| {
                conn.is_alive()
                    && conn.remote_id == Some(remote_id)
                    && host_of(&conn.address) == Some(host)
            })
            .map(|conn| conn.address.clone())
    }

    fn supersedes(&self, newcomer: &ConnectionHandle, existing: &str) -> bool {
        let keeps_incoming = newcomer
            .remote_id
            .is_some_and(|remote_id| self.dialer.peer_id > remote_id);

        self.connections.get(existing).is_some_and(|existing| {
            existing.admitted_at.elapsed() < CROSSING_DIAL_WINDOW
                && newcomer.inbound != existing.inbound
                && newcomer.inbound == keeps_incoming
        })
    }

    fn publish_peers(&mut self) {
        self.send_peers(self.roster.rows(&self.connections));
    }

    fn publish_changed_peers(&mut self) {
        let rows = self.roster.rows(&self.connections);

        if rows != self.published {
            self.send_peers(rows);
        }
    }

    fn send_peers(&mut self, rows: Vec<PeerRow>) {
        self.published.clone_from(&rows);
        let _ = self.progress_tx.send(ProgressEvent::Peers(rows));
    }

    fn record_announcement(&mut self, address: &str, pieces: impl Iterator<Item = u32>) {
        let Some(conn) = self.connections.get_mut(address) else {
            return;
        };

        // A `Have` only nudges the piece count by one, and arrives once per
        // piece per peer. Only the first announcement adds a table row.
        let joined_the_swarm = conn.available_pieces.count() == 0;

        // Counted once per peer per piece, so losing the peer can take
        // exactly as much back off again.
        pieces
            .filter(|piece| conn.available_pieces.insert(*piece))
            .for_each(|piece| self.piece_availability.increment_piece(piece as usize));

        self.fill_request_slots();

        if self.drop_if_complete(address) || joined_the_swarm {
            self.publish_peers();
        }
    }

    fn drop_if_complete(&mut self, address: &str) -> bool {
        let is_useless = self.seeding
            && self
                .connections
                .get(address)
                .is_some_and(|conn| conn.available_pieces.is_completed());

        if is_useless {
            tracing::debug!("Dropping peer {address}: it already has every piece");
            self.roster.retire(address);
            self.release_connection(address);
        }

        is_useless
    }

    // Every hungry peer gets something to do, and each is given the rarest piece
    // *it* holds rather than one piece being sought globally: a single global
    // choice leaves peers idle whenever they happen not to hold it.
    fn fill_request_slots(&mut self) {
        self.assign_available_peers();

        if !self.end_game && self.should_enter_end_game() {
            tracing::info!("Entering end game mode");

            let _ = self.progress_tx.send(ProgressEvent::EndGame);

            self.end_game = true;
            self.assign_available_peers();
        }
    }

    fn assign_available_peers(&mut self) {
        while self.assign_one_piece_each() {}
    }

    fn assign_one_piece_each(&mut self) -> bool {
        let hungry = self
            .connections
            .values()
            .filter(|conn| conn.is_available())
            .map(|conn| conn.address.clone())
            .collect::<Vec<String>>();

        hungry.into_iter().fold(false, |assigned, address| {
            let taken = self
                .next_piece_for(&address)
                .is_some_and(|index| self.assign(&address, index));

            assigned || taken
        })
    }

    // A peer that leaves takes its announcements with it. Without giving the
    // counts back, availability only ever climbs and rarest-first decays into
    // "whichever piece was announced least early".
    fn release_peer(&mut self, address: &str) {
        self.roster.fail(address, time::Instant::now());
        self.release_connection(address);
    }

    fn penalise(&mut self, sender: &Source) {
        let banned = if sender.inbound {
            self.roster.penalise_incoming(&sender.address)
        } else if self.roster.penalise(&sender.address) {
            vec![sender.address.clone()]
        } else {
            Vec::new()
        };

        banned.iter().for_each(|address| {
            tracing::info!("Banning peer {address}: {MAX_BAD_PIECES} pieces failed verification");
            self.release_connection(address);
        });
    }

    fn release_connection(&mut self, address: &str) {
        self.sample_transfer();
        let Some(conn) = self.connections.remove(address) else {
            return;
        };
        self.roster.connection_ended(address, time::Instant::now());

        for piece in conn.available_pieces.pieces() {
            self.piece_availability.decrement_piece(piece as usize);
        }

        self.release_requests(address);
        self.rechoke();
    }

    fn rechoke(&self) {
        let mut oldest_first = self
            .connections
            .values()
            .filter(|conn| conn.is_alive())
            .collect::<Vec<_>>();
        oldest_first.sort_unstable_by_key(|conn| conn.sequence);

        let snapshots = oldest_first
            .iter()
            .map(|conn| PeerSnapshot {
                address: &conn.address,
                interested: conn.interested,
                unchoked: conn.unchoked(),
                download_rate: conn.traffic.download_rate,
                upload_rate: conn.traffic.upload_rate,
            })
            .collect::<Vec<_>>();
        let chosen = peers_to_unchoke(&snapshots);

        oldest_first
            .iter()
            .zip(&snapshots)
            .filter(|(_, peer)| peer.unchoked != chosen.contains(peer.address))
            .for_each(|(conn, peer)| {
                tracing::debug!(
                    "{} peer {} (down {} B/s, up {} B/s)",
                    if peer.unchoked {
                        "Choking"
                    } else {
                        "Unchoking"
                    },
                    peer.address,
                    peer.download_rate,
                    peer.upload_rate
                );
                conn.set_unchoked(!peer.unchoked);
            });
    }

    fn release_requests(&mut self, address: &str) {
        self.piece_owners.retain(|index, owners| {
            owners.remove(address);
            if owners.is_empty() && !self.pending_pieces.contains(index) {
                self.requested_pieces.remove(*index);
            }
            !owners.is_empty()
        });
    }

    fn disown(&mut self, index: u32, address: &str) {
        let Some(owners) = self.piece_owners.get_mut(&index) else {
            return;
        };

        owners.remove(address);

        if owners.is_empty() {
            self.piece_owners.remove(&index);
        }
    }

    fn release_if_unowned(&mut self, index: u32) {
        if !self.piece_owners.contains_key(&index) {
            self.requested_pieces.remove(index);
        }
    }

    fn next_piece_for(&self, address: &str) -> Option<u32> {
        let conn = self.connections.get(address)?;

        if self.end_game {
            return self.end_game_piece_for(conn);
        }

        self.piece_availability.select(
            &conn.available_pieces,
            &self.bitfield,
            &self.requested_pieces,
        )
    }

    fn assign(&mut self, address: &str, index: u32) -> bool {
        let size = self.dialer.layout.piece_size(index) as u64;
        let Some(conn) = self.connections.get_mut(address) else {
            return false;
        };

        if conn
            .tx
            .try_send(ConnectionMessage::PieceRequest(index))
            .is_err()
        {
            return false;
        }

        conn.enqueue(QueuedPiece { index, size });

        self.requested_pieces.insert(index);
        self.piece_owners
            .entry(index)
            .or_default()
            .insert(address.to_string());

        true
    }

    // BEP 3 starts end game once every missing piece is spoken for. That alone
    // can never fire if the last pieces are held only by peers that have us
    // choked, so a small enough remainder starts it too and the tail of a
    // download cannot sit idle waiting for an assignment it will never get.
    fn should_enter_end_game(&self) -> bool {
        let missing = self.piece_hashes.len() - self.bitfield.count() - self.pending_pieces.len();
        let all_spoken_for =
            self.bitfield.count_union(&self.requested_pieces) == self.piece_hashes.len();

        missing > 0 && (all_spoken_for || missing <= END_GAME_PIECE_THRESHOLD)
    }

    fn end_game_piece_for(&self, conn: &ConnectionHandle) -> Option<u32> {
        let cap = end_game_owner_cap(self.dialer.layout.piece_size(0));
        let may_duplicate = conn.unreceived_bytes() < REQUEST_WINDOW_BYTES;

        conn.available_pieces
            .pieces()
            .filter(|index| {
                !self.bitfield.check_piece(*index) && !self.pending_pieces.contains(index)
            })
            .filter_map(|index| {
                let owners = self.piece_owners.get(&index);
                let count = owners.map_or(0, HashSet::len);
                let open = count == 0
                    || (may_duplicate
                        && count < cap
                        && !owners.is_some_and(|set| set.contains(&conn.address)));

                open.then(|| (count, Reverse(self.soonest_delivery(index)), index))
            })
            .min()
            .map(|(_, _, index)| index)
    }

    fn soonest_delivery(&self, index: u32) -> usize {
        self.piece_owners
            .get(&index)
            .into_iter()
            .flatten()
            .filter_map(|address| self.connections.get(address)?.position(index))
            .min()
            .unwrap_or_default()
    }

    // Cancels the piece with every peer that was also asked for it during
    // end game, now that one copy has already been received and verified.
    fn finalize_piece(&mut self, index: u32) {
        if let Some(owners) = self.piece_owners.remove(&index) {
            for address in owners {
                if let Some(conn) = self.connections.get_mut(&address) {
                    let _ = conn.tx.try_send(ConnectionMessage::Cancel(index));
                    conn.unqueue(index);
                }
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use std::sync::atomic::{AtomicU16, AtomicUsize};

    use super::*;
    use crate::protocol::{
        constants::{
            HANDSHAKE_TIMEOUT, INSTRUCTION_CAPACITY, MAX_INCOMING_PEERS, MAX_INCOMING_PER_HOST,
            MAX_QUEUED_PIECES, PEER_RATE_WINDOW, REDIAL_BASE_DELAY, REDIAL_MAX_DELAY,
            REQUEST_BLOCK_SIZE, UNHELPFUL_PEER_PATIENCE,
        },
        handshake::Handshake,
        state::{self, StatePaths, TorrentState},
        torrent_file::{Info, Layout},
        tracker::TrackerRequest,
    };
    use crate::tui::PeerPhase;
    use std::{fs, path::Path};
    use tokio::{
        io::{AsyncReadExt, AsyncWriteExt},
        net::{TcpListener, TcpSocket, TcpStream},
    };

    fn listed_peer(port: u16) -> Peer {
        Peer::from(std::net::SocketAddr::from(([192, 0, 2, 1], port)))
    }

    struct AnnounceLoop {
        wake: mpsc::Sender<()>,
        calls: mpsc::UnboundedReceiver<time::Instant>,
        previous: time::Instant,
        _tasks: JoinSet<()>,
    }

    impl AnnounceLoop {
        fn start(
            interval: u64,
            response_time: Duration,
            listed: &[Peer],
            reply: impl Fn(usize) -> Result<Vec<Peer>, String> + Send + Sync + 'static,
        ) -> Self {
            let (wake, wake_rx) = mpsc::channel(1);
            let (tx, mut discoveries) = mpsc::channel(1);
            let (transfer_tx, transfer) = watch::channel(Transfer::starting(1));
            let (called, calls) = mpsc::unbounded_channel();
            let answered = AtomicUsize::new(0);
            let announce = async move |_| {
                let _ = called.send(time::Instant::now());
                time::sleep(response_time).await;
                reply(answered.fetch_add(1, Ordering::Relaxed))
                    .map(|peers| PeerInfo { interval, peers })
                    .map_err(|reason| AnnounceFailure {
                        reason,
                        is_definitive: false,
                    })
            };
            let mut tasks = JoinSet::new();
            tasks.spawn(ConnectionManager::replenish(
                announce,
                transfer,
                Duration::from_secs(interval),
                wake_rx,
                tx,
                listed.iter().copied().collect(),
            ));
            tasks.spawn(async move {
                while discoveries.recv().await.is_some() {}
                drop(transfer_tx);
            });

            Self {
                wake,
                calls,
                previous: time::Instant::now(),
                _tasks: tasks,
            }
        }

        async fn next_gap(&mut self) -> u64 {
            let at = self.calls.recv().await.unwrap();
            let gap = (at - self.previous).as_secs();
            self.previous = at;
            gap
        }

        async fn early_gap(&mut self) -> u64 {
            self.wake.send(()).await.unwrap();
            self.next_gap().await
        }
    }

    async fn announce_gaps(
        interval: u64,
        count: usize,
        listed: &[Peer],
        reply: impl Fn(usize) -> Result<Vec<Peer>, String> + Send + Sync + 'static,
    ) -> Vec<u64> {
        let mut announces = AnnounceLoop::start(interval, Duration::ZERO, listed, reply);
        let mut gaps = Vec::new();

        while gaps.len() < count {
            gaps.push(announces.early_gap().await);
        }

        gaps
    }

    #[tokio::test(start_paused = true)]
    async fn regular_announces_that_list_nobody_new_do_not_delay_a_later_early_one() {
        let mut announces = AnnounceLoop::start(1800, Duration::ZERO, &[], |_| Ok(Vec::new()));

        for _ in 0..5 {
            assert_eq!(announces.next_gap().await, 1800);
        }

        assert_eq!(announces.early_gap().await, 60);
    }

    #[tokio::test(start_paused = true)]
    async fn failed_regular_announces_do_not_delay_a_later_early_one() {
        let mut announces =
            AnnounceLoop::start(1800, Duration::ZERO, &[], |_| Err("unreachable".into()));

        for _ in 0..5 {
            assert_eq!(announces.next_gap().await, 1800);
        }

        assert_eq!(announces.early_gap().await, 60);
    }

    #[tokio::test(start_paused = true)]
    async fn a_regular_announce_forgets_the_gap_that_earlier_early_ones_widened() {
        let mut announces = AnnounceLoop::start(1800, Duration::ZERO, &[], |_| Ok(Vec::new()));

        assert_eq!(announces.early_gap().await, 60);
        assert_eq!(announces.early_gap().await, 120);
        assert_eq!(announces.early_gap().await, 240);
        assert_eq!(announces.next_gap().await, 1800);
        assert_eq!(announces.early_gap().await, 60);
        assert_eq!(announces.early_gap().await, 120);
    }

    #[tokio::test(start_paused = true)]
    async fn a_request_during_a_regular_announce_waits_the_shortest_gap_after_it() {
        let response_time = Duration::from_secs(45);
        let mut announces = AnnounceLoop::start(1800, response_time, &[], |_| Ok(Vec::new()));

        assert_eq!(announces.next_gap().await, 1800);
        time::sleep(response_time / 2).await;

        assert_eq!(announces.early_gap().await, 45 + 60);
    }

    #[tokio::test(start_paused = true)]
    async fn a_request_waiting_when_a_regular_announce_falls_due_counts_as_early() {
        for _ in 0..16 {
            let mut announces = AnnounceLoop::start(1800, Duration::ZERO, &[], |_| Ok(Vec::new()));

            time::sleep(Duration::from_secs(1800)).await;
            announces.wake.try_send(()).unwrap();

            assert_eq!(announces.next_gap().await, 1800);
            assert_eq!(announces.early_gap().await, 120);
        }
    }

    #[tokio::test(start_paused = true)]
    async fn announces_that_list_nobody_new_space_out_up_to_the_tracker_interval() {
        let known = [listed_peer(1), listed_peer(2)];

        let gaps = announce_gaps(1800, 7, &known, move |_| Ok(known.to_vec())).await;

        assert_eq!(gaps, [60, 120, 240, 480, 960, 1800, 1800]);
    }

    #[tokio::test(start_paused = true)]
    async fn an_address_absent_from_the_previous_announce_restores_the_shortest_gap() {
        let gaps = announce_gaps(1800, 6, &[listed_peer(1)], |call| {
            Ok(match call {
                2 | 3 => vec![listed_peer(1), listed_peer(2)],
                _ => vec![listed_peer(1)],
            })
        })
        .await;

        assert_eq!(gaps, [60, 120, 240, 60, 120, 240]);
    }

    #[tokio::test(start_paused = true)]
    async fn failed_announces_space_out_too() {
        let gaps = announce_gaps(200, 5, &[], |_| Err("unreachable".into())).await;

        assert_eq!(gaps, [60, 120, 200, 200, 200]);
    }

    #[tokio::test(start_paused = true)]
    async fn a_tracker_interval_below_the_shortest_gap_does_not_shorten_it() {
        let gaps = announce_gaps(10, 4, &[], |_| Ok(Vec::new())).await;

        assert_eq!(gaps, [60; 4]);
    }

    #[tokio::test(start_paused = true)]
    async fn a_hostile_tracker_interval_only_lets_the_gap_double() {
        let gaps = announce_gaps(u64::MAX, 12, &[], |_| Ok(Vec::new())).await;

        assert_eq!(
            gaps,
            (0..12).map(|doubling| 60 << doubling).collect::<Vec<_>>()
        );
        assert_eq!(
            widened_gap(Duration::MAX, Duration::from_secs(u64::MAX)),
            Duration::from_secs(u64::MAX)
        );
    }

    #[tokio::test(start_paused = true)]
    async fn slow_failover_does_not_shorten_the_next_announce_gap() {
        let (wake_tx, wake_rx) = mpsc::channel(1);
        let (tx, mut discoveries) = mpsc::channel(1);
        let (_transfer_tx, transfer) = watch::channel(Transfer::starting(1));
        let failover_time = Duration::from_secs(75);
        let next_port = AtomicU16::new(1);
        let announce = async move |_| {
            time::sleep(failover_time).await;
            Ok(PeerInfo {
                interval: 1800,
                peers: vec![listed_peer(next_port.fetch_add(1, Ordering::Relaxed))],
            })
        };
        let replenisher = tokio::spawn(ConnectionManager::replenish(
            announce,
            transfer,
            Duration::from_secs(1800),
            wake_rx,
            tx,
            HashSet::new(),
        ));

        discoveries.recv().await.unwrap();
        let succeeded_at = time::Instant::now();
        wake_tx.send(()).await.unwrap();
        discoveries.recv().await.unwrap();

        assert_eq!(succeeded_at.elapsed(), MIN_ANNOUNCE_GAP + failover_time);
        drop(wake_tx);
        replenisher.await.unwrap();
    }

    #[tokio::test(start_paused = true)]
    async fn figures_that_change_during_the_announce_gap_are_the_ones_announced() {
        let (wake_tx, wake_rx) = mpsc::channel(1);
        let (tx, mut discoveries) = mpsc::channel(1);
        let (transfer_tx, transfer) = watch::channel(Transfer::starting(8));
        let (seen, mut announced) = mpsc::unbounded_channel();
        let announce = async move |current| {
            let _ = seen.send(current);
            Ok(PeerInfo {
                interval: 1800,
                peers: Vec::new(),
            })
        };
        let replenisher = tokio::spawn(ConnectionManager::replenish(
            announce,
            transfer,
            Duration::from_secs(1800),
            wake_rx,
            tx,
            HashSet::new(),
        ));

        discoveries.recv().await.unwrap();
        wake_tx.send(()).await.unwrap();
        time::sleep(MIN_ANNOUNCE_GAP / 2).await;
        transfer_tx.send_modify(|current| *current = current.after_storing(5));
        discoveries.recv().await.unwrap();

        assert_eq!(announced.recv().await, Some(Transfer::starting(8)));
        assert_eq!(
            announced.recv().await,
            Some(Transfer {
                uploaded: 0,
                downloaded: 5,
                left: 3,
            })
        );
        drop(wake_tx);
        replenisher.await.unwrap();
    }

    #[tokio::test]
    async fn only_pieces_that_reach_storage_count_as_transferred() {
        let dir = tempfile::tempdir().unwrap();
        let (_shutdown_tx, shutdown) = watch::channel(false);
        let (mut manager, _events) = manager_of(dir.path(), 3, shutdown);
        manager.piece_hashes = vec![sha1(b"abcd"), sha1(b"efgh"), sha1(b"ij")];
        manager.transfer.send_replace(Transfer::starting(10));
        manager.write_piece = Arc::new(|_, _| Ok(()));
        let after = |downloaded, left| Transfer {
            uploaded: 0,
            downloaded,
            left,
        };

        manager.begin_verification("peer".into(), 0, b"bad!".to_vec());
        settle_next(&mut manager).await;
        assert_eq!(manager.transfer(), after(0, 10));

        manager.begin_verification("peer".into(), 2, b"ij".to_vec());
        manager.begin_verification("peer".into(), 2, b"ij".to_vec());
        settle_next(&mut manager).await;
        assert_eq!(manager.transfer(), after(0, 10));
        settle_next(&mut manager).await;
        assert_eq!(manager.transfer(), after(2, 8));

        manager.begin_verification("peer".into(), 2, b"ij".to_vec());
        assert!(manager.piece_tasks.is_empty());
        assert_eq!(manager.transfer(), after(2, 8));

        manager.begin_verification("peer".into(), 0, b"abcd".to_vec());
        settle_next(&mut manager).await;
        settle_next(&mut manager).await;
        assert_eq!(manager.transfer(), after(6, 4));
    }

    fn manager_with_blocked_checkpoint(
        dir: &Path,
        shutdown: watch::Receiver<bool>,
    ) -> (ConnectionManager, mpsc::UnboundedReceiver<ProgressEvent>) {
        fs::create_dir(StatePaths::new(dir, "ab01").tmp).unwrap();
        manager_of(dir, 1, shutdown)
    }

    fn manager_of(
        dir: &Path,
        piece_count: usize,
        shutdown: watch::Receiver<bool>,
    ) -> (ConnectionManager, mpsc::UnboundedReceiver<ProgressEvent>) {
        manager_announcing_to(dir, piece_count, "http://127.0.0.1:1", shutdown)
    }

    fn manager_announcing_to(
        dir: &Path,
        piece_count: usize,
        tracker: &str,
        shutdown: watch::Receiver<bool>,
    ) -> (ConnectionManager, mpsc::UnboundedReceiver<ProgressEvent>) {
        manager_of_swarm(
            dir,
            piece_count,
            &[],
            tracker,
            STATE_WRITE_INTERVAL,
            shutdown,
        )
    }

    fn manager_of_swarm(
        dir: &Path,
        piece_count: usize,
        peers: &[Peer],
        tracker: &str,
        state_interval: Duration,
        shutdown: watch::Receiver<bool>,
    ) -> (ConnectionManager, mpsc::UnboundedReceiver<ProgressEvent>) {
        let info = Info {
            name: "payload".into(),
            piece_length: 1,
            pieces: Vec::new(),
            layout: Layout::Single {
                length: piece_count as u64,
            },
            private: false,
        };
        let storage = Storage::create(dir, &info).unwrap();
        let paths = StatePaths::new(dir, "ab01");
        let state = StateRecorder::new(
            TorrentState {
                version: state::STATE_VERSION,
                info_hash: "ab01".into(),
                name: info.name,
                destination: dir.into(),
                total_length: piece_count as u64,
                piece_length: 1,
                piece_count,
                have: "00".into(),
                status: Status::Downloading,
                updated_at: state::now_rfc3339(),
                download_rate: None,
                peers_live: None,
                upload_rate: None,
                seeding: false,
                pid: None,
                output_id: None,
                error: None,
                verified_at: None,
            },
            paths,
            state_interval,
        );
        let (progress_tx, progress_rx) = mpsc::unbounded_channel();
        let mut manager = ConnectionManager::new(
            Swarm {
                dialer: Dialer::new(
                    PieceLayout::new(1, piece_count as u64),
                    [0; 20],
                    "-TS0001-000000000000".into(),
                ),
                trackers: TrackerTiers::new(
                    TrackerRequest::from([0; 20], "peer".into(), 6881),
                    vec![vec![tracker.into()]],
                ),
                transfer: Transfer::starting(piece_count as u64),
            },
            vec![sha1(b"x"); piece_count],
            storage,
            progress_tx,
            Bitfield::new(piece_count),
            state,
            shutdown,
        );
        manager
            .roster
            .absorb(peers, ROSTER_CAP, time::Instant::now());
        (manager, progress_rx)
    }

    async fn recording_tracker() -> (String, mpsc::UnboundedReceiver<String>) {
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let url = format!("http://{}/announce", listener.local_addr().unwrap());
        let (seen, requests) = mpsc::unbounded_channel();
        tokio::spawn(async move {
            let body = "d8:intervali1800e5:peers0:e";
            let response = format!(
                "HTTP/1.1 200 OK\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{body}",
                body.len()
            );
            while let Ok((mut stream, _)) = listener.accept().await {
                let mut buffer = [0; 4096];
                let length = stream.read(&mut buffer).await.unwrap();
                let _ = seen.send(String::from_utf8_lossy(&buffer[..length]).into_owned());
                stream.write_all(response.as_bytes()).await.unwrap();
            }
        });
        (url, requests)
    }

    #[tokio::test]
    async fn the_replenisher_announces_the_pieces_stored_since_it_started() {
        let dir = tempfile::tempdir().unwrap();
        let (_shutdown_tx, shutdown) = watch::channel(false);
        let (tracker, mut requests) = recording_tracker().await;
        let (mut manager, _events) = manager_announcing_to(dir.path(), 2, &tracker, shutdown);
        requests.recv().await.unwrap();
        assert!(matches!(
            manager.rx.recv().await,
            Some(ManagerMessage::Announced(_))
        ));
        manager.request_peers_if_short();
        tokio::task::yield_now().await;

        manager.begin_verification("peer".into(), 0, b"x".to_vec());
        settle_next(&mut manager).await;
        settle_next(&mut manager).await;
        time::pause();
        time::advance(MIN_ANNOUNCE_GAP + Duration::from_millis(1)).await;
        time::resume();

        let request = time::timeout(Duration::from_secs(5), requests.recv())
            .await
            .unwrap()
            .unwrap();
        assert!(
            request.contains("uploaded=0&downloaded=1&left=1&"),
            "{request}"
        );
    }

    fn assert_checkpoint_failure(
        outcome: Outcome,
        mut progress: mpsc::UnboundedReceiver<ProgressEvent>,
    ) {
        let Outcome::Failed(reason) = outcome else {
            panic!("expected checkpoint failure, got {outcome:?}");
        };
        assert!(reason.contains("ab01.json"), "{reason}");
        let terminal_events: Vec<_> = std::iter::from_fn(|| progress.try_recv().ok())
            .filter(|event| {
                matches!(
                    event,
                    ProgressEvent::Completed | ProgressEvent::Failed { .. }
                )
            })
            .collect();
        assert!(matches!(
            terminal_events.as_slice(),
            [ProgressEvent::Failed { reason: event_reason }] if event_reason == &reason
        ));
    }

    #[tokio::test]
    async fn a_choked_end_game_peer_can_be_asked_again_when_it_recovers() {
        let dir = tempfile::tempdir().unwrap();
        let (_shutdown_tx, shutdown) = watch::channel(false);
        let (mut manager, _) = manager_with_blocked_checkpoint(dir.path(), shutdown);
        let mut requests = add_ready_peer(&mut manager);
        manager.end_game = true;
        manager.fill_request_slots();
        assert!(matches!(
            requests.try_recv(),
            Ok(ConnectionMessage::PieceRequest(0))
        ));

        manager.handle_message(ManagerMessage::ChokeState("test-peer".into(), true));
        assert!(requests.try_recv().is_err());
        assert!(!manager.piece_owners.contains_key(&0));
        manager.handle_message(ManagerMessage::ChokeState("test-peer".into(), false));
        assert!(matches!(
            requests.try_recv(),
            Ok(ConnectionMessage::PieceRequest(0))
        ));
    }

    #[tokio::test]
    async fn a_full_peer_queue_does_not_reserve_an_end_game_piece() {
        let dir = tempfile::tempdir().unwrap();
        let (_shutdown_tx, shutdown) = watch::channel(false);
        let (mut manager, _) = manager_with_blocked_checkpoint(dir.path(), shutdown);
        let mut requests = add_ready_peer(&mut manager);
        manager.connections["test-peer"]
            .tx
            .try_send(ConnectionMessage::Cancel(0))
            .unwrap();
        manager.end_game = true;
        manager.fill_request_slots();
        assert!(!manager.piece_owners.contains_key(&0));
        requests.try_recv().unwrap();
        manager.fill_request_slots();
        assert!(matches!(
            requests.try_recv(),
            Ok(ConnectionMessage::PieceRequest(0))
        ));
    }

    #[tokio::test]
    async fn unverified_blocks_contribute_to_speed_but_not_to_saved_progress() {
        let dir = tempfile::tempdir().unwrap();
        let (_shutdown_tx, shutdown) = watch::channel(false);
        let (mut manager, mut events) = manager_with_blocked_checkpoint(dir.path(), shutdown);
        let _requests = add_ready_peer(&mut manager);
        let connection = manager.connections.get("test-peer").unwrap();
        connection.pending_bytes.store(16384, Ordering::Relaxed);

        manager.handle_message(ManagerMessage::Disconnected("test-peer".into()));
        assert_eq!(manager.transfer(), Transfer::starting(1));
        assert_eq!(manager.bitfield.count(), 0);
        assert_eq!(manager.throughput.total_bytes(), 16384);
        assert!(matches!(
            events.try_recv(),
            Ok(ProgressEvent::BytesReceived(16384))
        ));
    }

    #[tokio::test]
    async fn checkpoint_failure_prevents_successful_stop() {
        let dir = tempfile::tempdir().unwrap();
        let (_shutdown_tx, shutdown) = watch::channel(true);
        let (mut manager, progress) = manager_with_blocked_checkpoint(dir.path(), shutdown);

        assert_checkpoint_failure(manager.download().await, progress);
    }

    #[tokio::test]
    async fn checkpoint_failure_prevents_successful_completion() {
        let dir = tempfile::tempdir().unwrap();
        let (_shutdown_tx, shutdown) = watch::channel(false);
        let (mut manager, progress) = manager_with_blocked_checkpoint(dir.path(), shutdown);
        queue_piece(&mut manager, b"x");

        assert_checkpoint_failure(manager.download().await, progress);
        assert_eq!(fs::read(dir.path().join("payload")).unwrap(), b"x");
    }

    #[tokio::test]
    async fn checkpoint_failure_preserves_piece_write_failure() {
        let dir = tempfile::tempdir().unwrap();
        let (_shutdown_tx, shutdown) = watch::channel(false);
        let (mut manager, progress) = manager_with_blocked_checkpoint(dir.path(), shutdown);
        manager.piece_hashes[0] = sha1(b"xy");
        queue_piece(&mut manager, b"xy");

        let outcome = manager.download().await;
        assert!(matches!(
            &outcome,
            Outcome::Failed(reason) if reason.contains("cannot write piece 0")
        ));
        assert_checkpoint_failure(outcome, progress);
    }

    fn add_ready_peer(manager: &mut ConnectionManager) -> mpsc::Receiver<ConnectionMessage> {
        let address = "test-peer".to_string();
        let (tx, rx) = mpsc::channel(1);
        manager.connections.insert(
            address.clone(),
            ConnectionHandle {
                choked: false,
                available_pieces: Bitfield::from(vec![0x80], manager.piece_hashes.len()),
                ..ConnectionHandle::new(address.clone(), manager.piece_hashes.len(), tx)
            },
        );
        rx
    }

    fn manager_with_pieces(dir: &Path, count: usize, piece_length: u64) -> ConnectionManager {
        let (_, shutdown) = watch::channel(false);
        let (mut manager, _) = manager_with_blocked_checkpoint(dir, shutdown);
        manager.piece_hashes = vec![sha1(b"x"); count];
        manager.bitfield = Bitfield::new(count);
        manager.requested_pieces = Bitfield::new(count);
        manager.piece_availability = PieceSelection::with_downloaded(count, 0);
        manager.dialer = Dialer::new(
            PieceLayout::new(piece_length, piece_length * count as u64),
            [0; 20],
            "peer".into(),
        );
        manager.end_game = true;
        manager
    }

    fn holding(pieces: &[u32], piece_count: usize) -> Bitfield {
        pieces
            .iter()
            .fold(Bitfield::new(piece_count), |mut field, &index| {
                field.insert(index);
                field
            })
    }

    fn add_peer(
        manager: &mut ConnectionManager,
        address: &str,
        pieces: &[u32],
    ) -> mpsc::Receiver<ConnectionMessage> {
        let (tx, rx) = mpsc::channel(32);
        manager.connections.insert(
            address.to_string(),
            ConnectionHandle {
                choked: false,
                available_pieces: holding(pieces, manager.piece_hashes.len()),
                ..ConnectionHandle::new(address.to_string(), manager.piece_hashes.len(), tx)
            },
        );
        rx
    }

    fn requested(rx: &mut mpsc::Receiver<ConnectionMessage>) -> Vec<u32> {
        std::iter::from_fn(|| rx.try_recv().ok())
            .filter_map(|message| match message {
                ConnectionMessage::PieceRequest(index) => Some(index),
                ConnectionMessage::Cancel(_) => None,
            })
            .collect()
    }

    fn queued(manager: &ConnectionManager, address: &str) -> Vec<u32> {
        manager.connections[address]
            .queue
            .iter()
            .map(|piece| piece.index)
            .collect()
    }

    fn owner_count(manager: &ConnectionManager, index: u32) -> usize {
        manager.piece_owners.get(&index).map_or(0, HashSet::len)
    }

    #[test]
    fn owner_cap_follows_the_byte_budget_within_its_bounds() {
        assert_eq!(end_game_owner_cap(16 << 20), 4);
        assert_eq!(end_game_owner_cap(32 << 20), 4);
        assert_eq!(end_game_owner_cap(4 << 20), 16);
        assert_eq!(end_game_owner_cap(256 << 10), 50);
        assert_eq!(end_game_owner_cap(0), 50);
    }

    #[tokio::test]
    async fn an_end_game_peer_is_given_one_piece_at_a_time() {
        let dir = tempfile::tempdir().unwrap();
        let mut manager = manager_with_pieces(dir.path(), 3, 16 << 20);
        let mut peer = add_peer(&mut manager, "a", &[0, 1, 2]);

        manager.fill_request_slots();
        manager.fill_request_slots();

        assert_eq!(requested(&mut peer), vec![0]);
        assert_eq!(queued(&manager, "a"), vec![0]);
    }

    #[tokio::test]
    async fn end_game_prefers_the_piece_with_the_fewest_owners() {
        let dir = tempfile::tempdir().unwrap();
        let mut manager = manager_with_pieces(dir.path(), 3, 16 << 20);
        let mut peers: Vec<_> = ["a", "b", "c"]
            .iter()
            .map(|address| add_peer(&mut manager, address, &[0, 1, 2]))
            .collect();

        manager.fill_request_slots();

        let mut taken: Vec<u32> = peers.iter_mut().flat_map(requested).collect();
        taken.sort();
        assert_eq!(taken, vec![0, 1, 2]);
    }

    #[tokio::test]
    async fn owners_of_one_piece_never_exceed_the_cap() {
        let dir = tempfile::tempdir().unwrap();
        let mut manager = manager_with_pieces(dir.path(), 1, 16 << 20);
        let _peers: Vec<_> = (0..10)
            .map(|peer| add_peer(&mut manager, &peer.to_string(), &[0]))
            .collect();

        manager.fill_request_slots();

        assert_eq!(owner_count(&manager, 0), 4);
        assert_eq!(
            manager
                .connections
                .values()
                .filter(|conn| conn.is_available())
                .count(),
            6
        );
    }

    #[tokio::test]
    async fn a_loser_is_cancelled_and_then_given_another_piece() {
        let dir = tempfile::tempdir().unwrap();
        let mut manager = manager_with_pieces(dir.path(), 2, 16 << 20);
        let _winner = add_peer(&mut manager, "winner", &[0]);
        let mut loser = add_peer(&mut manager, "loser", &[0]);
        manager.fill_request_slots();
        assert_eq!(requested(&mut loser), vec![0]);
        manager
            .connections
            .get_mut("loser")
            .unwrap()
            .available_pieces = holding(&[0, 1], manager.piece_hashes.len());

        manager.handle_message(ManagerMessage::PieceRecieved(
            "winner".into(),
            0,
            b"x".to_vec(),
        ));
        settle_next(&mut manager).await;

        assert!(matches!(loser.try_recv(), Ok(ConnectionMessage::Cancel(0))));
        assert_eq!(requested(&mut loser), vec![1]);
    }

    #[tokio::test]
    async fn a_late_copy_from_a_loser_leaves_its_new_piece_assigned() {
        let dir = tempfile::tempdir().unwrap();
        let mut manager = manager_with_pieces(dir.path(), 3, 16 << 20);
        let _winner = add_peer(&mut manager, "winner", &[0]);
        let mut loser = add_peer(&mut manager, "loser", &[0]);
        manager.fill_request_slots();
        manager
            .connections
            .get_mut("loser")
            .unwrap()
            .available_pieces = holding(&[0, 1, 2], manager.piece_hashes.len());
        let copy = |from: &str| ManagerMessage::PieceRecieved(from.into(), 0, b"x".to_vec());
        manager.handle_message(copy("winner"));
        settle_next(&mut manager).await;
        assert_eq!(requested(&mut loser), vec![0, 1]);

        manager.handle_message(copy("loser"));

        assert_eq!(queued(&manager, "loser"), vec![1]);
        assert!(requested(&mut loser).is_empty());
    }

    #[tokio::test]
    async fn pieces_of_vanished_owners_move_to_a_remaining_holder() {
        for departure in [
            ManagerMessage::ChokeState("a".into(), true),
            ManagerMessage::Disconnected("a".into()),
        ] {
            let dir = tempfile::tempdir().unwrap();
            let mut manager = manager_with_pieces(dir.path(), 2, 16 << 20);
            let mut leaver = add_peer(&mut manager, "a", &[1]);
            manager.fill_request_slots();
            assert_eq!(requested(&mut leaver), vec![1]);
            let mut stayer = add_peer(&mut manager, "b", &[0]);
            manager.fill_request_slots();
            assert_eq!(requested(&mut stayer), vec![0]);
            manager.connections.get_mut("b").unwrap().available_pieces =
                holding(&[0, 1], manager.piece_hashes.len());

            manager.handle_message(departure);

            assert_eq!(owner_count(&manager, 1), 0);
            manager.handle_message(ManagerMessage::PieceRecieved("b".into(), 0, b"x".to_vec()));
            assert_eq!(requested(&mut stayer), vec![1]);
        }
    }

    fn pipelining_manager(dir: &Path, count: usize, piece_length: u64) -> ConnectionManager {
        let mut manager = manager_with_pieces(dir, count, piece_length);
        manager.end_game = false;
        manager
    }

    #[tokio::test]
    async fn small_pieces_are_queued_until_they_cover_twice_the_request_window() {
        let dir = tempfile::tempdir().unwrap();
        let mut manager = pipelining_manager(dir.path(), 100, 256 << 10);
        let mut peer = add_peer(&mut manager, "a", &(0..100).collect::<Vec<_>>());

        manager.fill_request_slots();
        manager.fill_request_slots();

        assert_eq!(requested(&mut peer).len(), 8);
    }

    #[tokio::test]
    async fn a_huge_piece_is_queued_alone() {
        let dir = tempfile::tempdir().unwrap();
        let mut manager = pipelining_manager(dir.path(), 100, 16 << 20);
        let mut peer = add_peer(&mut manager, "a", &(0..100).collect::<Vec<_>>());

        manager.fill_request_slots();

        assert_eq!(requested(&mut peer).len(), 1);
    }

    #[tokio::test]
    async fn every_queued_piece_is_released_when_a_peer_chokes_or_leaves() {
        for departure in [
            ManagerMessage::ChokeState("a".into(), true),
            ManagerMessage::Disconnected("a".into()),
        ] {
            let dir = tempfile::tempdir().unwrap();
            let mut manager = pipelining_manager(dir.path(), 100, 256 << 10);
            let mut peer = add_peer(&mut manager, "a", &(0..100).collect::<Vec<_>>());
            manager.fill_request_slots();
            assert_eq!(requested(&mut peer).len(), 8);

            manager.handle_message(departure);

            assert!(manager.piece_owners.is_empty());
            assert_eq!(manager.requested_pieces.count(), 0);
        }
    }

    #[tokio::test]
    async fn a_bad_piece_is_released_and_the_rest_of_that_peers_queue_is_kept() {
        let dir = tempfile::tempdir().unwrap();
        let mut manager = pipelining_manager(dir.path(), 100, 256 << 10);
        let mut peer = add_peer(&mut manager, "a", &every_piece(100));
        manager.fill_request_slots();
        let first = requested(&mut peer);

        manager.handle_message(piece_from("a", first[0], b"bad"));
        settle_next(&mut manager).await;

        let replacements: Vec<u32> = std::iter::from_fn(|| peer.try_recv().ok())
            .map(|message| match message {
                ConnectionMessage::PieceRequest(index) => index,
                ConnectionMessage::Cancel(index) => panic!("cancelled {index}"),
            })
            .collect();
        assert_eq!(replacements.len(), 1);
        assert_eq!(queued(&manager, "a"), [&first[1..], &replacements].concat());
        assert_eq!(owner_count(&manager, first[0]), 0);
        assert!(!manager.requested_pieces.check_piece(first[0]));
        assert!(
            first[1..]
                .iter()
                .all(|&index| owner_count(&manager, index) == 1)
        );
    }

    #[tokio::test]
    async fn a_late_copy_leaves_the_rest_of_the_senders_queue_intact() {
        let dir = tempfile::tempdir().unwrap();
        let (_shutdown_tx, shutdown) = watch::channel(false);
        let (mut manager, _events) = manager_of(dir.path(), 100, shutdown);
        with_piece_length(&mut manager, 256 << 10);
        let mut winner = add_peer(&mut manager, "winner", &every_piece(100));
        manager.fill_request_slots();
        let shared = requested(&mut winner)[0];
        let _loser = add_peer(&mut manager, "loser", &every_piece(100));
        manager.fill_request_slots();
        manager.assign("loser", shared);
        let writes = block_writes(&mut manager);
        manager.handle_message(piece_from("winner", shared, b"x"));
        let kept: Vec<u32> = queued(&manager, "loser")
            .into_iter()
            .filter(|&index| index != shared)
            .collect();

        manager.handle_message(piece_from("loser", shared, b"x"));
        assert_eq!(queued(&manager, "loser"), kept);
        settle_next(&mut manager).await;
        manager.handle_message(piece_from("loser", shared, b"x"));

        assert_eq!(queued(&manager, "loser"), kept);
        writes.release();
    }

    #[tokio::test]
    async fn tiny_pieces_leave_room_to_cancel_on_the_instruction_channel() {
        let dir = tempfile::tempdir().unwrap();
        let mut manager = pipelining_manager(dir.path(), 500, 16 << 10);
        let (tx, mut peer) = mpsc::channel(INSTRUCTION_CAPACITY);
        add_silent_peer(&mut manager, "a");
        let conn = manager.connections.get_mut("a").unwrap();
        conn.choked = false;
        conn.tx = tx;
        conn.available_pieces = holding(&every_piece(500), 500);

        manager.fill_request_slots();

        let taken = queued(&manager, "a");
        assert_eq!(taken.len(), MAX_QUEUED_PIECES);
        assert!(taken.len() * (16 << 10) >= REQUEST_WINDOW_BYTES as usize);
        manager.finalize_piece(taken[0]);
        assert_eq!(requested(&mut peer), taken);
        assert!(queued(&manager, "a") == taken[1..]);
    }

    #[tokio::test]
    async fn an_idle_peer_duplicates_the_pieces_furthest_back_in_a_slow_queue() {
        let dir = tempfile::tempdir().unwrap();
        let mut manager = pipelining_manager(dir.path(), 8, 256 << 10);
        let mut slow = add_peer(&mut manager, "slow", &(0..8).collect::<Vec<_>>());
        manager.fill_request_slots();
        let queued = requested(&mut slow);
        assert_eq!(queued.len(), 8);
        let mut fast = add_peer(&mut manager, "fast", &(0..8).collect::<Vec<_>>());

        manager.fill_request_slots();

        let stolen = requested(&mut fast);
        assert_eq!(
            stolen,
            queued.iter().rev().take(4).copied().collect::<Vec<_>>()
        );
    }

    #[tokio::test]
    async fn a_huge_piece_is_followed_only_once_it_is_nearly_complete() {
        let dir = tempfile::tempdir().unwrap();
        let mut manager = pipelining_manager(dir.path(), 100, 16 << 20);
        let mut peer = add_peer(&mut manager, "a", &(0..100).collect::<Vec<_>>());
        manager.fill_request_slots();
        let first = requested(&mut peer)[0];
        let receiving = manager.connections["a"].receiving.clone();

        receiving.record(first, 14 << 20);
        manager.handle_message(ManagerMessage::QueueRunningLow);
        assert!(requested(&mut peer).is_empty());

        receiving.record(first, (14 << 20) + 16384);
        manager.handle_message(ManagerMessage::QueueRunningLow);
        assert_eq!(requested(&mut peer).len(), 1);
        assert_eq!(
            manager.connections["a"].in_flight(),
            Some((first, (14 << 20) + 16384))
        );
    }

    #[tokio::test]
    async fn end_game_drains_a_slow_peers_queue_through_a_fast_one() {
        let dir = tempfile::tempdir().unwrap();
        let (_shutdown_tx, shutdown) = watch::channel(false);
        let (mut manager, _events) = manager_of(dir.path(), 8, shutdown);
        with_piece_length(&mut manager, 256 << 10);
        let mut slow = add_peer(&mut manager, "slow", &(0..8).collect::<Vec<_>>());
        manager.fill_request_slots();
        requested(&mut slow);
        let mut fast = add_peer(&mut manager, "fast", &(0..8).collect::<Vec<_>>());
        manager.fill_request_slots();
        let mut pending = requested(&mut fast);

        while let Some(index) = pending.pop() {
            manager.handle_message(piece_from("fast", index, b"x"));
            while let Some(finished) = manager.piece_tasks.join_next().await {
                manager.advance(finished);
            }
            pending.extend(requested(&mut fast));
        }

        assert_eq!(manager.bitfield.count(), 8);
    }

    fn manager_before_end_game(dir: &Path, piece_count: usize) -> ConnectionManager {
        let (_, shutdown) = watch::channel(false);
        let (mut manager, _) = manager_with_blocked_checkpoint(dir, shutdown);
        manager.piece_hashes = vec![[0; 20]; piece_count];
        manager.bitfield = Bitfield::new(piece_count);
        manager.requested_pieces = Bitfield::new(piece_count);
        manager.piece_availability = PieceSelection::with_downloaded(piece_count, 0);
        manager
    }

    fn add_silent_peer(manager: &mut ConnectionManager, address: &str) {
        let (tx, _) = mpsc::channel(1);
        manager.connections.insert(
            address.to_string(),
            ConnectionHandle::new(address.to_string(), manager.piece_hashes.len(), tx),
        );
    }

    fn availability(counts: &[u32]) -> PieceSelection {
        let mut selection = PieceSelection::with_downloaded(counts.len(), 0);
        counts.iter().enumerate().for_each(|(index, &count)| {
            (0..count).for_each(|_| selection.increment_piece(index));
        });
        selection
    }

    #[tokio::test]
    async fn each_peer_counts_once_per_piece_and_takes_it_back_when_it_leaves() {
        let dir = tempfile::tempdir().unwrap();
        let mut manager = manager_before_end_game(dir.path(), 4);
        add_silent_peer(&mut manager, "a");
        add_silent_peer(&mut manager, "b");
        let bitfield = |byte| Bitfield::from(vec![byte], 4);

        [
            ManagerMessage::BitfieldReceived("a".into(), bitfield(0b1100_1111)),
            ManagerMessage::PieceAvailable("a".into(), 0),
            ManagerMessage::PieceAvailable("a".into(), 2),
            ManagerMessage::BitfieldReceived("a".into(), bitfield(0b1010_0000)),
            ManagerMessage::PieceAvailable("b".into(), 0),
        ]
        .into_iter()
        .for_each(|message| {
            manager.handle_message(message);
        });

        assert_eq!(manager.piece_availability, availability(&[2, 1, 1, 0]));
        assert_eq!(manager.connections["a"].available_pieces.count(), 3);

        manager.handle_message(ManagerMessage::Disconnected("a".into()));

        assert_eq!(manager.piece_availability, availability(&[1, 0, 0, 0]));
    }

    #[tokio::test]
    async fn a_have_for_a_piece_the_torrent_lacks_is_ignored() {
        let dir = tempfile::tempdir().unwrap();
        let mut manager = manager_before_end_game(dir.path(), 4);
        add_silent_peer(&mut manager, "a");

        manager.handle_message(ManagerMessage::PieceAvailable("a".into(), 4));
        manager.handle_message(ManagerMessage::PieceAvailable("a".into(), u32::MAX));

        assert_eq!(manager.connections["a"].available_pieces.count(), 0);
        assert_eq!(manager.piece_availability, availability(&[0; 4]));
    }

    #[tokio::test]
    async fn end_game_starts_when_all_is_spoken_for_or_little_remains() {
        let dir = tempfile::tempdir().unwrap();
        let mut manager = manager_before_end_game(dir.path(), 20);
        assert!(!manager.should_enter_end_game());

        (0..10).for_each(|index| manager.bitfield.set_downloaded(index));
        (10..19).for_each(|index| {
            manager.requested_pieces.insert(index);
        });
        assert!(!manager.should_enter_end_game());

        manager.requested_pieces.insert(19);
        assert!(manager.should_enter_end_game());

        manager.requested_pieces = Bitfield::new(20);
        (10..14).for_each(|index| manager.bitfield.set_downloaded(index));
        assert!(!manager.should_enter_end_game());

        manager.bitfield.set_downloaded(14);
        assert!(manager.should_enter_end_game());

        (15..20).for_each(|index| manager.bitfield.set_downloaded(index));
        assert!(!manager.should_enter_end_game());
    }

    struct BlockedWrites {
        entered: mpsc::UnboundedReceiver<u32>,
        release: std::sync::mpsc::Sender<()>,
    }

    impl BlockedWrites {
        fn release(self) {
            drop(self.release);
        }
    }

    fn block_writes(manager: &mut ConnectionManager) -> BlockedWrites {
        let (entered_tx, entered) = mpsc::unbounded_channel();
        let (release, gate) = std::sync::mpsc::channel::<()>();
        let gate = std::sync::Mutex::new(gate);
        let write = manager.write_piece.clone();
        manager.write_piece = Arc::new(move |index, piece: &[u8]| {
            let _ = entered_tx.send(index);
            let _ = gate.lock().unwrap().recv_timeout(Duration::from_secs(3));
            write(index, piece)
        });
        BlockedWrites { entered, release }
    }

    fn piece_from(address: &str, index: u32, piece: &[u8]) -> ManagerMessage {
        ManagerMessage::PieceRecieved(address.into(), index, piece.to_vec())
    }

    fn downloaded_events(progress: &mut mpsc::UnboundedReceiver<ProgressEvent>) -> usize {
        std::iter::from_fn(|| progress.try_recv().ok())
            .filter(|event| matches!(event, ProgressEvent::PieceDownloaded))
            .count()
    }

    fn saved_state(dir: &Path) -> TorrentState {
        state::load(&StatePaths::new(dir, "ab01").json)
            .unwrap()
            .unwrap()
    }

    async fn checkpointed(dir: &Path) {
        let path = StatePaths::new(dir, "ab01").json;
        time::timeout(Duration::from_secs(10), async {
            while !path.exists() {
                time::sleep(Duration::from_millis(10)).await;
            }
        })
        .await
        .unwrap();
    }

    async fn settled() {
        time::sleep(Duration::from_millis(200)).await;
    }

    fn run(mut manager: ConnectionManager) -> tokio::task::JoinHandle<Outcome> {
        tokio::spawn(async move { manager.download().await })
    }

    #[tokio::test]
    async fn a_blocked_write_leaves_the_delivering_peer_downloading() {
        let dir = tempfile::tempdir().unwrap();
        let (shutdown_tx, shutdown) = watch::channel(false);
        let (mut manager, mut events) = manager_of(dir.path(), 20, shutdown);
        with_piece_length(&mut manager, 16 << 20);
        let mut requests = add_peer(&mut manager, "a", &every_piece(20));
        manager.fill_request_slots();
        let first = requested(&mut requests)[0];
        let writes = block_writes(&mut manager);
        let messages = manager.tx.clone();
        let download = run(manager);

        messages.send(piece_from("a", first, b"x")).await.unwrap();
        let next = time::timeout(Duration::from_secs(1), requests.recv())
            .await
            .unwrap();

        assert!(matches!(
            next,
            Some(ConnectionMessage::PieceRequest(index)) if index != first
        ));
        checkpointed(dir.path()).await;
        assert_eq!(downloaded_events(&mut events), 0);
        assert_eq!(saved_state(dir.path()).have, "000000");
        writes.release();
        shutdown_tx.send(true).unwrap();
        assert_eq!(download.await.unwrap(), Outcome::Stopped);
    }

    #[tokio::test]
    async fn stop_waits_for_a_pending_piece_and_records_it() {
        let dir = tempfile::tempdir().unwrap();
        let (shutdown_tx, shutdown) = watch::channel(false);
        let (mut manager, mut events) = manager_of(dir.path(), 8, shutdown);
        let _requests = add_peer(&mut manager, "a", &every_piece(8));
        let mut writes = block_writes(&mut manager);
        let messages = manager.tx.clone();
        let download = run(manager);

        messages.send(piece_from("a", 0, b"x")).await.unwrap();
        writes.entered.recv().await.unwrap();
        shutdown_tx.send(true).unwrap();
        settled().await;
        assert!(!download.is_finished());
        writes.release();

        assert_eq!(download.await.unwrap(), Outcome::Stopped);
        let saved = saved_state(dir.path());
        assert_eq!((saved.status, saved.have.as_str()), (Status::Stopped, "80"));
        assert_eq!(downloaded_events(&mut events), 1);
        let checkpoint = fs::metadata(StatePaths::new(dir.path(), "ab01").json)
            .and_then(|metadata| metadata.modified())
            .unwrap();
        let info = Info {
            name: "payload".into(),
            piece_length: 1,
            pieces: Vec::new(),
            layout: Layout::Single { length: 8 },
            private: false,
        };
        assert!(Storage::matches_checkpoint(
            dir.path(),
            &info,
            Some(checkpoint)
        ));
    }

    #[tokio::test]
    async fn stopping_during_the_final_write_completes_the_download() {
        let dir = tempfile::tempdir().unwrap();
        let (shutdown_tx, shutdown) = watch::channel(false);
        let (mut manager, _events) = manager_of(dir.path(), 1, shutdown);
        let _requests = add_peer(&mut manager, "a", &[0]);
        let mut writes = block_writes(&mut manager);
        let messages = manager.tx.clone();
        let download = run(manager);

        messages.send(piece_from("a", 0, b"x")).await.unwrap();
        writes.entered.recv().await.unwrap();
        shutdown_tx.send(true).unwrap();
        writes.release();

        assert_eq!(download.await.unwrap(), Outcome::Completed);
        let saved = saved_state(dir.path());
        assert_eq!(
            (saved.status, saved.have.as_str()),
            (Status::Completed, "80")
        );
    }

    #[tokio::test]
    async fn a_duplicate_of_a_pending_piece_is_dropped() {
        let dir = tempfile::tempdir().unwrap();
        let (shutdown_tx, shutdown) = watch::channel(false);
        let (mut manager, mut events) = manager_of(dir.path(), 8, shutdown);
        let _first = add_peer(&mut manager, "a", &every_piece(8));
        let _second = add_peer(&mut manager, "b", &every_piece(8));
        let mut writes = block_writes(&mut manager);
        let messages = manager.tx.clone();
        let download = run(manager);

        messages.send(piece_from("a", 0, b"x")).await.unwrap();
        messages.send(piece_from("b", 0, b"x")).await.unwrap();
        writes.entered.recv().await.unwrap();
        settled().await;
        shutdown_tx.send(true).unwrap();
        writes.release.send(()).unwrap();
        writes.release.send(()).unwrap();

        assert_eq!(download.await.unwrap(), Outcome::Stopped);
        assert!(writes.entered.try_recv().is_err());
        assert_eq!(downloaded_events(&mut events), 1);
    }

    #[tokio::test]
    async fn a_mismatched_piece_is_asked_for_again_even_after_a_duplicate() {
        let dir = tempfile::tempdir().unwrap();
        let (shutdown_tx, shutdown) = watch::channel(false);
        let (mut manager, mut events) = manager_of(dir.path(), 8, shutdown);
        let mut first = add_peer(&mut manager, "a", &[0]);
        let _second = add_peer(&mut manager, "b", &[0]);
        manager.end_game = true;
        manager.fill_request_slots();
        assert_eq!(requested(&mut first), [0]);
        let messages = manager.tx.clone();
        let download = run(manager);

        messages.send(piece_from("a", 0, b"y")).await.unwrap();
        messages.send(piece_from("b", 0, b"y")).await.unwrap();
        settled().await;

        assert!(requested(&mut first).contains(&0));
        assert!(
            std::iter::from_fn(|| events.try_recv().ok())
                .any(|event| matches!(event, ProgressEvent::HashMismatch { index: 0 }))
        );
        shutdown_tx.send(true).unwrap();
        assert_eq!(download.await.unwrap(), Outcome::Stopped);
    }

    #[tokio::test]
    async fn a_write_failing_while_stopping_fails_the_download() {
        let dir = tempfile::tempdir().unwrap();
        let (shutdown_tx, shutdown) = watch::channel(false);
        let (mut manager, _events) = manager_of(dir.path(), 8, shutdown);
        let _requests = add_peer(&mut manager, "a", &every_piece(8));
        manager.write_piece = Arc::new(|_, _| Err(io::Error::other("disk gone")));
        let mut writes = block_writes(&mut manager);
        let messages = manager.tx.clone();
        let download = run(manager);

        messages.send(piece_from("a", 3, b"x")).await.unwrap();
        writes.entered.recv().await.unwrap();
        shutdown_tx.send(true).unwrap();
        writes.release();

        assert!(matches!(
            download.await.unwrap(),
            Outcome::Failed(reason) if reason.contains("cannot write piece 3: disk gone")
        ));
        let saved = saved_state(dir.path());
        assert_eq!((saved.status, saved.have.as_str()), (Status::Failed, "00"));
    }

    #[tokio::test]
    async fn pending_writes_are_bounded_while_shutdown_stays_responsive() {
        let dir = tempfile::tempdir().unwrap();
        let (shutdown_tx, shutdown) = watch::channel(false);
        let piece_count = MAX_PENDING_PIECES + 4;
        let (mut manager, mut events) = manager_of(dir.path(), piece_count, shutdown);
        let _requests = add_peer(&mut manager, "a", &every_piece(piece_count as u32));
        let mut writes = block_writes(&mut manager);
        let messages = manager.tx.clone();
        let download = run(manager);

        for index in 0..piece_count as u32 {
            messages.send(piece_from("a", index, b"x")).await.unwrap();
        }
        settled().await;
        shutdown_tx.send(true).unwrap();
        drop(writes.release);

        assert_eq!(download.await.unwrap(), Outcome::Stopped);
        assert_eq!(downloaded_events(&mut events), MAX_PENDING_PIECES);
        assert!(writes.entered.try_recv().is_ok());
    }

    #[cfg(unix)]
    #[tokio::test]
    async fn the_terminal_state_waits_for_the_checkpoint_in_flight() {
        let dir = tempfile::tempdir().unwrap();
        let (shutdown_tx, shutdown) = watch::channel(false);
        let (mut manager, _events) = manager_of(dir.path(), 8, shutdown);
        let paths = StatePaths::new(dir.path(), "ab01");
        assert!(
            std::process::Command::new("mkfifo")
                .arg(&paths.tmp)
                .status()
                .unwrap()
                .success()
        );
        let reader_path = dir.path().join("fifo");
        fs::hard_link(&paths.tmp, &reader_path).unwrap();
        let _requests = add_peer(&mut manager, "a", &every_piece(8));
        let messages = manager.tx.clone();
        let download = run(manager);
        settled().await;

        messages.send(piece_from("a", 0, b"x")).await.unwrap();
        settled().await;
        shutdown_tx.send(true).unwrap();
        settled().await;
        assert!(!download.is_finished());
        assert!(!paths.json.exists());
        fs::remove_file(&paths.tmp).unwrap();
        let stale = tokio::task::spawn_blocking(move || fs::read(reader_path));

        assert_eq!(download.await.unwrap(), Outcome::Stopped);
        stale.await.unwrap().unwrap();
        let saved = saved_state(dir.path());
        assert_eq!((saved.status, saved.have.as_str()), (Status::Stopped, "80"));
    }

    const UNHURRIED_CHECKPOINTS: Duration = Duration::from_secs(86_400);
    const NO_TRACKER: &str = "http://127.0.0.1:1";

    async fn greet(listener: &TcpListener) -> TcpStream {
        let (mut stream, _) = time::timeout(Duration::from_secs(5), listener.accept())
            .await
            .expect("no connection arrived")
            .unwrap();
        let mut handshake = [0; 68];
        stream.read_exact(&mut handshake).await.unwrap();
        let port = listener.local_addr().unwrap().port();
        handshake[48..].copy_from_slice(format!("-TS0001-greeting{port:04x}").as_bytes());
        stream.write_all(&handshake).await.unwrap();
        stream
    }

    async fn skip(duration: Duration) {
        time::pause();
        time::advance(duration).await;
        time::resume();
    }

    async fn peers_in_phase(events: &mut mpsc::UnboundedReceiver<ProgressEvent>, phase: PeerPhase) {
        time::timeout(Duration::from_secs(5), async {
            while let Some(event) = events.recv().await {
                if matches!(&event, ProgressEvent::Peers(rows) if rows.iter().any(|row| row.phase == phase))
                {
                    return;
                }
            }
        })
        .await
        .expect("the phase was never reported");
    }

    async fn tracker_answered(events: &mut mpsc::UnboundedReceiver<ProgressEvent>) {
        time::timeout(Duration::from_secs(5), async {
            while let Some(event) = events.recv().await {
                if matches!(event, ProgressEvent::TrackerPeers { .. }) {
                    return;
                }
            }
        })
        .await
        .expect("the answer was never reported");
    }

    fn refusal(is_definitive: bool) -> AnnounceFailure {
        AnnounceFailure {
            reason: "unregistered torrent".into(),
            is_definitive,
        }
    }

    fn announce_failed(failure: AnnounceFailure) -> ManagerMessage {
        ManagerMessage::AnnounceFailed {
            failure,
            retry_in: ANNOUNCE_RETRY_BASE_DELAY,
        }
    }

    fn reported_retries(events: &mut mpsc::UnboundedReceiver<ProgressEvent>) -> Vec<u64> {
        std::iter::from_fn(|| events.try_recv().ok())
            .filter_map(|event| match event {
                ProgressEvent::AnnounceFailed { retry_in_secs, .. } => Some(retry_in_secs),
                _ => None,
            })
            .collect()
    }

    #[tokio::test(start_paused = true)]
    async fn the_first_announce_backs_off_despite_wakes_until_it_succeeds() {
        let (wake_tx, wake_rx) = mpsc::channel(1);
        let (tx, mut messages) = mpsc::channel(1);
        let (_transfer_tx, transfer) = watch::channel(Transfer::starting(1));
        let (called, mut calls) = mpsc::unbounded_channel();
        let answered = AtomicUsize::new(0);
        let announce = async move |_| {
            let _ = called.send(time::Instant::now());
            match answered.fetch_add(1, Ordering::Relaxed) {
                0..7 => Err(refusal(false)),
                _ => Ok(PeerInfo {
                    interval: 1800,
                    peers: vec![listed_peer(1)],
                }),
            }
        };
        let started = time::Instant::now();
        let replenisher = tokio::spawn(ConnectionManager::keep_announcing(
            announce, transfer, wake_rx, tx,
        ));
        let waker = tokio::spawn(async move { while wake_tx.send(()).await.is_ok() {} });

        let mut retries = Vec::new();
        let listed = loop {
            match messages.recv().await.unwrap() {
                ManagerMessage::AnnounceFailed { retry_in, .. } => retries.push(retry_in.as_secs()),
                ManagerMessage::Announced(peers) => break peers,
                _ => panic!("unexpected message"),
            }
        };
        let mut previous = started;
        let mut gaps = Vec::new();
        for _ in 0..9 {
            let at = calls.recv().await.unwrap();
            gaps.push((at - previous).as_secs());
            previous = at;
        }

        assert_eq!(retries, [10, 20, 40, 80, 160, 300, 300]);
        assert_eq!(listed, [listed_peer(1)]);
        assert_eq!(gaps, [0, 10, 20, 40, 80, 160, 300, 300, 60]);
        replenisher.abort();
        waker.abort();
    }

    #[tokio::test]
    async fn a_definitive_refusal_fails_a_download_without_live_peers() {
        let dir = tempfile::tempdir().unwrap();
        let (_shutdown_tx, shutdown) = watch::channel(false);
        let (mut manager, mut events) = manager_of(dir.path(), 8, shutdown);

        assert_eq!(
            manager.handle_message(announce_failed(refusal(false))),
            None
        );
        assert_eq!(reported_retries(&mut events), [10]);
        assert_eq!(
            manager.handle_message(announce_failed(refusal(true))),
            Some(Outcome::Failed("unregistered torrent".into()))
        );
    }

    #[tokio::test]
    async fn a_refusal_does_not_fail_a_download_whose_last_piece_is_being_stored() {
        let dir = tempfile::tempdir().unwrap();
        let (_shutdown_tx, shutdown) = watch::channel(false);
        let (mut manager, _events) = manager_of(dir.path(), 1, shutdown);
        manager.begin_verification("peer".into(), 0, b"x".to_vec());

        assert_eq!(manager.handle_message(announce_failed(refusal(true))), None);
        settle_next(&mut manager).await;
        assert_eq!(manager.handle_message(announce_failed(refusal(true))), None);
        let written = manager.piece_tasks.join_next().await.unwrap();
        assert_eq!(manager.advance(written), Some(Outcome::Completed));
    }

    #[tokio::test]
    async fn a_refusal_still_fails_when_other_pieces_are_missing() {
        let dir = tempfile::tempdir().unwrap();
        let (_shutdown_tx, shutdown) = watch::channel(false);
        let (mut manager, _events) = manager_of(dir.path(), 2, shutdown);
        manager.begin_verification("peer".into(), 0, b"x".to_vec());

        assert!(
            manager
                .handle_message(announce_failed(refusal(true)))
                .is_some()
        );
    }

    async fn seeder_with_a_joined_tracker(
        dir: &Path,
        shutdown: watch::Receiver<bool>,
    ) -> (
        ConnectionManager,
        mpsc::UnboundedReceiver<ProgressEvent>,
        mpsc::UnboundedReceiver<String>,
    ) {
        let (tracker, mut requests) = recording_tracker().await;
        let (mut manager, events) = manager_announcing_to(dir, 1, &tracker, shutdown);
        requests.recv().await.unwrap();
        let announced = manager.rx.recv().await.unwrap();
        assert!(matches!(announced, ManagerMessage::Announced(_)));
        manager.handle_message(announced);
        (manager, events, requests)
    }

    #[tokio::test]
    async fn completion_is_announced_once_a_tracker_finally_answers() {
        let dir = tempfile::tempdir().unwrap();
        let (_shutdown_tx, shutdown) = watch::channel(false);
        let (tracker, mut requests) = recording_tracker().await;
        let (mut manager, _events) = manager_announcing_to(dir.path(), 1, &tracker, shutdown);
        manager.keep_seeding();
        holds_everything(&mut manager);

        manager.begin_seeding().await.unwrap();
        assert!(matches!(
            manager.rx.recv().await,
            Some(ManagerMessage::Announced(_))
        ));
        manager.on_sample_tick();
        manager.completed_announce.take().unwrap().await.unwrap();
        manager.on_sample_tick();

        assert!(manager.completed_announce.is_none());
        assert_eq!(completed_announces(&mut requests), 1);
    }

    fn holds_everything(manager: &mut ConnectionManager) {
        manager.bitfield.set_downloaded(0);
        manager.have.send_modify(|have| have.set_downloaded(0));
    }

    async fn seeding_started(events: &mut mpsc::UnboundedReceiver<ProgressEvent>) {
        time::timeout(Duration::from_secs(5), async {
            while !matches!(events.recv().await.unwrap(), ProgressEvent::Seeding) {}
        })
        .await
        .expect("never started seeding");
    }

    async fn slow_udp_tracker() -> (String, mpsc::UnboundedReceiver<&'static str>) {
        let socket = tokio::net::UdpSocket::bind("127.0.0.1:0").await.unwrap();
        let url = format!("udp://{}", socket.local_addr().unwrap());
        let (seen, requests) = mpsc::unbounded_channel();
        tokio::spawn(async move {
            let mut buffer = [0; 1024];
            loop {
                let (length, client) = socket.recv_from(&mut buffer).await.unwrap();
                let is_connect = buffer[8..12] == [0; 4];
                let _ = seen.send(match (is_connect, buffer[length - 15]) {
                    (true, _) => "connect",
                    (false, 1) => "completed",
                    (false, 2) => "started",
                    (false, _) => "other",
                });
                let (action, body): (u8, &[u8]) = if is_connect {
                    time::sleep(Duration::from_millis(300)).await;
                    (0, b"abcdefgh")
                } else {
                    (1, &[0, 0, 7, 8, 0, 0, 0, 0, 0, 0, 0, 0])
                };
                let reply = [&[0, 0, 0, action][..], &buffer[12..16], body].concat();
                socket.send_to(&reply, client).await.unwrap();
            }
        });
        (url, requests)
    }

    #[tokio::test]
    async fn stopping_while_a_slow_tracker_is_contacted_still_announces_completion_once() {
        for connects_before_the_stop in [1, 2] {
            let dir = tempfile::tempdir().unwrap();
            let (shutdown_tx, shutdown) = watch::channel(false);
            let (tracker, mut requests) = slow_udp_tracker().await;
            let (mut manager, _events) = manager_announcing_to(dir.path(), 1, &tracker, shutdown);
            manager.keep_seeding();
            holds_everything(&mut manager);
            let download = run(manager);
            for _ in 0..connects_before_the_stop {
                time::timeout(Duration::from_secs(5), async {
                    while requests.recv().await.unwrap() != "connect" {}
                })
                .await
                .expect("the tracker was not contacted");
            }

            shutdown_tx.send(true).unwrap();
            assert_eq!(download.await.unwrap(), Outcome::SeedingStopped);

            let completed = std::iter::from_fn(|| requests.try_recv().ok())
                .filter(|&request| request == "completed")
                .count();
            assert_eq!(completed, 1, "after {connects_before_the_stop} connects");
        }
    }

    fn completed_announces(requests: &mut mpsc::UnboundedReceiver<String>) -> usize {
        std::iter::from_fn(|| requests.try_recv().ok())
            .filter(|request| request.contains("event=completed"))
            .count()
    }

    #[tokio::test]
    async fn finishing_with_seed_records_completion_and_carries_on() {
        let dir = tempfile::tempdir().unwrap();
        let (shutdown_tx, shutdown) = watch::channel(false);
        let (mut manager, mut events, mut requests) =
            seeder_with_a_joined_tracker(dir.path(), shutdown).await;
        manager.keep_seeding();
        manager.begin_verification("peer".into(), 0, b"x".to_vec());
        let download = run(manager);

        seeding_started(&mut events).await;
        let state = saved_state(dir.path());
        assert_eq!(state.status, Status::Completed);
        assert!(state.seeding);
        assert_eq!(state.upload_rate, Some(0));
        let announce = time::timeout(Duration::from_secs(5), requests.recv())
            .await
            .unwrap()
            .unwrap();
        assert!(announce.contains("event=completed"), "{announce}");
        assert!(announce.contains("left=0&"), "{announce}");
        assert!(!download.is_finished());

        shutdown_tx.send(true).unwrap();

        assert_eq!(download.await.unwrap(), Outcome::SeedingStopped);
        let state = saved_state(dir.path());
        assert_eq!(state.status, Status::Completed);
        assert!(!state.seeding);
        assert_eq!(state.upload_rate, None);
        assert_eq!(completed_announces(&mut requests), 0);
        let rest = std::iter::from_fn(|| events.try_recv().ok()).collect::<Vec<_>>();
        assert!(!rest.iter().any(|event| matches!(
            event,
            ProgressEvent::Completed | ProgressEvent::SeedingStopped
        )));
    }

    #[tokio::test]
    async fn stopping_as_a_seeding_download_finishes_announces_completion_once() {
        let dir = tempfile::tempdir().unwrap();
        let (shutdown_tx, shutdown) = watch::channel(false);
        let (mut manager, mut events, mut requests) =
            seeder_with_a_joined_tracker(dir.path(), shutdown).await;
        manager.keep_seeding();
        let mut writes = block_writes(&mut manager);
        manager.begin_verification("peer".into(), 0, b"x".to_vec());
        let download = run(manager);
        writes.entered.recv().await.unwrap();

        shutdown_tx.send(true).unwrap();
        settled().await;
        writes.release();

        assert_eq!(download.await.unwrap(), Outcome::SeedingStopped);
        assert_eq!(saved_state(dir.path()).status, Status::Completed);
        assert!(!saved_state(dir.path()).seeding);
        assert_eq!(completed_announces(&mut requests), 1);
        assert!(
            std::iter::from_fn(|| events.try_recv().ok())
                .all(|event| !matches!(event, ProgressEvent::Seeding))
        );
    }

    #[tokio::test]
    async fn a_seeder_that_started_complete_never_announces_completion() {
        let dir = tempfile::tempdir().unwrap();
        let (shutdown_tx, shutdown) = watch::channel(false);
        let (mut manager, mut events, mut requests) =
            seeder_with_a_joined_tracker(dir.path(), shutdown).await;
        holds_everything(&mut manager);
        manager.keep_seeding();
        let download = run(manager);
        seeding_started(&mut events).await;

        shutdown_tx.send(true).unwrap();

        assert_eq!(download.await.unwrap(), Outcome::SeedingStopped);
        assert_eq!(completed_announces(&mut requests), 0);
    }

    #[tokio::test]
    async fn a_seeder_keeps_beating_as_completed() {
        let dir = tempfile::tempdir().unwrap();
        let (shutdown_tx, shutdown) = watch::channel(false);
        let (mut manager, mut events) = manager_of_swarm(
            dir.path(),
            1,
            &[],
            "http://127.0.0.1:1",
            Duration::from_millis(10),
            shutdown,
        );
        holds_everything(&mut manager);
        manager.keep_seeding();
        let state_file = StatePaths::new(dir.path(), "ab01").json;
        let download = run(manager);
        seeding_started(&mut events).await;

        for _ in 0..3 {
            let _ = fs::remove_file(&state_file);
            checkpointed(dir.path()).await;
            let state = saved_state(dir.path());
            assert_eq!(state.status, Status::Completed);
            assert!(state.seeding);
        }
        shutdown_tx.send(true).unwrap();
        assert_eq!(download.await.unwrap(), Outcome::SeedingStopped);
    }

    #[tokio::test]
    async fn a_refused_seeder_without_peers_fails_but_stays_completed() {
        let dir = tempfile::tempdir().unwrap();
        let (_shutdown_tx, shutdown) = watch::channel(false);
        let (mut manager, mut events) = manager_of(dir.path(), 1, shutdown);
        holds_everything(&mut manager);
        manager.keep_seeding();
        let messages = manager.tx.clone();
        let download = run(manager);
        seeding_started(&mut events).await;

        messages.send(announce_failed(refusal(true))).await.unwrap();

        assert_eq!(
            download.await.unwrap(),
            Outcome::Failed("unregistered torrent".into())
        );
        let state = saved_state(dir.path());
        assert_eq!(state.status, Status::Completed);
        assert!(!state.seeding);
    }

    #[tokio::test]
    async fn a_definitive_refusal_is_retried_while_a_peer_is_connected() {
        let dir = tempfile::tempdir().unwrap();
        let (_shutdown_tx, shutdown) = watch::channel(false);
        let (mut manager, mut events) = manager_of(dir.path(), 8, shutdown);
        let peer = add_peer(&mut manager, "peer", &[0]);

        assert_eq!(manager.handle_message(announce_failed(refusal(true))), None);
        assert_eq!(reported_retries(&mut events), [10]);

        drop(peer);
        assert!(
            manager
                .handle_message(announce_failed(refusal(true)))
                .is_some()
        );
    }

    #[tokio::test]
    async fn the_state_keeps_beating_while_the_tracker_is_silent() {
        let dir = tempfile::tempdir().unwrap();
        let (shutdown_tx, shutdown) = watch::channel(false);
        let silent = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let tracker = format!("http://{}/announce", silent.local_addr().unwrap());
        let (manager, _events) = manager_of_swarm(
            dir.path(),
            8,
            &[],
            &tracker,
            Duration::from_millis(10),
            shutdown,
        );
        let state_file = StatePaths::new(dir.path(), "ab01").json;
        let download = run(manager);
        let _hung = silent.accept().await.unwrap();

        for _ in 0..3 {
            let _ = fs::remove_file(&state_file);
            checkpointed(dir.path()).await;
            assert_eq!(saved_state(dir.path()).status, Status::Downloading);
        }
        shutdown_tx.send(true).unwrap();
        assert_eq!(download.await.unwrap(), Outcome::Stopped);
    }

    fn discovered_counts(events: &mut mpsc::UnboundedReceiver<ProgressEvent>) -> Vec<usize> {
        std::iter::from_fn(|| events.try_recv().ok())
            .filter_map(|event| match event {
                ProgressEvent::PeersDiscovered { count } => Some(count),
                _ => None,
            })
            .collect()
    }

    #[tokio::test]
    async fn a_dial_that_reaches_ourselves_is_forgotten_for_good() {
        let dir = tempfile::tempdir().unwrap();
        let (shutdown_tx, shutdown) = watch::channel(false);
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let peer = Peer::from(listener.local_addr().unwrap());
        let (manager, mut events) = manager_of_swarm(
            dir.path(),
            8,
            &[peer],
            NO_TRACKER,
            UNHURRIED_CHECKPOINTS,
            shutdown,
        );
        let messages = manager.tx.clone();
        let download = run(manager);
        let (mut stream, _) = listener.accept().await.unwrap();
        let mut echo = [0; 68];
        stream.read_exact(&mut echo).await.unwrap();
        stream.write_all(&echo).await.unwrap();

        assert_eq!(stream.read(&mut echo).await.unwrap(), 0);
        messages
            .send(ManagerMessage::PeersDiscovered(vec![peer]))
            .await
            .unwrap();
        skip(REDIAL_MAX_DELAY).await;

        assert!(
            time::timeout(Duration::from_millis(700), listener.accept())
                .await
                .is_err()
        );
        assert_eq!(discovered_counts(&mut events), [0]);
        shutdown_tx.send(true).unwrap();
        assert_eq!(download.await.unwrap(), Outcome::Stopped);
    }

    #[tokio::test]
    async fn the_only_peer_of_a_swarm_is_dialled_again_after_dropping() {
        let dir = tempfile::tempdir().unwrap();
        let (shutdown_tx, shutdown) = watch::channel(false);
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let peer = Peer::from(listener.local_addr().unwrap());
        let (manager, mut events) = manager_of_swarm(
            dir.path(),
            8,
            &[peer],
            NO_TRACKER,
            UNHURRIED_CHECKPOINTS,
            shutdown,
        );
        let messages = manager.tx.clone();
        let download = run(manager);

        drop(greet(&listener).await);
        peers_in_phase(&mut events, PeerPhase::Failed).await;
        skip(REDIAL_BASE_DELAY).await;
        let _second = greet(&listener).await;

        messages
            .send(ManagerMessage::PeersDiscovered(vec![peer]))
            .await
            .unwrap();
        settled().await;
        assert_eq!(discovered_counts(&mut events), [0]);
        shutdown_tx.send(true).unwrap();
        assert_eq!(download.await.unwrap(), Outcome::Stopped);
    }

    #[tokio::test]
    async fn a_refused_peer_is_reached_once_it_starts_listening() {
        let dir = tempfile::tempdir().unwrap();
        let (shutdown_tx, shutdown) = watch::channel(false);
        let socket = TcpSocket::new_v4().unwrap();
        socket.bind("127.0.0.1:0".parse().unwrap()).unwrap();
        let peer = Peer::from(socket.local_addr().unwrap());
        let (manager, mut events) = manager_of_swarm(
            dir.path(),
            8,
            &[peer],
            NO_TRACKER,
            UNHURRIED_CHECKPOINTS,
            shutdown,
        );
        let download = run(manager);

        peers_in_phase(&mut events, PeerPhase::Failed).await;
        let listener = socket.listen(8).unwrap();
        skip(REDIAL_BASE_DELAY).await;
        let _connection = greet(&listener).await;

        peers_in_phase(&mut events, PeerPhase::Choked).await;
        shutdown_tx.send(true).unwrap();
        assert_eq!(download.await.unwrap(), Outcome::Stopped);
    }

    #[tokio::test]
    async fn startup_peers_are_dialled_no_more_than_the_target_at_once() {
        let dir = tempfile::tempdir().unwrap();
        let (shutdown_tx, shutdown) = watch::channel(false);
        let peers = (1..=80)
            .map(|host| Peer::from(std::net::SocketAddr::from(([192, 0, 2, host], 6881))))
            .collect::<Vec<_>>();
        let (manager, mut events) = manager_of_swarm(
            dir.path(),
            8,
            &peers,
            NO_TRACKER,
            UNHURRIED_CHECKPOINTS,
            shutdown,
        );
        let download = run(manager);

        let rows = time::timeout(Duration::from_secs(5), async {
            loop {
                if let Some(ProgressEvent::Peers(rows)) = events.recv().await {
                    return rows;
                }
            }
        })
        .await
        .unwrap();

        assert_eq!(rows.len(), TARGET_LIVE_PEERS);
        shutdown_tx.send(true).unwrap();
        assert_eq!(download.await.unwrap(), Outcome::Stopped);
    }

    #[tokio::test]
    async fn an_empty_swarm_asks_the_tracker_again_after_the_shortest_gap() {
        let dir = tempfile::tempdir().unwrap();
        let (shutdown_tx, shutdown) = watch::channel(false);
        let (tracker, mut requests) = recording_tracker().await;
        let (manager, mut events) = manager_of_swarm(
            dir.path(),
            8,
            &[],
            &tracker,
            UNHURRIED_CHECKPOINTS,
            shutdown,
        );
        let download = run(manager);
        time::timeout(Duration::from_secs(5), requests.recv())
            .await
            .expect("the tracker was never asked")
            .unwrap();
        tracker_answered(&mut events).await;
        settled().await;

        skip(MIN_ANNOUNCE_GAP + Duration::from_millis(1)).await;

        time::timeout(Duration::from_secs(5), requests.recv())
            .await
            .expect("the tracker was not asked again")
            .unwrap();
        shutdown_tx.send(true).unwrap();
        assert_eq!(download.await.unwrap(), Outcome::Stopped);
    }

    #[tokio::test(start_paused = true)]
    async fn a_verified_piece_clears_its_senders_failures() {
        let dir = tempfile::tempdir().unwrap();
        let (_shutdown_tx, shutdown) = watch::channel(false);
        let peer = Peer::from(std::net::SocketAddr::from(([192, 0, 2, 1], 6881)));
        let (mut manager, _events) = manager_of_swarm(
            dir.path(),
            8,
            &[peer],
            NO_TRACKER,
            UNHURRIED_CHECKPOINTS,
            shutdown,
        );
        let start = time::Instant::now();
        manager.roster.claim_due(TARGET_LIVE_PEERS, start);
        manager.roster.fail(&peer.address(), start);
        manager
            .roster
            .claim_due(TARGET_LIVE_PEERS, start + REDIAL_BASE_DELAY);
        manager
            .roster
            .connected(&peer.address(), start + REDIAL_BASE_DELAY);

        manager.begin_verification(peer.address().as_str().into(), 0, b"x".to_vec());
        settle_next(&mut manager).await;
        manager.roster.fail(&peer.address(), start);

        assert_eq!(
            manager
                .roster
                .claim_due(TARGET_LIVE_PEERS, start + REDIAL_BASE_DELAY),
            [peer]
        );
    }

    const BANNED: &str = "192.0.2.1:6881";
    const HONEST: &str = "192.0.2.2:6881";

    async fn verify(manager: &mut ConnectionManager, from: &str, index: u32, piece: &[u8]) {
        manager.begin_verification(from.into(), index, piece.to_vec());
        settle_next(manager).await;
    }

    async fn send_bad_pieces(manager: &mut ConnectionManager, from: &str, count: u32) {
        for index in 0..count {
            verify(manager, from, index, b"bad").await;
        }
    }

    fn is_closed(requests: &mut mpsc::Receiver<ConnectionMessage>) -> bool {
        while requests.try_recv().is_ok() {}
        matches!(
            requests.try_recv(),
            Err(mpsc::error::TryRecvError::Disconnected)
        )
    }

    fn dial(manager: &mut ConnectionManager, address: &str) {
        let peer = Peer::from(address.parse::<std::net::SocketAddr>().unwrap());
        let now = time::Instant::now();
        manager.roster.absorb(&[peer], ROSTER_CAP, now);
        manager.roster.claim_due(TARGET_LIVE_PEERS, now);
    }

    fn banning_manager(dir: &Path) -> (ConnectionManager, mpsc::UnboundedReceiver<ProgressEvent>) {
        let (_, shutdown) = watch::channel(false);
        manager_of(dir, 8, shutdown)
    }

    #[tokio::test]
    async fn the_third_bad_piece_bans_the_sender_and_drops_its_handle() {
        let dir = tempfile::tempdir().unwrap();
        let (mut manager, _events) = banning_manager(dir.path());
        let mut requests = add_peer(&mut manager, BANNED, &every_piece(8));

        send_bad_pieces(&mut manager, BANNED, 2).await;
        assert!(manager.connections.contains_key(BANNED));
        verify(&mut manager, BANNED, 2, b"bad").await;

        assert!(!manager.connections.contains_key(BANNED));
        assert!(is_closed(&mut requests));
        assert!(manager.piece_owners.is_empty());
        assert_eq!(manager.requested_pieces.count(), 0);
    }

    #[tokio::test]
    async fn offences_survive_a_disconnect_and_a_redial() {
        let dir = tempfile::tempdir().unwrap();
        let (mut manager, _events) = banning_manager(dir.path());
        let _first = add_peer(&mut manager, BANNED, &every_piece(8));
        send_bad_pieces(&mut manager, BANNED, 2).await;
        manager.handle_message(ManagerMessage::Disconnected(BANNED.into()));
        let mut second = add_peer(&mut manager, BANNED, &every_piece(8));

        verify(&mut manager, BANNED, 2, b"bad").await;

        assert!(!manager.connections.contains_key(BANNED));
        assert!(is_closed(&mut second));
    }

    #[tokio::test]
    async fn a_verdict_arriving_after_the_sender_left_still_counts() {
        let dir = tempfile::tempdir().unwrap();
        let (mut manager, _events) = banning_manager(dir.path());
        dial(&mut manager, BANNED);
        send_bad_pieces(&mut manager, BANNED, 3).await;
        let (handle_tx, mut requests) = mpsc::channel(1);

        manager.handle_message(ManagerMessage::Connected(
            BANNED.into(),
            ConnectionHandle::new(BANNED.into(), 8, handle_tx),
        ));

        assert!(!manager.connections.contains_key(BANNED));
        assert!(is_closed(&mut requests));
    }

    #[tokio::test]
    async fn a_banned_peers_pieces_move_to_another_holder_and_its_availability_is_taken_back() {
        let dir = tempfile::tempdir().unwrap();
        let (_shutdown_tx, shutdown) = watch::channel(false);
        let (mut manager, _events) = manager_of(dir.path(), 20, shutdown);
        let first_eight = |from: &str| {
            ManagerMessage::BitfieldReceived(from.into(), Bitfield::from(vec![0xFF, 0, 0], 20))
        };
        let _bad = add_peer(&mut manager, BANNED, &[]);
        manager.handle_message(first_eight(BANNED));
        let sorted_queue = |manager: &ConnectionManager, address: &str| {
            let mut pieces = queued(manager, address);
            pieces.sort();
            pieces
        };
        assert_eq!(sorted_queue(&manager, BANNED), every_piece(8));
        let _honest = add_peer(&mut manager, HONEST, &[]);
        manager.handle_message(first_eight(HONEST));

        send_bad_pieces(&mut manager, BANNED, 2).await;
        assert!(queued(&manager, HONEST).is_empty());
        verify(&mut manager, BANNED, 2, b"bad").await;

        assert_eq!(sorted_queue(&manager, HONEST), every_piece(8));
        let counts = [[1; 8].as_slice(), &[0; 12]].concat();
        assert_eq!(manager.piece_availability, availability(&counts));
    }

    #[tokio::test]
    async fn nothing_a_banned_peer_sends_afterwards_changes_anything() {
        let dir = tempfile::tempdir().unwrap();
        let (mut manager, mut events) = banning_manager(dir.path());
        let _bad = add_peer(&mut manager, BANNED, &every_piece(8));
        send_bad_pieces(&mut manager, BANNED, 3).await;
        while events.try_recv().is_ok() {}

        [
            ManagerMessage::Handshaking(BANNED.into()),
            ManagerMessage::ConnectionFailed(BANNED.into()),
            ManagerMessage::Disconnected(BANNED.into()),
            piece_from(BANNED, 3, b"bad"),
            ManagerMessage::PieceAvailable(BANNED.into(), 0),
            ManagerMessage::BitfieldReceived(BANNED.into(), Bitfield::from(vec![0xFF], 8)),
            ManagerMessage::PeersDiscovered(vec![Peer::from(
                BANNED.parse::<std::net::SocketAddr>().unwrap(),
            )]),
        ]
        .into_iter()
        .for_each(|message| {
            manager.handle_message(message);
        });

        assert!(manager.connections.is_empty());
        assert!(manager.piece_tasks.is_empty());
        assert_eq!(manager.piece_availability, availability(&[0; 8]));
        assert!(!manager.dial_due_peers());
        assert_eq!(discovered_counts(&mut events), [0]);
    }

    #[tokio::test]
    async fn one_peers_offences_do_not_affect_another() {
        let dir = tempfile::tempdir().unwrap();
        let (mut manager, _events) = banning_manager(dir.path());
        let _bad = add_peer(&mut manager, BANNED, &every_piece(8));
        let _honest = add_peer(&mut manager, HONEST, &every_piece(8));

        send_bad_pieces(&mut manager, BANNED, 2).await;
        send_bad_pieces(&mut manager, HONEST, 2).await;
        assert_eq!(manager.connections.len(), 2);
        verify(&mut manager, BANNED, 2, b"bad").await;

        assert_eq!(manager.connections.keys().collect::<Vec<_>>(), [HONEST]);
    }

    #[tokio::test]
    async fn a_duplicate_dropped_before_verification_blames_nobody() {
        let dir = tempfile::tempdir().unwrap();
        let (mut manager, _events) = banning_manager(dir.path());
        let _bad = add_peer(&mut manager, BANNED, &every_piece(8));
        let _honest = add_peer(&mut manager, HONEST, &every_piece(8));

        for index in 0..3 {
            manager.begin_verification(BANNED.into(), index, b"bad".to_vec());
            manager.begin_verification(HONEST.into(), index, b"bad".to_vec());
            settle_next(&mut manager).await;
        }

        assert_eq!(manager.connections.keys().collect::<Vec<_>>(), [HONEST]);
    }

    async fn seed(mut stream: TcpStream, piece: u8, unchoke: impl Future<Output = ()>) {
        stream.write_all(&[0, 0, 0, 2, 5, 0xFF]).await.unwrap();
        unchoke.await;
        stream.write_all(&[0, 0, 0, 1, 1]).await.unwrap();

        let mut prefix = [0; 4];
        while stream.read_exact(&mut prefix).await.is_ok() {
            let mut body = vec![0; u32::from_be_bytes(prefix) as usize];
            if stream.read_exact(&mut body).await.is_err() {
                return;
            }
            if body.first() == Some(&6) {
                let reply = [&[0, 0, 0, 10, 7][..], &body[1..9], &[piece]].concat();
                if stream.write_all(&reply).await.is_err() {
                    return;
                }
            }
        }
    }

    #[tokio::test]
    async fn a_peer_that_only_sends_corrupt_data_is_banned_and_the_download_completes() {
        let dir = tempfile::tempdir().unwrap();
        let (_shutdown_tx, shutdown) = watch::channel(false);
        let corrupt = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let honest = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let corrupt_peer = Peer::from(corrupt.local_addr().unwrap());
        let (manager, mut events) = manager_of_swarm(
            dir.path(),
            8,
            &[corrupt_peer, Peer::from(honest.local_addr().unwrap())],
            NO_TRACKER,
            UNHURRIED_CHECKPOINTS,
            shutdown,
        );
        let messages = manager.tx.clone();
        let download = run(manager);
        let corrupt_side = greet(&corrupt).await;
        let honest_side = greet(&honest).await;
        let (release, released) = tokio::sync::oneshot::channel::<()>();
        let honest_seed = tokio::spawn(seed(honest_side, b'x', async {
            released.await.unwrap();
        }));

        time::timeout(
            Duration::from_secs(5),
            seed(corrupt_side, b'y', std::future::ready(())),
        )
        .await
        .expect("the corrupt peer was never disconnected");
        messages
            .send(ManagerMessage::PeersDiscovered(vec![corrupt_peer]))
            .await
            .unwrap();
        skip(REDIAL_BASE_DELAY).await;
        assert!(
            time::timeout(Duration::from_millis(700), corrupt.accept())
                .await
                .is_err()
        );
        release.send(()).unwrap();

        let outcome = time::timeout(Duration::from_secs(10), download)
            .await
            .expect("the download never finished")
            .unwrap();
        assert_eq!(outcome, Outcome::Completed);
        assert_eq!(fs::read(dir.path().join("payload")).unwrap(), b"xxxxxxxx");
        assert_eq!(discovered_counts(&mut events), [0]);
        honest_seed.abort();
    }

    fn with_piece_length(manager: &mut ConnectionManager, piece_length: u64) {
        let total_length = piece_length * manager.piece_hashes.len() as u64;
        manager.dialer = Dialer::new(
            PieceLayout::new(piece_length, total_length),
            [0; 20],
            "-TS0001-000000000000".into(),
        );
    }

    fn every_piece(piece_count: u32) -> Vec<u32> {
        (0..piece_count).collect()
    }

    async fn settle_next(manager: &mut ConnectionManager) {
        let finished = manager.piece_tasks.join_next().await.unwrap();
        assert_eq!(manager.advance(finished), None);
    }

    #[tokio::test]
    async fn losers_are_cancelled_once_verified_and_their_late_copies_change_nothing() {
        let dir = tempfile::tempdir().unwrap();
        let (_shutdown_tx, shutdown) = watch::channel(false);
        let (mut manager, mut events) = manager_of(dir.path(), 8, shutdown);
        with_piece_length(&mut manager, 16 << 20);
        let _winner = add_peer(&mut manager, "winner", &[0]);
        let mut loser = add_peer(&mut manager, "loser", &[0]);
        manager.end_game = true;
        manager.fill_request_slots();
        assert_eq!(requested(&mut loser), [0]);
        manager
            .connections
            .get_mut("loser")
            .unwrap()
            .available_pieces = holding(&[0, 1, 2], 8);
        let writes = block_writes(&mut manager);

        manager.handle_message(piece_from("winner", 0, b"x"));
        settle_next(&mut manager).await;
        assert!(matches!(loser.try_recv(), Ok(ConnectionMessage::Cancel(0))));
        assert_eq!(requested(&mut loser), [1]);
        assert_eq!(manager.bitfield.count(), 0);
        manager.handle_message(piece_from("loser", 0, b"x"));

        assert_eq!(queued(&manager, "loser"), [1]);
        assert!(requested(&mut loser).is_empty());
        writes.release();
        settle_next(&mut manager).await;
        assert!(manager.piece_tasks.is_empty());
        assert_eq!(manager.bitfield.count(), 1);
        assert_eq!(downloaded_events(&mut events), 1);
    }

    #[tokio::test]
    async fn a_pending_piece_is_not_requested_again_in_end_game() {
        let dir = tempfile::tempdir().unwrap();
        let (_shutdown_tx, shutdown) = watch::channel(false);
        let (mut manager, _events) = manager_of(dir.path(), 8, shutdown);
        manager.end_game = true;
        let mut deliverer = add_peer(&mut manager, "a", &[0]);
        manager.fill_request_slots();
        assert_eq!(requested(&mut deliverer), [0]);
        manager.handle_message(piece_from("a", 0, b"x"));
        let mut other = add_peer(&mut manager, "b", &[0]);

        manager.fill_request_slots();

        assert!(requested(&mut deliverer).is_empty());
        assert!(requested(&mut other).is_empty());
    }

    #[tokio::test]
    async fn a_bad_copy_leaves_a_slower_owner_fetching_and_asks_the_sender_again() {
        let dir = tempfile::tempdir().unwrap();
        let (_shutdown_tx, shutdown) = watch::channel(false);
        let (mut manager, _events) = manager_of(dir.path(), 8, shutdown);
        let mut bad = add_peer(&mut manager, "bad", &[0]);
        let mut slow = add_peer(&mut manager, "slow", &[0]);
        manager.end_game = true;
        manager.fill_request_slots();
        assert_eq!(requested(&mut bad), [0]);
        assert_eq!(requested(&mut slow), [0]);

        manager.handle_message(piece_from("bad", 0, b"y"));
        settle_next(&mut manager).await;

        assert_eq!(requested(&mut bad), [0]);
        assert!(requested(&mut slow).is_empty());
        assert_eq!(queued(&manager, "slow"), [0]);
        assert!(manager.requested_pieces.check_piece(0));
        assert_eq!(owner_count(&manager, 0), 2);
    }

    #[tokio::test]
    async fn pending_pieces_are_bounded_by_bytes_but_one_is_always_accepted() {
        let dir = tempfile::tempdir().unwrap();
        let mut manager = manager_with_pieces(dir.path(), 8, 16 << 20);
        manager.pending_pieces.extend(0..3);
        assert!(manager.accepts_pieces());
        manager.pending_pieces.insert(3);
        assert!(!manager.accepts_pieces());

        let dir = tempfile::tempdir().unwrap();
        let mut manager = manager_with_pieces(dir.path(), 8, 128 << 20);
        assert!(manager.accepts_pieces());
        manager.pending_pieces.insert(0);
        assert!(!manager.accepts_pieces());
    }

    fn queue_piece(manager: &mut ConnectionManager, piece: &[u8]) {
        let _requests = add_ready_peer(manager);
        manager
            .tx
            .try_send(ManagerMessage::PieceRecieved(
                "test-peer".into(),
                0,
                piece.to_vec(),
            ))
            .unwrap();
    }

    #[tokio::test(start_paused = true)]
    async fn a_stale_disconnect_during_a_redial_leaves_the_redial_alone() {
        let dir = tempfile::tempdir().unwrap();
        let (mut manager, _events) = banning_manager(dir.path());
        dial(&mut manager, HONEST);
        let (handle_tx, mut requests) = mpsc::channel(1);

        manager.handle_message(ManagerMessage::Disconnected(HONEST.into()));
        manager.handle_message(ManagerMessage::Connected(
            HONEST.into(),
            ConnectionHandle::new(HONEST.into(), 8, handle_tx),
        ));

        assert!(manager.connections.contains_key(HONEST));
        assert!(!is_closed(&mut requests));
        assert!(
            manager
                .roster
                .claim_due(TARGET_LIVE_PEERS, time::Instant::now() + REDIAL_BASE_DELAY)
                .is_empty()
        );
    }

    #[tokio::test]
    async fn messages_from_an_earlier_connection_at_the_same_address_are_ignored() {
        let dir = tempfile::tempdir().unwrap();
        let (mut manager, _events) = banning_manager(dir.path());
        dial(&mut manager, HONEST);
        let (handle_tx, mut requests) = mpsc::channel(1);
        let current = ConnectionHandle {
            id: 7,
            ..ConnectionHandle::new(HONEST.into(), 8, handle_tx)
        };
        manager.handle_message(ManagerMessage::Connected(HONEST.into(), current));
        let earlier = Source {
            id: 6,
            address: HONEST.into(),
            inbound: false,
        };

        [
            ManagerMessage::ChokeState(earlier.clone(), false),
            ManagerMessage::InterestChanged(earlier.clone(), true),
            ManagerMessage::BitfieldReceived(earlier.clone(), Bitfield::from(vec![0xFF], 8)),
            ManagerMessage::PieceAvailable(earlier.clone(), 1),
            ManagerMessage::PieceRecieved(earlier.clone(), 0, b"x".to_vec()),
            ManagerMessage::Disconnected(earlier),
        ]
        .into_iter()
        .for_each(|message| {
            manager.handle_message(message);
        });

        let conn = &manager.connections[HONEST];
        assert!(conn.choked && !conn.interested);
        assert_eq!(conn.available_pieces.count(), 0);
        assert_eq!(manager.piece_availability, availability(&[0; 8]));
        assert!(manager.piece_tasks.is_empty());
        assert!(!is_closed(&mut requests));
    }

    async fn choke_and_keep_alive(listener: TcpListener) {
        let mut stream = greet(&listener).await;
        stream.write_all(&[0, 0, 0, 2, 5, 0xFF]).await.unwrap();
        while stream.write_all(&[0; 4]).await.is_ok() {
            time::sleep(Duration::from_secs(20)).await;
        }
    }

    async fn live_rows(events: &mut mpsc::UnboundedReceiver<ProgressEvent>, wanted: usize) {
        time::timeout(Duration::from_secs(20), async {
            while let Some(event) = events.recv().await {
                if let ProgressEvent::Peers(rows) = event
                    && rows
                        .iter()
                        .filter(|row| row.phase == PeerPhase::Choked && row.available_pieces == 8)
                        .count()
                        == wanted
                {
                    return;
                }
            }
        })
        .await
        .expect("the slots never filled");
    }

    #[tokio::test]
    async fn peers_that_never_unchoke_make_way_for_one_that_is_waiting() {
        let dir = tempfile::tempdir().unwrap();
        let (shutdown_tx, shutdown) = watch::channel(false);
        let mut listeners = Vec::new();
        for _ in 0..=TARGET_LIVE_PEERS {
            listeners.push(TcpListener::bind("127.0.0.1:0").await.unwrap());
        }
        let peers = listeners
            .iter()
            .map(|listener| Peer::from(listener.local_addr().unwrap()))
            .collect::<Vec<_>>();
        let extra = listeners.pop().unwrap();
        let chokers = listeners
            .into_iter()
            .map(|listener| tokio::spawn(choke_and_keep_alive(listener)))
            .collect::<Vec<_>>();
        let (manager, mut events) = manager_of_swarm(
            dir.path(),
            8,
            &peers,
            NO_TRACKER,
            UNHURRIED_CHECKPOINTS,
            shutdown,
        );
        let download = run(manager);
        live_rows(&mut events, TARGET_LIVE_PEERS).await;
        let filled_at = time::Instant::now();
        let reached = tokio::spawn(async move { extra.accept().await.unwrap() });

        while !reached.is_finished() && filled_at.elapsed() < 3 * UNHELPFUL_PEER_PATIENCE {
            skip(Duration::from_secs(10)).await;
            time::sleep(Duration::from_millis(50)).await;
        }
        let waited = filled_at.elapsed();

        assert!(reached.is_finished(), "the extra peer was never dialled");
        assert!(
            waited >= UNHELPFUL_PEER_PATIENCE - Duration::from_secs(10)
                && waited < UNHELPFUL_PEER_PATIENCE + Duration::from_secs(30),
            "{waited:?}"
        );
        chokers.iter().for_each(tokio::task::JoinHandle::abort);
        shutdown_tx.send(true).unwrap();
        assert_eq!(download.await.unwrap(), Outcome::Stopped);
    }

    #[tokio::test]
    async fn uploads_are_counted_even_when_nothing_was_downloaded() {
        let dir = tempfile::tempdir().unwrap();
        let (_shutdown_tx, shutdown) = watch::channel(false);
        let (mut manager, _events) = manager_of(dir.path(), 3, shutdown);
        let _requests = add_peer(&mut manager, "leecher", &[]);
        manager.connections["leecher"]
            .uploaded
            .store(5, Ordering::Relaxed);

        manager.sample_transfer();
        manager.sample_transfer();

        assert_eq!(manager.transfer().uploaded, 5);
        assert_eq!(manager.transfer().downloaded, 0);

        manager.connections["leecher"]
            .uploaded
            .store(2, Ordering::Relaxed);
        manager.release_peer("leecher");

        assert_eq!(manager.transfer().uploaded, 7);
    }

    #[tokio::test(start_paused = true)]
    async fn peer_rates_decay_on_the_tick_until_the_rows_stop_changing() {
        let dir = tempfile::tempdir().unwrap();
        let (mut manager, mut events) = banning_manager(dir.path());
        dial(&mut manager, HONEST);
        let (tx, _requests) = mpsc::channel(1);
        let handle = ConnectionHandle::new(HONEST.into(), 8, tx);
        let (uploaded, downloaded) = (handle.uploaded.clone(), handle.pending_bytes.clone());
        manager.handle_message(ManagerMessage::Connected(HONEST.into(), handle));
        published(&mut events);

        time::advance(Duration::from_secs(1)).await;
        uploaded.store(4096, Ordering::Relaxed);
        manager.on_sample_tick();
        assert_eq!(published(&mut events), (0, 4096, vec![(0, 4096)]));

        downloaded.store(2048, Ordering::Relaxed);
        manager.on_sample_tick();
        assert_eq!(published(&mut events), (2048, 0, vec![(2048, 4096)]));

        time::advance(Duration::from_secs(3)).await;
        manager.on_sample_tick();
        assert_eq!(published(&mut events), (0, 0, vec![(512, 1024)]));

        time::advance(PEER_RATE_WINDOW).await;
        manager.on_sample_tick();
        assert_eq!(published(&mut events), (0, 0, vec![(0, 0)]));

        time::advance(Duration::from_secs(1)).await;
        manager.on_sample_tick();
        assert_eq!(published(&mut events), (0, 0, vec![]));
    }

    fn published(
        events: &mut mpsc::UnboundedReceiver<ProgressEvent>,
    ) -> (u64, u64, Vec<(u64, u64)>) {
        std::iter::from_fn(|| events.try_recv().ok()).fold(
            (0, 0, Vec::new()),
            |(received, sent, mut rates), event| match event {
                ProgressEvent::BytesReceived(bytes) => (received + bytes, sent, rates),
                ProgressEvent::BytesSent(bytes) => (received, sent + bytes, rates),
                ProgressEvent::Peers(rows) => {
                    rates.extend(rows.iter().map(|row| (row.download_rate, row.upload_rate)));
                    (received, sent, rates)
                }
                _ => (received, sent, rates),
            },
        )
    }

    #[tokio::test]
    async fn connections_learn_of_a_piece_only_once_it_is_stored() {
        let dir = tempfile::tempdir().unwrap();
        let (_shutdown_tx, shutdown) = watch::channel(false);
        let (mut manager, _events) = manager_of(dir.path(), 2, shutdown);
        manager.piece_hashes = vec![sha1(b"a"), sha1(b"b")];
        let have = manager.have.subscribe();

        manager.begin_verification("peer".into(), 0, b"z".to_vec());
        settle_next(&mut manager).await;
        manager.begin_verification("peer".into(), 1, b"b".to_vec());
        settle_next(&mut manager).await;
        assert!(!have.has_changed().unwrap());

        settle_next(&mut manager).await;

        assert_eq!(have.borrow().get_available_pieces(), [1]);
        assert_eq!((manager.read_block)(1, 0, 1).unwrap(), b"b");
    }

    #[tokio::test]
    async fn connections_that_outlive_the_manager_do_not_keep_the_outputs_locked() {
        let dir = tempfile::tempdir().unwrap();
        let (_shutdown_tx, shutdown) = watch::channel(false);
        let (manager, _events) = manager_of(dir.path(), 1, shutdown);
        let read_block = manager.read_block.clone();
        assert!(read_block(0, 0, 1).is_ok());

        drop(manager);

        assert!(read_block(0, 0, 1).is_err());
        let info = Info {
            name: "payload".into(),
            piece_length: 1,
            pieces: Vec::new(),
            layout: Layout::Single { length: 1 },
            private: false,
        };
        assert!(Storage::create(dir.path(), &info).is_ok());
    }

    #[tokio::test]
    async fn a_new_connection_is_choked_until_it_is_interested() {
        let dir = tempfile::tempdir().unwrap();
        let (mut manager, _events) = banning_manager(dir.path());
        dial(&mut manager, HONEST);
        let (tx, _requests) = mpsc::channel(1);
        let handle = ConnectionHandle::new(HONEST.into(), 8, tx);
        let unchoked = handle.unchoke.subscribe();

        manager.handle_message(ManagerMessage::Connected(HONEST.into(), handle));
        assert!(!*unchoked.borrow());

        manager.handle_message(ManagerMessage::InterestChanged(HONEST.into(), true));

        assert!(manager.connections[HONEST].interested);
        assert!(*unchoked.borrow());
    }

    struct Leecher {
        address: String,
        unchoked: watch::Receiver<bool>,
        _requests: mpsc::Receiver<ConnectionMessage>,
    }

    fn interested_leechers(manager: &mut ConnectionManager, count: u16) -> Vec<Leecher> {
        (1..=count)
            .map(|port| {
                let address = listed_peer(port).address();
                dial(manager, &address);
                let (tx, requests) = mpsc::channel(1);
                let handle = ConnectionHandle::new(address.clone(), 8, tx);
                let unchoked = handle.unchoke.subscribe();
                manager.handle_message(ManagerMessage::Connected(address.clone(), handle));
                manager.handle_message(ManagerMessage::InterestChanged(
                    address.as_str().into(),
                    true,
                ));

                Leecher {
                    address,
                    unchoked,
                    _requests: requests,
                }
            })
            .collect()
    }

    fn served_slots(leechers: &[Leecher]) -> Vec<bool> {
        leechers
            .iter()
            .map(|leecher| *leecher.unchoked.borrow())
            .collect()
    }

    #[tokio::test]
    async fn a_fifth_interested_peer_takes_over_when_an_unchoked_one_disconnects() {
        let dir = tempfile::tempdir().unwrap();
        let (mut manager, _events) = banning_manager(dir.path());
        let leechers = interested_leechers(&mut manager, 5);
        assert_eq!(served_slots(&leechers), [true, true, true, true, false]);

        manager.handle_message(ManagerMessage::Disconnected(
            leechers[1].address.as_str().into(),
        ));

        assert_eq!(served_slots(&leechers[2..]), [true, true, true]);
        assert!(*leechers[0].unchoked.borrow());
        assert!(*leechers[4].unchoked.borrow());
    }

    #[tokio::test]
    async fn a_fifth_interested_peer_takes_over_when_an_unchoked_one_loses_interest() {
        let dir = tempfile::tempdir().unwrap();
        let (mut manager, _events) = banning_manager(dir.path());
        let leechers = interested_leechers(&mut manager, 5);

        manager.handle_message(ManagerMessage::InterestChanged(
            leechers[1].address.as_str().into(),
            false,
        ));
        manager.on_sample_tick();
        assert_eq!(served_slots(&leechers), [true, false, true, true, true]);

        manager.handle_message(ManagerMessage::InterestChanged(
            leechers[1].address.as_str().into(),
            true,
        ));
        manager.on_sample_tick();
        assert_eq!(served_slots(&leechers), [true, false, true, true, true]);
    }

    #[tokio::test]
    async fn a_peer_flapping_its_interest_is_rechoked_once_per_tick() {
        let dir = tempfile::tempdir().unwrap();
        let (mut manager, mut events) = banning_manager(dir.path());
        let leechers = interested_leechers(&mut manager, 1);
        let flip = |manager: &mut ConnectionManager, interested| {
            manager.handle_message(ManagerMessage::InterestChanged(
                leechers[0].address.as_str().into(),
                interested,
            ));
        };
        while events.try_recv().is_ok() {}

        for _ in 0..100 {
            flip(&mut manager, true);
            flip(&mut manager, false);
        }

        assert!(events.try_recv().is_err());
        assert_eq!(served_slots(&leechers), [true]);
        manager.on_sample_tick();
        assert_eq!(served_slots(&leechers), [false]);

        flip(&mut manager, true);
        assert_eq!(served_slots(&leechers), [true]);
    }

    #[tokio::test]
    async fn a_peer_flapping_its_choke_is_given_work_once_per_tick() {
        let dir = tempfile::tempdir().unwrap();
        let (mut manager, mut events) = banning_manager(dir.path());
        dial(&mut manager, HONEST);
        let (tx, mut requests) = mpsc::channel(32);
        let handle = ConnectionHandle::new(HONEST.into(), 8, tx);
        manager.handle_message(ManagerMessage::Connected(HONEST.into(), handle));
        manager.handle_message(ManagerMessage::PieceAvailable(HONEST.into(), 0));
        let choke = |manager: &mut ConnectionManager, choked| {
            manager.handle_message(ManagerMessage::ChokeState(HONEST.into(), choked));
        };

        choke(&mut manager, false);
        assert!(requests.try_recv().is_ok());
        choke(&mut manager, true);
        assert!(manager.connections[HONEST].queue.is_empty());
        while events.try_recv().is_ok() {}

        for _ in 0..100 {
            choke(&mut manager, false);
            choke(&mut manager, true);
        }
        assert!(events.try_recv().is_err());
        assert!(requests.try_recv().is_err());
        manager.on_sample_tick();
        assert!(requests.try_recv().is_err());

        choke(&mut manager, false);
        assert!(requests.try_recv().is_ok());
        choke(&mut manager, true);
        choke(&mut manager, false);
        assert!(requests.try_recv().is_err());
        manager.on_sample_tick();
        assert!(requests.try_recv().is_ok());
    }

    async fn read_exactly<const LENGTH: usize>(stream: &mut TcpStream) -> [u8; LENGTH] {
        let mut bytes = [0; LENGTH];
        time::timeout(Duration::from_secs(5), stream.read_exact(&mut bytes))
            .await
            .expect("nothing was sent")
            .unwrap();
        bytes
    }

    #[tokio::test]
    async fn a_leecher_on_loopback_is_unchoked_and_downloads_a_block() {
        let dir = tempfile::tempdir().unwrap();
        let (shutdown_tx, shutdown) = watch::channel(false);
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let (mut manager, mut events) = manager_of_swarm(
            dir.path(),
            2,
            &[Peer::from(listener.local_addr().unwrap())],
            NO_TRACKER,
            UNHURRIED_CHECKPOINTS,
            shutdown,
        );
        (manager.write_piece)(0, b"x").unwrap();
        manager.bitfield.set_downloaded(0);
        manager.have.send_modify(|have| have.set_downloaded(0));
        let download = run(manager);
        let mut leecher = greet(&listener).await;
        assert_eq!(read_exactly(&mut leecher).await, [0, 0, 0, 2, 5, 0x80]);

        leecher.write_all(&[0, 0, 0, 1, 2]).await.unwrap();
        assert_eq!(read_exactly(&mut leecher).await, [0, 0, 0, 1, 1]);

        leecher
            .write_all(&[0, 0, 0, 13, 6, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 1])
            .await
            .unwrap();
        assert_eq!(
            read_exactly(&mut leecher).await,
            [0, 0, 0, 10, 7, 0, 0, 0, 0, 0, 0, 0, 0, b'x']
        );

        time::timeout(Duration::from_secs(5), async {
            let (mut sent, mut uploading) = (0, false);
            while sent == 0 || !uploading {
                match events.recv().await.expect("the download ended") {
                    ProgressEvent::BytesSent(bytes) => sent += bytes,
                    ProgressEvent::Peers(rows) => {
                        uploading |= rows.iter().any(|row| row.phase == PeerPhase::Uploading);
                    }
                    _ => {}
                }
            }
            assert_eq!(sent, 1);
        })
        .await
        .expect("the upload was never reported");

        shutdown_tx.send(true).unwrap();
        assert_eq!(download.await.unwrap(), Outcome::Stopped);
    }

    const LOWER_THAN_OURS: u8 = 0;
    const HIGHER_THAN_OURS: u8 = 0xFF;
    const TWIN_DIALLED: &str = "192.0.2.9:6881";
    const TWIN_INCOMING: &str = "192.0.2.9:50000";

    fn connection_from(
        address: &str,
        id: u64,
        inbound: bool,
        remote: u8,
    ) -> (ConnectionHandle, mpsc::Receiver<ConnectionMessage>) {
        let (tx, requests) = mpsc::channel(32);
        let handle = ConnectionHandle {
            id,
            inbound,
            remote_id: Some([remote; 20]),
            ..ConnectionHandle::new(address.to_string(), 8, tx)
        };

        (handle, requests)
    }

    fn arrive(
        manager: &mut ConnectionManager,
        address: &str,
        remote: u8,
    ) -> mpsc::Receiver<ConnectionMessage> {
        let (handle, requests) = connection_from(address, 0, true, remote);
        let peer = Peer::from(address.parse::<SocketAddr>().unwrap());
        manager.handle_message(ManagerMessage::Incoming(peer, handle));
        requests
    }

    fn answered(
        manager: &mut ConnectionManager,
        address: &str,
        remote: u8,
    ) -> mpsc::Receiver<ConnectionMessage> {
        let (handle, requests) = connection_from(address, 0, false, remote);
        manager.handle_message(ManagerMessage::Connected(address.into(), handle));
        requests
    }

    fn connected_to(manager: &ConnectionManager) -> Vec<&str> {
        let mut addresses = manager
            .connections
            .keys()
            .map(String::as_str)
            .collect::<Vec<_>>();
        addresses.sort_unstable();
        addresses
    }

    fn redialled(manager: &mut ConnectionManager) -> Vec<String> {
        manager
            .roster
            .claim_due(TARGET_LIVE_PEERS, time::Instant::now() + REDIAL_MAX_DELAY)
            .iter()
            .map(Peer::address)
            .collect()
    }

    fn asks_for_peers(manager: &mut ConnectionManager) -> bool {
        let (announce_tx, mut announce_rx) = mpsc::channel(1);
        manager.announce_tx = announce_tx;
        manager.request_peers_if_short();
        announce_rx.try_recv().is_ok()
    }

    #[tokio::test]
    async fn a_seeder_leaves_announcing_to_the_interval_of_the_tracker() {
        let dir = tempfile::tempdir().unwrap();
        let (mut manager, _events) = banning_manager(dir.path());
        assert!(asks_for_peers(&mut manager));

        manager.seeding = true;

        assert!(!asks_for_peers(&mut manager));
    }

    #[tokio::test]
    async fn a_download_with_every_slot_taken_is_not_short_of_peers() {
        let dir = tempfile::tempdir().unwrap();
        let (mut manager, _events) = banning_manager(dir.path());
        let _incoming = (0..MAX_INCOMING_PEERS)
            .map(|host| {
                let address = format!("198.51.100.{host}:6881");
                arrive(&mut manager, &address, 1 + host as u8)
            })
            .collect::<Vec<_>>();
        assert!(asks_for_peers(&mut manager));

        let _dialled = (MAX_INCOMING_PEERS..TARGET_LIVE_PEERS)
            .map(|host| {
                let address = format!("198.51.100.{host}:6881");
                dial(&mut manager, &address);
                answered(&mut manager, &address, 1 + host as u8)
            })
            .collect::<Vec<_>>();

        assert_eq!(manager.connections.len(), TARGET_LIVE_PEERS);
        assert!(!asks_for_peers(&mut manager));
    }

    #[tokio::test]
    async fn of_two_connections_to_one_peer_the_one_dialled_by_the_lower_id_is_kept() {
        for (remote, kept) in [
            (HIGHER_THAN_OURS, TWIN_DIALLED),
            (LOWER_THAN_OURS, TWIN_INCOMING),
        ] {
            for dialled_first in [true, false] {
                let dir = tempfile::tempdir().unwrap();
                let (mut manager, _events) = banning_manager(dir.path());
                dial(&mut manager, TWIN_DIALLED);
                let (mut dialled, mut incoming) = if dialled_first {
                    let dialled = answered(&mut manager, TWIN_DIALLED, remote);
                    let incoming = arrive(&mut manager, TWIN_INCOMING, remote);
                    (dialled, incoming)
                } else {
                    let incoming = arrive(&mut manager, TWIN_INCOMING, remote);
                    let dialled = answered(&mut manager, TWIN_DIALLED, remote);
                    (dialled, incoming)
                };

                assert_eq!(connected_to(&manager), [kept], "first: {dialled_first}");
                assert_eq!(is_closed(&mut dialled), kept != TWIN_DIALLED);
                assert_eq!(is_closed(&mut incoming), kept != TWIN_INCOMING);
                assert_eq!(manager.roster.rows(&manager.connections).len(), 1);
            }
        }
    }

    #[tokio::test(start_paused = true)]
    async fn an_established_connection_is_kept_over_a_later_one_to_the_same_peer() {
        let dir = tempfile::tempdir().unwrap();
        let (mut manager, _events) = banning_manager(dir.path());
        dial(&mut manager, TWIN_DIALLED);
        let mut incoming = arrive(&mut manager, TWIN_INCOMING, HIGHER_THAN_OURS);
        time::advance(CROSSING_DIAL_WINDOW).await;

        let mut dialled = answered(&mut manager, TWIN_DIALLED, HIGHER_THAN_OURS);

        assert_eq!(connected_to(&manager), [TWIN_INCOMING]);
        assert!(!is_closed(&mut incoming));
        assert!(is_closed(&mut dialled));
    }

    #[tokio::test(start_paused = true)]
    async fn a_refused_duplicate_dial_rotates_nobody_out_and_waits_for_its_connection_to_end() {
        let dir = tempfile::tempdir().unwrap();
        let (mut manager, _events) = banning_manager(dir.path());
        dial(&mut manager, TWIN_DIALLED);
        let _incoming = arrive(&mut manager, TWIN_INCOMING, LOWER_THAN_OURS);
        assert!(is_closed(&mut answered(
            &mut manager,
            TWIN_DIALLED,
            LOWER_THAN_OURS
        )));
        let _others = (1..TARGET_LIVE_PEERS)
            .map(|host| {
                let address = format!("198.51.100.{host}:6881");
                dial(&mut manager, &address);
                answered(&mut manager, &address, 1 + host as u8)
            })
            .collect::<Vec<_>>();

        time::advance(UNHELPFUL_PEER_PATIENCE + REDIAL_MAX_DELAY).await;
        manager.rotate_unhelpful_peer();
        assert_eq!(manager.connections.len(), TARGET_LIVE_PEERS);

        manager.handle_message(ManagerMessage::Disconnected(TWIN_INCOMING.into()));
        assert!(!manager.dial_due_peers());
        time::advance(REDIAL_BASE_DELAY).await;
        assert_eq!(due_now(&mut manager), [TWIN_DIALLED]);
    }

    fn due_now(manager: &mut ConnectionManager) -> Vec<String> {
        manager
            .roster
            .claim_due(TARGET_LIVE_PEERS, time::Instant::now())
            .iter()
            .map(Peer::address)
            .collect()
    }

    #[tokio::test(start_paused = true)]
    async fn each_connection_that_ends_doubles_the_wait_of_the_address_it_stood_for() {
        let dir = tempfile::tempdir().unwrap();
        let (mut manager, _events) = banning_manager(dir.path());
        dial(&mut manager, TWIN_DIALLED);

        for wait in [REDIAL_BASE_DELAY, REDIAL_BASE_DELAY * 2] {
            let _incoming = arrive(&mut manager, TWIN_INCOMING, LOWER_THAN_OURS);
            let _refused = answered(&mut manager, TWIN_DIALLED, LOWER_THAN_OURS);
            manager.handle_message(ManagerMessage::Disconnected(TWIN_INCOMING.into()));

            time::advance(wait - Duration::from_millis(1)).await;
            assert!(due_now(&mut manager).is_empty());
            time::advance(Duration::from_millis(1)).await;
            assert_eq!(due_now(&mut manager), [TWIN_DIALLED]);
        }
    }

    #[tokio::test]
    async fn an_incoming_peer_is_listed_even_from_an_address_known_to_be_reached() {
        let dir = tempfile::tempdir().unwrap();
        let (mut manager, _events) = banning_manager(dir.path());
        dial(&mut manager, TWIN_DIALLED);
        let _incoming = arrive(&mut manager, TWIN_INCOMING, LOWER_THAN_OURS);
        let _refused = answered(&mut manager, TWIN_DIALLED, LOWER_THAN_OURS);

        let _other = arrive(&mut manager, TWIN_DIALLED, HIGHER_THAN_OURS);

        assert_eq!(connected_to(&manager), [TWIN_INCOMING, TWIN_DIALLED]);
        assert_eq!(manager.roster.rows(&manager.connections).len(), 2);
    }

    #[tokio::test]
    async fn an_incoming_peer_is_listed_after_replacing_a_dial_to_its_own_address() {
        let dir = tempfile::tempdir().unwrap();
        let (mut manager, _events) = banning_manager(dir.path());
        dial(&mut manager, TWIN_DIALLED);
        let _dialled = answered(&mut manager, TWIN_DIALLED, LOWER_THAN_OURS);

        let _incoming = arrive(&mut manager, TWIN_DIALLED, LOWER_THAN_OURS);

        assert_eq!(connected_to(&manager), [TWIN_DIALLED]);
        assert_eq!(manager.roster.rows(&manager.connections).len(), 1);
    }

    #[tokio::test]
    async fn a_dialled_connection_replaced_by_an_incoming_one_is_not_redialled_meanwhile() {
        let dir = tempfile::tempdir().unwrap();
        let (mut manager, _events) = banning_manager(dir.path());
        dial(&mut manager, TWIN_DIALLED);
        let _dialled = answered(&mut manager, TWIN_DIALLED, LOWER_THAN_OURS);

        let _incoming = arrive(&mut manager, TWIN_INCOMING, LOWER_THAN_OURS);
        assert!(redialled(&mut manager).is_empty());

        manager.handle_message(ManagerMessage::Disconnected(TWIN_INCOMING.into()));
        assert_eq!(redialled(&mut manager), [TWIN_DIALLED]);
    }

    #[tokio::test]
    async fn a_winning_duplicate_is_admitted_even_when_incoming_slots_are_full() {
        let elsewhere = |host: usize| format!("198.51.100.{host}:6881");
        let same_host = |port: usize| format!("192.0.2.9:{}", 40000 + port);
        let crowds: [(usize, &dyn Fn(usize) -> String); 2] = [
            (MAX_INCOMING_PEERS, &elsewhere),
            (MAX_INCOMING_PER_HOST, &same_host),
        ];

        for (count, address) in crowds {
            let dir = tempfile::tempdir().unwrap();
            let (mut manager, _events) = banning_manager(dir.path());
            dial(&mut manager, TWIN_DIALLED);
            let mut dialled = answered(&mut manager, TWIN_DIALLED, LOWER_THAN_OURS);
            let _crowd = (0..count)
                .map(|index| arrive(&mut manager, &address(index), 1 + index as u8))
                .collect::<Vec<_>>();
            assert_eq!(manager.connections.len(), count + 1);

            let mut incoming = arrive(&mut manager, TWIN_INCOMING, LOWER_THAN_OURS);

            assert!(is_closed(&mut dialled));
            assert!(!is_closed(&mut incoming));
            assert_eq!(manager.connections.len(), count + 1);
        }
    }

    #[tokio::test]
    async fn a_second_connection_in_the_same_direction_is_refused() {
        let dir = tempfile::tempdir().unwrap();
        let (mut manager, _events) = banning_manager(dir.path());
        let mut first = arrive(&mut manager, TWIN_INCOMING, HIGHER_THAN_OURS);

        let mut second = arrive(&mut manager, "192.0.2.9:50001", HIGHER_THAN_OURS);
        let _neighbour = arrive(&mut manager, "192.0.2.9:50002", LOWER_THAN_OURS);
        let _namesake = arrive(&mut manager, "192.0.2.8:50000", HIGHER_THAN_OURS);

        assert!(!is_closed(&mut first));
        assert!(is_closed(&mut second));
        assert_eq!(
            connected_to(&manager),
            ["192.0.2.8:50000", TWIN_INCOMING, "192.0.2.9:50002"]
        );
    }

    #[tokio::test]
    async fn a_replaced_connection_takes_its_pieces_and_its_messages_with_it() {
        let dir = tempfile::tempdir().unwrap();
        let (mut manager, _events) = banning_manager(dir.path());
        dial(&mut manager, TWIN_DIALLED);
        let (old, mut old_requests) = connection_from(TWIN_DIALLED, 1, false, LOWER_THAN_OURS);
        manager.handle_message(ManagerMessage::Connected(TWIN_DIALLED.into(), old));
        let old = Source {
            id: 1,
            address: TWIN_DIALLED.into(),
            inbound: false,
        };
        manager.handle_message(ManagerMessage::ChokeState(old.clone(), false));
        manager.handle_message(ManagerMessage::BitfieldReceived(
            old.clone(),
            Bitfield::from(vec![0xFF], 8),
        ));
        assert!(manager.requested_pieces.count() > 0);

        let (new, mut new_requests) = connection_from(TWIN_DIALLED, 2, true, LOWER_THAN_OURS);
        let peer = Peer::from(TWIN_DIALLED.parse::<SocketAddr>().unwrap());
        manager.handle_message(ManagerMessage::Incoming(peer, new));

        assert!(is_closed(&mut old_requests));
        assert_eq!(manager.piece_availability, availability(&[0; 8]));
        assert_eq!(manager.requested_pieces.count(), 0);
        assert!(manager.piece_owners.is_empty());

        manager.handle_message(ManagerMessage::BitfieldReceived(
            old.clone(),
            Bitfield::from(vec![0xFF], 8),
        ));
        manager.handle_message(ManagerMessage::Disconnected(old));

        assert_eq!(manager.connections[TWIN_DIALLED].id, 2);
        assert_eq!(manager.piece_availability, availability(&[0; 8]));
        assert!(!is_closed(&mut new_requests));
    }

    #[tokio::test]
    async fn dials_still_get_slots_while_incoming_peers_flood() {
        let dir = tempfile::tempdir().unwrap();
        let (mut manager, _events) = banning_manager(dir.path());
        let _flood = (0..200u16)
            .map(|host| arrive(&mut manager, &format!("198.51.100.{host}:6881"), 1))
            .collect::<Vec<_>>();
        assert_eq!(manager.connections.len(), MAX_INCOMING_PEERS);

        let listed = (1..=100).map(listed_peer).collect::<Vec<_>>();
        manager
            .roster
            .absorb(&listed, ROSTER_CAP, time::Instant::now());

        assert_eq!(
            redialled(&mut manager).len(),
            TARGET_LIVE_PEERS - MAX_INCOMING_PEERS
        );
    }

    #[tokio::test]
    async fn one_host_cannot_take_every_incoming_slot() {
        let dir = tempfile::tempdir().unwrap();
        let (mut manager, _events) = banning_manager(dir.path());

        let _flood = (0..100u16)
            .map(|port| {
                arrive(
                    &mut manager,
                    &format!("192.0.2.9:{}", 50000 + port),
                    port as u8,
                )
            })
            .collect::<Vec<_>>();

        assert_eq!(manager.connections.len(), MAX_INCOMING_PER_HOST);
    }

    #[tokio::test]
    async fn an_incoming_peer_that_leaves_is_not_dialled() {
        let dir = tempfile::tempdir().unwrap();
        let (mut manager, _events) = banning_manager(dir.path());
        let _requests = arrive(&mut manager, TWIN_INCOMING, 1);

        manager.handle_message(ManagerMessage::Disconnected(TWIN_INCOMING.into()));

        assert!(manager.connections.is_empty());
        assert!(manager.roster.rows(&manager.connections).is_empty());
        assert!(redialled(&mut manager).is_empty());
    }

    #[tokio::test]
    async fn an_incoming_peer_banned_after_leaving_cannot_return_from_a_new_port() {
        let dir = tempfile::tempdir().unwrap();
        let (mut manager, _events) = banning_manager(dir.path());
        let _requests = arrive(&mut manager, TWIN_INCOMING, 1);
        let _sibling = arrive(&mut manager, "192.0.2.9:50001", 2);
        dial(&mut manager, TWIN_DIALLED);
        let sender = Source {
            id: 0,
            address: TWIN_INCOMING.into(),
            inbound: true,
        };

        for index in 0..MAX_BAD_PIECES {
            manager.begin_verification(sender.clone(), index, b"bad".to_vec());
        }
        manager.handle_message(ManagerMessage::Disconnected(TWIN_INCOMING.into()));
        for _ in 0..MAX_BAD_PIECES {
            settle_next(&mut manager).await;
        }

        assert!(manager.connections.is_empty());
        let mut returning = arrive(&mut manager, "192.0.2.9:50002", 3);
        assert!(is_closed(&mut returning));
        let mut late = answered(&mut manager, TWIN_DIALLED, 4);
        assert!(is_closed(&mut late));
        assert!(redialled(&mut manager).is_empty());
        assert_eq!(
            manager.roster.absorb(
                &[Peer::from("192.0.2.9:7000".parse::<SocketAddr>().unwrap())],
                ROSTER_CAP,
                time::Instant::now()
            ),
            0
        );
    }

    #[tokio::test]
    async fn a_banned_dialled_address_shuts_its_host_out_of_incoming_only() {
        let dir = tempfile::tempdir().unwrap();
        let (mut manager, _events) = banning_manager(dir.path());
        dial(&mut manager, TWIN_DIALLED);
        let _requests = answered(&mut manager, TWIN_DIALLED, 1);

        send_bad_pieces(&mut manager, TWIN_DIALLED, MAX_BAD_PIECES).await;

        let mut returning = arrive(&mut manager, TWIN_INCOMING, 2);
        assert!(is_closed(&mut returning));
        assert_eq!(
            manager.roster.absorb(
                &[Peer::from("192.0.2.9:7000".parse::<SocketAddr>().unwrap())],
                ROSTER_CAP,
                time::Instant::now()
            ),
            1
        );
    }

    fn fill_dialled_slots(manager: &mut ConnectionManager) -> Vec<String> {
        (1..=TARGET_LIVE_PEERS as u16)
            .map(|port| {
                let address = listed_peer(port).address();
                dial(manager, &address);
                let _ = answered(manager, &address, port as u8);
                address
            })
            .collect()
    }

    fn keep_one_waiting(manager: &mut ConnectionManager) {
        manager
            .roster
            .absorb(&[listed_peer(1000)], ROSTER_CAP, time::Instant::now());
    }

    fn upload_to(manager: &ConnectionManager, addresses: &[String]) {
        addresses.iter().for_each(|address| {
            manager.connections[address]
                .uploaded
                .store(1, Ordering::Relaxed);
        });
    }

    #[tokio::test(start_paused = true)]
    async fn an_upload_drained_between_ticks_keeps_a_peer_from_being_rotated_out() {
        let dir = tempfile::tempdir().unwrap();
        let (mut manager, _events) = banning_manager(dir.path());
        let addresses = fill_dialled_slots(&mut manager);
        keep_one_waiting(&mut manager);
        let (starved, served) = addresses.split_last().unwrap();

        time::advance(UNHELPFUL_PEER_PATIENCE).await;
        upload_to(&manager, served);
        manager.handle_message(ManagerMessage::QueueRunningLow);
        manager.rotate_unhelpful_peer();

        assert_eq!(manager.connections.len(), TARGET_LIVE_PEERS - 1);
        assert!(!manager.connections.contains_key(starved));
    }

    #[tokio::test(start_paused = true)]
    async fn an_interested_peer_holds_its_slot_only_while_we_seed() {
        for seeding in [true, false] {
            let dir = tempfile::tempdir().unwrap();
            let (mut manager, _events) = banning_manager(dir.path());
            let addresses = fill_dialled_slots(&mut manager);
            keep_one_waiting(&mut manager);
            manager.seeding = seeding;
            let (bored, keen) = addresses.split_last().unwrap();
            keen.iter().for_each(|address| {
                manager.connections.get_mut(address).unwrap().interested = true;
            });

            time::advance(UNHELPFUL_PEER_PATIENCE).await;
            manager.rotate_unhelpful_peer();

            assert_eq!(manager.connections.len(), TARGET_LIVE_PEERS - 1);
            assert_eq!(!manager.connections.contains_key(bored), seeding);
        }
    }

    const SEED: &str = "192.0.2.7:6881";

    fn announce_pieces(manager: &mut ConnectionManager, from: &str, pieces: &[u32]) {
        manager.handle_message(ManagerMessage::BitfieldReceived(
            from.into(),
            holding(pieces, manager.piece_hashes.len()),
        ));
    }

    fn assert_never_dialled_again(manager: &mut ConnectionManager, address: &str) {
        let relisted = Peer::from(address.parse::<SocketAddr>().unwrap());

        assert!(redialled(manager).is_empty());
        manager.handle_message(ManagerMessage::PeersDiscovered(vec![relisted]));
        assert!(redialled(manager).is_empty());
        assert!(manager.roster.rows(&manager.connections).is_empty());
    }

    #[tokio::test]
    async fn a_seeder_drops_a_peer_whose_bitfield_is_full_and_never_redials_it() {
        let dir = tempfile::tempdir().unwrap();
        let (mut manager, _events) = banning_manager(dir.path());
        manager.seeding = true;
        dial(&mut manager, SEED);
        let mut requests = answered(&mut manager, SEED, 1);

        announce_pieces(&mut manager, SEED, &every_piece(8));

        assert!(is_closed(&mut requests));
        assert!(manager.connections.is_empty());
        assert_eq!(manager.piece_availability, availability(&[0; 8]));
        assert_never_dialled_again(&mut manager, SEED);
    }

    #[tokio::test]
    async fn a_seeder_drops_a_peer_once_its_last_have_arrives() {
        let dir = tempfile::tempdir().unwrap();
        let (mut manager, _events) = banning_manager(dir.path());
        manager.seeding = true;
        dial(&mut manager, SEED);
        let mut requests = answered(&mut manager, SEED, 1);

        announce_pieces(&mut manager, SEED, &every_piece(7));
        assert!(!is_closed(&mut requests));
        manager.handle_message(ManagerMessage::PieceAvailable(SEED.into(), 7));

        assert!(is_closed(&mut requests));
        assert_never_dialled_again(&mut manager, SEED);
    }

    #[tokio::test]
    async fn complete_peers_are_kept_until_seeding_begins() {
        let dir = tempfile::tempdir().unwrap();
        let (mut manager, _events) = banning_manager(dir.path());
        dial(&mut manager, SEED);
        dial(&mut manager, HONEST);
        let mut complete = answered(&mut manager, SEED, 1);
        let mut partial = answered(&mut manager, HONEST, 2);
        announce_pieces(&mut manager, SEED, &every_piece(8));
        announce_pieces(&mut manager, HONEST, &[0]);
        assert_eq!(connected_to(&manager), [HONEST, SEED]);

        (0..8).for_each(|index| manager.bitfield.set_downloaded(index));
        manager.begin_seeding().await.unwrap();

        assert!(is_closed(&mut complete));
        assert!(!is_closed(&mut partial));
        assert_eq!(connected_to(&manager), [HONEST]);
    }

    #[tokio::test]
    async fn a_dropped_incoming_seed_does_not_shut_out_its_port() {
        let dir = tempfile::tempdir().unwrap();
        let (mut manager, _events) = banning_manager(dir.path());
        manager.seeding = true;
        let mut requests = arrive(&mut manager, TWIN_INCOMING, 1);
        let source = Source {
            id: 0,
            address: TWIN_INCOMING.into(),
            inbound: true,
        };

        manager.handle_message(ManagerMessage::BitfieldReceived(
            source,
            holding(&every_piece(8), 8),
        ));

        assert!(is_closed(&mut requests));
        assert!(manager.roster.rows(&manager.connections).is_empty());
        let listed = Peer::from(TWIN_INCOMING.parse::<SocketAddr>().unwrap());
        assert_eq!(
            manager
                .roster
                .absorb(&[listed], ROSTER_CAP, time::Instant::now()),
            1
        );
    }

    #[tokio::test]
    async fn two_seeds_that_meet_hang_up_and_the_dialler_does_not_return() {
        let dir = tempfile::tempdir().unwrap();
        let other_dir = tempfile::tempdir().unwrap();
        let (shutdown_tx, shutdown) = watch::channel(false);
        let (mut listener, mut listener_events) = manager_of(dir.path(), 1, shutdown.clone());
        holds_everything(&mut listener);
        listener.keep_seeding();
        let address = listening(&mut listener).await;
        let (mut dialler, mut dialler_events) = manager_of_swarm(
            other_dir.path(),
            1,
            &[address],
            NO_TRACKER,
            UNHURRIED_CHECKPOINTS,
            shutdown,
        );
        dialler.dialer.peer_id = [b'2'; 20];
        holds_everything(&mut dialler);
        dialler.keep_seeding();

        let listening = tokio::spawn(async move { (listener.download().await, listener) });
        let dialling = tokio::spawn(async move { (dialler.download().await, dialler) });
        for events in [&mut listener_events, &mut dialler_events] {
            met_and_parted(events).await;
        }
        shutdown_tx.send(true).unwrap();
        let (_, listener) = listening.await.unwrap();
        let (_, mut dialler) = dialling.await.unwrap();

        assert!(listener.connections.is_empty());
        assert!(dialler.connections.is_empty());
        assert_never_dialled_again(&mut dialler, &address.address());
    }

    async fn met_and_parted(events: &mut mpsc::UnboundedReceiver<ProgressEvent>) {
        time::timeout(Duration::from_secs(5), async {
            let mut met = false;
            while let Some(event) = events.recv().await {
                if let ProgressEvent::Peers(rows) = event {
                    if met && rows.is_empty() {
                        return;
                    }
                    met |= !rows.is_empty();
                }
            }
        })
        .await
        .expect("the seeds stayed connected");
    }

    fn stranger(host: usize) -> String {
        format!("198.51.100.{host}:6881")
    }

    fn crowd_from(
        manager: &mut ConnectionManager,
        hosts: std::ops::Range<usize>,
    ) -> Vec<mpsc::Receiver<ConnectionMessage>> {
        hosts
            .map(|host| arrive(manager, &stranger(host), 1))
            .collect()
    }

    #[tokio::test(start_paused = true)]
    async fn full_incoming_slots_make_way_one_unhelpful_peer_at_a_time() {
        let dir = tempfile::tempdir().unwrap();
        let (mut manager, _events) = banning_manager(dir.path());
        let mut oldest = arrive(&mut manager, &stranger(0), 1);
        time::advance(Duration::from_secs(10)).await;
        let _others = crowd_from(&mut manager, 1..MAX_INCOMING_PEERS);

        time::advance(UNHELPFUL_PEER_PATIENCE - Duration::from_secs(11)).await;
        let mut early = arrive(&mut manager, &stranger(100), 1);
        assert!(is_closed(&mut early));
        assert!(!is_closed(&mut oldest));

        time::advance(Duration::from_secs(1)).await;
        let mut newcomer = arrive(&mut manager, &stranger(101), 1);
        assert!(is_closed(&mut oldest));
        assert!(!is_closed(&mut newcomer));
        let mut hasty = arrive(&mut manager, &stranger(102), 1);
        assert!(is_closed(&mut hasty));

        time::advance(Duration::from_secs(10)).await;
        let mut patient = arrive(&mut manager, &stranger(103), 1);
        assert!(!is_closed(&mut patient));
        assert!(!is_closed(&mut newcomer));
        assert_eq!(manager.connections.len(), MAX_INCOMING_PEERS);
    }

    #[tokio::test(start_paused = true)]
    async fn a_host_at_its_cap_cannot_push_out_another_hosts_peer() {
        let dir = tempfile::tempdir().unwrap();
        let (mut manager, _events) = banning_manager(dir.path());
        let greedy = (0..MAX_INCOMING_PER_HOST)
            .map(|port| format!("192.0.2.9:{}", 40000 + port))
            .collect::<Vec<_>>();
        let _greedy = greedy
            .iter()
            .enumerate()
            .map(|(remote, address)| arrive(&mut manager, address, remote as u8))
            .collect::<Vec<_>>();
        let _others = crowd_from(&mut manager, 0..MAX_INCOMING_PEERS - MAX_INCOMING_PER_HOST);

        time::advance(UNHELPFUL_PEER_PATIENCE).await;
        upload_to(&manager, &greedy);
        manager.sample_transfer();
        let mut refused = arrive(&mut manager, "192.0.2.9:50000", 99);

        assert!(is_closed(&mut refused));
        assert_eq!(manager.connections.len(), MAX_INCOMING_PEERS);
    }

    #[tokio::test(start_paused = true)]
    async fn a_dialled_peer_is_never_replaced_by_an_incoming_one() {
        let dir = tempfile::tempdir().unwrap();
        let (mut manager, _events) = banning_manager(dir.path());
        dial(&mut manager, SEED);
        let mut dialled = answered(&mut manager, SEED, 1);
        let _crowd = crowd_from(&mut manager, 0..MAX_INCOMING_PEERS);
        let incoming = (0..MAX_INCOMING_PEERS).map(stranger).collect::<Vec<_>>();

        time::advance(UNHELPFUL_PEER_PATIENCE).await;
        upload_to(&manager, &incoming);
        manager.sample_transfer();
        let mut refused = arrive(&mut manager, &stranger(100), 1);

        assert!(is_closed(&mut refused));
        assert!(!is_closed(&mut dialled));
    }

    async fn listening(manager: &mut ConnectionManager) -> Peer {
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let address = listener.local_addr().unwrap();
        manager.listen(listener);
        Peer::from(address)
    }

    async fn knock(peer: Peer, info_hash: u8) -> TcpStream {
        let mut stream = TcpStream::connect(peer.socket_address()).await.unwrap();
        let handshake = Handshake::plain([info_hash; 20], *b"-TS0001-knocking-one");
        stream.write_all(&handshake.encode()).await.unwrap();
        stream
    }

    async fn hung_up(stream: &mut TcpStream) -> usize {
        let mut received = Vec::new();
        let _ = time::timeout(Duration::from_secs(5), stream.read_to_end(&mut received))
            .await
            .expect("the connection stayed open");
        received.len()
    }

    #[tokio::test]
    async fn a_peer_that_connects_to_us_can_supply_the_whole_download() {
        let dir = tempfile::tempdir().unwrap();
        let (_shutdown_tx, shutdown) = watch::channel(false);
        let (mut manager, _events) = manager_of(dir.path(), 8, shutdown);
        let peer = listening(&mut manager).await;
        let download = run(manager);
        let mut stream = knock(peer, 0).await;
        let mut reply = [0; 68];
        stream.read_exact(&mut reply).await.unwrap();
        let seeding = tokio::spawn(seed(stream, b'x', async {}));

        let outcome = time::timeout(Duration::from_secs(10), download)
            .await
            .expect("the download never finished")
            .unwrap();

        assert_eq!(outcome, Outcome::Completed);
        assert_eq!(fs::read(dir.path().join("payload")).unwrap(), b"xxxxxxxx");
        seeding.abort();
        assert!(TcpStream::connect(peer.socket_address()).await.is_err());
    }

    const BLOCK: usize = REQUEST_BLOCK_SIZE;
    const HELD_AND_MISSING_PIECES: u32 = 9;
    const HOARDED_REQUESTS: u32 = 512;

    fn holding_only_the_first_piece(manager: &mut ConnectionManager) {
        let count = HELD_AND_MISSING_PIECES as usize;
        let total = (count * BLOCK) as u64;
        let held = holding(&[0], count);
        manager.dialer.layout = PieceLayout::new(BLOCK as u64, total);
        manager.piece_hashes = vec![sha1(&[7; BLOCK]); count];
        manager.piece_availability = PieceSelection::with_downloaded(count, 1);
        manager.requested_pieces = Bitfield::new(count);
        manager.bitfield = held.clone();
        manager.have.send_replace(held);
        manager.transfer.send_replace(Transfer::starting(total));
        manager.write_piece = Arc::new(|_, _| Ok(()));
        manager.read_block = Arc::new(|_, _, length| Ok(vec![0; length as usize]));
    }

    async fn frame_from(stream: &mut TcpStream) -> Option<Vec<u8>> {
        let mut prefix = [0; 4];
        stream.read_exact(&mut prefix).await.ok()?;
        let mut body = vec![0; u32::from_be_bytes(prefix) as usize];
        stream.read_exact(&mut body).await.ok()?;
        Some(body)
    }

    async fn hoard_requests(peer: Peer) -> TcpStream {
        let socket = TcpSocket::new_v4().unwrap();
        socket.set_recv_buffer_size(4096).unwrap();
        let mut stream = socket.connect(peer.socket_address()).await.unwrap();
        let handshake = Handshake::plain([0; 20], *b"-TS0001-never-reads!");
        stream.write_all(&handshake.encode()).await.unwrap();
        stream.read_exact(&mut [0; 68]).await.unwrap();
        assert_eq!(frame_from(&mut stream).await.unwrap()[0], 5);
        stream.write_all(&[0, 0, 0, 1, 2]).await.unwrap();
        assert_eq!(frame_from(&mut stream).await.unwrap(), [1]);
        let requests = (0..HOARDED_REQUESTS)
            .flat_map(|shortfall| {
                [
                    &13u32.to_be_bytes()[..],
                    &[6],
                    &[0; 8],
                    &(BLOCK as u32 - shortfall).to_be_bytes(),
                ]
                .concat()
            })
            .collect::<Vec<u8>>();
        stream.write_all(&requests).await.unwrap();
        stream
    }

    async fn supply_missing_pieces(peer: Peer) {
        let mut stream = TcpStream::connect(peer.socket_address()).await.unwrap();
        let handshake = Handshake::plain([0; 20], *b"-TS0001-the-supplier");
        stream.write_all(&handshake.encode()).await.unwrap();
        stream.read_exact(&mut [0; 68]).await.unwrap();
        stream
            .write_all(&[0, 0, 0, 3, 5, 0x7F, 0x80, 0, 0, 0, 1, 1])
            .await
            .unwrap();
        while let Some(body) = frame_from(&mut stream).await {
            if body.first() == Some(&6) {
                let length = u32::from_be_bytes(body[9..13].try_into().unwrap());
                let reply = [
                    &(9 + length).to_be_bytes()[..],
                    &[7],
                    &body[1..9],
                    &vec![7; length as usize],
                ]
                .concat();
                if stream.write_all(&reply).await.is_err() {
                    return;
                }
            }
        }
    }

    #[tokio::test]
    async fn a_download_finishes_while_an_upload_to_another_peer_is_stuck() {
        let dir = tempfile::tempdir().unwrap();
        let (_shutdown_tx, shutdown) = watch::channel(false);
        let (mut manager, _events) = manager_of(dir.path(), 9, shutdown);
        holding_only_the_first_piece(&mut manager);
        let address = listening(&mut manager).await;
        let mut transfer = manager.transfer.subscribe();
        let download = run(manager);
        let _hoarder = hoard_requests(address).await;
        transfer.changed().await.unwrap();
        while time::timeout(Duration::from_millis(1500), transfer.changed())
            .await
            .is_ok()
        {}
        let stuck_at = transfer.borrow().uploaded;

        let supplier = tokio::spawn(supply_missing_pieces(address));
        let outcome = time::timeout(Duration::from_secs(20), download)
            .await
            .expect("the stuck upload held up the download")
            .unwrap();

        assert_eq!(outcome, Outcome::Completed);
        let requested = (0..HOARDED_REQUESTS)
            .map(|shortfall| u64::from(BLOCK as u32 - shortfall))
            .sum::<u64>();
        assert!(stuck_at > 0 && stuck_at < requested, "{stuck_at}");
        supplier.abort();
    }

    #[tokio::test]
    async fn an_incoming_handshake_for_another_torrent_gets_no_answer() {
        let dir = tempfile::tempdir().unwrap();
        let (shutdown_tx, shutdown) = watch::channel(false);
        let (mut manager, _events) = manager_of(dir.path(), 8, shutdown);
        let peer = listening(&mut manager).await;
        let download = run(manager);

        assert_eq!(hung_up(&mut knock(peer, 9).await).await, 0);

        shutdown_tx.send(true).unwrap();
        assert_eq!(download.await.unwrap(), Outcome::Stopped);
    }

    #[tokio::test]
    async fn an_incoming_peer_that_never_finishes_its_handshake_is_dropped() {
        let dir = tempfile::tempdir().unwrap();
        let (shutdown_tx, shutdown) = watch::channel(false);
        let (mut manager, _events) = manager_of(dir.path(), 8, shutdown);
        let peer = listening(&mut manager).await;
        let download = run(manager);
        let mut stream = TcpStream::connect(peer.socket_address()).await.unwrap();
        stream.write_all(b"\x13BitTorrent").await.unwrap();
        settled().await;

        skip(HANDSHAKE_TIMEOUT).await;

        assert_eq!(hung_up(&mut stream).await, 0);
        shutdown_tx.send(true).unwrap();
        assert_eq!(download.await.unwrap(), Outcome::Stopped);
    }

    fn live_addresses(events: &mut mpsc::UnboundedReceiver<ProgressEvent>) -> Option<Vec<String>> {
        std::iter::from_fn(|| events.try_recv().ok())
            .filter_map(|event| match event {
                ProgressEvent::Peers(rows) => Some(
                    rows.into_iter()
                        .filter(|row| {
                            matches!(
                                row.phase,
                                PeerPhase::Choked | PeerPhase::Idle | PeerPhase::Downloading
                            )
                        })
                        .map(|row| row.ip)
                        .collect(),
                ),
                _ => None,
            })
            .last()
    }

    #[tokio::test]
    async fn two_clients_that_dial_each_other_keep_one_and_the_same_connection() {
        let dirs = [tempfile::tempdir().unwrap(), tempfile::tempdir().unwrap()];
        let listeners = [
            TcpListener::bind("127.0.0.1:0").await.unwrap(),
            TcpListener::bind("127.0.0.1:0").await.unwrap(),
        ];
        let addresses = listeners
            .each_ref()
            .map(|listener| Peer::from(listener.local_addr().unwrap()));
        let (shutdown_tx, shutdown) = watch::channel(false);
        let mut events = Vec::new();
        let mut downloads = Vec::new();

        for (side, listener) in listeners.into_iter().enumerate() {
            let (mut manager, progress) = manager_of_swarm(
                dirs[side].path(),
                8,
                &[addresses[1 - side]],
                NO_TRACKER,
                UNHURRIED_CHECKPOINTS,
                shutdown.clone(),
            );
            manager.dialer = Dialer::new(
                PieceLayout::new(1, 8),
                [0; 20],
                format!("-TS0001-side-{side}-of-it"),
            );
            manager.listen(listener);
            events.push(progress);
            downloads.push(manager);
        }
        let downloads = downloads.into_iter().map(run).collect::<Vec<_>>();

        settled().await;
        settled().await;
        let first = live_addresses(&mut events[0]).unwrap();
        let second = live_addresses(&mut events[1]).unwrap();
        assert_eq!(first, [addresses[1].address()]);
        assert_eq!(second.len(), 1);
        assert_ne!(second, [addresses[0].address()]);

        skip(REDIAL_BASE_DELAY).await;
        settled().await;
        assert!(live_addresses(&mut events[0]).is_none_or(|live| live == first));
        assert!(live_addresses(&mut events[1]).is_none_or(|live| live == second));

        shutdown_tx.send(true).unwrap();
        for download in downloads {
            assert_eq!(download.await.unwrap(), Outcome::Stopped);
        }
    }

    #[tokio::test]
    async fn a_client_that_is_handed_its_own_listening_address_forgets_it() {
        let dir = tempfile::tempdir().unwrap();
        let (shutdown_tx, shutdown) = watch::channel(false);
        let (mut manager, mut events) = manager_of(dir.path(), 8, shutdown);
        let own = listening(&mut manager).await;
        manager
            .roster
            .absorb(&[own], ROSTER_CAP, time::Instant::now());
        let messages = manager.tx.clone();
        let download = run(manager);
        settled().await;

        messages
            .send(ManagerMessage::PeersDiscovered(vec![own]))
            .await
            .unwrap();
        settled().await;

        let events = std::iter::from_fn(|| events.try_recv().ok()).collect::<Vec<_>>();
        let listed = events.iter().rev().find_map(|event| match event {
            ProgressEvent::Peers(rows) => Some(rows.len()),
            _ => None,
        });
        assert_eq!(listed, Some(0));
        assert!(
            events
                .iter()
                .any(|event| matches!(event, ProgressEvent::PeersDiscovered { count: 0 }))
        );
        shutdown_tx.send(true).unwrap();
        assert_eq!(download.await.unwrap(), Outcome::Stopped);
    }
}
