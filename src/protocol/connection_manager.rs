use std::collections::{HashMap, HashSet};
use std::sync::atomic::Ordering;
use std::time::{Duration, Instant};

use tokio::{
    sync::{mpsc, watch},
    time,
};

use crate::{
    protocol::piece_selection::PieceSelection,
    tui::{ProgressEvent, stats::Throughput},
};

use super::bitfield::Bitfield;
use super::{
    connection::{Connection, ConnectionHandle, ConnectionMessage},
    constants::{
        END_GAME_PIECE_THRESHOLD, MIN_ANNOUNCE_GAP, PEER_FLOOR, ROSTER_CAP, TARGET_LIVE_PEERS,
    },
    download_task::Outcome,
    peer_roster::{Lifecycle, Roster},
    piece_layout::PieceLayout,
    state::{Live, STATE_WRITE_INTERVAL, StateRecorder, Status},
    storage::Storage,
    tracker::{Peer, PeerInfo},
    tracker_tiers::TrackerTiers,
    utils::sha1,
};

#[derive(Debug, Clone)]
pub(super) struct Dialer {
    layout: PieceLayout,
    raw_info_hash: [u8; 20],
    peer_id: String,
}

impl Dialer {
    pub(super) fn new(layout: PieceLayout, raw_info_hash: [u8; 20], peer_id: String) -> Self {
        Self {
            layout,
            raw_info_hash,
            peer_id,
        }
    }

    fn dial(&self, peer: Peer, tx: mpsc::Sender<ManagerMessage>) {
        let dialer = self.clone();

        tokio::spawn(async move {
            let address = peer.address();

            match Connection::initialize(
                dialer.layout,
                &dialer.raw_info_hash,
                dialer.peer_id.as_bytes(),
                peer,
                tx.clone(),
            )
            .await
            {
                Ok(mut conn) => {
                    let connected = ManagerMessage::Connected(address, conn.create_handle());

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

pub enum ManagerMessage {
    PeersDiscovered(Vec<Peer>),
    Handshaking(String),
    Connected(String, ConnectionHandle),
    ConnectionFailed(String),
    Disconnected(String),
    PieceRecieved(String, u32, Vec<u8>),
    PiecesAvailable(String, Vec<u32>),
    ChokeState(String, bool),
}

pub(super) struct Swarm<'a> {
    pub dialer: Dialer,
    pub peers: &'a [Peer],
    pub tracker_interval: u64,
    pub trackers: TrackerTiers,
}

#[derive(Debug)]
pub struct ConnectionManager {
    piece_hashes: Vec<String>,
    bitfield: Bitfield,
    state: StateRecorder,
    throughput: Throughput,
    verified_bytes: u64,
    replenisher: tokio::task::JoinHandle<()>,
    shutdown: watch::Receiver<bool>,

    connections: HashMap<String, ConnectionHandle>,
    roster: Roster,
    dialer: Dialer,
    announce_tx: mpsc::Sender<()>,

    rx: mpsc::Receiver<ManagerMessage>,
    tx: mpsc::Sender<ManagerMessage>,

    storage: Storage,

    progress_tx: mpsc::UnboundedSender<ProgressEvent>,

    piece_availability: PieceSelection,
    requested_pieces: HashSet<u32>,
    piece_owners: HashMap<u32, HashSet<String>>,
    end_game: bool,
}

impl ConnectionManager {
    pub(super) fn new(
        swarm: Swarm<'_>,
        piece_hashes: Vec<String>,
        storage: Storage,
        progress_tx: mpsc::UnboundedSender<ProgressEvent>,
        have: Bitfield,
        state: StateRecorder,
        shutdown: watch::Receiver<bool>,
    ) -> Self {
        let Swarm {
            dialer,
            peers,
            tracker_interval,
            trackers,
        } = swarm;
        let (tx, rx) = mpsc::channel::<ManagerMessage>(100);
        let (announce_tx, announce_rx) = mpsc::channel::<()>(1);

        peers
            .iter()
            .for_each(|peer| dialer.dial(peer.clone(), tx.clone()));

        let replenisher = tokio::spawn(Self::replenish(
            async move || trackers.announce().await,
            Duration::from_secs(tracker_interval),
            announce_rx,
            tx.clone(),
        ));

        let piece_availability = PieceSelection::with_downloaded(piece_hashes.len(), have.count());

        ConnectionManager {
            rx,
            tx,
            dialer,
            announce_tx,
            replenisher,
            throughput: Throughput::new(STATE_WRITE_INTERVAL, Instant::now()),
            verified_bytes: 0,
            piece_hashes,
            storage,
            progress_tx,
            bitfield: have,
            state,
            shutdown,
            roster: Roster::from(peers),
            connections: HashMap::new(),
            piece_availability,
            requested_pieces: HashSet::new(),
            piece_owners: HashMap::new(),
            end_game: false,
        }
    }

    // The tracker hands back a near-identical pool each time, so a re-announce
    // earns its keep by replacing peers that died rather than by finding many
    // new ones -- and never sooner than MIN_ANNOUNCE_GAP, so a burst of deaths
    // cannot become a burst of announces.
    async fn replenish(
        announce: impl AsyncFn() -> Result<PeerInfo, String>,
        mut interval: Duration,
        mut wake: mpsc::Receiver<()>,
        tx: mpsc::Sender<ManagerMessage>,
    ) {
        let mut announced_at = time::Instant::now();

        loop {
            tokio::select! {
                _ = time::sleep(interval) => {}
                woken = wake.recv() => {
                    if woken.is_none() {
                        return;
                    }
                }
            }

            time::sleep_until(announced_at + MIN_ANNOUNCE_GAP).await;
            let started_at = time::Instant::now();

            let discovered = match announce().await {
                Ok(info) => {
                    announced_at = time::Instant::now();
                    interval = Duration::from_secs(info.interval);
                    info.ip_v4_peers()
                }
                Err(reason) => {
                    announced_at = started_at;
                    tracing::info!("Re-announce failed: {reason}");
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

    fn request_peers_if_short(&self) {
        if self.live_peers() < PEER_FLOOR {
            let _ = self.announce_tx.try_send(());
        }
    }

    pub async fn download(&mut self) -> Outcome {
        self.publish_peers();
        let mut sample = tokio::time::interval(Duration::from_millis(500));

        let outcome = loop {
            tokio::select! {
                biased;
                _ = async { let _ = self.shutdown.wait_for(|&stop| stop).await; } => break Outcome::Stopped,
                _ = sample.tick() => {
                    if self.sample_transfer() {
                        self.publish_peers();
                    }
                }
                _ = time::sleep_until(self.state.next_write().into()) => {
                    let _ = self.record_state(Status::Downloading);
                }
                message = self.rx.recv() => {
                    let Some(message) = message else { break Outcome::Stopped };
                    if let Some(outcome) = self.handle_message(message) {
                        break outcome;
                    }
                    self.request_peers_if_short();
                }
            }
        };

        self.sample_transfer();
        let tx = self.progress_tx.clone();
        let outcome = outcome.finish(&tx, |status| self.record_state(status));
        self.replenisher.abort();
        let _ = (&mut self.replenisher).await;
        outcome
    }

    pub fn downloaded_bytes(&self) -> u64 {
        self.verified_bytes
    }

    fn sample_transfer(&mut self) -> bool {
        let bytes = self
            .connections
            .values_mut()
            .map(|peer| {
                let bytes = peer.pending_bytes.swap(0, Ordering::Relaxed);
                peer.in_flight_bytes += bytes;
                bytes
            })
            .sum::<u64>();
        if bytes == 0 {
            return false;
        }
        self.throughput.record(Instant::now(), bytes);
        let _ = self.progress_tx.send(ProgressEvent::BytesReceived(bytes));
        true
    }

    fn record_state(&mut self, status: Status) -> Result<(), String> {
        let now = Instant::now();
        let live = Live {
            download_rate: self.throughput.bytes_per_sec(now).map(|rate| rate as u64),
            peers_live: self.live_peers(),
        };
        self.state.record(&self.bitfield, status, live, now)
    }

    fn handle_message(&mut self, message: ManagerMessage) -> Option<Outcome> {
        match message {
            ManagerMessage::PeersDiscovered(peers) => {
                let shortfall = TARGET_LIVE_PEERS.saturating_sub(self.live_peers());
                let fresh = self.roster.absorb(&peers, shortfall);

                self.roster.prune(ROSTER_CAP);

                let _ = self
                    .progress_tx
                    .send(ProgressEvent::PeersDiscovered { count: fresh.len() });

                fresh
                    .into_iter()
                    .for_each(|peer| self.dialer.dial(peer, self.tx.clone()));

                self.publish_peers();

                None
            }
            ManagerMessage::Handshaking(peer_ip) => {
                self.roster.mark(&peer_ip, Lifecycle::Handshaking);
                self.publish_peers();

                None
            }
            ManagerMessage::Connected(peer_ip, handle) => {
                self.roster.mark(&peer_ip, Lifecycle::Live);
                self.connections.insert(peer_ip, handle);
                self.publish_peers();

                None
            }
            ManagerMessage::ConnectionFailed(peer_ip) => {
                self.release_peer(&peer_ip);
                self.publish_peers();

                None
            }
            ManagerMessage::Disconnected(peer_ip) => {
                self.release_peer(&peer_ip);
                self.fill_request_slots();
                self.publish_peers();

                None
            }
            ManagerMessage::ChokeState(peer_ip, choked) => {
                self.sample_transfer();
                let conn = self.connections.get_mut(&peer_ip)?;

                conn.choked = choked;

                if choked {
                    conn.current_piece = None;
                    conn.is_downloading = false;
                    self.release_requests(&peer_ip);
                }

                self.fill_request_slots();
                self.publish_peers();

                None
            }
            ManagerMessage::PiecesAvailable(peer_ip, pieces) => {
                let conn = self.connections.get_mut(&peer_ip)?;

                // A `Have` only nudges the piece count by one, and arrives once per
                // piece per peer. Only the first announcement adds a table row.
                let joined_the_swarm = conn.available_pieces.is_empty();

                // Counted once per peer per piece, so losing the peer can take
                // exactly as much back off again.
                let fresh = pieces
                    .into_iter()
                    .filter(|piece| conn.available_pieces.insert(*piece))
                    .collect::<Vec<u32>>();

                for piece in fresh {
                    self.piece_availability.increment_piece(piece as usize);
                }

                self.fill_request_slots();

                if joined_the_swarm {
                    self.publish_peers();
                }

                None
            }
            ManagerMessage::PieceRecieved(from, index, piece) => {
                self.sample_transfer();
                let conn = self.connections.get_mut(&from)?;

                conn.is_downloading = false;
                conn.current_piece = None;

                if self.bitfield.check_piece(index) {
                    self.publish_peers();

                    return None;
                }

                let (_, hex_hash) = sha1(&piece);

                if self.piece_hashes[index as usize] != hex_hash {
                    tracing::info!(
                        "Piece Hash Validation Failed -> {}: {} != {}, discarding and re-requesting",
                        index,
                        self.piece_hashes[index as usize],
                        hex_hash
                    );

                    let _ = self.progress_tx.send(ProgressEvent::HashMismatch { index });

                    self.abandon_request(index, &from);
                    self.fill_request_slots();
                    self.publish_peers();

                    return None;
                }

                if let Err(error) = self.storage.write_piece(index, &piece) {
                    return Some(Outcome::Failed(format!(
                        "cannot write piece {index}: {error}"
                    )));
                }

                self.verified_bytes += piece.len() as u64;
                self.bitfield.set_downloaded(index as usize);
                self.requested_pieces.remove(&index);
                self.piece_availability.increment_download_count();
                self.finalize_piece(index, &from);
                let _ = self.progress_tx.send(ProgressEvent::PieceDownloaded);

                if self.bitfield.is_completed() {
                    return Some(Outcome::Completed);
                }

                self.fill_request_slots();
                self.publish_peers();

                None
            }
        }
    }

    fn publish_peers(&self) {
        let _ = self
            .progress_tx
            .send(ProgressEvent::Peers(self.roster.rows(&self.connections)));
    }

    // Every idle peer gets something to do, and each is given the rarest piece
    // *it* holds rather than one piece being sought globally: a single global
    // choice leaves peers idle whenever they happen not to hold it.
    fn fill_request_slots(&mut self) {
        if self.end_game {
            self.broadcast_end_game_requests();
            return;
        }

        let idle = self
            .connections
            .values()
            .filter(|conn| conn.is_available())
            .map(|conn| conn.address.clone())
            .collect::<Vec<String>>();

        for address in idle {
            if let Some(index) = self.next_piece_for(&address) {
                self.assign(&address, index);
            }
        }

        if self.should_enter_end_game() {
            tracing::info!("Entering end game mode");

            let _ = self.progress_tx.send(ProgressEvent::EndGame);

            self.end_game = true;
            self.broadcast_end_game_requests();
        }
    }

    // A peer that leaves takes its announcements with it. Without giving the
    // counts back, availability only ever climbs and rarest-first decays into
    // "whichever piece was announced least early".
    fn release_peer(&mut self, address: &str) {
        self.roster.mark(address, Lifecycle::Failed);

        self.sample_transfer();
        let Some(conn) = self.connections.remove(address) else {
            return;
        };

        for piece in &conn.available_pieces {
            self.piece_availability.decrement_piece(*piece as usize);
        }

        self.release_requests(address);
    }

    fn release_requests(&mut self, address: &str) {
        self.piece_owners.retain(|index, owners| {
            owners.remove(address);
            if owners.is_empty() {
                self.requested_pieces.remove(index);
            }
            !owners.is_empty()
        });
    }

    // Whatever this peer was fetching is not coming. Unless someone else was
    // asked for it too, it goes back on the wanted list to be reassigned.
    fn abandon_request(&mut self, index: u32, address: &str) {
        let Some(owners) = self.piece_owners.get_mut(&index) else {
            self.requested_pieces.remove(&index);
            return;
        };

        owners.remove(address);

        if owners.is_empty() {
            self.piece_owners.remove(&index);
            self.requested_pieces.remove(&index);
        }
    }

    fn next_piece_for(&self, address: &str) -> Option<u32> {
        let conn = self.connections.get(address)?;

        self.piece_availability.select(
            &conn.available_pieces,
            &self.bitfield,
            &self.requested_pieces,
        )
    }

    fn assign(&mut self, address: &str, index: u32) {
        let Some(conn) = self.connections.get_mut(address) else {
            return;
        };

        if conn
            .tx
            .try_send(ConnectionMessage::PieceRequest(index))
            .is_err()
        {
            return;
        }

        conn.is_downloading = true;
        conn.current_piece = Some(index);
        conn.in_flight_bytes = 0;

        self.requested_pieces.insert(index);
        self.piece_owners
            .entry(index)
            .or_default()
            .insert(address.to_string());
    }

    fn missing_pieces(&self) -> impl Iterator<Item = u32> {
        (0..self.piece_hashes.len() as u32).filter(|index| !self.bitfield.check_piece(*index))
    }

    // BEP 3 starts end game once every missing piece is spoken for. That alone
    // can never fire if the last pieces are held only by peers that have us
    // choked, so a small enough remainder starts it too and the tail of a
    // download cannot sit idle waiting for an assignment it will never get.
    fn should_enter_end_game(&self) -> bool {
        let missing = self.missing_pieces().count();

        let unassigned = self
            .missing_pieces()
            .filter(|index| !self.requested_pieces.contains(index))
            .count();

        missing > 0 && (unassigned == 0 || missing <= END_GAME_PIECE_THRESHOLD)
    }

    // End game: every remaining piece has already been assigned to one peer,
    // so instead of waiting on stragglers we ask every peer that holds a
    // still-missing piece for it, and cancel the losers once one copy lands.
    fn broadcast_end_game_requests(&mut self) {
        for index in 0..self.piece_hashes.len() as u32 {
            if self.bitfield.check_piece(index) {
                continue;
            }

            let new_owners: Vec<String> = self
                .connections
                .values()
                .filter(|conn| {
                    conn.is_alive() && !conn.choked && conn.available_pieces.contains(&index)
                })
                .map(|conn| conn.address.clone())
                .filter(|address| {
                    !self
                        .piece_owners
                        .get(&index)
                        .is_some_and(|owners| owners.contains(address))
                })
                .collect();

            for address in new_owners {
                if let Some(conn) = self.connections.get(&address)
                    && conn
                        .tx
                        .try_send(ConnectionMessage::PieceRequest(index))
                        .is_ok()
                {
                    self.piece_owners.entry(index).or_default().insert(address);
                }
            }
        }
    }

    // Cancels the piece with every peer that was also asked for it during
    // end game, now that one copy has already been received and verified.
    fn finalize_piece(&mut self, index: u32, downloaded_from: &str) {
        if let Some(owners) = self.piece_owners.remove(&index) {
            for address in owners {
                if address == downloaded_from {
                    continue;
                }

                if let Some(conn) = self.connections.get_mut(&address) {
                    let _ = conn.tx.try_send(ConnectionMessage::Cancel(index));
                    if conn.current_piece == Some(index) {
                        conn.current_piece = None;
                        conn.is_downloading = false;
                    }
                }
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::protocol::{
        state::{self, StatePaths, TorrentState},
        torrent_file::{Info, Layout},
        tracker::TrackerRequest,
    };
    use std::{fs, path::Path};

    #[tokio::test(start_paused = true)]
    async fn slow_failover_does_not_shorten_the_next_announce_gap() {
        let (wake_tx, wake_rx) = mpsc::channel(1);
        let (tx, mut discoveries) = mpsc::channel(1);
        let failover_time = Duration::from_secs(75);
        let announce = async move || {
            time::sleep(failover_time).await;
            Ok(PeerInfo {
                interval: 1800,
                peers: Vec::new(),
            })
        };
        let replenisher = tokio::spawn(ConnectionManager::replenish(
            announce,
            Duration::from_secs(1800),
            wake_rx,
            tx,
        ));

        discoveries.recv().await.unwrap();
        let succeeded_at = time::Instant::now();
        wake_tx.send(()).await.unwrap();
        discoveries.recv().await.unwrap();

        assert_eq!(succeeded_at.elapsed(), MIN_ANNOUNCE_GAP + failover_time);
        drop(wake_tx);
        replenisher.await.unwrap();
    }

    fn manager_with_blocked_checkpoint(
        dir: &Path,
        shutdown: watch::Receiver<bool>,
    ) -> (ConnectionManager, mpsc::UnboundedReceiver<ProgressEvent>) {
        let info = Info {
            name: "payload".into(),
            piece_length: 1,
            pieces: Vec::new(),
            layout: Layout::Single { length: 1 },
        };
        let storage = Storage::create(dir, &info).unwrap();
        let paths = StatePaths::new(dir, "ab01");
        fs::create_dir(&paths.tmp).unwrap();
        let state = StateRecorder::new(
            TorrentState {
                version: state::STATE_VERSION,
                info_hash: "ab01".into(),
                name: info.name,
                destination: dir.into(),
                total_length: 1,
                piece_length: 1,
                piece_count: 1,
                have: "00".into(),
                status: Status::Downloading,
                updated_at: state::now_rfc3339(),
                download_rate: None,
                peers_live: None,
                pid: None,
                output_id: None,
                error: None,
            },
            paths,
            STATE_WRITE_INTERVAL,
        );
        let (progress_tx, progress_rx) = mpsc::unbounded_channel();
        let manager = ConnectionManager::new(
            Swarm {
                dialer: Dialer::new(PieceLayout::new(1, 1), [0; 20], "peer".into()),
                peers: &[],
                tracker_interval: 3_600,
                trackers: TrackerTiers::new(
                    TrackerRequest::from([0; 20], "peer".into(), 6881, 1),
                    vec![vec!["http://127.0.0.1:1".into()]],
                ),
            },
            vec![sha1(b"x").1],
            storage,
            progress_tx,
            Bitfield::new(1),
            state,
            shutdown,
        );
        (manager, progress_rx)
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
        assert_eq!(manager.downloaded_bytes(), 0);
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
        manager.piece_hashes[0] = sha1(b"xy").1;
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
                address: address.clone(),
                choked: false,
                is_downloading: false,
                current_piece: None,
                pending_bytes: Default::default(),
                in_flight_bytes: 0,
                available_pieces: HashSet::from([0]),
                tx,
            },
        );
        rx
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
}
