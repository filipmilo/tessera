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
        END_GAME_BYTE_BUDGET, END_GAME_MAX_OWNERS, END_GAME_MIN_OWNERS, END_GAME_PIECE_THRESHOLD,
        MIN_ANNOUNCE_GAP, PEER_FLOOR, ROSTER_CAP, TARGET_LIVE_PEERS,
    },
    download_task::Outcome,
    peer_roster::{Lifecycle, Roster},
    piece_layout::PieceLayout,
    state::{Live, STATE_WRITE_INTERVAL, StateRecorder, Status},
    storage::Storage,
    tracker::{Peer, PeerInfo},
    tracker_tiers::TrackerTiers,
    utils::{hex, sha1},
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

fn end_game_owner_cap(piece_size: usize) -> usize {
    (END_GAME_BYTE_BUDGET / piece_size.max(1)).clamp(END_GAME_MIN_OWNERS, END_GAME_MAX_OWNERS)
}

pub enum ManagerMessage {
    PeersDiscovered(Vec<Peer>),
    Handshaking(String),
    Connected(String, ConnectionHandle),
    ConnectionFailed(String),
    Disconnected(String),
    PieceRecieved(String, u32, Vec<u8>),
    PieceAvailable(String, u32),
    BitfieldReceived(String, Bitfield),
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
    piece_hashes: Vec<[u8; 20]>,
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
    requested_pieces: Bitfield,
    piece_owners: HashMap<u32, HashSet<String>>,
    end_game: bool,
}

impl ConnectionManager {
    pub(super) fn new(
        swarm: Swarm<'_>,
        piece_hashes: Vec<[u8; 20]>,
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

        let piece_count = piece_hashes.len();
        let piece_availability = PieceSelection::with_downloaded(piece_count, have.count());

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
            requested_pieces: Bitfield::new(piece_count),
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
            ManagerMessage::PieceAvailable(peer_ip, piece) => {
                self.record_announcement(&peer_ip, std::iter::once(piece));

                None
            }
            ManagerMessage::BitfieldReceived(peer_ip, offered) => {
                self.record_announcement(&peer_ip, offered.pieces());

                None
            }
            ManagerMessage::PieceRecieved(from, index, piece) => {
                self.sample_transfer();
                let conn = self.connections.get_mut(&from)?;

                if conn.current_piece == Some(index) {
                    conn.is_downloading = false;
                    conn.current_piece = None;
                }

                if self.bitfield.check_piece(index) {
                    self.publish_peers();

                    return None;
                }

                let digest = sha1(&piece);

                if self.piece_hashes[index as usize] != digest {
                    tracing::info!(
                        "Piece Hash Validation Failed -> {}: {} != {}, discarding and re-requesting",
                        index,
                        hex(&self.piece_hashes[index as usize]),
                        hex(&digest)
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
                self.requested_pieces.remove(index);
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

        if joined_the_swarm {
            self.publish_peers();
        }
    }

    // Every idle peer gets something to do, and each is given the rarest piece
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

        for piece in conn.available_pieces.pieces() {
            self.piece_availability.decrement_piece(piece as usize);
        }

        self.release_requests(address);
    }

    fn release_requests(&mut self, address: &str) {
        self.piece_owners.retain(|index, owners| {
            owners.remove(address);
            if owners.is_empty() {
                self.requested_pieces.remove(*index);
            }
            !owners.is_empty()
        });
    }

    // Whatever this peer was fetching is not coming. Unless someone else was
    // asked for it too, it goes back on the wanted list to be reassigned.
    fn abandon_request(&mut self, index: u32, address: &str) {
        let Some(owners) = self.piece_owners.get_mut(&index) else {
            self.requested_pieces.remove(index);
            return;
        };

        owners.remove(address);

        if owners.is_empty() {
            self.piece_owners.remove(&index);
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

    // BEP 3 starts end game once every missing piece is spoken for. That alone
    // can never fire if the last pieces are held only by peers that have us
    // choked, so a small enough remainder starts it too and the tail of a
    // download cannot sit idle waiting for an assignment it will never get.
    fn should_enter_end_game(&self) -> bool {
        let missing = self.piece_hashes.len() - self.bitfield.count();
        let all_spoken_for =
            self.bitfield.count_union(&self.requested_pieces) == self.piece_hashes.len();

        missing > 0 && (all_spoken_for || missing <= END_GAME_PIECE_THRESHOLD)
    }

    fn end_game_piece_for(&self, conn: &ConnectionHandle) -> Option<u32> {
        let cap = end_game_owner_cap(self.dialer.layout.piece_size(0));

        conn.available_pieces
            .pieces()
            .filter(|index| !self.bitfield.check_piece(*index))
            .filter_map(|index| {
                let owners = self.piece_owners.get(&index);
                let count = owners.map_or(0, HashSet::len);
                let open = count < cap && !owners.is_some_and(|set| set.contains(&conn.address));

                open.then_some((count, index))
            })
            .min()
            .map(|(_, index)| index)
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
            vec![sha1(b"x")],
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
                address: address.clone(),
                choked: false,
                is_downloading: false,
                current_piece: None,
                pending_bytes: Default::default(),
                in_flight_bytes: 0,
                available_pieces: Bitfield::from(vec![0x80], manager.piece_hashes.len()),
                tx,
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
        let (tx, rx) = mpsc::channel(8);
        manager.connections.insert(
            address.to_string(),
            ConnectionHandle {
                address: address.to_string(),
                choked: false,
                is_downloading: false,
                current_piece: None,
                pending_bytes: Default::default(),
                in_flight_bytes: 0,
                available_pieces: holding(pieces, manager.piece_hashes.len()),
                tx,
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
        let conn = &manager.connections["a"];
        assert!(conn.is_downloading);
        assert_eq!(conn.current_piece, Some(0));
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
        assert_eq!(requested(&mut loser), vec![0, 1]);

        manager.handle_message(copy("loser"));

        assert_eq!(manager.connections["loser"].current_piece, Some(1));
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
            ConnectionHandle {
                address: address.to_string(),
                choked: true,
                is_downloading: false,
                current_piece: None,
                pending_bytes: Default::default(),
                in_flight_bytes: 0,
                available_pieces: Bitfield::new(manager.piece_hashes.len()),
                tx,
            },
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
