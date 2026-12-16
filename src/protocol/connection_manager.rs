use std::collections::{HashMap, HashSet};
use std::time::{Duration, Instant};

use tokio::sync::{mpsc, watch};

use crate::{protocol::piece_selection::PieceSelection, tui::ProgressEvent};

use super::bitfield::Bitfield;
use super::{
    connection::{Connection, ConnectionHandle, ConnectionMessage},
    constants::{
        END_GAME_PIECE_THRESHOLD, MIN_ANNOUNCE_GAP, PEER_FLOOR, ROSTER_CAP, TARGET_LIVE_PEERS,
    },
    peer_roster::{Lifecycle, Roster},
    piece_layout::PieceLayout,
    state::{StateRecorder, Status},
    storage::Storage,
    tracker::{Peer, TrackerRequest, TrackerResponse},
    utils::sha1,
};

#[derive(Debug, Clone)]
pub(super) struct Dialer {
    layout: PieceLayout,
    raw_info_hash: Vec<u8>,
    peer_id: String,
}

impl Dialer {
    pub(super) fn new(layout: PieceLayout, raw_info_hash: Vec<u8>, peer_id: String) -> Self {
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
    pub tracker_request: TrackerRequest,
}

#[derive(Debug)]
pub struct ConnectionManager {
    piece_hashes: Vec<String>,
    bitfield: Bitfield,
    state: StateRecorder,
    shutdown: watch::Receiver<bool>,

    connections: HashMap<String, ConnectionHandle>,
    roster: Roster,
    dialer: Dialer,
    announce_tx: mpsc::Sender<()>,

    rx: mpsc::Receiver<ManagerMessage>,
    tx: mpsc::Sender<ManagerMessage>,

    storage: Storage,

    progress_tx: std::sync::mpsc::Sender<crate::tui::ProgressEvent>,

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
        progress_tx: std::sync::mpsc::Sender<ProgressEvent>,
        have: Bitfield,
        state: StateRecorder,
        shutdown: watch::Receiver<bool>,
    ) -> Self {
        let Swarm {
            dialer,
            peers,
            tracker_interval,
            tracker_request,
        } = swarm;
        let (tx, rx) = mpsc::channel::<ManagerMessage>(100);
        let (announce_tx, announce_rx) = mpsc::channel::<()>(1);

        peers
            .iter()
            .for_each(|peer| dialer.dial(peer.clone(), tx.clone()));

        tokio::spawn(Self::replenish(
            tracker_request,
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
        request: TrackerRequest,
        interval: Duration,
        mut wake: mpsc::Receiver<()>,
        tx: mpsc::Sender<ManagerMessage>,
    ) {
        let mut announced_at = Instant::now();

        loop {
            tokio::select! {
                _ = tokio::time::sleep(interval) => {}
                woken = wake.recv() => {
                    if woken.is_none() {
                        return;
                    }
                }
            }

            let since = announced_at.elapsed();

            if since < MIN_ANNOUNCE_GAP {
                tokio::time::sleep(MIN_ANNOUNCE_GAP - since).await;
            }

            announced_at = Instant::now();

            let discovered = match request.fetch_peer_info().await {
                Ok(TrackerResponse::Success(info)) => info.ip_v4_peers(),
                Ok(TrackerResponse::Failure(reason)) => {
                    tracing::info!("Tracker refused the re-announce: {:?}", reason);
                    continue;
                }
                Err(error) => {
                    tracing::info!("Re-announce failed: {}", error);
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

    pub async fn download(&mut self) {
        self.publish_peers();

        loop {
            tokio::select! {
                biased;
                _ = async { let _ = self.shutdown.wait_for(|&stop| stop).await; } => break,
                _ = tokio::time::sleep_until(self.state.next_write().into()) => {
                    self.state.record(&self.bitfield, Status::Downloading, Instant::now());
                }
                message = self.rx.recv() => {
                    let Some(message) = message else { break };
                    if self.handle_message(message) {
                        return;
                    }
                    self.request_peers_if_short();
                }
            }
        }
        self.state
            .record(&self.bitfield, Status::Stopped, Instant::now());
    }

    fn handle_message(&mut self, message: ManagerMessage) -> bool {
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

                false
            }
            ManagerMessage::Handshaking(peer_ip) => {
                self.roster.mark(&peer_ip, Lifecycle::Handshaking);
                self.publish_peers();

                false
            }
            ManagerMessage::Connected(peer_ip, handle) => {
                self.roster.mark(&peer_ip, Lifecycle::Live);
                self.connections.insert(peer_ip, handle);
                self.publish_peers();

                false
            }
            ManagerMessage::ConnectionFailed(peer_ip) => {
                self.release_peer(&peer_ip);
                self.publish_peers();

                false
            }
            ManagerMessage::Disconnected(peer_ip) => {
                self.release_peer(&peer_ip);
                self.fill_request_slots();
                self.publish_peers();

                false
            }
            ManagerMessage::ChokeState(peer_ip, choked) => {
                let Some(conn) = self.connections.get_mut(&peer_ip) else {
                    return false;
                };

                conn.choked = choked;

                // Being choked voids whatever this peer was asked for, so the
                // slot is freed and the piece goes back to be asked elsewhere.
                let abandoned = match choked {
                    true => conn.current_piece.take(),
                    false => None,
                };

                if abandoned.is_some() {
                    conn.is_downloading = false;
                }

                if let Some(index) = abandoned {
                    self.abandon_request(index, &peer_ip);
                }

                self.fill_request_slots();
                self.publish_peers();

                false
            }
            ManagerMessage::PiecesAvailable(peer_ip, pieces) => {
                let Some(conn) = self.connections.get_mut(&peer_ip) else {
                    return false;
                };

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

                false
            }
            ManagerMessage::PieceRecieved(from, index, piece) => {
                let Some(conn) = self.connections.get_mut(&from) else {
                    return false;
                };

                conn.is_downloading = false;
                conn.current_piece = None;

                if self.bitfield.check_piece(index) {
                    self.publish_peers();

                    return false;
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

                    return false;
                }

                if let Err(error) = self.storage.write_piece(index, &piece) {
                    self.state
                        .record(&self.bitfield, Status::Failed, Instant::now());
                    let _ = self.progress_tx.send(ProgressEvent::Failed {
                        reason: format!("cannot write piece {index}: {error}"),
                    });
                    return true;
                }

                self.bitfield.set_downloaded(index as usize);
                self.requested_pieces.remove(&index);
                self.piece_availability.increment_download_count();
                self.finalize_piece(index, &from);
                let _ = self.progress_tx.send(ProgressEvent::PieceDownloaded);

                if self.bitfield.is_completed() {
                    self.state
                        .record(&self.bitfield, Status::Completed, Instant::now());
                    let _ = self.progress_tx.send(ProgressEvent::Completed);
                    return true;
                }

                self.state
                    .record(&self.bitfield, Status::Downloading, Instant::now());
                self.fill_request_slots();
                self.publish_peers();

                false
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

        let Some(conn) = self.connections.remove(address) else {
            return;
        };

        for piece in &conn.available_pieces {
            self.piece_availability.decrement_piece(*piece as usize);
        }

        if let Some(index) = conn.current_piece {
            self.abandon_request(index, address);
        }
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
                .filter(|conn| !conn.tx.is_closed() && conn.available_pieces.contains(&index))
                .map(|conn| conn.address.clone())
                .filter(|address| {
                    !self
                        .piece_owners
                        .get(&index)
                        .is_some_and(|owners| owners.contains(address))
                })
                .collect();

            for address in new_owners {
                if let Some(conn) = self.connections.get(&address) {
                    let _ = conn.tx.try_send(ConnectionMessage::PieceRequest(index));
                }

                self.piece_owners.entry(index).or_default().insert(address);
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

                if let Some(conn) = self.connections.get(&address) {
                    let _ = conn.tx.try_send(ConnectionMessage::Cancel(index));
                }
            }
        }
    }
}
