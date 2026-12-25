use std::{
    cmp::Reverse,
    collections::{HashMap, HashSet},
    net::{IpAddr, SocketAddr},
    time::Duration,
};

use tokio::time::Instant;

use crate::tui::{PeerPhase, PeerRow};

use super::{
    connection::ConnectionHandle,
    constants::{
        MAX_BAD_PIECES, MAX_INCOMING_PEERS, MAX_INCOMING_PER_HOST, REDIAL_BASE_DELAY,
        REDIAL_MAX_DELAY, TARGET_LIVE_PEERS, UNHELPFUL_PEER_PATIENCE,
    },
    tracker::Peer,
};

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Lifecycle {
    Waiting,
    Connecting,
    Handshaking,
    Live,
}

#[derive(Debug)]
struct Entry {
    peer: Peer,
    address: String,
    lifecycle: Lifecycle,
    dialable: bool,
    inbound: bool,
    failures: u32,
    dial_at: Instant,
    helpful_at: Instant,
    reached_through: Option<String>,
}

impl Entry {
    fn new(peer: Peer, now: Instant) -> Self {
        Self {
            peer,
            address: peer.address(),
            lifecycle: Lifecycle::Waiting,
            dialable: true,
            inbound: false,
            failures: 0,
            dial_at: now,
            helpful_at: now,
            reached_through: None,
        }
    }

    fn incoming(peer: Peer, now: Instant) -> Self {
        Self {
            lifecycle: Lifecycle::Live,
            dialable: false,
            inbound: true,
            ..Self::new(peer, now)
        }
    }

    fn host(&self) -> IpAddr {
        self.peer.socket_address().ip()
    }

    fn is_waiting(&self) -> bool {
        self.lifecycle == Lifecycle::Waiting
    }

    fn is_untried(&self) -> bool {
        self.is_waiting() && self.failures == 0
    }

    fn is_due(&self, now: Instant) -> bool {
        self.is_waiting() && self.reached_through.is_none() && self.dial_at <= now
    }

    fn is_pending(&self) -> bool {
        matches!(
            self.lifecycle,
            Lifecycle::Connecting | Lifecycle::Handshaking
        )
    }

    fn has_been_unhelpful_too_long(&self, now: Instant) -> bool {
        self.lifecycle == Lifecycle::Live
            && now.saturating_duration_since(self.helpful_at) >= UNHELPFUL_PEER_PATIENCE
    }
}

fn backoff(failures: u32) -> Duration {
    REDIAL_BASE_DELAY
        .saturating_mul(2u32.saturating_pow(failures.saturating_sub(1)))
        .min(REDIAL_MAX_DELAY)
}

#[derive(Debug, Default)]
pub struct Roster {
    entries: Vec<Entry>,
    offences: HashMap<String, u32>,
    host_offences: HashMap<IpAddr, u32>,
    banned_hosts: HashSet<IpAddr>,
    distrusted_hosts: HashSet<IpAddr>,
    dismissed: HashSet<String>,
}

impl Roster {
    pub fn absorb(&mut self, peers: &[Peer], cap: usize, now: Instant) -> usize {
        let mut seen = self
            .entries
            .iter()
            .map(|entry| entry.peer)
            .collect::<HashSet<_>>();
        let fresh = peers
            .iter()
            .copied()
            .filter(|&peer| seen.insert(peer))
            .filter(|peer| {
                let address = peer.address();
                !self.banned_hosts.contains(&peer.socket_address().ip())
                    && !self.is_banned(&address)
                    && !self.dismissed.contains(&address)
            })
            .take(cap)
            .map(|peer| Entry::new(peer, now))
            .collect::<Vec<_>>();
        let known = self.entries.len();

        self.entries.extend(fresh);

        let dialable = self.entries.iter().filter(|entry| entry.dialable).count();
        let evicted = self.eviction_candidates(dialable.saturating_sub(cap));
        let evicted_newcomers = evicted.iter().filter(|&&index| index >= known).count();
        let newcomers = self.entries.len() - known;

        self.entries = std::mem::take(&mut self.entries)
            .into_iter()
            .enumerate()
            .filter(|(index, _)| !evicted.contains(index))
            .map(|(_, entry)| entry)
            .collect();

        newcomers - evicted_newcomers
    }

    fn eviction_candidates(&self, excess: usize) -> HashSet<usize> {
        let mut waiting = self
            .entries
            .iter()
            .enumerate()
            .filter(|(_, entry)| entry.is_waiting())
            .map(|(index, entry)| (entry.failures, entry.dial_at, index))
            .collect::<Vec<_>>();

        waiting.sort_unstable_by_key(|&key| Reverse(key));

        waiting
            .into_iter()
            .take(excess)
            .map(|(_, _, index)| index)
            .collect()
    }

    pub fn claim_due(&mut self, limit: usize, now: Instant) -> Vec<Peer> {
        let busy = self.busy();
        let mut due = self
            .entries
            .iter_mut()
            .filter(|entry| entry.is_due(now))
            .collect::<Vec<_>>();

        due.sort_by_key(|entry| (entry.failures, entry.dial_at));

        due.into_iter()
            .take(limit.saturating_sub(busy))
            .map(|entry| {
                entry.lifecycle = Lifecycle::Connecting;
                entry.peer
            })
            .collect()
    }

    fn busy(&self) -> usize {
        self.entries
            .iter()
            .filter(|entry| !entry.is_waiting())
            .count()
    }

    pub fn handshaking(&mut self, address: &str) {
        if let Some(entry) = self.entry_mut(address)
            && entry.lifecycle == Lifecycle::Connecting
        {
            entry.lifecycle = Lifecycle::Handshaking;
        }
    }

    pub fn connected(&mut self, address: &str, now: Instant) -> bool {
        let banned_hosts = &self.banned_hosts;
        self.entries.retain(|entry| {
            !(entry.address == address
                && entry.is_pending()
                && banned_hosts.contains(&entry.host()))
        });

        self.entry_mut(address)
            .filter(|entry| entry.is_pending())
            .map(|entry| {
                entry.lifecycle = Lifecycle::Live;
                entry.helpful_at = now;
            })
            .is_some()
    }

    pub fn allows_incoming(&self, peer: Peer, replacing: Option<&str>) -> bool {
        self.has_slot_for(peer, replacing)
            && (replacing.is_some() || self.within_incoming_limits(peer, None))
    }

    pub fn incoming_peer_to_replace(&self, newcomer: Peer, now: Instant) -> Option<String> {
        let incoming_is_full = self.busy() >= TARGET_LIVE_PEERS
            || self.incoming_besides(None).count() >= MAX_INCOMING_PEERS;

        self.entries
            .iter()
            .filter(|entry| {
                incoming_is_full && entry.inbound && entry.has_been_unhelpful_too_long(now)
            })
            .filter(|entry| {
                let leaving = Some(entry.address.as_str());

                self.has_slot_for(newcomer, leaving)
                    && self.within_incoming_limits(newcomer, leaving)
            })
            .min_by_key(|entry| entry.helpful_at)
            .map(|entry| entry.address.clone())
    }

    fn has_slot_for(&self, peer: Peer, leaving: Option<&str>) -> bool {
        let host = peer.socket_address().ip();
        let address = peer.address();

        !self.banned_hosts.contains(&host)
            && !self.distrusted_hosts.contains(&host)
            && self
                .busy_besides(leaving)
                .all(|entry| entry.address != address)
            && self.busy_besides(leaving).count() < TARGET_LIVE_PEERS
    }

    fn within_incoming_limits(&self, peer: Peer, leaving: Option<&str>) -> bool {
        let host = peer.socket_address().ip();

        self.incoming_besides(leaving).count() < MAX_INCOMING_PEERS
            && self
                .incoming_besides(leaving)
                .filter(|entry| entry.host() == host)
                .count()
                < MAX_INCOMING_PER_HOST
    }

    fn busy_besides<'a>(&'a self, leaving: Option<&'a str>) -> impl Iterator<Item = &'a Entry> {
        self.entries
            .iter()
            .filter(move |entry| Some(entry.address.as_str()) != leaving && !entry.is_waiting())
    }

    fn incoming_besides<'a>(&'a self, leaving: Option<&'a str>) -> impl Iterator<Item = &'a Entry> {
        self.busy_besides(leaving).filter(|entry| entry.inbound)
    }

    pub fn admit_incoming(&mut self, peer: Peer, now: Instant) {
        match self.entry_mut(&peer.address()) {
            Some(entry) => {
                entry.lifecycle = Lifecycle::Live;
                entry.inbound = true;
                entry.helpful_at = now;
                entry.reached_through = None;
            }
            None => self.entries.push(Entry::incoming(peer, now)),
        }
    }

    pub fn helpful(&mut self, addresses: &HashSet<&str>, now: Instant) {
        self.entries
            .iter_mut()
            .filter(|entry| addresses.contains(entry.address.as_str()))
            .for_each(|entry| entry.helpful_at = now);
    }

    pub fn peer_to_rotate_out(&self, limit: usize, now: Instant) -> Option<String> {
        let someone_is_kept_out = self.busy() >= limit
            && !self.entries.iter().any(Entry::is_pending)
            && self.entries.iter().any(|entry| entry.is_due(now));

        self.entries
            .iter()
            .filter(|entry| someone_is_kept_out && entry.has_been_unhelpful_too_long(now))
            .min_by_key(|entry| entry.helpful_at)
            .map(|entry| entry.address.clone())
    }

    pub fn fail(&mut self, address: &str, now: Instant) {
        let Some(index) = self
            .entries
            .iter()
            .position(|entry| entry.address == address && !entry.is_waiting())
        else {
            return;
        };
        let entry = &mut self.entries[index];

        if !entry.dialable || self.banned_hosts.contains(&entry.host()) {
            self.entries.remove(index);
        } else {
            entry.lifecycle = Lifecycle::Waiting;
            entry.inbound = false;
            entry.failures = entry.failures.saturating_add(1);
            entry.dial_at = now + backoff(entry.failures);
        }
    }

    pub fn already_reached(&mut self, address: &str, through: &str) {
        if let Some(entry) = self.entry_mut(address) {
            entry.lifecycle = Lifecycle::Waiting;
            entry.inbound = false;
            entry.reached_through = Some(through.to_string());
        }
    }

    pub fn connection_ended(&mut self, address: &str, now: Instant) {
        self.entries
            .iter_mut()
            .filter(|entry| entry.reached_through.as_deref() == Some(address))
            .for_each(|entry| {
                entry.reached_through = None;
                entry.failures = entry.failures.saturating_add(1);
                entry.dial_at = now + backoff(entry.failures);
            });
    }

    pub fn delivered(&mut self, address: &str, now: Instant) {
        let Some(entry) = self.entry_mut(address) else {
            return;
        };

        if entry.is_waiting() && entry.failures > 0 {
            entry.failures = 1;
            entry.dial_at = entry.dial_at.min(now + backoff(1));
        } else {
            entry.failures = 0;
        }
    }

    pub fn dismiss(&mut self, address: &str) {
        self.entries.retain(|entry| entry.address != address);
        self.dismissed.insert(address.to_string());
    }

    pub fn retire(&mut self, address: &str) {
        if self
            .entries
            .iter()
            .any(|entry| entry.address == address && entry.dialable)
        {
            self.dismiss(address);
        } else {
            self.entries.retain(|entry| entry.address != address);
        }
    }

    pub fn penalise(&mut self, address: &str) -> bool {
        let offences = self.offences.entry(address.to_string()).or_default();
        *offences = offences.saturating_add(1);

        let banned_now = *offences == MAX_BAD_PIECES;

        if banned_now {
            self.entries.retain(|entry| entry.address != address);
            self.distrusted_hosts
                .extend(address.parse::<SocketAddr>().map(|address| address.ip()));
        }

        banned_now
    }

    pub fn penalise_incoming(&mut self, address: &str) -> Vec<String> {
        let Ok(host) = address.parse::<SocketAddr>().map(|address| address.ip()) else {
            return Vec::new();
        };
        let offences = self.host_offences.entry(host).or_default();
        *offences = offences.saturating_add(1);

        if *offences != MAX_BAD_PIECES {
            return Vec::new();
        }

        self.banned_hosts.insert(host);
        let dropped = self
            .entries
            .iter()
            .filter(|entry| entry.inbound && entry.host() == host)
            .map(|entry| entry.address.clone())
            .collect();
        self.entries
            .retain(|entry| entry.host() != host || !(entry.inbound || entry.is_waiting()));

        dropped
    }

    pub fn is_banned(&self, address: &str) -> bool {
        self.offences
            .get(address)
            .is_some_and(|&offences| offences >= MAX_BAD_PIECES)
    }

    #[cfg(test)]
    fn entry(&self, address: &str) -> Option<&Entry> {
        self.entries.iter().find(|entry| entry.address == address)
    }

    fn entry_mut(&mut self, address: &str) -> Option<&mut Entry> {
        self.entries
            .iter_mut()
            .find(|entry| entry.address == address)
    }

    pub fn rows(&self, live: &HashMap<String, ConnectionHandle>) -> Vec<PeerRow> {
        let mut rows = self
            .entries
            .iter()
            .filter(|entry| !entry.is_untried() && entry.reached_through.is_none())
            .map(|entry| Self::row(&entry.address, entry.lifecycle, live.get(&entry.address)))
            .collect::<Vec<PeerRow>>();

        rows.sort_by_key(|row| row.phase.group());

        rows
    }

    fn row(address: &str, lifecycle: Lifecycle, handle: Option<&ConnectionHandle>) -> PeerRow {
        match (lifecycle, handle) {
            (Lifecycle::Live, Some(handle)) if !handle.tx.is_closed() => {
                let in_flight = handle.in_flight();

                PeerRow {
                    ip: address.to_string(),
                    phase: Self::live_phase(handle),
                    available_pieces: handle.available_pieces.count(),
                    in_flight: in_flight.map(|(index, _)| index),
                    in_flight_bytes: in_flight.map(|(_, bytes)| bytes),
                    download_rate: handle.traffic.download_rate,
                    upload_rate: handle.traffic.upload_rate,
                }
            }
            (Lifecycle::Connecting, _) => Self::pending_row(address, PeerPhase::Connecting),
            (Lifecycle::Handshaking, _) => Self::pending_row(address, PeerPhase::Handshaking),
            _ => Self::pending_row(address, PeerPhase::Failed),
        }
    }

    fn live_phase(handle: &ConnectionHandle) -> PeerPhase {
        let downloading = !handle.choked && !handle.queue.is_empty();
        let uploading = handle.unchoked() && handle.interested;

        match (downloading, uploading, handle.choked) {
            (true, _, _) => PeerPhase::Downloading,
            (false, true, _) => PeerPhase::Uploading,
            (false, false, true) => PeerPhase::Choked,
            (false, false, false) => PeerPhase::Idle,
        }
    }

    fn pending_row(address: &str, phase: PeerPhase) -> PeerRow {
        PeerRow {
            ip: address.to_string(),
            phase,
            available_pieces: 0,
            in_flight: None,
            in_flight_bytes: None,
            download_rate: 0,
            upload_rate: 0,
        }
    }
}

#[cfg(test)]
mod tests {
    use std::net::SocketAddr;

    use tokio::sync::mpsc;

    use super::*;
    use crate::protocol::{bitfield::Bitfield, connection::QueuedPiece};

    fn peers(addresses: &[&str]) -> Vec<Peer> {
        addresses
            .iter()
            .map(|address| Peer::from(address.parse::<SocketAddr>().expect("ip:port")))
            .collect()
    }

    const PLENTY: usize = 100;

    fn waiting(addresses: &[&str], now: Instant) -> Roster {
        let mut roster = Roster::default();
        roster.absorb(&peers(addresses), PLENTY, now);
        roster
    }

    fn dialling(addresses: &[&str]) -> Roster {
        let now = Instant::now();
        let mut roster = waiting(addresses, now);
        roster.claim_due(PLENTY, now);
        roster
    }

    fn claimed(roster: &mut Roster, limit: usize, now: Instant) -> Vec<String> {
        roster
            .claim_due(limit, now)
            .iter()
            .map(Peer::address)
            .collect()
    }

    fn known(roster: &Roster) -> Vec<&str> {
        roster
            .entries
            .iter()
            .map(|entry| entry.address.as_str())
            .collect()
    }

    fn redial_delay(roster: &mut Roster, address: &str, now: Instant) -> Duration {
        roster.fail(address, now);
        let dial_at = roster.entry(address).expect("known").dial_at;
        dial_at - now
    }

    fn handle(
        address: &str,
        choked: bool,
        current_piece: Option<u32>,
        has: usize,
    ) -> ConnectionHandle {
        let (tx, rx) = mpsc::channel(1);

        Box::leak(Box::new(rx));

        ConnectionHandle {
            choked,
            queue: current_piece
                .into_iter()
                .map(|index| QueuedPiece { index, size: 1 })
                .collect(),
            available_pieces: Bitfield::from(vec![0xFF; has.div_ceil(8)], has),
            ..ConnectionHandle::new(address.to_string(), has, tx)
        }
    }

    fn live(handles: Vec<ConnectionHandle>) -> HashMap<String, ConnectionHandle> {
        handles
            .into_iter()
            .map(|handle| (handle.address.clone(), handle))
            .collect()
    }

    fn phases(rows: &[PeerRow]) -> Vec<PeerPhase> {
        rows.iter().map(|row| row.phase).collect()
    }

    #[test]
    fn a_peer_we_serve_shows_as_uploading_unless_we_are_downloading_from_it() {
        let phase = |choked, piece, unchoked, interested| {
            let mut handle = handle("1.1.1.1:6881", choked, piece, 0);
            handle.set_unchoked(unchoked);
            handle.interested = interested;
            Roster::live_phase(&handle)
        };

        assert_eq!(phase(false, Some(1), true, true), PeerPhase::Downloading);
        assert_eq!(phase(false, None, true, true), PeerPhase::Uploading);
        assert_eq!(phase(true, None, true, true), PeerPhase::Uploading);
        assert_eq!(phase(true, Some(1), true, true), PeerPhase::Uploading);
        assert_eq!(phase(true, None, true, false), PeerPhase::Choked);
        assert_eq!(phase(false, None, false, true), PeerPhase::Idle);
    }

    #[test]
    fn every_dialled_peer_is_listed_as_connecting_before_anything_happens() {
        let roster = dialling(&["1.1.1.1:6881", "2.2.2.2:6881", "3.3.3.3:6881"]);

        let rows = roster.rows(&HashMap::new());

        assert_eq!(rows.len(), 3);
        assert_eq!(phases(&rows), vec![PeerPhase::Connecting; 3]);
    }

    #[test]
    fn a_peer_moves_through_connecting_handshaking_and_live() {
        let mut roster = dialling(&["1.1.1.1:6881"]);

        roster.handshaking("1.1.1.1:6881");

        assert_eq!(
            phases(&roster.rows(&HashMap::new())),
            vec![PeerPhase::Handshaking]
        );

        roster.connected("1.1.1.1:6881", Instant::now());

        let connections = live(vec![handle("1.1.1.1:6881", false, None, 42)]);

        assert_eq!(phases(&roster.rows(&connections)), vec![PeerPhase::Idle]);
    }

    #[test]
    fn a_failed_peer_stays_in_the_roster() {
        let mut roster = dialling(&["1.1.1.1:6881", "2.2.2.2:6881"]);

        roster.fail("2.2.2.2:6881", Instant::now());

        let rows = roster.rows(&HashMap::new());

        assert_eq!(rows.len(), 2);
        assert_eq!(rows[1].ip, "2.2.2.2:6881");
        assert_eq!(rows[1].phase, PeerPhase::Failed);
    }

    #[test]
    fn a_live_peer_reports_its_handles_piece_data() {
        let mut roster = dialling(&["1.1.1.1:6881"]);
        roster.connected("1.1.1.1:6881", Instant::now());

        let rows = roster.rows(&live(vec![handle("1.1.1.1:6881", false, Some(7), 1521)]));

        assert_eq!(rows[0].phase, PeerPhase::Downloading);
        assert_eq!(rows[0].in_flight, Some(7));
        assert_eq!(rows[0].available_pieces, 1521);
    }

    fn order(rows: &[PeerRow]) -> Vec<String> {
        rows.iter().map(|row| row.ip.clone()).collect()
    }

    #[test]
    fn a_choked_peer_still_outranks_one_that_has_not_connected() {
        let mut roster = dialling(&["1.1.1.1:6881", "2.2.2.2:6881", "3.3.3.3:6881"]);

        roster.handshaking("1.1.1.1:6881");
        roster.connected("2.2.2.2:6881", Instant::now());
        roster.connected("3.3.3.3:6881", Instant::now());

        let connections = live(vec![
            handle("2.2.2.2:6881", true, None, 10),
            handle("3.3.3.3:6881", false, None, 10),
        ]);

        assert_eq!(
            phases(&roster.rows(&connections)),
            vec![PeerPhase::Choked, PeerPhase::Idle, PeerPhase::Handshaking]
        );
    }

    #[test]
    fn a_live_peer_holds_its_row_when_it_stops_downloading() {
        let mut roster = dialling(&["1.1.1.1:6881", "2.2.2.2:6881", "3.3.3.3:6881"]);

        ["1.1.1.1:6881", "2.2.2.2:6881", "3.3.3.3:6881"]
            .iter()
            .for_each(|address| {
                roster.connected(address, Instant::now());
            });

        let while_downloading = live(vec![
            handle("1.1.1.1:6881", false, None, 10),
            handle("2.2.2.2:6881", false, Some(5), 10),
            handle("3.3.3.3:6881", false, None, 10),
        ]);

        let once_idle = live(vec![
            handle("1.1.1.1:6881", false, None, 10),
            handle("2.2.2.2:6881", false, None, 10),
            handle("3.3.3.3:6881", false, None, 10),
        ]);

        assert_eq!(
            order(&roster.rows(&while_downloading)),
            order(&roster.rows(&once_idle))
        );
    }

    #[test]
    fn a_peer_that_starts_downloading_does_not_jump_the_table() {
        let mut roster = dialling(&["1.1.1.1:6881", "2.2.2.2:6881", "3.3.3.3:6881"]);

        ["1.1.1.1:6881", "2.2.2.2:6881", "3.3.3.3:6881"]
            .iter()
            .for_each(|address| {
                roster.connected(address, Instant::now());
            });

        let rows = roster.rows(&live(vec![
            handle("1.1.1.1:6881", false, None, 10),
            handle("2.2.2.2:6881", false, None, 10),
            handle("3.3.3.3:6881", false, Some(9), 10),
        ]));

        assert_eq!(
            order(&rows),
            vec!["1.1.1.1:6881", "2.2.2.2:6881", "3.3.3.3:6881"]
        );
    }

    #[test]
    fn working_peers_sort_above_the_dead_tail() {
        let mut roster = dialling(&[
            "1.1.1.1:6881",
            "2.2.2.2:6881",
            "3.3.3.3:6881",
            "4.4.4.4:6881",
        ]);

        roster.fail("1.1.1.1:6881", Instant::now());
        roster.connected("3.3.3.3:6881", Instant::now());

        let rows = roster.rows(&live(vec![handle("3.3.3.3:6881", false, Some(1), 5)]));

        assert_eq!(
            rows.iter().map(|row| row.ip.as_str()).collect::<Vec<_>>(),
            vec![
                "3.3.3.3:6881",
                "2.2.2.2:6881",
                "4.4.4.4:6881",
                "1.1.1.1:6881"
            ]
        );
    }

    #[test]
    fn peers_keep_tracker_order_within_a_phase() {
        let roster = dialling(&["9.9.9.9:6881", "1.1.1.1:6881", "5.5.5.5:6881"]);

        let rows = roster.rows(&HashMap::new());

        assert_eq!(
            rows.iter().map(|row| row.ip.as_str()).collect::<Vec<_>>(),
            vec!["9.9.9.9:6881", "1.1.1.1:6881", "5.5.5.5:6881"]
        );
    }

    #[test]
    fn a_live_peer_whose_connection_dropped_is_reported_as_failed() {
        let mut roster = dialling(&["1.1.1.1:6881"]);
        roster.connected("1.1.1.1:6881", Instant::now());

        let (tx, rx) = mpsc::channel(1);
        drop(rx);

        let connections = live(vec![ConnectionHandle {
            choked: false,
            ..ConnectionHandle::new("1.1.1.1:6881".to_string(), 0, tx)
        }]);

        assert_eq!(phases(&roster.rows(&connections)), vec![PeerPhase::Failed]);
    }

    #[test]
    fn two_peers_on_one_ip_are_tracked_independently() {
        let mut roster = dialling(&["1.1.1.1:6881", "1.1.1.1:51413"]);

        roster.connected("1.1.1.1:51413", Instant::now());

        let rows = roster.rows(&live(vec![handle("1.1.1.1:51413", false, Some(3), 8)]));

        assert_eq!(
            rows.iter()
                .map(|row| (row.ip.as_str(), row.phase))
                .collect::<Vec<_>>(),
            vec![
                ("1.1.1.1:51413", PeerPhase::Downloading),
                ("1.1.1.1:6881", PeerPhase::Connecting),
            ]
        );
    }

    #[test]
    fn absorbs_only_addresses_it_does_not_already_know() {
        let mut roster = dialling(&["1.1.1.1:6881", "2.2.2.2:6881"]);

        let learned = roster.absorb(
            &peers(&["2.2.2.2:6881", "3.3.3.3:6881"]),
            PLENTY,
            Instant::now(),
        );

        assert_eq!(learned, 1);
        assert_eq!(
            known(&roster),
            vec!["1.1.1.1:6881", "2.2.2.2:6881", "3.3.3.3:6881"]
        );
    }

    #[test]
    fn the_same_address_twice_in_one_batch_is_absorbed_once() {
        let mut roster = dialling(&["1.1.1.1:6881"]);

        let learned = roster.absorb(
            &peers(&["9.9.9.9:6881", "9.9.9.9:6881"]),
            PLENTY,
            Instant::now(),
        );

        assert_eq!(learned, 1);
        assert_eq!(known(&roster).len(), 2);
    }

    #[test]
    fn an_absorbed_peer_is_unlisted_until_it_is_dialled_and_keeps_the_existing_order() {
        let now = Instant::now();
        let mut roster = dialling(&["1.1.1.1:6881"]);
        roster.fail("1.1.1.1:6881", now);

        roster.absorb(&peers(&["2.2.2.2:6881"]), PLENTY, now);

        assert_eq!(order(&roster.rows(&HashMap::new())), vec!["1.1.1.1:6881"]);

        roster.claim_due(PLENTY, now);

        assert_eq!(
            roster
                .rows(&HashMap::new())
                .iter()
                .map(|row| (row.ip.as_str(), row.phase))
                .collect::<Vec<_>>(),
            vec![
                ("2.2.2.2:6881", PeerPhase::Connecting),
                ("1.1.1.1:6881", PeerPhase::Failed),
            ]
        );
    }

    #[test]
    fn listing_a_failed_address_again_does_not_shorten_its_backoff() {
        let now = Instant::now();
        let mut roster = dialling(&["1.1.1.1:6881"]);
        roster.fail("1.1.1.1:6881", now);

        assert_eq!(roster.absorb(&peers(&["1.1.1.1:6881"]), PLENTY, now), 0);
        assert!(claimed(&mut roster, PLENTY, now).is_empty());
        assert_eq!(
            phases(&roster.rows(&HashMap::new())),
            vec![PeerPhase::Failed]
        );
    }

    #[test]
    fn each_consecutive_failure_doubles_the_wait_up_to_the_cap() {
        let mut now = Instant::now();
        let mut roster = waiting(&["1.1.1.1:6881"], now);

        let delays = (0..8)
            .map(|_| {
                roster.claim_due(PLENTY, now);
                let delay = redial_delay(&mut roster, "1.1.1.1:6881", now);
                now += delay;
                delay.as_secs()
            })
            .collect::<Vec<_>>();

        assert_eq!(delays, vec![15, 30, 60, 120, 240, 300, 300, 300]);
    }

    #[test]
    fn a_huge_failure_count_still_waits_only_the_cap() {
        assert_eq!(backoff(33), REDIAL_MAX_DELAY);
        assert_eq!(backoff(u32::MAX), REDIAL_MAX_DELAY);

        let now = Instant::now();
        let mut roster = dialling(&["1.1.1.1:6881"]);
        roster.entry_mut("1.1.1.1:6881").expect("known").failures = u32::MAX;

        assert_eq!(
            redial_delay(&mut roster, "1.1.1.1:6881", now),
            REDIAL_MAX_DELAY
        );
    }

    #[test]
    fn a_failed_peer_is_not_due_before_its_time_and_is_due_at_it() {
        let now = Instant::now();
        let mut roster = dialling(&["1.1.1.1:6881"]);
        roster.fail("1.1.1.1:6881", now);
        let due = now + REDIAL_BASE_DELAY;

        assert!(claimed(&mut roster, PLENTY, due - Duration::from_millis(1)).is_empty());
        assert_eq!(claimed(&mut roster, PLENTY, due), vec!["1.1.1.1:6881"]);
        assert!(claimed(&mut roster, PLENTY, due).is_empty());
    }

    #[test]
    fn connecting_alone_does_not_forget_earlier_failures() {
        let now = Instant::now();
        let mut roster = dialling(&["1.1.1.1:6881"]);
        roster.fail("1.1.1.1:6881", now);
        roster.claim_due(PLENTY, now + REDIAL_BASE_DELAY);
        roster.connected("1.1.1.1:6881", Instant::now());

        assert_eq!(
            redial_delay(&mut roster, "1.1.1.1:6881", now),
            2 * REDIAL_BASE_DELAY
        );
    }

    #[test]
    fn a_verified_piece_forgets_earlier_failures() {
        let now = Instant::now();
        let mut roster = dialling(&["1.1.1.1:6881"]);
        roster.fail("1.1.1.1:6881", now);
        roster.claim_due(PLENTY, now + REDIAL_BASE_DELAY);
        roster.connected("1.1.1.1:6881", Instant::now());

        roster.delivered("1.1.1.1:6881", now);

        assert_eq!(
            redial_delay(&mut roster, "1.1.1.1:6881", now),
            REDIAL_BASE_DELAY
        );
    }

    #[test]
    fn a_piece_verified_after_the_sender_dropped_shortens_the_wait_and_keeps_the_row() {
        let now = Instant::now();
        let mut roster = dialling(&["1.1.1.1:6881"]);
        roster.entry_mut("1.1.1.1:6881").expect("known").failures = 4;
        roster.fail("1.1.1.1:6881", now);

        roster.delivered("1.1.1.1:6881", now);

        assert_eq!(
            phases(&roster.rows(&HashMap::new())),
            vec![PeerPhase::Failed]
        );
        assert_eq!(
            claimed(&mut roster, PLENTY, now + REDIAL_BASE_DELAY),
            vec!["1.1.1.1:6881"]
        );
    }

    #[test]
    fn a_second_terminal_message_for_one_connection_counts_nothing() {
        let now = Instant::now();
        let mut roster = dialling(&["1.1.1.1:6881"]);
        roster.fail("1.1.1.1:6881", now);

        roster.fail("1.1.1.1:6881", now + Duration::from_secs(5));
        roster.handshaking("1.1.1.1:6881");
        roster.connected("1.1.1.1:6881", Instant::now());

        assert_eq!(
            claimed(&mut roster, PLENTY, now + REDIAL_BASE_DELAY),
            vec!["1.1.1.1:6881"]
        );
        assert_eq!(
            redial_delay(&mut roster, "1.1.1.1:6881", now),
            2 * REDIAL_BASE_DELAY
        );
    }

    #[test]
    fn connecting_handshaking_and_live_peers_all_use_up_the_budget() {
        let now = Instant::now();
        let mut roster = waiting(
            &[
                "1.1.1.1:6881",
                "2.2.2.2:6881",
                "3.3.3.3:6881",
                "4.4.4.4:6881",
                "5.5.5.5:6881",
            ],
            now,
        );
        roster.claim_due(3, now);
        roster.handshaking("2.2.2.2:6881");
        roster.connected("3.3.3.3:6881", Instant::now());

        assert!(claimed(&mut roster, 3, now).is_empty());
        assert_eq!(claimed(&mut roster, 4, now), vec!["4.4.4.4:6881"]);
    }

    #[test]
    fn peers_over_the_budget_are_kept_and_dialled_as_slots_free_up() {
        let now = Instant::now();
        let mut roster = waiting(&["1.1.1.1:6881", "2.2.2.2:6881", "3.3.3.3:6881"], now);

        assert_eq!(claimed(&mut roster, 1, now), vec!["1.1.1.1:6881"]);
        roster.fail("1.1.1.1:6881", now);
        assert_eq!(claimed(&mut roster, 1, now), vec!["2.2.2.2:6881"]);
        roster.fail("2.2.2.2:6881", now);
        assert_eq!(claimed(&mut roster, 1, now), vec!["3.3.3.3:6881"]);
    }

    #[test]
    fn untried_peers_are_dialled_before_failed_ones_and_older_failures_first() {
        let now = Instant::now();
        let mut roster = dialling(&["1.1.1.1:6881", "2.2.2.2:6881", "3.3.3.3:6881"]);
        roster.entry_mut("1.1.1.1:6881").expect("known").failures = 1;
        roster.fail("1.1.1.1:6881", now);
        roster.fail("3.3.3.3:6881", now + Duration::from_secs(1));
        roster.fail("2.2.2.2:6881", now);
        roster.absorb(&peers(&["4.4.4.4:6881"]), PLENTY, now);

        assert_eq!(
            claimed(&mut roster, PLENTY, now + REDIAL_MAX_DELAY),
            vec![
                "4.4.4.4:6881",
                "2.2.2.2:6881",
                "3.3.3.3:6881",
                "1.1.1.1:6881"
            ]
        );
    }

    #[test]
    fn the_cap_evicts_the_most_failed_and_then_the_latest_due() {
        let now = Instant::now();
        let mut roster = dialling(&["1.1.1.1:6881", "2.2.2.2:6881", "3.3.3.3:6881"]);
        roster.entry_mut("2.2.2.2:6881").expect("known").failures = 1;
        roster.fail("1.1.1.1:6881", now + Duration::from_secs(20));
        roster.fail("2.2.2.2:6881", now);
        roster.fail("3.3.3.3:6881", now);

        roster.absorb(&peers(&["4.4.4.4:6881"]), 3, now);
        assert_eq!(
            known(&roster),
            vec!["1.1.1.1:6881", "3.3.3.3:6881", "4.4.4.4:6881"]
        );

        roster.absorb(&peers(&["5.5.5.5:6881"]), 3, now);
        assert_eq!(
            known(&roster),
            vec!["3.3.3.3:6881", "4.4.4.4:6881", "5.5.5.5:6881"]
        );
    }

    #[test]
    fn the_cap_never_evicts_a_peer_being_dialled_or_connected() {
        let now = Instant::now();
        let mut roster = dialling(&["1.1.1.1:6881", "2.2.2.2:6881", "3.3.3.3:6881"]);
        roster.handshaking("2.2.2.2:6881");
        roster.connected("3.3.3.3:6881", Instant::now());

        let learned = roster.absorb(&peers(&["4.4.4.4:6881"]), 1, now);

        assert_eq!(learned, 0);
        assert_eq!(
            known(&roster),
            vec!["1.1.1.1:6881", "2.2.2.2:6881", "3.3.3.3:6881"]
        );
    }

    #[test]
    fn only_newcomers_that_stay_in_the_roster_are_counted() {
        let now = Instant::now();
        let mut roster = Roster::default();

        let learned = roster.absorb(
            &peers(&["1.1.1.1:6881", "2.2.2.2:6881", "3.3.3.3:6881"]),
            2,
            now,
        );

        assert_eq!(learned, 2);
        assert_eq!(known(&roster), vec!["1.1.1.1:6881", "2.2.2.2:6881"]);
    }

    #[test]
    fn an_evicted_address_can_be_learned_again() {
        let now = Instant::now();
        let mut roster = dialling(&["1.1.1.1:6881"]);
        roster.fail("1.1.1.1:6881", now);
        roster.absorb(&peers(&["2.2.2.2:6881"]), 1, now);
        assert_eq!(known(&roster), vec!["2.2.2.2:6881"]);
        roster.claim_due(PLENTY, now);
        roster.fail("2.2.2.2:6881", now);

        assert_eq!(roster.absorb(&peers(&["1.1.1.1:6881"]), 1, now), 1);
        assert_eq!(claimed(&mut roster, PLENTY, now), vec!["1.1.1.1:6881"]);
    }

    #[test]
    fn the_third_offence_bans_an_address_exactly_once_and_forgets_it() {
        let now = Instant::now();
        let mut roster = dialling(&["1.1.1.1:6881", "2.2.2.2:6881"]);

        let verdicts = (0..4)
            .map(|_| roster.penalise("1.1.1.1:6881"))
            .collect::<Vec<_>>();

        assert_eq!(verdicts, vec![false, false, true, false]);
        assert!(roster.is_banned("1.1.1.1:6881"));
        assert!(!roster.is_banned("2.2.2.2:6881"));
        assert_eq!(known(&roster), vec!["2.2.2.2:6881"]);
        assert_eq!(roster.absorb(&peers(&["1.1.1.1:6881"]), PLENTY, now), 0);
        assert_eq!(known(&roster), vec!["2.2.2.2:6881"]);
    }

    #[test]
    fn offences_survive_redials_verified_pieces_and_eviction() {
        let now = Instant::now();
        let mut roster = dialling(&["1.1.1.1:6881"]);
        roster.penalise("1.1.1.1:6881");
        roster.fail("1.1.1.1:6881", now);
        roster.claim_due(PLENTY, now + REDIAL_BASE_DELAY);
        roster.delivered("1.1.1.1:6881", now);
        roster.penalise("1.1.1.1:6881");
        roster.fail("1.1.1.1:6881", now);
        roster.absorb(&peers(&["2.2.2.2:6881"]), 1, now);
        assert_eq!(known(&roster), vec!["2.2.2.2:6881"]);
        assert_eq!(roster.absorb(&peers(&["1.1.1.1:6881"]), PLENTY, now), 1);

        assert!(roster.penalise("1.1.1.1:6881"));
    }

    #[test]
    fn a_dismissed_address_is_forgotten_and_never_learned_again() {
        let now = Instant::now();
        let mut roster = dialling(&["1.1.1.1:6881", "2.2.2.2:6881"]);

        roster.dismiss("1.1.1.1:6881");

        assert_eq!(known(&roster), vec!["2.2.2.2:6881"]);
        assert_eq!(
            roster.absorb(&peers(&["1.1.1.1:6881", "1.1.1.1:51413"]), PLENTY, now),
            1
        );
        assert_eq!(known(&roster), vec!["2.2.2.2:6881", "1.1.1.1:51413"]);
    }

    #[test]
    fn messages_about_an_unknown_peer_are_ignored() {
        let mut roster = dialling(&["1.1.1.1:6881"]);

        roster.connected("9.9.9.9:6881", Instant::now());
        roster.fail("9.9.9.9:6881", Instant::now());
        roster.delivered("9.9.9.9:6881", Instant::now());

        assert_eq!(
            phases(&roster.rows(&HashMap::new())),
            vec![PeerPhase::Connecting]
        );
    }

    const BUSY: &str = "1.1.1.1:6881";
    const SPARE: &str = "9.9.9.9:6881";

    fn crowded(addresses: &[&str], now: Instant) -> Roster {
        let mut roster = waiting(addresses, now);
        roster.claim_due(PLENTY, now);
        roster.absorb(&peers(&[SPARE]), PLENTY, now);
        roster
    }

    fn go_live(roster: &mut Roster, address: &str, at: Instant) {
        assert!(roster.connected(address, at), "{address}");
    }

    #[test]
    fn a_connection_is_accepted_only_for_an_address_being_dialled() {
        let now = Instant::now();
        let mut roster = waiting(&["1.1.1.1:6881", "2.2.2.2:6881"], now);
        assert!(!roster.connected("1.1.1.1:6881", now));
        assert!(!roster.connected("7.7.7.7:6881", now));
        roster.claim_due(PLENTY, now);
        roster.handshaking("2.2.2.2:6881");

        assert!(roster.connected("1.1.1.1:6881", now));
        assert!(roster.connected("2.2.2.2:6881", now));
        assert!(!roster.connected("2.2.2.2:6881", now));
    }

    #[test]
    fn the_longest_unhelpful_peer_is_rotated_out_one_at_a_time() {
        let now = Instant::now();
        let mut roster = crowded(&["1.1.1.1:6881", "2.2.2.2:6881", "3.3.3.3:6881"], now);
        go_live(&mut roster, "1.1.1.1:6881", now + Duration::from_secs(2));
        go_live(&mut roster, "2.2.2.2:6881", now);
        go_live(&mut roster, "3.3.3.3:6881", now + Duration::from_secs(1));
        let later = now + 2 * UNHELPFUL_PEER_PATIENCE;

        assert_eq!(
            roster.peer_to_rotate_out(3, later).as_deref(),
            Some("2.2.2.2:6881")
        );
        roster.fail("2.2.2.2:6881", later);
        assert_eq!(claimed(&mut roster, 3, later), vec![SPARE]);
        assert_eq!(roster.peer_to_rotate_out(3, later), None);
    }

    #[test]
    fn nobody_else_is_rotated_out_until_the_replacement_dial_has_finished() {
        let now = Instant::now();
        let later = now + 2 * UNHELPFUL_PEER_PATIENCE;
        let mut roster = crowded(&["1.1.1.1:6881", "2.2.2.2:6881"], now);
        roster.absorb(&peers(&["8.8.8.8:6881"]), PLENTY, now);
        go_live(&mut roster, "1.1.1.1:6881", now);
        go_live(&mut roster, "2.2.2.2:6881", now);
        let first = roster.peer_to_rotate_out(2, later).unwrap();
        roster.fail(&first, later);
        assert_eq!(claimed(&mut roster, 2, later), vec![SPARE]);

        assert_eq!(roster.peer_to_rotate_out(2, later), None);
        roster.handshaking(SPARE);
        assert_eq!(roster.peer_to_rotate_out(2, later), None);
        go_live(&mut roster, SPARE, later);

        assert_eq!(
            roster.peer_to_rotate_out(2, later).as_deref(),
            Some("2.2.2.2:6881")
        );
    }

    #[test]
    fn nobody_is_rotated_out_before_the_patience_runs_out() {
        let now = Instant::now();
        let mut roster = crowded(&[BUSY], now);
        go_live(&mut roster, BUSY, now);
        let deadline = now + UNHELPFUL_PEER_PATIENCE;

        assert_eq!(
            roster.peer_to_rotate_out(1, deadline - Duration::from_millis(1)),
            None
        );
        assert_eq!(
            roster.peer_to_rotate_out(1, deadline).as_deref(),
            Some(BUSY)
        );
    }

    #[test]
    fn nobody_is_rotated_out_while_a_slot_is_free() {
        let now = Instant::now();
        let mut roster = crowded(&[BUSY], now);
        go_live(&mut roster, BUSY, now);

        assert_eq!(
            roster.peer_to_rotate_out(2, now + 2 * UNHELPFUL_PEER_PATIENCE),
            None
        );
    }

    #[test]
    fn nobody_is_rotated_out_unless_a_waiting_peer_is_due() {
        let now = Instant::now();
        let later = now + 2 * UNHELPFUL_PEER_PATIENCE;
        let mut roster = dialling(&[BUSY]);
        go_live(&mut roster, BUSY, now);
        assert_eq!(roster.peer_to_rotate_out(1, later), None);

        roster.absorb(&peers(&[SPARE]), PLENTY, now);
        roster.claim_due(PLENTY, now);
        roster.fail(SPARE, later);

        assert_eq!(roster.peer_to_rotate_out(1, later), None);
        assert_eq!(
            roster
                .peer_to_rotate_out(1, later + REDIAL_BASE_DELAY)
                .as_deref(),
            Some(BUSY)
        );
    }

    #[test]
    fn a_peer_still_being_dialled_is_never_rotated_out() {
        let now = Instant::now();
        let mut roster = crowded(&[BUSY, "2.2.2.2:6881"], now);
        roster.handshaking("2.2.2.2:6881");

        assert_eq!(
            roster.peer_to_rotate_out(2, now + 10 * UNHELPFUL_PEER_PATIENCE),
            None
        );
    }

    #[test]
    fn a_working_peer_is_kept_however_long_its_piece_takes() {
        let now = Instant::now();
        let mut roster = crowded(&[BUSY], now);
        go_live(&mut roster, BUSY, now);
        let working = HashSet::from([BUSY]);
        let tick = Duration::from_millis(500);

        let last_worked = (1..=1200).fold(now, |_, ticks| {
            let at = now + tick * ticks;
            roster.helpful(&working, at);
            assert_eq!(roster.peer_to_rotate_out(1, at), None);
            at
        });

        assert_eq!(last_worked, now + Duration::from_secs(600));
        assert_eq!(
            roster.peer_to_rotate_out(
                1,
                last_worked + UNHELPFUL_PEER_PATIENCE - Duration::from_millis(1)
            ),
            None
        );
        assert_eq!(
            roster
                .peer_to_rotate_out(1, last_worked + UNHELPFUL_PEER_PATIENCE)
                .as_deref(),
            Some(BUSY)
        );
    }

    fn numbered(count: u32) -> Vec<Peer> {
        (0..count)
            .map(|host| {
                let [_, b, c, d] = host.to_be_bytes();
                Peer::from(SocketAddr::from(([10, b, c, d], 6881)))
            })
            .collect()
    }

    #[test]
    fn a_huge_peer_list_is_absorbed_quickly_and_fills_only_the_cap() {
        let now = Instant::now();
        let listed = numbered(170_000);
        let mut roster = Roster::default();
        let started = std::time::Instant::now();

        let learned = roster.absorb(&listed, 200, now);
        let learned_again = roster.absorb(&listed, 200, now);

        assert!(started.elapsed() < Duration::from_secs(30));
        assert_eq!((learned, learned_again), (200, 0));
        assert_eq!(
            roster
                .entries
                .iter()
                .map(|entry| entry.peer)
                .collect::<Vec<_>>(),
            listed[..200]
        );
    }

    #[test]
    fn banned_known_and_repeated_addresses_do_not_use_up_the_cap() {
        let now = Instant::now();
        let mut roster = waiting(&["1.1.1.1:6881"], now);
        (0..MAX_BAD_PIECES).for_each(|_| {
            roster.penalise("2.2.2.2:6881");
        });

        let learned = roster.absorb(
            &peers(&[
                "1.1.1.1:6881",
                "2.2.2.2:6881",
                "3.3.3.3:6881",
                "3.3.3.3:6881",
                "4.4.4.4:6881",
            ]),
            3,
            now,
        );

        assert_eq!(learned, 2);
        assert_eq!(
            known(&roster),
            vec!["1.1.1.1:6881", "3.3.3.3:6881", "4.4.4.4:6881"]
        );
    }

    fn peer(address: &str) -> Peer {
        peers(&[address])[0]
    }

    #[test]
    fn an_incoming_peer_reuses_a_waiting_dial_entry_and_leaves_it_dialable() {
        let now = Instant::now();
        let mut roster = waiting(&["1.1.1.1:6881"], now);

        assert!(roster.allows_incoming(peer("1.1.1.1:6881"), None));
        roster.admit_incoming(peer("1.1.1.1:6881"), now);
        assert!(!roster.allows_incoming(peer("1.1.1.1:6881"), None));
        roster.fail("1.1.1.1:6881", now);

        assert_eq!(
            claimed(&mut roster, PLENTY, now + REDIAL_BASE_DELAY),
            vec!["1.1.1.1:6881"]
        );
    }

    #[test]
    fn an_address_being_dialled_is_refused_as_incoming() {
        let roster = dialling(&["1.1.1.1:6881"]);

        assert!(!roster.allows_incoming(peer("1.1.1.1:6881"), None));
        assert!(roster.allows_incoming(peer("1.1.1.1:6882"), None));
    }

    #[test]
    fn incoming_entries_do_not_use_up_the_roster_cap() {
        let now = Instant::now();
        let mut roster = Roster::default();
        (1..=5).for_each(|port| roster.admit_incoming(peer(&format!("2.2.2.2:{port}")), now));

        assert_eq!(
            roster.absorb(&peers(&["1.1.1.1:6881", "3.3.3.3:6881"]), 2, now),
            2
        );
        assert_eq!(known(&roster).len(), 7);
    }

    #[test]
    fn a_swap_is_not_held_to_the_incoming_caps() {
        let now = Instant::now();
        let mut roster = Roster::default();
        (1..=MAX_INCOMING_PER_HOST)
            .for_each(|port| roster.admit_incoming(peer(&format!("2.2.2.2:{port}")), now));

        assert!(!roster.allows_incoming(peer("2.2.2.2:9"), None));
        assert!(roster.allows_incoming(peer("2.2.2.2:9"), Some("2.2.2.2:1")));
    }

    #[test]
    fn a_dial_that_completes_after_its_host_was_banned_is_dropped() {
        let now = Instant::now();
        let mut roster = dialling(&["1.1.1.1:6881"]);
        (0..MAX_BAD_PIECES).for_each(|_| {
            roster.penalise_incoming("1.1.1.1:50000");
        });

        assert!(!roster.connected("1.1.1.1:6881", now));
        assert!(known(&roster).is_empty());
    }
}
