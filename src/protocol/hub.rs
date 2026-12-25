use std::collections::VecDeque;
use std::sync::{Arc, Mutex};

use tokio::sync::{broadcast, mpsc};

use crate::tui::{EVENT_LOG_CAPACITY, ProgressEvent};

const BROADCAST_CAPACITY: usize = 1024;

#[derive(Default)]
pub struct Snapshot {
    started: Option<ProgressEvent>,
    metadata: Option<ProgressEvent>,
    downloaded: usize,
    receives_block_updates: bool,
    peers: Option<ProgressEvent>,
    seeding: Option<ProgressEvent>,
    recent: VecDeque<ProgressEvent>,
    terminal: Option<ProgressEvent>,
}

impl Snapshot {
    pub fn apply(&mut self, event: &ProgressEvent) {
        match event {
            ProgressEvent::Resolving { .. } => self.started = Some(event.clone()),
            ProgressEvent::MetadataProgress { .. } => self.metadata = Some(event.clone()),
            ProgressEvent::Started { .. } => {
                self.started = Some(event.clone());
                self.metadata = None;
            }
            ProgressEvent::PieceDownloaded => self.downloaded += 1,
            ProgressEvent::BytesReceived(_) => self.receives_block_updates = true,
            ProgressEvent::Peers(_) => self.peers = Some(event.clone()),
            ProgressEvent::Seeding => self.seeding = Some(event.clone()),
            ProgressEvent::Stopped
            | ProgressEvent::SeedingStopped
            | ProgressEvent::Completed
            | ProgressEvent::Failed { .. } => {
                self.terminal = Some(event.clone());
            }
            _ if event.log_line().is_some() => {
                if self.recent.len() == EVENT_LOG_CAPACITY {
                    self.recent.pop_front();
                }
                self.recent.push_back(event.clone());
            }
            _ => {}
        }
    }

    pub fn replay(&self) -> Vec<ProgressEvent> {
        let mut started = self.started.clone();
        if let Some(ProgressEvent::Started { already_have, .. }) = &mut started {
            *already_have += self.downloaded;
        }
        started
            .into_iter()
            .chain(self.metadata.clone())
            .chain(
                self.receives_block_updates
                    .then_some(ProgressEvent::BytesReceived(0)),
            )
            .chain(self.recent.iter().cloned())
            .chain(self.peers.clone())
            .chain(self.seeding.clone())
            .chain(self.terminal.clone())
            .collect()
    }
}

pub struct Hub {
    snapshot: Arc<Mutex<Snapshot>>,
    tx: broadcast::WeakSender<ProgressEvent>,
}

impl Hub {
    pub fn spawn(mut rx: mpsc::UnboundedReceiver<ProgressEvent>) -> Self {
        let (tx, _) = broadcast::channel(BROADCAST_CAPACITY);
        let hub = Self {
            snapshot: Arc::default(),
            tx: tx.downgrade(),
        };
        let snapshot = Arc::clone(&hub.snapshot);
        tokio::spawn(async move {
            while let Some(event) = rx.recv().await {
                let mut snapshot = snapshot.lock().unwrap();
                snapshot.apply(&event);
                let _ = tx.send(event);
            }
        });
        hub
    }

    pub fn subscribe(&self) -> (Vec<ProgressEvent>, broadcast::Receiver<ProgressEvent>) {
        let snapshot = self.snapshot.lock().unwrap();
        let live = self
            .tx
            .upgrade()
            .map_or_else(|| broadcast::channel(1).1, |tx| tx.subscribe());
        (snapshot.replay(), live)
    }

    pub fn forward(self: &Arc<Self>) -> mpsc::UnboundedReceiver<ProgressEvent> {
        let hub = Arc::clone(self);
        let (tx, rx) = mpsc::unbounded_channel();
        let (replay, live) = self.subscribe();
        tokio::spawn(async move {
            let mut events = ProgressStream {
                hub: &hub,
                replay: replay.into_iter(),
                live,
            };
            loop {
                tokio::select! {
                    _ = tx.closed() => break,
                    event = events.recv() => {
                        let Some(event) = event else { break };
                        if tx.send(event).is_err() {
                            break;
                        }
                    }
                }
            }
        });
        rx
    }

    pub fn stream(&self) -> ProgressStream<'_> {
        let (replay, live) = self.subscribe();
        ProgressStream {
            hub: self,
            replay: replay.into_iter(),
            live,
        }
    }
}

pub struct ProgressStream<'a> {
    hub: &'a Hub,
    replay: std::vec::IntoIter<ProgressEvent>,
    live: broadcast::Receiver<ProgressEvent>,
}

impl ProgressStream<'_> {
    pub async fn recv(&mut self) -> Option<ProgressEvent> {
        loop {
            if let Some(event) = self.replay.next() {
                return Some(event);
            }
            match self.live.recv().await {
                Ok(event) => return Some(event),
                Err(broadcast::error::RecvError::Closed) => return None,
                Err(broadcast::error::RecvError::Lagged(_)) => {
                    let (replay, live) = self.hub.subscribe();
                    self.replay = replay.into_iter();
                    self.live = live;
                }
            }
        }
    }
}

#[cfg(test)]
pub(super) mod tests {
    use super::*;
    use crate::tui::{PeerPhase, PeerRow};

    pub fn started(total_pieces: usize, already_have: usize) -> ProgressEvent {
        ProgressEvent::Started {
            total_pieces,
            already_have,
            piece_length: 4,
            output_path: "x".into(),
        }
    }

    #[test]
    fn replay_rebuilds_progress_and_keeps_only_the_latest_peers() {
        let mut snapshot = Snapshot::default();
        snapshot.apply(&started(10, 2));
        (0..3).for_each(|_| snapshot.apply(&ProgressEvent::PieceDownloaded));
        snapshot.apply(&ProgressEvent::Peers(vec![]));
        snapshot.apply(&ProgressEvent::EndGame);
        let peer = PeerRow {
            ip: "1.1.1.1".into(),
            phase: PeerPhase::Idle,
            available_pieces: 8,
            in_flight: None,
            in_flight_bytes: None,
            download_rate: 0,
            upload_rate: 0,
        };
        snapshot.apply(&ProgressEvent::Peers(vec![peer.clone()]));
        let replay = snapshot.replay();
        assert!(matches!(
            replay[0],
            ProgressEvent::Started {
                already_have: 5,
                ..
            }
        ));
        assert!(matches!(replay[1], ProgressEvent::EndGame));
        assert!(matches!(&replay[2], ProgressEvent::Peers(peers) if peers == &[peer]));
        assert_eq!(replay.len(), 3);
    }

    #[test]
    fn replay_keeps_announce_failures() {
        let mut snapshot = Snapshot::default();
        snapshot.apply(&started(10, 0));
        snapshot.apply(&ProgressEvent::AnnounceFailed {
            reason: "down".into(),
            retry_in_secs: 10,
        });

        assert!(matches!(
            snapshot.replay().as_slice(),
            [
                ProgressEvent::Started { .. },
                ProgressEvent::AnnounceFailed {
                    retry_in_secs: 10,
                    ..
                }
            ]
        ));
    }

    #[test]
    fn replay_keeps_seeding_however_long_the_log_grows() {
        let mut snapshot = Snapshot::default();
        snapshot.apply(&started(10, 10));
        snapshot.apply(&ProgressEvent::Seeding);
        (0..EVENT_LOG_CAPACITY).for_each(|_| snapshot.apply(&ProgressEvent::EndGame));
        snapshot.apply(&ProgressEvent::SeedingStopped);

        assert!(matches!(
            &snapshot.replay()[EVENT_LOG_CAPACITY + 1..],
            [ProgressEvent::Seeding, ProgressEvent::SeedingStopped]
        ));
    }

    #[test]
    fn a_new_viewer_starts_counting_blocks_from_attachment() {
        let mut snapshot = Snapshot::default();
        snapshot.apply(&started(10, 2));
        snapshot.apply(&ProgressEvent::BytesReceived(4));

        let (tx, rx) = mpsc::unbounded_channel();
        for event in snapshot.replay() {
            tx.send(event).unwrap();
        }
        tx.send(ProgressEvent::PieceDownloaded).unwrap();
        let now = std::time::Instant::now();
        let mut viewer =
            crate::tui::app::App::new_attached(rx, now, tokio::sync::oneshot::channel().0);
        viewer.apply_pending_events(now);
        assert_eq!(viewer.summary(now).downloaded_pieces, 3);
        assert_eq!(viewer.summary(now).bytes, 0);
    }

    #[test]
    fn replay_before_start_is_empty() {
        assert!(Snapshot::default().replay().is_empty());
    }

    #[test]
    fn replay_keeps_the_latest_resolution_progress_until_the_download_starts() {
        let mut snapshot = Snapshot::default();
        snapshot.apply(&ProgressEvent::Resolving {
            name: "Pending".into(),
        });
        snapshot.apply(&ProgressEvent::MetadataProgress {
            received: 1,
            total: 4,
        });
        snapshot.apply(&ProgressEvent::MetadataProgress {
            received: 2,
            total: 4,
        });
        assert!(matches!(
            snapshot.replay().as_slice(),
            [
                ProgressEvent::Resolving { .. },
                ProgressEvent::MetadataProgress {
                    received: 2,
                    total: 4
                }
            ]
        ));

        snapshot.apply(&started(10, 0));
        assert!(matches!(
            snapshot.replay().as_slice(),
            [ProgressEvent::Started { .. }]
        ));
    }

    #[tokio::test]
    async fn a_subscriber_gets_the_snapshot_then_live_events() {
        let (tx, rx) = mpsc::unbounded_channel();
        let hub = Hub::spawn(rx);
        let (_, mut first) = hub.subscribe();
        tx.send(started(10, 0)).unwrap();
        first.recv().await.unwrap();
        let (replay, mut live) = hub.subscribe();
        assert_eq!(replay.len(), 1);
        tx.send(ProgressEvent::PieceDownloaded).unwrap();
        assert!(matches!(
            live.recv().await.unwrap(),
            ProgressEvent::PieceDownloaded
        ));
        tx.send(ProgressEvent::Completed).unwrap();
        drop(tx);
        assert!(matches!(
            live.recv().await.unwrap(),
            ProgressEvent::Completed
        ));
        assert_eq!(
            live.recv().await.unwrap_err(),
            broadcast::error::RecvError::Closed
        );
        assert!(matches!(
            hub.subscribe().0.last(),
            Some(ProgressEvent::Completed)
        ));
    }
}
