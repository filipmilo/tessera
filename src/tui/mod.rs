use crate::display::visible_text;
use serde::{Deserialize, Serialize};

pub mod app;
pub mod event_log;
pub mod stats;
pub mod summary;

pub const EVENT_LOG_CAPACITY: usize = 64;

#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Serialize, Deserialize)]
pub enum PeerPhase {
    Downloading,
    Uploading,
    Idle,
    Choked,
    Handshaking,
    Connecting,
    Failed,
}

impl PeerPhase {
    pub fn label(&self) -> &'static str {
        match self {
            Self::Downloading => "downloading",
            Self::Uploading => "uploading",
            Self::Idle => "idle",
            Self::Choked => "choked",
            Self::Handshaking => "handshaking",
            Self::Connecting => "connecting",
            Self::Failed => "failed",
        }
    }

    pub fn is_live(&self) -> bool {
        matches!(
            self,
            Self::Downloading | Self::Uploading | Self::Idle | Self::Choked
        )
    }

    pub fn is_pending(&self) -> bool {
        matches!(self, Self::Handshaking | Self::Connecting)
    }

    pub fn group(&self) -> u8 {
        match (self.is_live(), self.is_pending()) {
            (true, _) => 0,
            (_, true) => 1,
            _ => 2,
        }
    }
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct PeerRow {
    pub ip: String,
    pub phase: PeerPhase,
    pub available_pieces: usize,
    pub in_flight: Option<u32>,
    #[serde(default)]
    pub in_flight_bytes: Option<u64>,
    #[serde(default)]
    pub download_rate: u64,
    #[serde(default)]
    pub upload_rate: u64,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub enum ProgressEvent {
    Resolving {
        name: String,
    },
    MetadataProgress {
        received: usize,
        total: usize,
    },
    Started {
        already_have: usize,
        total_pieces: usize,
        piece_length: u64,
        output_path: String,
    },
    Listening {
        port: u16,
        instead_of: Option<u16>,
    },
    NotListening {
        reason: String,
    },
    TrackerQuery,
    TrackerPeers {
        count: usize,
    },
    AnnounceFailed {
        reason: String,
        retry_in_secs: u64,
    },
    PeersDiscovered {
        count: usize,
    },
    BytesReceived(u64),
    BytesSent(u64),
    PieceDownloaded,
    Peers(Vec<PeerRow>),
    HashMismatch {
        index: u32,
    },
    EndGame,
    Seeding,
    Completed,
    Stopped,
    SeedingStopped,
    Failed {
        reason: String,
    },
}

impl ProgressEvent {
    pub fn log_line(&self) -> Option<String> {
        match self {
            Self::Resolving { name } => {
                Some(format!("Resolving metadata for {}", visible_text(name)))
            }
            Self::Listening {
                port,
                instead_of: None,
            } => Some(format!("Listening for peers on port {port}")),
            Self::Listening {
                port,
                instead_of: Some(requested),
            } => Some(format!(
                "Port {requested} is busy, listening for peers on port {port} instead"
            )),
            Self::NotListening { reason } => {
                Some(format!("Not listening for peers: {}", visible_text(reason)))
            }
            Self::TrackerQuery => Some("Contacting tracker".to_string()),
            Self::TrackerPeers { count } => Some(format!("Tracker returned {count} peers")),
            Self::AnnounceFailed {
                reason,
                retry_in_secs,
            } => Some(format!(
                "Tracker announce failed: {}, retrying in {retry_in_secs}s",
                visible_text(reason)
            )),
            Self::PeersDiscovered { count } => Some(format!("Re-announced, {count} new peers")),
            Self::HashMismatch { index } => {
                Some(format!("Hash mismatch on piece {index}, re-requesting"))
            }
            Self::EndGame => Some("Entered end game mode".to_string()),
            Self::Seeding => Some("Download complete, seeding".to_string()),
            _ => None,
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn resolving_log_preserves_punctuation_and_neutralizes_controls() {
        let event = ProgressEvent::Resolving {
            name: "Bob's \"file\"\\.bin\n\x1b\u{202e}".into(),
        };
        assert_eq!(
            event.log_line().as_deref(),
            Some("Resolving metadata for Bob's \"file\"\\.bin ")
        );
    }

    #[test]
    fn an_announce_failure_log_names_the_reason_and_the_delay_without_controls() {
        let event = ProgressEvent::AnnounceFailed {
            reason: "bad\n\x1b\u{202e} gateway".into(),
            retry_in_secs: 10,
        };
        assert_eq!(
            event.log_line().as_deref(),
            Some("Tracker announce failed: bad  gateway, retrying in 10s")
        );
    }

    #[test]
    fn a_row_from_an_older_daemon_loads_without_rates() {
        let row: PeerRow = serde_json::from_str(
            r#"{"ip":"1.1.1.1:6881","phase":"Idle","available_pieces":1,"in_flight":null}"#,
        )
        .unwrap();

        assert_eq!((row.download_rate, row.upload_rate), (0, 0));
    }

    #[test]
    fn listening_logs_name_the_port_and_the_one_that_was_busy() {
        let line = |instead_of| {
            ProgressEvent::Listening {
                port: 6882,
                instead_of,
            }
            .log_line()
            .unwrap()
        };

        assert_eq!(line(None), "Listening for peers on port 6882");
        assert_eq!(
            line(Some(6881)),
            "Port 6881 is busy, listening for peers on port 6882 instead"
        );
        assert_eq!(
            ProgressEvent::NotListening {
                reason: "no\x1b".into()
            }
            .log_line()
            .as_deref(),
            Some("Not listening for peers: no")
        );
    }

    #[test]
    fn log_lines_match_the_event_log_wording() {
        assert_eq!(
            ProgressEvent::TrackerPeers { count: 7 }
                .log_line()
                .as_deref(),
            Some("Tracker returned 7 peers")
        );
        assert_eq!(ProgressEvent::PieceDownloaded.log_line(), None);
    }
}
