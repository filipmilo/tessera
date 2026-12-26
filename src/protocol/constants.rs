use std::time::Duration;

// NOTE: 16kiB;
pub const REQUEST_BLOCK_SIZE: usize = 16384;
pub const HANDSHAKE_MESSAGE: &[u8; 19] = b"BitTorrent protocol";
pub const MAX_OUTBOUND_REQUESTS: usize = 64;
pub const REQUEST_WINDOW_BYTES: u64 = (MAX_OUTBOUND_REQUESTS * REQUEST_BLOCK_SIZE) as u64;
pub const QUEUE_TARGET_BYTES: u64 = 2 * REQUEST_WINDOW_BYTES;
pub const INSTRUCTION_CAPACITY: usize = 100;
pub const MAX_QUEUED_PIECES: usize = INSTRUCTION_CAPACITY - 20;
pub const MAX_QUEUED_UPLOADS: usize = 512;
pub const QUEUE_LOW_BLOCKS: usize = 2 * MAX_OUTBOUND_REQUESTS;
pub const BLOCK_IDLE_TIMEOUT: Duration = Duration::from_secs(90);
pub const BLOCK_IDLE_GRACE: Duration = Duration::from_secs(30);
pub const PEER_INACTIVITY_TIMEOUT: Duration = Duration::from_secs(150);
pub const NUMBER_OF_WANTED_PEERS: usize = 100;
pub const RAREST_FIRST_DOWNLOAD_COUNT_THRESHOLD: u32 = 4;
pub const END_GAME_PIECE_THRESHOLD: usize = 5;
pub const END_GAME_BYTE_BUDGET: usize = 64 * 1024 * 1024;
pub const END_GAME_MIN_OWNERS: usize = 4;
pub const END_GAME_MAX_OWNERS: usize = 50;
pub const CONNECT_TIMEOUT: Duration = Duration::from_secs(5);
pub const HANDSHAKE_TIMEOUT: Duration = Duration::from_secs(5);
pub const TARGET_LIVE_PEERS: usize = 50;
pub const PEER_FLOOR: usize = 20;
pub const CROSSING_DIAL_WINDOW: Duration = Duration::from_secs(5);
pub const REDIAL_BASE_DELAY: Duration = Duration::from_secs(15);
pub const REDIAL_MAX_DELAY: Duration = Duration::from_secs(5 * 60);
pub const MAX_BAD_PIECES: u32 = 3;
pub const UPLOAD_SLOTS: usize = 4;
pub const DEFAULT_LISTEN_PORT: u16 = 6881;
pub const FALLBACK_LISTEN_PORTS: std::ops::RangeInclusive<u16> = 6881..=6889;
pub const MAX_INCOMING_PEERS: usize = 35;
pub const MAX_INCOMING_PER_HOST: usize = 5;
pub const MAX_INCOMING_HANDSHAKES: usize = 16;
pub const ACCEPT_RETRY_BASE_DELAY: Duration = Duration::from_millis(100);
pub const ACCEPT_RETRY_MAX_DELAY: Duration = Duration::from_secs(5);
pub const PEER_RATE_WINDOW: Duration = Duration::from_secs(20);
pub const UNHELPFUL_PEER_PATIENCE: Duration = Duration::from_secs(3 * 60);
pub const MIN_ANNOUNCE_GAP: Duration = Duration::from_secs(60);
pub const TRACKER_TIMEOUT: Duration = Duration::from_secs(15);
pub const FAREWELL_TIMEOUT: Duration = Duration::from_secs(2);
pub const ANNOUNCE_RETRY_BASE_DELAY: Duration = Duration::from_secs(10);
pub const ANNOUNCE_RETRY_MAX_DELAY: Duration = Duration::from_secs(5 * 60);
pub const ROSTER_CAP: usize = 2 * NUMBER_OF_WANTED_PEERS;

// BEP 3 puts the peer inactivity timeout at two minutes; sending at half of
// that leaves room for one keep-alive to be lost or delayed.
pub const KEEPALIVE_INTERVAL: Duration = Duration::from_secs(60);
