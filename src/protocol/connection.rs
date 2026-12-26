use std::collections::{HashMap, VecDeque};
use std::future::pending;
use std::ops::ControlFlow;
use std::pin::pin;
use std::sync::{
    Arc,
    atomic::{AtomicU64, Ordering},
};
use std::time::Duration;

use tokio::{
    io::{AsyncRead, AsyncReadExt, AsyncWrite, AsyncWriteExt, ReadHalf, WriteHalf},
    net::TcpStream,
    sync::{
        mpsc::{self, error::TrySendError},
        oneshot, watch,
    },
    task::JoinHandle,
    time::Instant,
};

use crate::tui::stats::Throughput;

use super::{
    bitfield::Bitfield,
    connection_manager::ManagerMessage,
    constants::{
        BLOCK_IDLE_GRACE, BLOCK_IDLE_TIMEOUT, CONNECT_TIMEOUT, HANDSHAKE_TIMEOUT,
        INSTRUCTION_CAPACITY, KEEPALIVE_INTERVAL, MAX_OUTBOUND_REQUESTS, MAX_QUEUED_PIECES,
        MAX_QUEUED_UPLOADS, PEER_INACTIVITY_TIMEOUT, PEER_RATE_WINDOW, QUEUE_LOW_BLOCKS,
        QUEUE_TARGET_BYTES, REQUEST_BLOCK_SIZE,
    },
    handshake::{HANDSHAKE_LENGTH, Handshake},
    piece_layout::PieceLayout,
    tracker::Peer,
};

static NEXT_CONNECTION_ID: AtomicU64 = AtomicU64::new(1);
const LENGTH_PREFIX: usize = 4;
const PIECE_FRAME_OVERHEAD: usize = 9;
const MINIMUM_FRAME_LIMIT: usize = 32 * 1024;
const READ_BUFFER_CAPACITY: usize = 64 * 1024;
const STOPPED_DELIVERING: &str = "stopped delivering requested blocks";
const WRITE_TIMED_OUT: &str = "write timed out";

pub type BlockReader = Arc<dyn Fn(u32, u32, u32) -> std::io::Result<Vec<u8>> + Send + Sync>;

#[derive(Clone)]
pub struct Share {
    pub have: watch::Receiver<Bitfield>,
    pub read_block: BlockReader,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Source {
    pub id: u64,
    pub address: String,
    pub inbound: bool,
}

#[cfg(test)]
impl From<&str> for Source {
    fn from(address: &str) -> Self {
        Self {
            id: 0,
            address: address.to_string(),
            inbound: false,
        }
    }
}

fn invalid_data(reason: String) -> std::io::Error {
    std::io::Error::new(std::io::ErrorKind::InvalidData, reason)
}

fn words<const N: usize>(payload: &[u8]) -> Option<[u32; N]> {
    let (chunks, remainder) = payload.as_chunks::<4>();
    let fields: &[[u8; 4]; N] = chunks.try_into().ok()?;

    remainder.is_empty().then(|| fields.map(u32::from_be_bytes))
}

async fn write_in_turn(
    writer: &mut (impl AsyncWrite + Unpin),
    unsent: &[u8],
    reader_is_due: bool,
) -> std::io::Result<usize> {
    if reader_is_due {
        tokio::task::yield_now().await;
    }

    writer.write(unsent).await
}

async fn timed_out<T>(
    limit: std::time::Duration,
    operation: impl Future<Output = std::io::Result<T>>,
    stage: &'static str,
) -> std::io::Result<T> {
    tokio::time::timeout(limit, operation)
        .await
        .unwrap_or_else(|_| {
            Err(std::io::Error::new(
                std::io::ErrorKind::TimedOut,
                format!("{stage} timed out"),
            ))
        })
}

fn unresponsive(reason: &'static str) -> std::io::Error {
    std::io::Error::new(std::io::ErrorKind::TimedOut, reason)
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
struct BlockRequest {
    index: u32,
    begin: u32,
    length: u32,
}

#[derive(Debug, Clone, Copy)]
struct Outstanding {
    request: BlockRequest,
    sent: bool,
}

#[derive(Debug, Clone, PartialEq)]
enum Messages {
    Choke,
    Unchoke,
    Interested,
    NotInterested,
    Have(u32),
    Bitfield(Vec<u8>),
    Request(u32, u32, u32),
    Piece(u32, u32, Vec<u8>),
    Cancel(u32, u32, u32),
    KeepAlive,
}

impl Messages {
    fn keepalive() -> Self {
        Self::KeepAlive
    }

    fn from_code(code: u8, payload: &[u8]) -> std::io::Result<Self> {
        let malformed = || {
            invalid_data(format!(
                "message id {code} with a {} byte payload",
                payload.len()
            ))
        };
        let bare = |message| words::<0>(payload).map(|_| message);

        match code {
            0 => bare(Self::Choke),
            1 => bare(Self::Unchoke),
            2 => bare(Self::Interested),
            3 => bare(Self::NotInterested),
            4 => words(payload).map(|[index]| Self::Have(index)),
            5 => Some(Self::Bitfield(payload.to_vec())),
            6 => words(payload).map(|[index, begin, length]| Self::Request(index, begin, length)),
            7 => payload
                .split_first_chunk::<8>()
                .and_then(|(header, block)| {
                    words(header).map(|[index, begin]| Self::Piece(index, begin, block.to_vec()))
                }),
            8 => words(payload).map(|[index, begin, length]| Self::Cancel(index, begin, length)),
            // Extension ids we never negotiated, ignored rather than trusted --
            // logged because silence here once hid a peer sending us nothing we
            // understood.
            _ => {
                tracing::debug!(
                    "Ignoring unknown message id {} ({} bytes)",
                    code,
                    payload.len()
                );
                Some(Self::KeepAlive)
            }
        }
        .ok_or_else(malformed)
    }

    fn decode(frame: &[u8], piece_count: usize) -> std::io::Result<Self> {
        let message = match frame.split_first() {
            None => Self::keepalive(),
            Some((&code, payload)) => Self::from_code(code, payload)?,
        };

        match message {
            Self::Have(index) if index as usize >= piece_count => Err(invalid_data(format!(
                "have for piece {index} of {piece_count}"
            ))),
            message => Ok(message),
        }
    }

    // Every message is its length as a big-endian u32 followed by that many
    // bytes, so the prefix is derived from the payload rather than restated per
    // variant -- Have and Bitfield used to declare the wrong one.
    fn to_bytes(&self) -> Vec<u8> {
        let payload: Vec<u8> = match self {
            Self::KeepAlive => vec![],
            Self::Choke => vec![0],
            Self::Unchoke => vec![1],
            Self::Interested => vec![2],
            Self::NotInterested => vec![3],
            Self::Have(index) => [&[4][..], &index.to_be_bytes()].concat(),
            Self::Bitfield(bitfield) => [&[5][..], bitfield].concat(),
            Self::Request(index, begin, length) => [
                &[6][..],
                &index.to_be_bytes(),
                &begin.to_be_bytes(),
                &length.to_be_bytes(),
            ]
            .concat(),
            Self::Piece(index, begin, block) => {
                [&[7][..], &index.to_be_bytes(), &begin.to_be_bytes(), block].concat()
            }
            Self::Cancel(index, begin, length) => [
                &[8][..],
                &index.to_be_bytes(),
                &begin.to_be_bytes(),
                &length.to_be_bytes(),
            ]
            .concat(),
        };

        [&(payload.len() as u32).to_be_bytes()[..], &payload].concat()
    }

    fn encode_all(messages: impl IntoIterator<Item = Self>) -> Vec<u8> {
        messages
            .into_iter()
            .flat_map(|message| message.to_bytes())
            .collect()
    }

    fn request(
        BlockRequest {
            index,
            begin,
            length,
        }: BlockRequest,
    ) -> Self {
        Self::Request(index, begin, length)
    }

    fn cancel(
        BlockRequest {
            index,
            begin,
            length,
        }: BlockRequest,
    ) -> Self {
        Self::Cancel(index, begin, length)
    }
}

#[derive(Debug)]
struct LoadedBlock {
    request: BlockRequest,
    frame: Vec<u8>,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum Finished {
    Control,
    Block(u32),
}

#[derive(Debug)]
struct Outbox {
    queued: VecDeque<Messages>,
    chunk: Vec<u8>,
    written: usize,
    block: Option<LoadedBlock>,
    block_written: usize,
    block_is_due: bool,
    progressed_at: Instant,
}

impl Outbox {
    fn new() -> Self {
        Self {
            queued: VecDeque::new(),
            chunk: Vec::new(),
            written: 0,
            block: None,
            block_written: 0,
            block_is_due: false,
            progressed_at: Instant::now(),
        }
    }

    fn is_idle(&self) -> bool {
        self.queued.is_empty() && self.written == self.chunk.len() && self.block.is_none()
    }

    fn queue(&mut self, message: Messages) {
        self.restart_stall_clock_if_idle();

        let unsent_unchoke = self
            .queued
            .iter()
            .position(|queued| *queued == Messages::Unchoke);

        match (&message, unsent_unchoke) {
            (Messages::Choke, Some(position)) => {
                self.queued.remove(position);
            }
            _ => self.queued.push_back(message),
        }
    }

    fn restart_stall_clock_if_idle(&mut self) {
        if self.is_idle() {
            self.progressed_at = Instant::now();
        }
    }

    fn load(&mut self, request: BlockRequest, data: Vec<u8>) {
        self.restart_stall_clock_if_idle();

        let frame = Messages::Piece(request.index, request.begin, data).to_bytes();
        self.block = Some(LoadedBlock { request, frame });
    }

    fn has_block(&self) -> bool {
        self.block.is_some()
    }

    fn holds(&self, request: BlockRequest) -> bool {
        self.block
            .as_ref()
            .is_some_and(|block| block.request == request)
    }

    fn drop_unstarted_block(&mut self, unwanted: impl Fn(BlockRequest) -> bool) {
        if self.block_written == 0
            && self
                .block
                .as_ref()
                .is_some_and(|block| unwanted(block.request))
        {
            self.block = None;
            self.block_is_due = false;
        }
    }

    fn sends_block_next(&self) -> bool {
        self.block_written > 0
            || (self.block.is_some()
                && self.written == self.chunk.len()
                && (self.block_is_due || self.queued.is_empty()))
    }

    fn is_queued(&self, request: BlockRequest) -> bool {
        self.queued.contains(&Messages::request(request))
    }

    fn withdraw(&mut self, request: BlockRequest) -> bool {
        let before = self.queued.len();
        let withdrawn = Messages::request(request);

        self.queued.retain(|message| *message != withdrawn);

        self.queued.len() < before
    }

    fn withdraw_requests_and_cancels(&mut self) {
        self.queued
            .retain(|message| !matches!(message, Messages::Request(..) | Messages::Cancel(..)));
    }

    fn unsent(&mut self) -> &[u8] {
        if self.sends_block_next() {
            return self
                .block
                .as_ref()
                .map_or(&[], |block| &block.frame[self.block_written..]);
        }

        if self.written == self.chunk.len() && !self.queued.is_empty() {
            self.chunk = Messages::encode_all(self.queued.drain(..));
            self.written = 0;
        }

        &self.chunk[self.written..]
    }

    fn advance(&mut self, count: usize) -> Option<Finished> {
        self.progressed_at = Instant::now();

        if self.sends_block_next() {
            self.block_written += count;
            let block = self
                .block
                .take_if(|block| self.block_written == block.frame.len())?;
            self.block_written = 0;
            self.block_is_due = false;

            return Some(Finished::Block(block.request.length));
        }

        self.written += count;
        if self.written < self.chunk.len() {
            return None;
        }

        self.chunk.clear();
        self.written = 0;
        self.block_is_due = self.block.is_some();

        Some(Finished::Control)
    }

    fn stalls_at(&self) -> Instant {
        self.progressed_at + PEER_INACTIVITY_TIMEOUT
    }

    fn excuse(&mut self, waited: Duration) {
        self.progressed_at = (self.progressed_at + waited).min(Instant::now());
    }
}

#[derive(Debug)]
struct FrameReader {
    buffer: Vec<u8>,
    consumed: usize,
    frame_limit: usize,
    piece_count: usize,
}

impl FrameReader {
    fn new(piece_count: usize) -> Self {
        let frame_limit = (PIECE_FRAME_OVERHEAD + REQUEST_BLOCK_SIZE)
            .max(1 + piece_count.div_ceil(8))
            .max(MINIMUM_FRAME_LIMIT);

        Self {
            buffer: Vec::with_capacity(READ_BUFFER_CAPACITY.max(LENGTH_PREFIX + frame_limit)),
            consumed: 0,
            frame_limit,
            piece_count,
        }
    }

    fn has_complete_frame(&self) -> bool {
        self.buffer[self.consumed..]
            .split_first_chunk::<LENGTH_PREFIX>()
            .is_some_and(|(prefix, rest)| rest.len() >= u32::from_be_bytes(*prefix) as usize)
    }

    async fn next_message(
        &mut self,
        stream: &mut (impl AsyncRead + Unpin),
    ) -> std::io::Result<Messages> {
        loop {
            let pending = &self.buffer[self.consumed..];
            let needed = match pending.first_chunk::<LENGTH_PREFIX>() {
                None => LENGTH_PREFIX,
                Some(prefix) => {
                    let length = u32::from_be_bytes(*prefix) as usize;
                    if length > self.frame_limit {
                        return Err(invalid_data(format!(
                            "frame of {length} bytes exceeds {}",
                            self.frame_limit
                        )));
                    }
                    LENGTH_PREFIX + length
                }
            };

            if let Some(frame) = pending.get(LENGTH_PREFIX..needed) {
                let message = Messages::decode(frame, self.piece_count);
                self.consumed += needed;
                return message;
            }

            self.make_room_for(needed);

            if stream.read_buf(&mut self.buffer).await? == 0 {
                return Err(std::io::ErrorKind::UnexpectedEof.into());
            }
        }
    }

    fn make_room_for(&mut self, needed: usize) {
        if self.consumed == self.buffer.len() || self.consumed + needed > self.buffer.capacity() {
            self.buffer.drain(..self.consumed);
            self.consumed = 0;
        }
    }
}

#[derive(Debug)]
pub enum ConnectionMessage {
    PieceRequest(u32),
    Cancel(u32),
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct QueuedPiece {
    pub index: u32,
    pub size: u64,
}

#[derive(Debug, Clone, Default)]
pub struct ReceivingPiece(Arc<AtomicU64>);

impl ReceivingPiece {
    pub fn record(&self, index: u32, bytes: u32) {
        self.0
            .store(u64::from(index) << 32 | u64::from(bytes), Ordering::Relaxed);
    }

    fn load(&self) -> (u32, u64) {
        let packed = self.0.load(Ordering::Relaxed);

        ((packed >> 32) as u32, packed & u64::from(u32::MAX))
    }
}

#[derive(Debug)]
pub struct Traffic {
    downloaded: Throughput,
    uploaded: Throughput,
    pub download_rate: u64,
    pub upload_rate: u64,
}

impl Traffic {
    fn starting(now: std::time::Instant) -> Self {
        Self {
            downloaded: Throughput::new(PEER_RATE_WINDOW, now),
            uploaded: Throughput::new(PEER_RATE_WINDOW, now),
            download_rate: 0,
            upload_rate: 0,
        }
    }

    pub fn record(&mut self, now: std::time::Instant, downloaded: u64, uploaded: u64) {
        if downloaded > 0 {
            self.downloaded.record(now, downloaded);
        }
        if uploaded > 0 {
            self.uploaded.record(now, uploaded);
        }
    }

    pub fn refresh(&mut self, now: std::time::Instant) {
        let rate =
            |throughput: &Throughput| throughput.bytes_per_sec(now).map_or(0, |rate| rate as u64);
        self.download_rate = rate(&self.downloaded);
        self.upload_rate = rate(&self.uploaded);
    }
}

#[derive(Debug)]
pub struct ConnectionHandle {
    pub address: String,
    pub id: u64,
    pub inbound: bool,
    pub remote_id: Option<[u8; 20]>,
    pub admission: Option<oneshot::Sender<()>>,
    pub choked: bool,
    pub unchoked_us_this_tick: bool,
    pub unchoke_is_due: bool,
    pub queue: VecDeque<QueuedPiece>,
    pub pending_bytes: Arc<AtomicU64>,
    pub receiving: ReceivingPiece,
    pub available_pieces: Bitfield,
    pub interested: bool,
    pub interest_changed_this_tick: bool,
    pub sequence: u64,
    pub admitted_at: Instant,
    pub uploaded: Arc<AtomicU64>,
    pub traffic: Box<Traffic>,
    pub unchoke: watch::Sender<bool>,

    pub tx: mpsc::Sender<ConnectionMessage>,
}

impl ConnectionHandle {
    pub fn new(address: String, piece_count: usize, tx: mpsc::Sender<ConnectionMessage>) -> Self {
        Self {
            address,
            id: 0,
            inbound: false,
            remote_id: None,
            admission: None,
            choked: true,
            unchoked_us_this_tick: false,
            unchoke_is_due: false,
            queue: VecDeque::new(),
            pending_bytes: Arc::default(),
            receiving: ReceivingPiece::default(),
            available_pieces: Bitfield::new(piece_count),
            interested: false,
            interest_changed_this_tick: false,
            sequence: 0,
            admitted_at: Instant::now(),
            uploaded: Arc::default(),
            traffic: Box::new(Traffic::starting(Instant::now().into_std())),
            unchoke: watch::Sender::new(false),
            tx,
        }
    }

    pub fn set_unchoked(&self, unchoked: bool) {
        self.unchoke
            .send_if_modified(|current| std::mem::replace(current, unchoked) != unchoked);
    }

    pub fn unchoked(&self) -> bool {
        *self.unchoke.borrow()
    }

    pub fn is_alive(&self) -> bool {
        !self.tx.is_closed()
    }

    pub fn is_available(&self) -> bool {
        self.is_alive()
            && !self.choked
            && self.queue.len() < MAX_QUEUED_PIECES
            && self.unreceived_bytes() < QUEUE_TARGET_BYTES
    }

    pub fn position(&self, index: u32) -> Option<usize> {
        self.queue.iter().position(|piece| piece.index == index)
    }

    pub fn in_flight(&self) -> Option<(u32, u64)> {
        let (index, bytes) = self.receiving.load();

        if self.position(index).is_some() {
            Some((index, bytes))
        } else {
            self.queue.front().map(|piece| (piece.index, 0))
        }
    }

    pub fn unreceived_bytes(&self) -> u64 {
        let queued: u64 = self.queue.iter().map(|piece| piece.size).sum();
        let received = self.in_flight().map_or(0, |(_, bytes)| bytes);

        queued.saturating_sub(received)
    }

    pub fn enqueue(&mut self, piece: QueuedPiece) {
        if self.receiving.load().0 == piece.index {
            self.receiving.record(piece.index, 0);
        }

        self.queue.push_back(piece);
    }

    pub fn unqueue(&mut self, index: u32) {
        self.queue.retain(|piece| piece.index != index);
    }
}

#[derive(Debug)]
struct PieceProgress {
    size: usize,
    piece: Vec<u8>,
    progress: Vec<bool>,
    received: usize,
}

impl PieceProgress {
    fn new(size: usize, block_count: usize) -> Self {
        Self {
            size,
            piece: Vec::new(),
            progress: vec![false; block_count],
            received: 0,
        }
    }

    fn add_block(&mut self, begin: u32, block: Vec<u8>) -> bool {
        let begin_indx = begin as usize;
        let progress_indx = begin_indx / REQUEST_BLOCK_SIZE;

        if begin_indx + block.len() <= self.size && !self.progress[progress_indx] {
            if self.piece.is_empty() {
                self.piece = vec![0; self.size];
            }
            self.piece[begin_indx..begin_indx + block.len()].copy_from_slice(&block);
            self.progress[progress_indx] = true;
            self.received += block.len();

            return true;
        }
        false
    }

    fn is_finished(&self) -> bool {
        self.progress.iter().all(|block| *block)
    }
}

#[derive(Debug, Clone, Copy)]
struct Activity {
    last_write: Instant,
    last_received: Instant,
    last_progress: Instant,
}

impl Activity {
    fn starting_now() -> Self {
        let now = Instant::now();

        Self {
            last_write: now,
            last_received: now,
            last_progress: now,
        }
    }

    fn excuse(&mut self, waited: Duration) {
        let now = Instant::now();

        self.last_received = (self.last_received + waited).min(now);
        self.last_progress = (self.last_progress + waited).min(now);
    }
}

struct Loading {
    request: BlockRequest,
    wanted: bool,
    task: JoinHandle<std::io::Result<Vec<u8>>>,
}

struct Loaded {
    request: BlockRequest,
    wanted: bool,
    read: std::io::Result<Vec<u8>>,
}

async fn finished_load(loading: &mut Option<Loading>) -> Loaded {
    let Some(current) = loading else {
        return pending().await;
    };
    let read = (&mut current.task)
        .await
        .unwrap_or_else(|error| Err(std::io::Error::other(error)));
    let loaded = Loaded {
        request: current.request,
        wanted: current.wanted,
        read,
    };
    *loading = None;

    loaded
}

pub struct Connection<S = TcpStream> {
    id: u64,
    inbound: bool,
    admission: Option<oneshot::Receiver<()>>,
    peer: Peer,
    reader: ReadHalf<S>,
    writer: WriteHalf<S>,
    outbox: Outbox,
    wrote_last: bool,
    frames: FrameReader,
    choked: bool,
    am_interested: bool,
    layout: PieceLayout,

    tx: mpsc::Sender<ManagerMessage>,

    rx: mpsc::Receiver<ConnectionMessage>,

    download_pipeline: VecDeque<BlockRequest>,
    in_flight_requests: Vec<Outstanding>,

    in_progress: HashMap<u32, PieceProgress>,
    pending_bytes: Arc<AtomicU64>,
    receiving: ReceivingPiece,
    refused: bool,
    stocked: bool,

    share: Share,
    unchoked: watch::Receiver<bool>,
    announced: Bitfield,
    choking: bool,
    peer_interested: bool,
    uploads: VecDeque<BlockRequest>,
    loading: Option<Loading>,
    uploaded: Arc<AtomicU64>,
}

impl Connection<TcpStream> {
    pub async fn initialize(
        layout: PieceLayout,
        info_hash: &[u8; 20],
        peer_id: &[u8; 20],
        peer: Peer,
        tx: mpsc::Sender<ManagerMessage>,
        share: Share,
    ) -> std::io::Result<(Self, ConnectionHandle)> {
        let mut stream = timed_out(
            CONNECT_TIMEOUT,
            TcpStream::connect(peer.socket_address()),
            "connect",
        )
        .await?;

        stream.set_nodelay(true)?;
        let _ = tx.send(ManagerMessage::Handshaking(peer.address())).await;

        let ours = Handshake::plain(*info_hash, *peer_id).encode();
        let mut bytes = [0; HANDSHAKE_LENGTH];

        timed_out(
            HANDSHAKE_TIMEOUT,
            async {
                stream.write_all(&ours).await?;
                stream.read_exact(&mut bytes).await
            },
            "handshake",
        )
        .await?;

        let theirs = Handshake::parse(&bytes, info_hash)?;

        tracing::info!("Peer: {} -> Success", peer.address());

        Ok(Self::awaiting_admission(
            peer, stream, layout, tx, share, theirs, false,
        ))
    }

    pub async fn accept(
        mut stream: TcpStream,
        layout: PieceLayout,
        info_hash: &[u8; 20],
        peer_id: &[u8; 20],
        peer: Peer,
        tx: mpsc::Sender<ManagerMessage>,
        share: Share,
    ) -> std::io::Result<Option<(Self, ConnectionHandle)>> {
        let theirs = timed_out(
            HANDSHAKE_TIMEOUT,
            async {
                let mut bytes = [0; HANDSHAKE_LENGTH];
                stream.read_exact(&mut bytes).await?;
                let theirs = Handshake::parse(&bytes, info_hash)?;
                stream
                    .write_all(&Handshake::plain(*info_hash, *peer_id).encode())
                    .await?;
                Ok(theirs)
            },
            "handshake",
        )
        .await?;

        if theirs.peer_id == *peer_id {
            return Ok(None);
        }

        stream.set_nodelay(true)?;

        Ok(Some(Self::awaiting_admission(
            peer, stream, layout, tx, share, theirs, true,
        )))
    }

    fn awaiting_admission(
        peer: Peer,
        stream: TcpStream,
        layout: PieceLayout,
        tx: mpsc::Sender<ManagerMessage>,
        share: Share,
        theirs: Handshake,
        inbound: bool,
    ) -> (Self, ConnectionHandle) {
        let (instructions, rx) = mpsc::channel::<ConnectionMessage>(INSTRUCTION_CAPACITY);
        let (unchoke, unchoked) = watch::channel(false);
        let (admit, admission) = oneshot::channel();
        let mut connection = Connection::over(peer, stream, layout, tx, rx, share, unchoked);
        connection.admission = Some(admission);
        connection.inbound = inbound;
        let handle = ConnectionHandle {
            remote_id: Some(theirs.peer_id),
            admission: Some(admit),
            ..connection.handle_sending_to(instructions, unchoke)
        };

        (connection, handle)
    }
}

impl<S: AsyncRead + AsyncWrite + Unpin> Connection<S> {
    fn over(
        peer: Peer,
        stream: S,
        layout: PieceLayout,
        tx: mpsc::Sender<ManagerMessage>,
        rx: mpsc::Receiver<ConnectionMessage>,
        share: Share,
        unchoked: watch::Receiver<bool>,
    ) -> Self {
        let (reader, writer) = tokio::io::split(stream);

        Self {
            id: NEXT_CONNECTION_ID.fetch_add(1, Ordering::Relaxed),
            inbound: false,
            admission: None,
            peer,
            reader,
            writer,
            outbox: Outbox::new(),
            wrote_last: false,
            frames: FrameReader::new(layout.piece_count()),
            choked: true,
            am_interested: false,
            layout,
            tx,
            rx,
            download_pipeline: VecDeque::new(),
            in_flight_requests: vec![],
            in_progress: HashMap::new(),
            pending_bytes: Arc::default(),
            receiving: ReceivingPiece::default(),
            refused: false,
            stocked: false,
            share,
            unchoked,
            announced: Bitfield::new(layout.piece_count()),
            choking: true,
            peer_interested: false,
            uploads: VecDeque::new(),
            loading: None,
            uploaded: Arc::default(),
        }
    }

    fn handle_sending_to(
        &self,
        instructions: mpsc::Sender<ConnectionMessage>,
        unchoke: watch::Sender<bool>,
    ) -> ConnectionHandle {
        ConnectionHandle {
            id: self.id,
            inbound: self.inbound,
            choked: self.choked,
            pending_bytes: self.pending_bytes.clone(),
            receiving: self.receiving.clone(),
            uploaded: self.uploaded.clone(),
            unchoke,
            ..ConnectionHandle::new(self.peer.address(), self.layout.piece_count(), instructions)
        }
    }

    fn source(&self) -> Source {
        Source {
            id: self.id,
            address: self.peer.address(),
            inbound: self.inbound,
        }
    }

    pub async fn admitted(&mut self) -> bool {
        match self.admission.take() {
            Some(admission) => admission.await.is_ok(),
            None => true,
        }
    }

    pub async fn serve(&mut self) {
        if !self.admitted().await {
            return;
        }

        if let Err(error) = self.exchange().await
            && !self.rx.is_closed()
        {
            let address = self.peer.address();
            if self.inbound {
                tracing::debug!("Peer {address} disconnected: {error}");
            } else {
                tracing::info!("Peer {address} disconnected: {error}");
            }

            let _ = self
                .tx
                .send(ManagerMessage::Disconnected(self.source()))
                .await;
        }
    }

    async fn exchange(&mut self) -> std::io::Result<()> {
        let mut activity = Activity::starting_now();
        self.announce_bitfield();
        self.apply_choke();

        loop {
            self.start_next_read();

            if !self.frames.has_complete_frame() {
                self.fill_pipeline();

                if self.ran_low()
                    && self
                        .report(ManagerMessage::QueueRunningLow, &mut activity)
                        .await?
                        .is_break()
                {
                    return Ok(());
                }
            }

            let idle = self.outbox.is_idle();
            let write_stalls_at = self.outbox.stalls_at();
            let awaiting_blocks = self.awaits_blocks();
            let reader_is_due = self.wrote_last;
            let unsent = self.outbox.unsent();
            let writer = &mut self.writer;

            tokio::select! {
                biased;
                instruction = self.rx.recv() => {
                    let Some(instruction) = instruction else {
                        return Ok(());
                    };
                    self.follow(instruction);
                }
                Ok(()) = self.unchoked.changed() => self.apply_choke(),
                Ok(()) = self.share.have.changed() => self.announce_new_pieces(),
                loaded = finished_load(&mut self.loading) => self.accept_loaded(loaded)?,
                written = write_in_turn(writer, unsent, reader_is_due), if !idle => {
                    self.wrote(written?, &mut activity)?;
                }
                message = self.frames.next_message(&mut self.reader) => {
                    activity.last_received = Instant::now();
                    self.wrote_last = false;

                    if self.handle(message?, &mut activity).await?.is_break() {
                        return Ok(());
                    }
                    if self.talks_without_delivering(&activity) {
                        return Err(unresponsive(STOPPED_DELIVERING));
                    }
                    if !self.outbox.is_idle() && Instant::now() >= self.outbox.stalls_at() {
                        return Err(unresponsive(WRITE_TIMED_OUT));
                    }
                }
                _ = tokio::time::sleep_until(activity.last_write + KEEPALIVE_INTERVAL), if idle => {
                    self.outbox.queue(Messages::keepalive());
                }
                _ = tokio::time::sleep_until(write_stalls_at), if !idle => {
                    return Err(unresponsive(WRITE_TIMED_OUT));
                }
                _ = tokio::time::sleep_until(activity.last_progress + BLOCK_IDLE_TIMEOUT), if awaiting_blocks => {
                    return Err(unresponsive(STOPPED_DELIVERING));
                }
                _ = tokio::time::sleep_until(activity.last_received + PEER_INACTIVITY_TIMEOUT) => {
                    return Err(unresponsive("sent nothing for too long"));
                }
            }
        }
    }

    fn wrote(&mut self, count: usize, activity: &mut Activity) -> std::io::Result<()> {
        if count == 0 {
            return Err(std::io::ErrorKind::WriteZero.into());
        }

        activity.last_write = Instant::now();
        self.wrote_last = true;

        match self.outbox.advance(count) {
            Some(Finished::Control) => self.start_block_clock(activity),
            Some(Finished::Block(length)) => {
                self.uploaded
                    .fetch_add(u64::from(length), Ordering::Relaxed);
            }
            None => {}
        }

        Ok(())
    }

    fn announce_bitfield(&mut self) {
        let held = self.share.have.borrow_and_update().clone();

        if held.count() > 0 {
            self.outbox
                .queue(Messages::Bitfield(held.as_bytes().to_vec()));
        }

        self.announced = held;
    }

    fn announce_new_pieces(&mut self) {
        let held = self.share.have.borrow_and_update().clone();

        for index in held.pieces_outside(&self.announced, &self.announced) {
            self.outbox.queue(Messages::Have(index));
        }

        if held.is_completed() && self.am_interested {
            self.outbox.queue(Messages::NotInterested);
            self.am_interested = false;
        }

        self.announced = held;
    }

    fn apply_choke(&mut self) {
        let choking = !*self.unchoked.borrow_and_update();

        if choking == self.choking {
            return;
        }
        self.choking = choking;

        if !choking {
            self.outbox.queue(Messages::Unchoke);
            return;
        }

        self.outbox.queue(Messages::Choke);
        self.uploads.clear();
        self.outbox.drop_unstarted_block(|_| true);
        if let Some(loading) = &mut self.loading {
            loading.wanted = false;
        }
    }

    fn queue_upload(&mut self, request: BlockRequest) -> std::io::Result<()> {
        let BlockRequest {
            index,
            begin,
            length,
        } = request;
        let within_piece = (index as usize) < self.layout.piece_count()
            && begin
                .checked_add(length)
                .is_some_and(|end| end as usize <= self.layout.piece_size(index));

        if length == 0 || length as usize > REQUEST_BLOCK_SIZE || !within_piece {
            return Err(invalid_data(format!(
                "request for {length} bytes at {begin} of piece {index}"
            )));
        }

        let pending = self.uploads.contains(&request)
            || self.outbox.holds(request)
            || self
                .loading
                .as_ref()
                .is_some_and(|loading| loading.wanted && loading.request == request);

        if !self.choking
            && self.announced.check_piece(index)
            && !pending
            && self.uploads.len() < MAX_QUEUED_UPLOADS
        {
            self.uploads.push_back(request);
        }

        Ok(())
    }

    fn cancel_upload(&mut self, request: BlockRequest) {
        self.uploads.retain(|queued| *queued != request);
        self.outbox.drop_unstarted_block(|loaded| loaded == request);

        if let Some(loading) = &mut self.loading
            && loading.request == request
        {
            loading.wanted = false;
        }
    }

    fn start_next_read(&mut self) {
        if self.loading.is_some() || self.outbox.has_block() {
            return;
        }
        let Some(request) = self.uploads.pop_front() else {
            return;
        };
        let read_block = self.share.read_block.clone();

        self.loading = Some(Loading {
            request,
            wanted: true,
            task: tokio::task::spawn_blocking(move || {
                read_block(request.index, request.begin, request.length)
            }),
        });
    }

    fn accept_loaded(&mut self, loaded: Loaded) -> std::io::Result<()> {
        let Loaded {
            request,
            wanted,
            read,
        } = loaded;
        let data = read.map_err(|error| {
            let reason = format!("cannot read piece {} to upload: {error}", request.index);
            let _ = self.tx.try_send(ManagerMessage::DataUnreadable {
                reason: reason.clone(),
                is_truncated: error.kind() == std::io::ErrorKind::UnexpectedEof,
            });

            std::io::Error::new(error.kind(), reason)
        })?;

        if wanted {
            self.outbox.load(request, data);
        }

        Ok(())
    }

    fn lacks(&self, index: u32) -> bool {
        !self.share.have.borrow().check_piece(index)
    }

    fn start_block_clock(&mut self, activity: &mut Activity) {
        let was_awaiting = self.awaits_blocks();

        self.in_flight_requests
            .iter_mut()
            .filter(|outstanding| !self.outbox.is_queued(outstanding.request))
            .for_each(|outstanding| outstanding.sent = true);

        if !was_awaiting && self.awaits_blocks() {
            activity.last_progress = Instant::now();
        }
    }

    fn awaits_blocks(&self) -> bool {
        self.in_flight_requests
            .iter()
            .any(|outstanding| outstanding.sent)
    }

    fn talks_without_delivering(&self, activity: &Activity) -> bool {
        self.awaits_blocks()
            && activity.last_progress.elapsed() > BLOCK_IDLE_TIMEOUT + BLOCK_IDLE_GRACE
    }

    async fn report(
        &mut self,
        message: ManagerMessage,
        activity: &mut Activity,
    ) -> std::io::Result<ControlFlow<()>> {
        match self.tx.try_send(message) {
            Ok(()) => Ok(ControlFlow::Continue(())),
            Err(TrySendError::Closed(_)) => Ok(ControlFlow::Break(())),
            Err(TrySendError::Full(message)) => {
                self.report_when_there_is_room(message, activity).await
            }
        }
    }

    async fn report_when_there_is_room(
        &mut self,
        message: ManagerMessage,
        activity: &mut Activity,
    ) -> std::io::Result<ControlFlow<()>> {
        let manager = self.tx.clone();
        let mut delivery = pin!(manager.send(message));
        let waiting_since = Instant::now();
        let mut write_failure = None;

        let delivered = loop {
            let writing = write_failure.is_none() && !self.outbox.is_idle();
            let unsent = self.outbox.unsent();
            let writer = &mut self.writer;

            tokio::select! {
                biased;
                delivered = &mut delivery => break delivered,
                written = writer.write(unsent), if writing => {
                    write_failure = written
                        .and_then(|count| self.wrote(count, activity))
                        .err();
                }
            }
        };

        let waited = waiting_since.elapsed();
        activity.excuse(waited);
        self.outbox.excuse(waited);

        match (delivered, write_failure) {
            (Err(_), _) => Ok(ControlFlow::Break(())),
            (Ok(()), Some(error)) => Err(error),
            (Ok(()), None) => Ok(ControlFlow::Continue(())),
        }
    }

    async fn handle(
        &mut self,
        message: Messages,
        activity: &mut Activity,
    ) -> std::io::Result<ControlFlow<()>> {
        let report = match message {
            Messages::Have(piece_index) => {
                if self.lacks(piece_index) {
                    self.declare_interest();
                }

                ManagerMessage::PieceAvailable(self.source(), piece_index)
            }
            Messages::Choke => {
                self.choked = true;

                tracing::debug!("Peer {} choked us", self.peer.address());

                // A choked peer discards what it was already
                // asked for, so nothing outstanding is coming.
                self.download_pipeline.clear();
                self.in_flight_requests.clear();
                self.in_progress.clear();
                self.outbox.withdraw_requests_and_cancels();
                self.refused = true;
                self.stocked = false;
                self.discard_stale_instructions();

                ManagerMessage::ChokeState(self.source(), true)
            }
            Messages::Unchoke => {
                self.choked = false;
                self.refused = false;

                tracing::debug!("Peer {} unchoked us", self.peer.address());

                ManagerMessage::ChokeState(self.source(), false)
            }
            Messages::Bitfield(bitfield) => {
                let offered = Bitfield::from(bitfield, self.layout.piece_count());
                let offered_count = offered.count();

                tracing::debug!(
                    "Peer {} announced {} pieces by bitfield",
                    self.peer.address(),
                    offered_count
                );

                if offered.pieces().any(|index| self.lacks(index)) {
                    self.declare_interest();
                }

                ManagerMessage::BitfieldReceived(self.source(), offered)
            }
            Messages::Piece(index, begin, block) => {
                return self.accept_block(index, begin, block, activity).await;
            }
            Messages::Interested | Messages::NotInterested => {
                let interested = matches!(message, Messages::Interested);

                if interested == self.peer_interested {
                    return Ok(ControlFlow::Continue(()));
                }
                self.peer_interested = interested;

                ManagerMessage::InterestChanged(self.source(), interested)
            }
            Messages::Request(index, begin, length) => {
                self.queue_upload(BlockRequest {
                    index,
                    begin,
                    length,
                })?;

                return Ok(ControlFlow::Continue(()));
            }
            Messages::Cancel(index, begin, length) => {
                self.cancel_upload(BlockRequest {
                    index,
                    begin,
                    length,
                });

                return Ok(ControlFlow::Continue(()));
            }
            Messages::KeepAlive => return Ok(ControlFlow::Continue(())),
        };

        self.report(report, activity).await
    }

    fn discard_stale_instructions(&mut self) {
        while let Ok(instruction) = self.rx.try_recv() {
            match instruction {
                ConnectionMessage::PieceRequest(_) | ConnectionMessage::Cancel(_) => {}
            }
        }
    }

    async fn accept_block(
        &mut self,
        index: u32,
        begin: u32,
        block: Vec<u8>,
        activity: &mut Activity,
    ) -> std::io::Result<ControlFlow<()>> {
        let answered = BlockRequest {
            index,
            begin,
            length: block.len() as u32,
        };
        let Some(position) = self
            .in_flight_requests
            .iter()
            .position(|outstanding| outstanding.request == answered)
        else {
            return Ok(ControlFlow::Continue(()));
        };
        self.in_flight_requests.swap_remove(position);
        let Some(progress) = self.in_progress.get_mut(&index) else {
            return Ok(ControlFlow::Continue(()));
        };
        let bytes = block.len() as u64;
        if !progress.add_block(begin, block) {
            return Ok(ControlFlow::Continue(()));
        }
        self.pending_bytes.fetch_add(bytes, Ordering::Relaxed);
        self.receiving.record(index, progress.received as u32);
        activity.last_progress = Instant::now();

        if !progress.is_finished() {
            return Ok(ControlFlow::Continue(()));
        }

        let finished = self.in_progress.remove(&index).unwrap();
        let message = ManagerMessage::PieceRecieved(self.source(), index, finished.piece);
        let delivery = self.report(message, activity).await?;

        if delivery.is_continue() {
            tracing::info!("Piece {} downloaded", index);
        }

        Ok(delivery)
    }

    fn follow(&mut self, instruction: ConnectionMessage) {
        tracing::debug!("Sending -> {:?}", instruction);

        match instruction {
            ConnectionMessage::PieceRequest(_) if self.refused => {}
            ConnectionMessage::PieceRequest(index) if self.in_progress.contains_key(&index) => {}
            ConnectionMessage::PieceRequest(index) => {
                self.declare_interest();

                let blocks = self.layout.blocks(index);

                tracing::debug!("Pipelining {} requests for piece {}", blocks.len(), index);

                self.in_progress.insert(
                    index,
                    PieceProgress::new(self.layout.piece_size(index), blocks.len()),
                );

                self.download_pipeline
                    .extend(blocks.into_iter().map(|(begin, length)| BlockRequest {
                        index,
                        begin,
                        length,
                    }));
            }
            ConnectionMessage::Cancel(index) => {
                self.download_pipeline
                    .retain(|request| request.index != index);

                for outstanding in self
                    .in_flight_requests
                    .iter()
                    .filter(|outstanding| outstanding.request.index == index)
                {
                    if !self.outbox.withdraw(outstanding.request) {
                        self.outbox.queue(Messages::cancel(outstanding.request));
                    }
                }

                self.in_flight_requests
                    .retain(|outstanding| outstanding.request.index != index);
                self.in_progress.remove(&index);
            }
        }
    }

    // BEP 3 unchokes the peers that are interested, so interest has to be
    // declared as soon as the peer announces something worth having. Sending it
    // only alongside the first request leaves the peer with no reason to have
    // unchoked us yet, and a choked peer drops that request on the floor.
    fn declare_interest(&mut self) {
        if !self.am_interested {
            self.outbox.queue(Messages::Interested);
            self.am_interested = true;
        }
    }

    // Keeps `MAX_OUTBOUND_REQUESTS` blocks on the wire so the peer always has
    // work queued; the pipeline is drained in order, which keeps every block of
    // one piece ahead of the next piece's (BEP 3 strict priority).
    fn fill_pipeline(&mut self) {
        let room = MAX_OUTBOUND_REQUESTS.saturating_sub(self.in_flight_requests.len());

        for request in self
            .download_pipeline
            .drain(..room.min(self.download_pipeline.len()))
        {
            self.outbox.queue(Messages::request(request));
            self.in_flight_requests.push(Outstanding {
                request,
                sent: false,
            });
        }
    }

    fn ran_low(&mut self) -> bool {
        let was_stocked = self.stocked;
        self.stocked =
            self.download_pipeline.len() + self.in_flight_requests.len() >= QUEUE_LOW_BLOCKS;

        was_stocked && !self.stocked
    }
}

#[cfg(test)]
mod tests {
    use std::{
        future::poll_fn,
        pin::{Pin, pin},
        task::{Context, Poll},
    };

    use tokio::{io::ReadBuf, net::TcpListener};

    use super::*;

    async fn idle_connection() -> (
        Connection,
        mpsc::Sender<ConnectionMessage>,
        TcpStream,
        mpsc::Receiver<ManagerMessage>,
    ) {
        connection_with(PieceLayout::new(
            REQUEST_BLOCK_SIZE as u64,
            REQUEST_BLOCK_SIZE as u64,
        ))
        .await
    }

    async fn connection_with(
        layout: PieceLayout,
    ) -> (
        Connection,
        mpsc::Sender<ConnectionMessage>,
        TcpStream,
        mpsc::Receiver<ManagerMessage>,
    ) {
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let address = listener.local_addr().unwrap();

        let stream = TcpStream::connect(address).await.unwrap();
        let (peer_side, _) = listener.accept().await.unwrap();

        let (connection, instructions, manager_rx) = connection_over(layout, stream);

        (connection, instructions, peer_side, manager_rx)
    }

    fn connection_over<S: AsyncRead + AsyncWrite + Unpin>(
        layout: PieceLayout,
        stream: S,
    ) -> (
        Connection<S>,
        mpsc::Sender<ConnectionMessage>,
        mpsc::Receiver<ManagerMessage>,
    ) {
        let (tx, manager_rx) = mpsc::channel(32);
        let (instructions, rx) = mpsc::channel(32);

        let peer = Peer::from(std::net::SocketAddr::from(([127, 0, 0, 1], 6881)));
        let share = Share {
            have: watch::Sender::new(Bitfield::new(layout.piece_count())).subscribe(),
            read_block: Arc::new(|_, _, _| Err(std::io::Error::other("nothing to read"))),
        };
        let (_, unchoked) = watch::channel(false);
        let connection = Connection::over(peer, stream, layout, tx, rx, share, unchoked);

        (connection, instructions, manager_rx)
    }

    #[test]
    fn a_piece_buffer_is_not_allocated_before_the_first_block() {
        let mut progress = PieceProgress::new(2 * REQUEST_BLOCK_SIZE, 2);
        assert_eq!(progress.piece.capacity(), 0);

        assert!(!progress.add_block(2 * REQUEST_BLOCK_SIZE as u32, vec![1]));
        assert_eq!(progress.piece.capacity(), 0);

        assert!(progress.add_block(REQUEST_BLOCK_SIZE as u32, vec![1; REQUEST_BLOCK_SIZE]));
        assert_eq!(progress.piece.len(), 2 * REQUEST_BLOCK_SIZE);
        assert!(!progress.is_finished());
    }

    #[tokio::test]
    async fn an_ipv6_peer_completes_a_handshake() {
        let Ok(listener) = TcpListener::bind("[::1]:0").await else {
            return;
        };
        let address = listener.local_addr().unwrap();
        let port = address.port();
        let peer = Peer::from(address);
        let seed = tokio::spawn(async move {
            let (mut stream, _) = listener.accept().await.unwrap();
            let mut handshake = [0; HANDSHAKE_LENGTH];
            stream.read_exact(&mut handshake).await.unwrap();
            handshake[48..].copy_from_slice(b"-TS0001-ipv6-fixture");
            stream.write_all(&handshake).await.unwrap();
            stream
        });
        let (tx, mut manager_rx) = mpsc::channel(1);

        let connection = Connection::initialize(
            PieceLayout::new(REQUEST_BLOCK_SIZE as u64, REQUEST_BLOCK_SIZE as u64),
            &[7; 20],
            &[1; 20],
            peer,
            tx,
            Share {
                have: watch::Sender::new(Bitfield::new(1)).subscribe(),
                read_block: Arc::new(|_, _, _| Ok(Vec::new())),
            },
        )
        .await;

        assert!(connection.is_ok(), "{:?}", connection.err());
        assert!(matches!(
            manager_rx.recv().await,
            Some(ManagerMessage::Handshaking(address)) if address == format!("[::1]:{port}")
        ));
        seed.await.unwrap();
    }

    #[test]
    fn a_keep_alive_is_four_zero_bytes_on_the_wire() {
        assert_eq!(Messages::keepalive().to_bytes(), vec![0, 0, 0, 0]);
    }

    #[test]
    fn every_message_declares_the_length_that_follows_it() {
        let messages = [
            Messages::Choke,
            Messages::Interested,
            Messages::Have(300),
            Messages::Bitfield(vec![0xFF; 7]),
            Messages::Request(1, 16384, 16384),
            Messages::Piece(1, 0, vec![0; 20]),
            Messages::Cancel(1, 16384, 16384),
            Messages::KeepAlive,
        ];

        for message in messages {
            let encoded = message.to_bytes();
            let declared = u32::from_be_bytes(encoded[0..4].try_into().unwrap());

            assert_eq!(declared as usize, encoded.len() - 4, "{message:?}");
        }
    }

    // The length prefix used to be the piece index for Have and the bitfield
    // length for Bitfield, either of which desynchronises the peer's reader.
    #[test]
    fn have_and_bitfield_carry_their_own_length_not_their_contents() {
        assert_eq!(Messages::Have(300).to_bytes()[0..4], [0, 0, 0, 5]);
        assert_eq!(
            Messages::Bitfield(vec![0xFF; 7]).to_bytes()[0..4],
            [0, 0, 0, 8]
        );
    }

    // Two pieces of 32768 over a 40960-byte torrent: piece 0 is full (two
    // blocks), piece 1 is 8192 bytes (one short block). This is the shape the
    // Ubuntu torrent has and the Debian one does not.
    fn ragged() -> PieceLayout {
        PieceLayout::new(32768, 40960)
    }

    async fn request_and_read(
        layout: PieceLayout,
        index: u32,
        bytes: usize,
    ) -> (
        Vec<u8>,
        mpsc::Sender<ConnectionMessage>,
        TcpStream,
        mpsc::Receiver<ManagerMessage>,
    ) {
        let (mut connection, instructions, mut peer, manager_rx) = connection_with(layout).await;

        tokio::spawn(async move { connection.serve().await });

        instructions
            .send(ConnectionMessage::PieceRequest(index))
            .await
            .unwrap();

        let mut received = vec![0u8; bytes];
        peer.read_exact(&mut received).await.unwrap();

        (received, instructions, peer, manager_rx)
    }

    // `(index, begin, length)` of every request in a captured byte stream,
    // skipping the `interested` that precedes them.
    fn requests_in(bytes: &[u8]) -> Vec<(u32, u32, u32)> {
        let mut requests = vec![];
        let mut cursor = 0;

        while cursor + 4 <= bytes.len() {
            let length = u32::from_be_bytes(bytes[cursor..cursor + 4].try_into().unwrap()) as usize;
            let body = &bytes[cursor + 4..cursor + 4 + length];

            if length == 13 && body[0] == 6 {
                let field =
                    |n: usize| u32::from_be_bytes(body[1 + n * 4..5 + n * 4].try_into().unwrap());

                requests.push((field(0), field(1), field(2)));
            }

            cursor += 4 + length;
        }

        requests
    }

    #[tokio::test]
    async fn a_peer_can_fill_a_half_megabyte_window_before_the_first_reply() {
        let layout = PieceLayout::new(16 << 20, 16 << 20);
        let (bytes, _instructions, _peer, _rx) = tokio::time::timeout(
            std::time::Duration::from_secs(2),
            request_and_read(layout, 0, 5 + 32 * 17),
        )
        .await
        .expect("the peer ran out of requests before its first response");
        let requests = requests_in(&bytes);
        assert_eq!(requests.len(), 32);
        assert_eq!(requests[31], (0, 507904, 16384));
    }

    #[tokio::test(start_paused = true)]
    async fn outstanding_requests_expire_even_if_the_peer_sends_keepalives() {
        let (_, _instructions, mut peer, mut manager) = request_and_read(ragged(), 1, 5 + 17).await;
        tokio::time::advance(std::time::Duration::from_secs(55)).await;
        peer.write_all(&Messages::KeepAlive.to_bytes())
            .await
            .unwrap();
        let event = tokio::time::timeout(std::time::Duration::from_secs(40), manager.recv())
            .await
            .expect("a silent peer kept its piece indefinitely");
        assert!(matches!(event, Some(ManagerMessage::Disconnected(_))));
    }

    #[tokio::test(start_paused = true)]
    async fn a_completed_piece_waits_for_a_busy_manager() {
        let (mut connection, instructions, mut peer, mut manager) = idle_connection().await;
        for _ in 0..connection.tx.max_capacity() {
            connection
                .tx
                .try_send(ManagerMessage::PeersDiscovered(vec![]))
                .unwrap();
        }
        let mut task = tokio::spawn(async move { connection.serve().await });
        instructions
            .send(ConnectionMessage::PieceRequest(0))
            .await
            .unwrap();
        peer.read_exact(&mut [0; 22]).await.unwrap();
        peer.write_all(&Messages::Piece(0, 0, vec![7; REQUEST_BLOCK_SIZE]).to_bytes())
            .await
            .unwrap();
        peer.shutdown().await.unwrap();
        assert!(
            tokio::time::timeout(std::time::Duration::from_secs(1), &mut task)
                .await
                .is_err()
        );
        let mut pieces = Vec::new();
        while let Some(event) = manager.recv().await {
            if let ManagerMessage::PieceRecieved(_, index, _) = event {
                pieces.push(index);
            }
        }
        assert_eq!(pieces, [0]);
    }

    #[tokio::test]
    async fn a_full_piece_is_asked_for_in_whole_blocks() {
        // interested(5) + two requests(17 each)
        let (bytes, _instructions, _peer, _rx) = request_and_read(ragged(), 0, 5 + 17 + 17).await;

        let block = REQUEST_BLOCK_SIZE as u32;

        assert_eq!(requests_in(&bytes), vec![(0, 0, block), (0, block, block)]);
    }

    // The bug this guards: block count came from piece_length, so the short
    // final piece was asked for in 2 full blocks instead of 1 truncated one.
    // The extra request runs past the end of the file and is never answered.
    #[tokio::test(start_paused = true)]
    async fn the_short_final_piece_is_asked_for_exactly_once_and_truncated() {
        let (bytes, _instructions, mut peer, _rx) = request_and_read(ragged(), 1, 5 + 17).await;

        assert_eq!(requests_in(&bytes), vec![(1, 0, 8192)]);

        // Nothing further is asked for: the next thing on the wire is a keep-alive.
        let mut next = [0u8; 4];
        peer.read_exact(&mut next).await.unwrap();

        assert_eq!(next, [0, 0, 0, 0]);
    }

    #[tokio::test]
    async fn only_requested_blocks_of_the_right_length_count_toward_speed() {
        let (mut connection, instructions, mut peer, mut manager) = connection_with(ragged()).await;
        let handle = connection.handle_sending_to(instructions, watch::Sender::new(false));
        tokio::spawn(async move { connection.serve().await });
        handle
            .tx
            .send(ConnectionMessage::PieceRequest(0))
            .await
            .unwrap();
        peer.read_exact(&mut [0; 39]).await.unwrap();
        let first = Messages::Piece(0, 0, vec![7; REQUEST_BLOCK_SIZE]);
        let second = Messages::Piece(0, 16384, vec![9; REQUEST_BLOCK_SIZE]);
        for message in [
            Messages::Piece(0, 0, vec![0; 10]),
            Messages::Piece(0, 999, vec![0; 100]),
            second.clone(),
            second,
            first,
        ] {
            peer.write_all(&message.to_bytes()).await.unwrap();
        }
        let event = tokio::time::timeout(std::time::Duration::from_secs(2), manager.recv())
            .await
            .unwrap();
        let Some(ManagerMessage::PieceRecieved(_, 0, data)) = event else {
            panic!("expected a completed piece");
        };
        assert_eq!(data[0], 7);
        assert_eq!(data[16384], 9);
        assert_eq!(handle.pending_bytes.load(Ordering::Relaxed), 32768);
    }

    #[tokio::test]
    async fn a_short_final_piece_completes_from_its_single_block() {
        let (_bytes, _instructions, mut peer, mut manager_rx) =
            request_and_read(ragged(), 1, 5 + 17).await;

        peer.write_all(&Messages::Piece(1, 0, vec![0xAB; 8192]).to_bytes())
            .await
            .unwrap();

        let assembled = loop {
            match manager_rx.recv().await.unwrap() {
                ManagerMessage::PieceRecieved(_, index, piece) => break (index, piece),
                _ => continue,
            }
        };

        assert_eq!(assembled.0, 1);
        assert_eq!(assembled.1.len(), 8192, "piece sized to the ragged tail");
        assert!(assembled.1.iter().all(|byte| *byte == 0xAB));
    }

    #[tokio::test]
    async fn a_peer_that_announces_pieces_is_told_we_are_interested() {
        let (mut connection, _instructions, mut peer, _manager_rx) = idle_connection().await;

        tokio::spawn(async move { connection.serve().await });

        peer.write_all(&Messages::Bitfield(vec![0b1000_0000]).to_bytes())
            .await
            .unwrap();

        let mut interested = [0u8; 5];
        peer.read_exact(&mut interested).await.unwrap();

        assert_eq!(interested, [0, 0, 0, 1, 2]);
    }

    // Paused time advances to the next timer once every task is idle, so a
    // keep-alive arriving first proves no `interested` was written before it.
    #[tokio::test(start_paused = true)]
    async fn a_peer_holding_nothing_is_not_told_we_are_interested() {
        let (mut connection, _instructions, mut peer, _manager_rx) = idle_connection().await;

        tokio::spawn(async move { connection.serve().await });

        peer.write_all(&Messages::Bitfield(vec![0b0000_0000]).to_bytes())
            .await
            .unwrap();

        let mut next = [0u8; 4];
        peer.read_exact(&mut next).await.unwrap();

        assert_eq!(next, [0, 0, 0, 0]);
    }

    #[tokio::test]
    async fn a_bitfield_reaches_the_manager_without_bits_beyond_the_torrent() {
        let (mut connection, _instructions, mut peer, mut manager_rx) = idle_connection().await;
        let piece_count = connection.layout.piece_count();

        tokio::spawn(async move { connection.serve().await });

        peer.write_all(&Messages::Bitfield(vec![0xFF; 100]).to_bytes())
            .await
            .unwrap();

        let offered = loop {
            if let ManagerMessage::BitfieldReceived(_, offered) = manager_rx.recv().await.unwrap() {
                break offered;
            }
        };

        assert_eq!(offered.count(), piece_count);
    }

    #[tokio::test]
    async fn interest_is_declared_once_however_many_pieces_are_announced() {
        let (mut connection, instructions, mut peer, _manager_rx) = idle_connection().await;

        tokio::spawn(async move { connection.serve().await });

        peer.write_all(&Messages::Have(0).to_bytes()).await.unwrap();

        let mut interested = [0u8; 5];
        peer.read_exact(&mut interested).await.unwrap();
        assert_eq!(interested, [0, 0, 0, 1, 2]);

        peer.write_all(&Messages::Have(0).to_bytes()).await.unwrap();
        instructions
            .send(ConnectionMessage::PieceRequest(0))
            .await
            .unwrap();

        // A second `interested` would leave these five bytes unread and the
        // request would not be what arrives next.
        let mut request = [0u8; 17];
        peer.read_exact(&mut request).await.unwrap();

        assert_eq!(request[0..5], [0, 0, 0, 13, 6]);
    }

    // Paused time auto-advances to the next timer once every task is idle, so
    // asserting a keep-alive *arrives* proves nothing. Assert when it arrives.
    #[tokio::test(start_paused = true)]
    async fn an_idle_connection_is_kept_alive_after_exactly_one_interval() {
        let (mut connection, _instructions, mut peer, _manager_rx) = idle_connection().await;
        let opened_at = Instant::now();

        tokio::spawn(async move { connection.serve().await });

        let mut received = [0u8; 4];
        peer.read_exact(&mut received).await.unwrap();

        assert_eq!(received, [0, 0, 0, 0]);
        assert_eq!(opened_at.elapsed(), KEEPALIVE_INTERVAL);
    }

    #[tokio::test(start_paused = true)]
    async fn a_request_postpones_the_next_keep_alive_by_a_full_interval() {
        let (mut connection, instructions, mut peer, _manager_rx) = idle_connection().await;

        tokio::spawn(async move { connection.serve().await });

        tokio::time::sleep(KEEPALIVE_INTERVAL / 2).await;

        let requested_at = Instant::now();

        instructions
            .send(ConnectionMessage::PieceRequest(0))
            .await
            .unwrap();

        let mut interested_and_request = [0u8; 5 + 17];
        peer.read_exact(&mut interested_and_request).await.unwrap();

        let mut received = [0u8; 4];
        peer.read_exact(&mut received).await.unwrap();

        assert_eq!(received, [0, 0, 0, 0]);
        assert_eq!(requested_at.elapsed(), KEEPALIVE_INTERVAL);
    }

    fn two_pieces_of_two_blocks() -> PieceLayout {
        PieceLayout::new(32768, 65536)
    }

    fn frame(body: &[u8]) -> Vec<u8> {
        [&(body.len() as u32).to_be_bytes()[..], body].concat()
    }

    async fn next_event(manager: &mut mpsc::Receiver<ManagerMessage>) -> Option<ManagerMessage> {
        tokio::time::timeout(std::time::Duration::from_secs(2), manager.recv())
            .await
            .expect("the connection reported nothing")
    }

    async fn serving(
        layout: PieceLayout,
    ) -> (
        TcpStream,
        mpsc::Sender<ConnectionMessage>,
        mpsc::Receiver<ManagerMessage>,
    ) {
        let (mut connection, instructions, peer, manager_rx) = connection_with(layout).await;

        tokio::spawn(async move { connection.serve().await });

        (peer, instructions, manager_rx)
    }

    async fn assert_disconnects_on(bytes: Vec<u8>) {
        let (mut peer, _instructions, mut manager) = serving(ragged()).await;

        peer.write_all(&bytes).await.unwrap();

        let event = next_event(&mut manager).await;
        assert!(
            matches!(event, Some(ManagerMessage::Disconnected(_))),
            "{bytes:?} did not disconnect"
        );
    }

    async fn assert_block_survives(pieces_before: &[u32], interruption: ConnectionMessage) {
        let (mut peer, instructions, mut manager) = serving(two_pieces_of_two_blocks()).await;
        let mut expected_bytes = 5;
        for &piece in pieces_before {
            instructions
                .send(ConnectionMessage::PieceRequest(piece))
                .await
                .unwrap();
            expected_bytes += 2 * 17;
        }
        peer.read_exact(&mut vec![0; expected_bytes]).await.unwrap();

        let first = Messages::Piece(0, 0, vec![7; REQUEST_BLOCK_SIZE]).to_bytes();
        let (head, tail) = first.split_at(first.len() / 2);
        peer.write_all(head).await.unwrap();
        tokio::time::sleep(std::time::Duration::from_millis(50)).await;

        instructions.send(interruption).await.unwrap();
        peer.read_exact(&mut [0; 2 * 17]).await.unwrap();

        peer.write_all(tail).await.unwrap();
        peer.write_all(&Messages::Piece(0, 16384, vec![9; REQUEST_BLOCK_SIZE]).to_bytes())
            .await
            .unwrap();

        let Some(ManagerMessage::PieceRecieved(_, 0, data)) = next_event(&mut manager).await else {
            panic!("expected a completed piece");
        };
        assert!(data[..16384].iter().all(|byte| *byte == 7));
        assert!(data[16384..].iter().all(|byte| *byte == 9));
    }

    #[tokio::test]
    async fn a_block_interrupted_by_a_piece_request_arrives_intact() {
        assert_block_survives(&[0], ConnectionMessage::PieceRequest(1)).await;
    }

    #[tokio::test]
    async fn a_block_interrupted_by_a_cancel_arrives_intact() {
        assert_block_survives(&[0, 1], ConnectionMessage::Cancel(1)).await;
    }

    #[tokio::test]
    async fn a_piece_request_can_interleave_with_a_fragmented_have() {
        let have = Messages::Have(0).to_bytes();
        for split in [2, 6] {
            let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
            let address = listener.local_addr().unwrap();
            let stream = TcpStream::connect(address).await.unwrap();
            let (mut peer, _) = listener.accept().await.unwrap();
            peer.write_all(&have[..split]).await.unwrap();
            stream.readable().await.unwrap();
            let (mut connection, instructions, mut manager) =
                connection_over(PieceLayout::new(16384, 16384), stream);

            let mut serving = pin!(connection.serve());
            poll_fn(|context| {
                assert!(serving.as_mut().poll(context).is_pending());
                Poll::Ready(())
            })
            .await;

            let exchange = async {
                instructions
                    .send(ConnectionMessage::PieceRequest(0))
                    .await
                    .unwrap();
                let mut received = [0; 22];
                peer.read_exact(&mut received).await.unwrap();
                assert_eq!(requests_in(&received), [(0, 0, REQUEST_BLOCK_SIZE as u32)]);
                peer.write_all(&have[split..]).await.unwrap();
                peer.shutdown().await.unwrap();
            };

            tokio::time::timeout(std::time::Duration::from_secs(2), async {
                tokio::join!(serving, exchange);
            })
            .await
            .unwrap();

            let announcement = loop {
                let event = next_event(&mut manager).await;
                if !matches!(event, Some(ManagerMessage::QueueRunningLow)) {
                    break event;
                }
            };
            assert!(
                matches!(announcement, Some(ManagerMessage::PieceAvailable(_, 0))),
                "lost the peer frame split at byte {split}"
            );
            assert!(matches!(
                next_event(&mut manager).await,
                Some(ManagerMessage::Disconnected(_))
            ));
        }
    }

    #[tokio::test]
    async fn a_length_beyond_any_legitimate_frame_disconnects() {
        assert_disconnects_on((32 * 1024 + 1u32).to_be_bytes().to_vec()).await;
    }

    #[tokio::test]
    async fn a_malformed_payload_length_disconnects() {
        for body in [
            vec![0, 1],
            vec![4, 0, 0],
            vec![4, 0, 0, 0, 0, 0],
            vec![6, 0, 0, 0, 0],
            vec![7, 0, 0, 0, 0],
            vec![8; 14],
        ] {
            assert_disconnects_on(frame(&body)).await;
        }
    }

    #[tokio::test]
    async fn an_incomplete_frame_at_eof_is_rejected() {
        for mut wire in [&[0, 0][..], &[0, 0, 0, 5, 4]] {
            let error = FrameReader::new(1)
                .next_message(&mut wire)
                .await
                .unwrap_err();
            assert_eq!(error.kind(), std::io::ErrorKind::UnexpectedEof);
        }
    }

    #[tokio::test]
    async fn a_have_for_a_piece_the_torrent_lacks_disconnects_without_announcing_it() {
        assert_disconnects_on(Messages::Have(2).to_bytes()).await;
    }

    #[tokio::test]
    async fn the_read_buffer_never_grows_however_many_frames_pass_through_it() {
        let block = Messages::Piece(0, 0, vec![3; REQUEST_BLOCK_SIZE]).to_bytes();
        let wire = block.repeat(20);
        let mut stream = wire.as_slice();
        let mut frames = FrameReader::new(2);
        let capacity = frames.buffer.capacity();

        for _ in 0..20 {
            let message = frames.next_message(&mut stream).await.unwrap();
            assert!(matches!(message, Messages::Piece(0, 0, data) if data == block[13..]));
            assert_eq!(frames.buffer.capacity(), capacity);
        }
        assert!(frames.next_message(&mut stream).await.is_err());
    }

    #[tokio::test]
    async fn a_bitfield_larger_than_the_read_buffer_floor_is_still_accepted() {
        let piece_count = 1_000_000;
        let wire = Messages::Bitfield(vec![0xFF; 125_000]).to_bytes();
        let mut frames = FrameReader::new(piece_count);

        let message = frames.next_message(&mut wire.as_slice()).await.unwrap();

        assert!(matches!(message, Messages::Bitfield(bits) if bits.len() == 125_000));
    }

    #[tokio::test]
    async fn frames_arriving_in_one_write_are_all_handled() {
        let (mut peer, _instructions, mut manager) = serving(ragged()).await;

        peer.write_all(
            &[
                Messages::Bitfield(vec![0b1100_0000]).to_bytes(),
                Messages::Unchoke.to_bytes(),
            ]
            .concat(),
        )
        .await
        .unwrap();

        assert!(matches!(
            next_event(&mut manager).await,
            Some(ManagerMessage::BitfieldReceived(_, offered)) if offered.get_available_pieces() == [0, 1]
        ));
        assert!(matches!(
            next_event(&mut manager).await,
            Some(ManagerMessage::ChokeState(_, false))
        ));
    }

    #[tokio::test]
    async fn a_small_unknown_message_and_a_padded_bitfield_are_tolerated() {
        let (mut peer, _instructions, mut manager) = serving(ragged()).await;

        peer.write_all(&frame(&[vec![20], vec![1; 1000]].concat()))
            .await
            .unwrap();
        for byte in Messages::Bitfield(vec![0xFF; 3]).to_bytes() {
            peer.write_all(&[byte]).await.unwrap();
        }

        assert!(matches!(
            next_event(&mut manager).await,
            Some(ManagerMessage::BitfieldReceived(_, offered)) if offered.get_available_pieces() == [0, 1]
        ));
    }

    #[test]
    fn a_batch_of_requests_is_framed_message_by_message() {
        let requests = [
            Messages::Request(1, 0, 16384),
            Messages::Request(1, 16384, 16384),
        ];
        let batch = Messages::encode_all(requests);

        assert_eq!(batch.len(), 2 * 17);
        assert_eq!(requests_in(&batch), vec![(1, 0, 16384), (1, 16384, 16384)]);
    }

    #[tokio::test]
    async fn the_manager_is_told_once_that_the_queue_is_running_low() {
        let blocks = QUEUE_LOW_BLOCKS + 4;
        let length = (blocks * REQUEST_BLOCK_SIZE) as u64;
        let (mut peer, instructions, mut manager) = serving(PieceLayout::new(length, length)).await;
        instructions
            .send(ConnectionMessage::PieceRequest(0))
            .await
            .unwrap();
        peer.read_exact(&mut vec![0; 5 + MAX_OUTBOUND_REQUESTS * 17])
            .await
            .unwrap();

        for block in 0..6 {
            let begin = (block * REQUEST_BLOCK_SIZE) as u32;
            let message = Messages::Piece(0, begin, vec![1; REQUEST_BLOCK_SIZE]);
            peer.write_all(&message.to_bytes()).await.unwrap();
        }
        peer.write_all(&Messages::Unchoke.to_bytes()).await.unwrap();

        let events = [
            next_event(&mut manager).await,
            next_event(&mut manager).await,
        ];
        assert!(
            events
                .iter()
                .any(|event| matches!(event, Some(ManagerMessage::QueueRunningLow)))
        );
        assert!(
            events
                .iter()
                .any(|event| matches!(event, Some(ManagerMessage::ChokeState(_, false))))
        );
        assert!(manager.try_recv().is_err());
    }

    #[tokio::test]
    async fn a_piece_already_being_fetched_is_not_requested_twice() {
        let (mut peer, instructions, _manager) = serving(two_pieces_of_two_blocks()).await;
        for piece in [0, 0, 1] {
            instructions
                .send(ConnectionMessage::PieceRequest(piece))
                .await
                .unwrap();
        }

        let mut bytes = [0; 5 + 4 * 17];
        peer.read_exact(&mut bytes).await.unwrap();

        assert_eq!(
            requests_in(&bytes),
            vec![
                (0, 0, 16384),
                (0, 16384, 16384),
                (1, 0, 16384),
                (1, 16384, 16384)
            ]
        );
    }

    #[tokio::test]
    async fn a_piece_assigned_before_the_manager_learns_of_a_choke_is_not_requested() {
        let (mut peer, instructions, mut manager) = serving(two_pieces_of_two_blocks()).await;
        peer.write_all(&Messages::Choke.to_bytes()).await.unwrap();
        assert!(matches!(
            next_event(&mut manager).await,
            Some(ManagerMessage::ChokeState(_, true))
        ));
        instructions
            .send(ConnectionMessage::PieceRequest(0))
            .await
            .unwrap();
        tokio::time::sleep(std::time::Duration::from_millis(50)).await;
        peer.write_all(&Messages::Unchoke.to_bytes()).await.unwrap();
        next_event(&mut manager).await;
        instructions
            .send(ConnectionMessage::PieceRequest(1))
            .await
            .unwrap();

        let mut bytes = [0; 5 + 2 * 17];
        peer.read_exact(&mut bytes).await.unwrap();

        assert_eq!(requests_in(&bytes), vec![(1, 0, 16384), (1, 16384, 16384)]);
    }

    const PIPE_CAPACITY: usize = 256 * 1024;

    fn seconds(count: u64) -> std::time::Duration {
        std::time::Duration::from_secs(count)
    }

    fn serve_over<S>(
        layout: PieceLayout,
        stream: S,
    ) -> (
        mpsc::Sender<ConnectionMessage>,
        mpsc::Receiver<ManagerMessage>,
    )
    where
        S: AsyncRead + AsyncWrite + Unpin + Send + 'static,
    {
        let (mut connection, instructions, manager_rx) = connection_over(layout, stream);

        tokio::spawn(async move { connection.serve().await });

        (instructions, manager_rx)
    }

    async fn assert_disconnected_once_after(
        manager: &mut mpsc::Receiver<ManagerMessage>,
        since: Instant,
        expected: std::time::Duration,
    ) {
        tokio::time::timeout(seconds(3600), async {
            while !matches!(manager.recv().await, Some(ManagerMessage::Disconnected(_))) {}
        })
        .await
        .expect("the connection was never reported as disconnected");

        assert_eq!(since.elapsed(), expected);
        assert!(manager.recv().await.is_none());
    }

    fn fill_manager_queue<S>(connection: &Connection<S>) {
        while connection
            .tx
            .try_send(ManagerMessage::PeersDiscovered(vec![]))
            .is_ok()
        {}
    }

    async fn completed_piece(manager: &mut mpsc::Receiver<ManagerMessage>) -> u32 {
        tokio::time::timeout(seconds(3600), async {
            loop {
                match manager.recv().await {
                    Some(ManagerMessage::PieceRecieved(_, index, _)) => break index,
                    Some(ManagerMessage::Disconnected(_)) | None => panic!("disconnected"),
                    Some(_) => {}
                }
            }
        })
        .await
        .expect("no piece arrived")
    }

    async fn send_piece(peer: &mut (impl AsyncWrite + Unpin), index: u32) {
        for begin in [0, REQUEST_BLOCK_SIZE as u32] {
            let block = Messages::Piece(index, begin, vec![7; REQUEST_BLOCK_SIZE]);
            peer.write_all(&block.to_bytes()).await.unwrap();
        }
    }

    #[tokio::test(start_paused = true)]
    async fn dropping_the_handle_closes_the_socket_without_reporting_a_disconnect() {
        let (stream, mut peer) = tokio::io::duplex(PIPE_CAPACITY);
        let opened_at = Instant::now();
        let (instructions, mut manager) = serve_over(ragged(), stream);

        drop(instructions);

        assert_eq!(peer.read(&mut [0; 1]).await.unwrap(), 0);
        assert!(manager.recv().await.is_none());
        assert_eq!(opened_at.elapsed(), std::time::Duration::ZERO);
    }

    #[tokio::test(start_paused = true)]
    async fn a_dropped_handle_keeps_a_later_socket_failure_to_itself() {
        let (stream, peer) = tokio::io::duplex(1);
        let (instructions, mut manager) = serve_over(ragged(), stream);
        instructions
            .send(ConnectionMessage::PieceRequest(0))
            .await
            .unwrap();
        tokio::time::sleep(seconds(1)).await;

        drop(instructions);
        drop(peer);

        assert!(manager.recv().await.is_none());
    }

    #[tokio::test(start_paused = true)]
    async fn a_silent_peer_is_disconnected_after_the_inactivity_timeout() {
        let (stream, _peer) = tokio::io::duplex(PIPE_CAPACITY);
        let opened_at = Instant::now();
        let (_instructions, mut manager) = serve_over(ragged(), stream);

        assert_disconnected_once_after(&mut manager, opened_at, PEER_INACTIVITY_TIMEOUT).await;
    }

    #[tokio::test(start_paused = true)]
    async fn keep_alives_every_two_minutes_hold_a_connection_open() {
        let (stream, mut peer) = tokio::io::duplex(PIPE_CAPACITY);
        let (_instructions, mut manager) = serve_over(ragged(), stream);
        let mut last_sent = Instant::now();

        for _ in 0..6 {
            tokio::time::sleep(seconds(120)).await;
            peer.write_all(&Messages::KeepAlive.to_bytes())
                .await
                .unwrap();
            last_sent = Instant::now();
            assert!(manager.try_recv().is_err());
        }

        assert_disconnected_once_after(&mut manager, last_sent, PEER_INACTIVITY_TIMEOUT).await;
    }

    #[tokio::test(start_paused = true)]
    async fn an_unknown_message_counts_as_activity() {
        let (stream, mut peer) = tokio::io::duplex(PIPE_CAPACITY);
        let (_instructions, mut manager) = serve_over(ragged(), stream);

        tokio::time::sleep(seconds(140)).await;
        peer.write_all(&frame(&[42, 1, 2, 3])).await.unwrap();
        let sent_at = Instant::now();

        assert_disconnected_once_after(&mut manager, sent_at, PEER_INACTIVITY_TIMEOUT).await;
    }

    #[tokio::test(start_paused = true)]
    async fn a_failed_write_disconnects_a_peer_that_can_still_be_read() {
        let have = Some(Messages::Have(0).to_bytes());
        let request = Some(ConnectionMessage::PieceRequest(0));
        let cases = [
            (have, None, std::time::Duration::ZERO),
            (None, request, std::time::Duration::ZERO),
            (None, None, KEEPALIVE_INTERVAL),
        ];

        for (incoming, instruction, expected) in cases {
            let (reader, mut peer) = tokio::io::duplex(PIPE_CAPACITY);
            let (writer, unreachable) = tokio::io::duplex(PIPE_CAPACITY);
            drop(unreachable);
            let opened_at = Instant::now();
            let (instructions, mut manager) = serve_over(ragged(), tokio::io::join(reader, writer));

            if let Some(bytes) = incoming {
                peer.write_all(&bytes).await.unwrap();
            }
            if let Some(instruction) = instruction {
                instructions.send(instruction).await.unwrap();
            }

            assert_disconnected_once_after(&mut manager, opened_at, expected).await;
        }
    }

    #[tokio::test(start_paused = true)]
    async fn a_write_that_never_completes_disconnects() {
        let (reader, mut peer) = tokio::io::duplex(PIPE_CAPACITY);
        let (writer, _never_read) = tokio::io::duplex(1);
        let opened_at = Instant::now();
        let (_instructions, mut manager) = serve_over(ragged(), tokio::io::join(reader, writer));
        tokio::spawn(async move {
            loop {
                tokio::time::sleep(seconds(20)).await;
                if peer
                    .write_all(&Messages::KeepAlive.to_bytes())
                    .await
                    .is_err()
                {
                    break;
                }
            }
        });

        assert_disconnected_once_after(
            &mut manager,
            opened_at,
            KEEPALIVE_INTERVAL + PEER_INACTIVITY_TIMEOUT,
        )
        .await;
    }

    #[tokio::test(start_paused = true)]
    async fn data_waiting_behind_a_slow_write_is_read_before_an_expired_timer() {
        const REQUESTS: usize = 5 + 2 * 17;
        let (reader, mut to_us) = tokio::io::duplex(PIPE_CAPACITY);
        let (writer, mut from_us) = tokio::io::duplex(REQUESTS);
        let (instructions, mut manager) = serve_over(ragged(), tokio::io::join(reader, writer));
        instructions
            .send(ConnectionMessage::PieceRequest(0))
            .await
            .unwrap();

        tokio::time::sleep(KEEPALIVE_INTERVAL + seconds(1)).await;
        send_piece(&mut to_us, 0).await;
        tokio::time::sleep(BLOCK_IDLE_TIMEOUT).await;
        from_us.read_exact(&mut [0; REQUESTS + 4]).await.unwrap();

        assert_eq!(completed_piece(&mut manager).await, 0);
    }

    #[tokio::test(start_paused = true)]
    async fn data_waiting_behind_a_busy_manager_is_read_before_any_timeout() {
        let (stream, mut peer) = tokio::io::duplex(PIPE_CAPACITY);
        let (mut connection, instructions, mut manager) =
            connection_over(two_pieces_of_two_blocks(), stream);
        fill_manager_queue(&connection);
        tokio::spawn(async move { connection.serve().await });
        for piece in [0, 1] {
            instructions
                .send(ConnectionMessage::PieceRequest(piece))
                .await
                .unwrap();
        }
        peer.read_exact(&mut [0; 5 + 4 * 17]).await.unwrap();

        send_piece(&mut peer, 0).await;
        tokio::time::sleep(seconds(1)).await;
        send_piece(&mut peer, 1).await;
        tokio::time::sleep(PEER_INACTIVITY_TIMEOUT * 2).await;

        assert_eq!(completed_piece(&mut manager).await, 0);
        assert_eq!(completed_piece(&mut manager).await, 1);
    }

    #[tokio::test(start_paused = true)]
    async fn a_busy_manager_leaves_the_peer_a_fresh_window() {
        let (stream, mut peer) = tokio::io::duplex(PIPE_CAPACITY);
        let (mut connection, instructions, mut manager) =
            connection_over(two_pieces_of_two_blocks(), stream);
        fill_manager_queue(&connection);
        tokio::spawn(async move { connection.serve().await });
        instructions
            .send(ConnectionMessage::PieceRequest(0))
            .await
            .unwrap();
        peer.read_exact(&mut [0; 5 + 2 * 17]).await.unwrap();
        peer.write_all(&Messages::Unchoke.to_bytes()).await.unwrap();

        tokio::time::sleep(PEER_INACTIVITY_TIMEOUT * 2).await;
        while !matches!(manager.recv().await, Some(ManagerMessage::ChokeState(..))) {}
        tokio::time::sleep(BLOCK_IDLE_TIMEOUT - seconds(1)).await;
        send_piece(&mut peer, 0).await;

        assert_eq!(completed_piece(&mut manager).await, 0);
    }

    #[tokio::test(start_paused = true)]
    async fn a_busy_manager_only_extends_the_deadline_by_the_time_it_took() {
        let (stream, mut peer) = tokio::io::duplex(PIPE_CAPACITY);
        let (mut connection, instructions, mut manager) = connection_over(ragged(), stream);
        fill_manager_queue(&connection);
        tokio::spawn(async move { connection.serve().await });
        let requested_at = Instant::now();
        instructions
            .send(ConnectionMessage::PieceRequest(0))
            .await
            .unwrap();
        peer.read_exact(&mut [0; 5 + 2 * 17]).await.unwrap();

        tokio::time::sleep(BLOCK_IDLE_TIMEOUT - seconds(10)).await;
        peer.write_all(&Messages::Have(0).to_bytes()).await.unwrap();
        tokio::time::sleep(seconds(5)).await;

        assert_disconnected_once_after(&mut manager, requested_at, BLOCK_IDLE_TIMEOUT + seconds(5))
            .await;
    }

    struct Chatter {
        hangs_up_at: Instant,
    }

    impl AsyncRead for Chatter {
        fn poll_read(
            self: Pin<&mut Self>,
            context: &mut Context<'_>,
            buffer: &mut ReadBuf<'_>,
        ) -> Poll<std::io::Result<()>> {
            let _ = pin!(tokio::time::advance(seconds(1))).poll(context);

            if Instant::now() < self.hangs_up_at {
                buffer.put_slice(&Messages::keepalive().to_bytes());
            }

            Poll::Ready(Ok(()))
        }
    }

    impl AsyncWrite for Chatter {
        fn poll_write(
            self: Pin<&mut Self>,
            _: &mut Context<'_>,
            buffer: &[u8],
        ) -> Poll<std::io::Result<usize>> {
            Poll::Ready(Ok(buffer.len()))
        }

        fn poll_flush(self: Pin<&mut Self>, _: &mut Context<'_>) -> Poll<std::io::Result<()>> {
            Poll::Ready(Ok(()))
        }

        fn poll_shutdown(self: Pin<&mut Self>, _: &mut Context<'_>) -> Poll<std::io::Result<()>> {
            Poll::Ready(Ok(()))
        }
    }

    #[tokio::test(start_paused = true)]
    async fn a_peer_that_never_stops_talking_still_has_to_deliver() {
        let requested_at = Instant::now();
        let (instructions, mut manager) = serve_over(
            ragged(),
            Chatter {
                hangs_up_at: requested_at + seconds(600),
            },
        );
        instructions
            .send(ConnectionMessage::PieceRequest(0))
            .await
            .unwrap();

        assert_disconnected_once_after(
            &mut manager,
            requested_at,
            BLOCK_IDLE_TIMEOUT + BLOCK_IDLE_GRACE + seconds(1),
        )
        .await;
    }

    struct Deaf(Chatter);

    impl AsyncRead for Deaf {
        fn poll_read(
            mut self: Pin<&mut Self>,
            context: &mut Context<'_>,
            buffer: &mut ReadBuf<'_>,
        ) -> Poll<std::io::Result<()>> {
            Pin::new(&mut self.0).poll_read(context, buffer)
        }
    }

    impl AsyncWrite for Deaf {
        fn poll_write(
            self: Pin<&mut Self>,
            _: &mut Context<'_>,
            _: &[u8],
        ) -> Poll<std::io::Result<usize>> {
            Poll::Pending
        }

        fn poll_flush(self: Pin<&mut Self>, _: &mut Context<'_>) -> Poll<std::io::Result<()>> {
            Poll::Ready(Ok(()))
        }

        fn poll_shutdown(self: Pin<&mut Self>, _: &mut Context<'_>) -> Poll<std::io::Result<()>> {
            Poll::Ready(Ok(()))
        }
    }

    #[tokio::test(start_paused = true)]
    async fn a_peer_that_never_stops_talking_cannot_hide_a_stalled_write() {
        let started_at = Instant::now();
        let (instructions, mut manager) = serve_over(
            ragged(),
            Deaf(Chatter {
                hangs_up_at: started_at + seconds(600),
            }),
        );
        instructions
            .send(ConnectionMessage::PieceRequest(0))
            .await
            .unwrap();

        assert_disconnected_once_after(&mut manager, started_at, PEER_INACTIVITY_TIMEOUT).await;
    }

    #[tokio::test(start_paused = true)]
    async fn announcements_do_not_save_a_peer_that_owes_blocks() {
        let (stream, mut peer) = tokio::io::duplex(PIPE_CAPACITY);
        let (instructions, mut manager) = serve_over(ragged(), stream);
        let requested_at = Instant::now();
        instructions
            .send(ConnectionMessage::PieceRequest(0))
            .await
            .unwrap();
        peer.read_exact(&mut [0; 5 + 2 * 17]).await.unwrap();

        for _ in 0..4 {
            tokio::time::sleep(seconds(20)).await;
            peer.write_all(&Messages::Have(0).to_bytes()).await.unwrap();
        }

        assert_disconnected_once_after(&mut manager, requested_at, BLOCK_IDLE_TIMEOUT).await;
    }

    #[tokio::test(start_paused = true)]
    async fn the_block_clock_starts_when_the_requests_have_been_written() {
        let (reader, mut to_us) = tokio::io::duplex(PIPE_CAPACITY);
        let (writer, mut from_us) = tokio::io::duplex(1);
        let (instructions, mut manager) = serve_over(ragged(), tokio::io::join(reader, writer));
        instructions
            .send(ConnectionMessage::PieceRequest(0))
            .await
            .unwrap();

        tokio::time::sleep(seconds(100)).await;
        to_us
            .write_all(&Messages::KeepAlive.to_bytes())
            .await
            .unwrap();
        from_us.read_exact(&mut [0; 5 + 2 * 17]).await.unwrap();
        let written_at = Instant::now();

        assert_disconnected_once_after(&mut manager, written_at, BLOCK_IDLE_TIMEOUT).await;
    }

    #[tokio::test]
    async fn a_block_answering_a_half_written_batch_is_accepted() {
        let (reader, mut to_us) = tokio::io::duplex(PIPE_CAPACITY);
        let (writer, mut from_us) = tokio::io::duplex(5 + 17);
        let (instructions, mut manager) = serve_over(ragged(), tokio::io::join(reader, writer));
        instructions
            .send(ConnectionMessage::PieceRequest(0))
            .await
            .unwrap();
        tokio::time::sleep(std::time::Duration::from_millis(20)).await;

        send_piece(&mut to_us, 0).await;

        assert_eq!(completed_piece(&mut manager).await, 0);
        from_us.read_exact(&mut [0; 5 + 17]).await.unwrap();
    }

    #[tokio::test(start_paused = true)]
    async fn blocks_keep_arriving_while_our_output_is_stuck() {
        let (reader, mut to_us) = tokio::io::duplex(PIPE_CAPACITY);
        let (writer, _never_read) = tokio::io::duplex(5 + 2 * 17);
        let (instructions, mut manager) =
            serve_over(two_pieces_of_two_blocks(), tokio::io::join(reader, writer));
        for piece in [0, 1] {
            instructions
                .send(ConnectionMessage::PieceRequest(piece))
                .await
                .unwrap();
        }
        tokio::time::sleep(seconds(1)).await;

        send_piece(&mut to_us, 0).await;

        assert_eq!(completed_piece(&mut manager).await, 0);
    }

    #[tokio::test(start_paused = true)]
    async fn output_keeps_flowing_while_the_manager_is_busy() {
        let (stream, mut peer) = tokio::io::duplex(5);
        let (mut connection, instructions, mut manager) = connection_over(ragged(), stream);
        fill_manager_queue(&connection);
        tokio::spawn(async move { connection.serve().await });
        instructions
            .send(ConnectionMessage::PieceRequest(0))
            .await
            .unwrap();
        peer.read_exact(&mut [0; 5]).await.unwrap();
        peer.write_all(&Messages::Unchoke.to_bytes()).await.unwrap();

        peer.read_exact(&mut [0; 2 * 17]).await.unwrap();

        while !matches!(manager.recv().await, Some(ManagerMessage::ChokeState(..))) {}
    }

    #[tokio::test(start_paused = true)]
    async fn a_talkative_peer_that_never_reads_still_times_out() {
        let (reader, mut to_us) = tokio::io::duplex(8);
        let (writer, _never_read) = tokio::io::duplex(1);
        let opened_at = Instant::now();
        let (instructions, mut manager) = serve_over(ragged(), tokio::io::join(reader, writer));
        instructions
            .send(ConnectionMessage::PieceRequest(0))
            .await
            .unwrap();
        tokio::spawn(async move {
            loop {
                tokio::time::sleep(seconds(1)).await;
                if to_us
                    .write_all(&Messages::Interested.to_bytes())
                    .await
                    .is_err()
                {
                    break;
                }
            }
        });

        assert_disconnected_once_after(&mut manager, opened_at, PEER_INACTIVITY_TIMEOUT).await;
    }

    #[test]
    fn a_request_that_was_never_written_is_withdrawn_rather_than_cancelled() {
        let request = BlockRequest {
            index: 0,
            begin: 0,
            length: 1,
        };
        let mut outbox = Outbox::new();
        outbox.queue(Messages::request(request));

        assert!(outbox.withdraw(request));
        assert!(!outbox.withdraw(request));
        assert!(outbox.is_idle());
    }

    #[test]
    fn a_partly_written_frame_is_finished_before_anything_queued_later() {
        let mut outbox = Outbox::new();
        outbox.queue(Messages::Have(1));
        let mut wire = outbox.unsent()[..3].to_vec();
        assert_eq!(outbox.advance(3), None);

        outbox.queue(Messages::Interested);
        while !outbox.is_idle() {
            let unsent = outbox.unsent().to_vec();
            wire.extend_from_slice(&unsent);
            outbox.advance(unsent.len());
        }

        assert_eq!(
            wire,
            Messages::encode_all([Messages::Have(1), Messages::Interested])
        );
    }

    fn content(offset: u64, length: usize) -> Vec<u8> {
        (0..length)
            .map(|position| ((offset + position as u64) % 251) as u8)
            .collect()
    }

    fn patterned(layout: PieceLayout) -> BlockReader {
        Arc::new(move |index, begin, length| {
            Ok(content(
                layout.offset(index) + u64::from(begin),
                length as usize,
            ))
        })
    }

    fn gated(reader: BlockReader) -> (std::sync::mpsc::Sender<()>, BlockReader) {
        let (gate, passes) = std::sync::mpsc::channel::<()>();
        let passes = std::sync::Mutex::new(passes);
        let reader: BlockReader = Arc::new(move |index, begin, length| {
            let _ = passes.lock().unwrap().recv();
            reader(index, begin, length)
        });

        (gate, reader)
    }

    struct Served<P = tokio::io::DuplexStream> {
        peer: P,
        frames: FrameReader,
        layout: PieceLayout,
        instructions: mpsc::Sender<ConnectionMessage>,
        manager: mpsc::Receiver<ManagerMessage>,
        have: watch::Sender<Bitfield>,
        unchoke: watch::Sender<bool>,
        uploaded: Arc<AtomicU64>,
    }

    fn served_over<S>(
        layout: PieceLayout,
        stream: S,
        peer: tokio::io::DuplexStream,
        held: &[u32],
        read_block: BlockReader,
    ) -> Served
    where
        S: AsyncRead + AsyncWrite + Unpin + Send + 'static,
    {
        let mut pieces = Bitfield::new(layout.piece_count());
        held.iter().for_each(|&index| {
            pieces.insert(index);
        });
        let have = watch::Sender::new(pieces);
        let (unchoke, unchoked) = watch::channel(false);
        let (tx, manager) = mpsc::channel(32);
        let (instructions, rx) = mpsc::channel(32);
        let share = Share {
            have: have.subscribe(),
            read_block,
        };
        let address = Peer::from(std::net::SocketAddr::from(([127, 0, 0, 1], 6881)));
        let mut connection = Connection::over(address, stream, layout, tx, rx, share, unchoked);
        let uploaded = connection.uploaded.clone();

        tokio::spawn(async move { connection.serve().await });

        Served {
            peer,
            frames: FrameReader::new(layout.piece_count()),
            layout,
            instructions,
            manager,
            have,
            unchoke,
            uploaded,
        }
    }

    fn served(layout: PieceLayout, held: &[u32], read_block: BlockReader) -> Served {
        let (stream, peer) = tokio::io::duplex(PIPE_CAPACITY);

        served_over(layout, stream, peer, held, read_block)
    }

    impl Served {
        async fn send(&mut self, message: Messages) {
            self.peer.write_all(&message.to_bytes()).await.unwrap();
        }

        async fn receive(&mut self) -> Messages {
            tokio::time::timeout(seconds(5), self.frames.next_message(&mut self.peer))
                .await
                .expect("nothing was sent")
                .unwrap()
        }

        async fn expect_quiet(&mut self) {
            let next = tokio::time::timeout(
                std::time::Duration::from_millis(100),
                self.frames.next_message(&mut self.peer),
            )
            .await;

            assert!(next.is_err(), "unexpected {next:?}");
        }

        async fn settle(&self) {
            tokio::time::sleep(std::time::Duration::from_millis(50)).await;
        }

        async fn unchoked(mut self) -> Self {
            assert!(matches!(self.receive().await, Messages::Bitfield(_)));
            self.unchoke.send_replace(true);
            assert_eq!(self.receive().await, Messages::Unchoke);
            self
        }

        async fn request(&mut self, index: u32, begin: u32, length: u32) {
            self.send(Messages::Request(index, begin, length)).await;
        }

        async fn expect_block(&mut self, index: u32, begin: u32, length: u32) {
            let offset = self.layout.offset(index) + u64::from(begin);

            assert_eq!(
                self.receive().await,
                Messages::Piece(index, begin, content(offset, length as usize))
            );
        }

        async fn expect_disconnect(&mut self) {
            while !matches!(
                next_event(&mut self.manager).await,
                Some(ManagerMessage::Disconnected(_))
            ) {}
        }
    }

    const BLOCK: u32 = REQUEST_BLOCK_SIZE as u32;

    #[tokio::test]
    async fn our_bitfield_is_the_first_message_and_new_pieces_follow_as_haves() {
        let layout = two_pieces_of_two_blocks();
        let mut seed = served(layout, &[1], patterned(layout));
        seed.instructions
            .send(ConnectionMessage::PieceRequest(0))
            .await
            .unwrap();

        assert_eq!(seed.receive().await, Messages::Bitfield(vec![0b0100_0000]));
        assert_eq!(seed.receive().await, Messages::Interested);
        assert_eq!(seed.receive().await, Messages::Request(0, 0, BLOCK));
        assert_eq!(seed.receive().await, Messages::Request(0, BLOCK, BLOCK));

        seed.have.send_modify(|have| have.set_downloaded(0));

        assert_eq!(seed.receive().await, Messages::Have(0));
        assert_eq!(seed.receive().await, Messages::NotInterested);
        seed.expect_quiet().await;
    }

    #[tokio::test]
    async fn every_stored_piece_is_announced_even_when_they_arrive_together() {
        let layout = PieceLayout::new(16, 16 * 20);
        let mut seed = served(layout, &[], patterned(layout));
        seed.settle().await;

        for index in [3, 4, 19] {
            seed.have.send_modify(|have| have.set_downloaded(index));
        }

        for index in [3, 4, 19] {
            assert_eq!(seed.receive().await, Messages::Have(index));
        }
        seed.expect_quiet().await;
    }

    #[tokio::test]
    async fn interest_is_only_declared_in_a_peer_that_has_something_we_lack() {
        let layout = two_pieces_of_two_blocks();
        let mut seed = served(layout, &[0], patterned(layout));
        assert!(matches!(seed.receive().await, Messages::Bitfield(_)));

        seed.send(Messages::Bitfield(vec![0b1000_0000])).await;
        seed.send(Messages::Have(0)).await;
        seed.expect_quiet().await;

        seed.send(Messages::Have(1)).await;
        assert_eq!(seed.receive().await, Messages::Interested);
    }

    #[tokio::test]
    async fn the_peers_interest_is_reported_only_when_it_changes() {
        let layout = ragged();
        let mut seed = served(layout, &[], patterned(layout));
        for message in [
            Messages::NotInterested,
            Messages::Interested,
            Messages::Interested,
            Messages::NotInterested,
            Messages::Have(0),
        ] {
            seed.send(message).await;
        }

        for expected in [true, false] {
            assert!(matches!(
                next_event(&mut seed.manager).await,
                Some(ManagerMessage::InterestChanged(_, interested)) if interested == expected
            ));
        }
        assert!(matches!(
            next_event(&mut seed.manager).await,
            Some(ManagerMessage::PieceAvailable(_, 0))
        ));
    }

    #[tokio::test]
    async fn a_requested_block_is_served_and_counted_as_uploaded() {
        let layout = ragged();
        let mut seed = served(layout, &[0, 1], patterned(layout)).unchoked().await;

        seed.request(0, BLOCK, BLOCK).await;
        seed.expect_block(0, BLOCK, BLOCK).await;
        seed.request(1, 100, 1000).await;
        seed.expect_block(1, 100, 1000).await;
        seed.settle().await;

        assert_eq!(
            seed.uploaded.load(Ordering::Relaxed),
            u64::from(BLOCK) + 1000
        );
    }

    #[tokio::test]
    async fn blocks_across_files_and_from_the_short_final_piece_are_served_from_storage() {
        let info = crate::protocol::torrent_file::tests::parse_info(
            b"d5:filesld6:lengthi3e4:pathl1:aeed6:lengthi0e4:pathl5:emptyeed6:lengthi4e4:pathl1:beee4:name4:root12:piece lengthi5e6:pieces40:aaaaaaaaaaaaaaaaaaaabbbbbbbbbbbbbbbbbbbbe",
        )
        .unwrap();
        let dir = tempfile::tempdir().unwrap();
        let storage = crate::protocol::storage::Storage::create(dir.path(), &info).unwrap();
        storage.write_piece(0, &content(0, 5)).unwrap();
        storage.write_piece(1, &content(5, 2)).unwrap();
        let layout = PieceLayout::new(5, 7);
        let read_block: BlockReader =
            Arc::new(move |index, begin, length| storage.read_block(index, begin, length));
        let mut seed = served(layout, &[0, 1], read_block).unchoked().await;

        seed.request(0, 1, 4).await;
        seed.expect_block(0, 1, 4).await;
        seed.request(1, 0, 2).await;
        seed.expect_block(1, 0, 2).await;
    }

    #[tokio::test]
    async fn a_structurally_invalid_request_disconnects_even_while_choked() {
        let layout = ragged();
        let invalid = [
            (2, 0, 1),
            (u32::MAX, 0, 1),
            (0, 0, 0),
            (0, 0, BLOCK + 1),
            (0, BLOCK + 1, BLOCK),
            (1, 0, 8193),
            (1, 8192, 1),
            (0, u32::MAX, BLOCK),
        ];

        for (held, unchoke) in [(&[0, 1][..], true), (&[][..], false)] {
            for (index, begin, length) in invalid {
                let mut seed = served(layout, held, patterned(layout));
                if unchoke {
                    seed = seed.unchoked().await;
                }

                seed.request(index, begin, length).await;

                seed.expect_disconnect().await;
                assert_eq!(seed.uploaded.load(Ordering::Relaxed), 0);
            }
        }
    }

    #[tokio::test]
    async fn requests_while_choked_or_for_missing_pieces_are_ignored() {
        let layout = two_pieces_of_two_blocks();
        let mut seed = served(layout, &[0], patterned(layout));
        assert!(matches!(seed.receive().await, Messages::Bitfield(_)));

        seed.request(0, 0, BLOCK).await;
        seed.settle().await;
        seed.unchoke.send_replace(true);
        assert_eq!(seed.receive().await, Messages::Unchoke);
        seed.request(1, 0, BLOCK).await;
        seed.expect_quiet().await;

        seed.request(0, 0, BLOCK).await;
        seed.expect_block(0, 0, BLOCK).await;
    }

    #[tokio::test]
    async fn a_cancel_removes_both_a_loading_and_a_queued_block() {
        let layout = two_pieces_of_two_blocks();
        let (gate, reader) = gated(patterned(layout));
        let mut seed = served(layout, &[0, 1], reader).unchoked().await;
        seed.request(0, 0, BLOCK).await;
        seed.request(0, BLOCK, BLOCK).await;
        seed.request(1, 0, BLOCK).await;
        seed.send(Messages::Cancel(0, 0, BLOCK)).await;
        seed.send(Messages::Cancel(1, 0, BLOCK)).await;
        seed.settle().await;

        drop(gate);

        seed.expect_block(0, BLOCK, BLOCK).await;
        seed.expect_quiet().await;
        assert_eq!(seed.uploaded.load(Ordering::Relaxed), u64::from(BLOCK));
    }

    #[tokio::test]
    async fn choking_drops_every_block_that_has_not_started() {
        let layout = two_pieces_of_two_blocks();
        let (gate, reader) = gated(patterned(layout));
        let mut seed = served(layout, &[0, 1], reader).unchoked().await;
        seed.request(0, 0, BLOCK).await;
        seed.request(0, BLOCK, BLOCK).await;
        seed.settle().await;

        seed.unchoke.send_replace(false);
        assert_eq!(seed.receive().await, Messages::Choke);
        drop(gate);
        seed.expect_quiet().await;

        seed.unchoke.send_replace(true);
        assert_eq!(seed.receive().await, Messages::Unchoke);
        seed.expect_quiet().await;
        seed.request(1, 0, BLOCK).await;
        seed.expect_block(1, 0, BLOCK).await;
    }

    #[tokio::test]
    async fn a_block_partly_written_is_finished_before_the_choke() {
        let layout = two_pieces_of_two_blocks();
        let (stream, peer) = tokio::io::duplex(64);
        let mut seed = served_over(layout, stream, peer, &[0], patterned(layout))
            .unchoked()
            .await;
        seed.request(0, 0, BLOCK).await;
        let mut start = [0; LENGTH_PREFIX + PIECE_FRAME_OVERHEAD];
        seed.peer.read_exact(&mut start).await.unwrap();
        seed.frames.buffer.extend_from_slice(&start);

        seed.unchoke.send_replace(false);

        seed.expect_block(0, 0, BLOCK).await;
        assert_eq!(seed.receive().await, Messages::Choke);
    }

    #[tokio::test]
    async fn repeated_requests_are_queued_once_and_the_queue_is_bounded() {
        let layout = PieceLayout::new(1024, 1024);
        let (gate, reader) = gated(patterned(layout));
        let mut seed = served(layout, &[0], reader).unchoked().await;

        for begin in 0..MAX_QUEUED_UPLOADS as u32 + 50 {
            seed.request(0, begin, 1).await;
            seed.request(0, begin, 1).await;
        }
        seed.settle().await;
        drop(gate);

        for begin in 0..=MAX_QUEUED_UPLOADS as u32 {
            seed.expect_block(0, begin, 1).await;
        }
        seed.expect_quiet().await;
    }

    #[tokio::test]
    async fn a_failed_disk_read_drops_the_connection() {
        let failing: BlockReader = Arc::new(|_, _, _| Err(std::io::Error::other("disk gone")));
        let mut seed = served(ragged(), &[0], failing).unchoked().await;

        seed.request(0, 0, BLOCK).await;

        seed.expect_disconnect().await;
    }

    #[tokio::test]
    async fn a_peer_that_stops_reading_our_upload_does_not_stall_our_download() {
        let layout = two_pieces_of_two_blocks();
        let (stream, peer) = tokio::io::duplex(512);
        let mut seed = served_over(layout, stream, peer, &[0], patterned(layout))
            .unchoked()
            .await;
        seed.instructions
            .send(ConnectionMessage::PieceRequest(1))
            .await
            .unwrap();
        assert_eq!(seed.receive().await, Messages::Interested);
        assert_eq!(seed.receive().await, Messages::Request(1, 0, BLOCK));
        assert_eq!(seed.receive().await, Messages::Request(1, BLOCK, BLOCK));

        seed.request(0, 0, BLOCK).await;
        seed.request(0, BLOCK, BLOCK).await;
        seed.settle().await;
        send_piece(&mut seed.peer, 1).await;

        assert_eq!(completed_piece(&mut seed.manager).await, 1);
        assert_eq!(seed.uploaded.load(Ordering::Relaxed), 0);
    }

    #[tokio::test]
    async fn uploading_continues_while_the_peer_never_stops_talking() {
        let layout = two_pieces_of_two_blocks();
        let (stream, peer) = tokio::io::duplex(1024);
        let mut seed = served_over(layout, stream, peer, &[0], patterned(layout))
            .unchoked()
            .await;
        let flood = Messages::KeepAlive.to_bytes().repeat(256);
        seed.request(0, 0, BLOCK).await;
        seed.request(0, BLOCK, BLOCK).await;
        let (mut from_us, mut to_us) = tokio::io::split(seed.peer);
        let talking = tokio::spawn(async move { while to_us.write_all(&flood).await.is_ok() {} });

        for begin in [0, BLOCK] {
            let message = tokio::time::timeout(seconds(5), seed.frames.next_message(&mut from_us))
                .await
                .expect("talk starved our upload")
                .unwrap();
            assert!(matches!(message, Messages::Piece(0, sent, _) if sent == begin));
        }
        talking.abort();
    }

    fn drain(outbox: &mut Outbox) -> (Vec<u8>, Vec<Finished>) {
        let mut wire = Vec::new();
        let mut finished = Vec::new();

        while !outbox.is_idle() {
            let unsent = outbox.unsent().to_vec();
            wire.extend_from_slice(&unsent);
            finished.extend(outbox.advance(unsent.len()));
        }

        (wire, finished)
    }

    #[test]
    fn only_a_block_that_has_not_started_can_be_dropped() {
        let request = BlockRequest {
            index: 0,
            begin: 0,
            length: 4,
        };
        let mut outbox = Outbox::new();

        outbox.load(request, vec![9; 4]);
        outbox.drop_unstarted_block(|loaded| loaded != request);
        assert!(outbox.holds(request));
        outbox.drop_unstarted_block(|loaded| loaded == request);
        assert!(outbox.is_idle());

        outbox.load(request, vec![9; 4]);
        let mut wire = outbox.unsent()[..1].to_vec();
        outbox.advance(1);
        outbox.drop_unstarted_block(|loaded| loaded == request);
        wire.extend(drain(&mut outbox).0);

        assert_eq!(wire, Messages::Piece(0, 0, vec![9; 4]).to_bytes());
    }

    #[test]
    fn queued_messages_and_loaded_blocks_take_turns_between_frames() {
        let request = BlockRequest {
            index: 0,
            begin: 0,
            length: 4,
        };
        let mut outbox = Outbox::new();
        outbox.queue(Messages::Have(0));
        let mut wire = outbox.unsent()[..2].to_vec();
        outbox.advance(2);
        outbox.load(request, vec![9; 4]);
        outbox.queue(Messages::Have(1));
        let head = outbox.unsent().to_vec();
        wire.extend_from_slice(&head);
        assert_eq!(outbox.advance(head.len()), Some(Finished::Control));

        let (rest, finished) = drain(&mut outbox);
        wire.extend(rest);

        assert_eq!(finished, [Finished::Block(4), Finished::Control]);
        assert_eq!(
            wire,
            Messages::encode_all([
                Messages::Have(0),
                Messages::Piece(0, 0, vec![9; 4]),
                Messages::Have(1),
            ])
        );
    }

    #[test]
    fn an_unsent_unchoke_is_taken_back_by_a_choke_but_a_choke_is_always_sent() {
        let mut outbox = Outbox::new();
        for message in [
            Messages::Choke,
            Messages::Unchoke,
            Messages::Choke,
            Messages::Unchoke,
        ] {
            outbox.queue(message);
        }

        assert_eq!(
            drain(&mut outbox).0,
            Messages::encode_all([Messages::Choke, Messages::Unchoke])
        );
    }
}
