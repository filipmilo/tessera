use std::collections::{HashMap, VecDeque};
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
    sync::mpsc::{self, error::TrySendError},
    time::Instant,
};

use super::{
    bitfield::Bitfield,
    connection_manager::ManagerMessage,
    constants::{
        BLOCK_IDLE_GRACE, BLOCK_IDLE_TIMEOUT, CONNECT_TIMEOUT, HANDSHAKE_MESSAGE,
        HANDSHAKE_TIMEOUT, INSTRUCTION_CAPACITY, KEEPALIVE_INTERVAL, MAX_OUTBOUND_REQUESTS,
        MAX_QUEUED_PIECES, PEER_INACTIVITY_TIMEOUT, QUEUE_LOW_BLOCKS, QUEUE_TARGET_BYTES,
        REQUEST_BLOCK_SIZE,
    },
    piece_layout::PieceLayout,
    tracker::Peer,
};

const HANDSHAKE_LENGTH: usize = 68;
const LENGTH_PREFIX: usize = 4;
const PIECE_FRAME_OVERHEAD: usize = 9;
const MINIMUM_FRAME_LIMIT: usize = 32 * 1024;
const READ_BUFFER_CAPACITY: usize = 64 * 1024;
const STOPPED_DELIVERING: &str = "stopped delivering requested blocks";
const WRITE_TIMED_OUT: &str = "write timed out";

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
                tracing::info!(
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
struct Outbox {
    queued: VecDeque<Messages>,
    chunk: Vec<u8>,
    written: usize,
    progressed_at: Instant,
}

impl Outbox {
    fn new() -> Self {
        Self {
            queued: VecDeque::new(),
            chunk: Vec::new(),
            written: 0,
            progressed_at: Instant::now(),
        }
    }

    fn is_idle(&self) -> bool {
        self.queued.is_empty() && self.written == self.chunk.len()
    }

    fn queue(&mut self, message: Messages) {
        if self.is_idle() {
            self.progressed_at = Instant::now();
        }

        self.queued.push_back(message);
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
        if self.written == self.chunk.len() && !self.queued.is_empty() {
            self.chunk = Messages::encode_all(self.queued.drain(..));
            self.written = 0;
        }

        &self.chunk[self.written..]
    }

    fn advance(&mut self, count: usize) -> bool {
        self.written += count;
        self.progressed_at = Instant::now();

        let finished = self.written == self.chunk.len();
        if finished {
            self.chunk.clear();
            self.written = 0;
        }

        finished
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
pub struct ConnectionHandle {
    pub address: String,
    pub choked: bool,
    pub queue: VecDeque<QueuedPiece>,
    pub pending_bytes: Arc<AtomicU64>,
    pub receiving: ReceivingPiece,
    pub available_pieces: Bitfield,

    pub tx: mpsc::Sender<ConnectionMessage>,
}

impl ConnectionHandle {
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

#[derive(Debug)]
pub struct Connection<S = TcpStream> {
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
}

impl Connection<TcpStream> {
    pub async fn initialize(
        layout: PieceLayout,
        raw_info_hash: &[u8],
        raw_peer_id: &[u8],
        peer: Peer,
        tx: mpsc::Sender<ManagerMessage>,
    ) -> std::io::Result<(Self, ConnectionHandle)> {
        let mut stream = timed_out(
            CONNECT_TIMEOUT,
            TcpStream::connect(peer.socket_address()),
            "connect",
        )
        .await?;

        stream.set_nodelay(true)?;
        let _ = tx.send(ManagerMessage::Handshaking(peer.address())).await;

        let handshake = Self::construct_handshake(raw_info_hash, raw_peer_id);
        let mut data = vec![0; HANDSHAKE_LENGTH];

        timed_out(
            HANDSHAKE_TIMEOUT,
            async {
                stream.write_all(&handshake).await?;
                stream.read_exact(&mut data).await
            },
            "handshake",
        )
        .await?;

        if data[28..48] != handshake[28..48] {
            return Err(std::io::Error::new(
                std::io::ErrorKind::InvalidData,
                "info hash mismatch",
            ));
        }

        tracing::info!("Peer: {} -> Success", peer.address());

        let (instructions, rx) = mpsc::channel::<ConnectionMessage>(INSTRUCTION_CAPACITY);

        let connection = Connection::over(peer, stream, layout, tx, rx);
        let handle = connection.handle_sending_to(instructions);

        Ok((connection, handle))
    }
}

impl<S: AsyncRead + AsyncWrite + Unpin> Connection<S> {
    fn over(
        peer: Peer,
        stream: S,
        layout: PieceLayout,
        tx: mpsc::Sender<ManagerMessage>,
        rx: mpsc::Receiver<ConnectionMessage>,
    ) -> Self {
        let (reader, writer) = tokio::io::split(stream);

        Self {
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
        }
    }

    fn handle_sending_to(&self, instructions: mpsc::Sender<ConnectionMessage>) -> ConnectionHandle {
        ConnectionHandle {
            address: self.peer.address(),
            choked: self.choked,
            queue: VecDeque::new(),
            pending_bytes: self.pending_bytes.clone(),
            receiving: self.receiving.clone(),
            available_pieces: Bitfield::new(self.layout.piece_count()),

            tx: instructions,
        }
    }

    pub async fn serve(&mut self) {
        if let Err(error) = self.exchange().await
            && !self.rx.is_closed()
        {
            tracing::info!("Peer {} disconnected: {}", self.peer.address(), error);

            let _ = self
                .tx
                .send(ManagerMessage::Disconnected(self.peer.address()))
                .await;
        }
    }

    async fn exchange(&mut self) -> std::io::Result<()> {
        let mut activity = Activity::starting_now();

        loop {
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

        if self.outbox.advance(count) {
            self.start_block_clock(activity);
        }

        Ok(())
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
                self.declare_interest();

                ManagerMessage::PieceAvailable(self.peer.address(), piece_index)
            }
            Messages::Choke => {
                self.choked = true;

                tracing::info!("Peer {} choked us", self.peer.address());

                // A choked peer discards what it was already
                // asked for, so nothing outstanding is coming.
                self.download_pipeline.clear();
                self.in_flight_requests.clear();
                self.in_progress.clear();
                self.outbox.withdraw_requests_and_cancels();
                self.refused = true;
                self.stocked = false;
                self.discard_stale_instructions();

                ManagerMessage::ChokeState(self.peer.address(), true)
            }
            Messages::Unchoke => {
                self.choked = false;
                self.refused = false;

                tracing::info!("Peer {} unchoked us", self.peer.address());

                ManagerMessage::ChokeState(self.peer.address(), false)
            }
            Messages::Bitfield(bitfield) => {
                let offered = Bitfield::from(bitfield, self.layout.piece_count());
                let offered_count = offered.count();

                tracing::info!(
                    "Peer {} announced {} pieces by bitfield",
                    self.peer.address(),
                    offered_count
                );

                if offered_count > 0 {
                    self.declare_interest();
                }

                ManagerMessage::BitfieldReceived(self.peer.address(), offered)
            }
            Messages::Piece(index, begin, block) => {
                return self.accept_block(index, begin, block, activity).await;
            }
            _ => return Ok(ControlFlow::Continue(())),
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
        let message = ManagerMessage::PieceRecieved(self.peer.address(), index, finished.piece);
        let delivery = self.report(message, activity).await?;

        if delivery.is_continue() {
            tracing::info!("Piece {} downloaded", index);
        }

        Ok(delivery)
    }

    fn follow(&mut self, instruction: ConnectionMessage) {
        tracing::info!("Sending -> {:?}", instruction);

        match instruction {
            ConnectionMessage::PieceRequest(_) if self.refused => {}
            ConnectionMessage::PieceRequest(index) if self.in_progress.contains_key(&index) => {}
            ConnectionMessage::PieceRequest(index) => {
                self.declare_interest();

                let blocks = self.layout.blocks(index);

                tracing::info!("Pipelining {} requests for piece {}", blocks.len(), index);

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

    fn construct_handshake(raw_info_hash: &[u8], raw_peer_id: &[u8]) -> Vec<u8> {
        let mut handshake = Vec::with_capacity(68);

        handshake.push(19);
        handshake.extend_from_slice(HANDSHAKE_MESSAGE);

        handshake.extend_from_slice(&[0u8; 8]);

        handshake.extend_from_slice(raw_info_hash);

        handshake.extend_from_slice(raw_peer_id);

        handshake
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
        let connection = Connection::over(peer, stream, layout, tx, rx);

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
        let handle = connection.handle_sending_to(instructions);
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
        assert!(!outbox.advance(3));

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
}
