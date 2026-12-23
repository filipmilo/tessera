use std::collections::{HashMap, HashSet, VecDeque};
use std::io;
use std::sync::{
    Arc,
    atomic::{AtomicU64, Ordering},
};

use tokio::{
    io::{AsyncRead, AsyncReadExt, AsyncWriteExt},
    net::TcpStream,
    sync::mpsc,
    time::Instant,
};

use super::{
    bitfield::Bitfield,
    connection_manager::ManagerMessage,
    constants::{
        BLOCK_IDLE_TIMEOUT, CONNECT_TIMEOUT, HANDSHAKE_MESSAGE, HANDSHAKE_TIMEOUT,
        KEEPALIVE_INTERVAL, MAX_OUTBOUND_REQUESTS, REQUEST_BLOCK_SIZE,
    },
    piece_layout::PieceLayout,
    tracker::Peer,
};

const HANDSHAKE_LENGTH: usize = 68;
const DEFAULT_MAX_PEER_FRAME: usize = 1024 * 1024;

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

#[derive(Debug, Clone)]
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

    fn from_code(code: u8, payload: &[u8]) -> io::Result<Self> {
        let message = match code {
            0 if payload.is_empty() => Self::Choke,
            1 if payload.is_empty() => Self::Unchoke,
            2 if payload.is_empty() => Self::Interested,
            3 if payload.is_empty() => Self::NotInterested,
            4 if payload.len() == 4 => Self::Have(u32::from_be_bytes(payload.try_into().unwrap())),
            5 => Self::Bitfield(payload.to_vec()),
            6 if payload.len() == 12 => {
                let index = u32::from_be_bytes(payload[0..4].try_into().unwrap());
                let begin = u32::from_be_bytes(payload[4..8].try_into().unwrap());
                let length = u32::from_be_bytes(payload[8..].try_into().unwrap());

                Self::Request(index, begin, length)
            }
            7 if payload.len() >= 8 => {
                let index = u32::from_be_bytes(payload[0..4].try_into().unwrap());
                let begin = u32::from_be_bytes(payload[4..8].try_into().unwrap());

                let piece: Vec<u8> = payload[8..].to_vec();

                Self::Piece(index, begin, piece)
            }
            8 if payload.len() == 12 => {
                let index = u32::from_be_bytes(payload[0..4].try_into().unwrap());
                let begin = u32::from_be_bytes(payload[4..8].try_into().unwrap());
                let length = u32::from_be_bytes(payload[8..].try_into().unwrap());

                Self::Cancel(index, begin, length)
            }
            0..=8 => {
                return Err(io::Error::new(
                    io::ErrorKind::InvalidData,
                    format!("invalid payload length for peer message {code}"),
                ));
            }
            // Extension ids we never negotiated, ignored rather than trusted --
            // logged because silence here once hid a peer sending us nothing we
            // understood.
            _ => {
                tracing::info!(
                    "Ignoring unknown message id {} ({} bytes)",
                    code,
                    payload.len()
                );
                Self::KeepAlive
            }
        };
        Ok(message)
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

    fn get_request_fields(&self) -> Option<(u32, u32, u32)> {
        if let Messages::Request(index, begin, length) = self {
            return Some((*index, *begin, *length));
        }

        None
    }
}

#[derive(Default)]
struct PeerFrameReader {
    prefix: [u8; 4],
    prefix_read: usize,
    body: Vec<u8>,
    body_read: usize,
}

impl PeerFrameReader {
    async fn read(
        &mut self,
        stream: &mut (impl AsyncRead + Unpin),
        max_frame_len: usize,
    ) -> io::Result<Messages> {
        Self::read_remaining(stream, &mut self.prefix, &mut self.prefix_read).await?;

        let frame_len = u32::from_be_bytes(self.prefix) as usize;
        if frame_len > max_frame_len {
            return Err(io::Error::new(
                io::ErrorKind::InvalidData,
                "peer message exceeds frame limit",
            ));
        }

        self.body.resize(frame_len, 0);
        Self::read_remaining(stream, &mut self.body, &mut self.body_read).await?;

        self.prefix_read = 0;
        self.body_read = 0;
        match self.body.split_first() {
            Some((&code, payload)) => Messages::from_code(code, payload),
            None => Ok(Messages::keepalive()),
        }
    }

    async fn read_remaining(
        stream: &mut (impl AsyncRead + Unpin),
        buffer: &mut [u8],
        bytes_read: &mut usize,
    ) -> io::Result<()> {
        while *bytes_read < buffer.len() {
            let count = stream.read(&mut buffer[*bytes_read..]).await?;
            if count == 0 {
                return Err(io::ErrorKind::UnexpectedEof.into());
            }
            *bytes_read += count;
        }
        Ok(())
    }
}

#[derive(Debug)]
pub enum ConnectionMessage {
    PieceRequest(u32),
    Cancel(u32),
}

#[derive(Debug)]
pub struct ConnectionHandle {
    pub address: String,
    pub choked: bool,
    pub is_downloading: bool,
    pub current_piece: Option<u32>,
    pub pending_bytes: Arc<AtomicU64>,
    pub in_flight_bytes: u64,
    pub available_pieces: HashSet<u32>,

    pub tx: mpsc::Sender<ConnectionMessage>,
}

impl ConnectionHandle {
    pub fn is_alive(&self) -> bool {
        !self.tx.is_closed()
    }

    pub fn is_available(&self) -> bool {
        self.is_alive() && !self.is_downloading && !self.choked
    }
}

#[derive(Debug)]
struct PieceProgress {
    piece: Vec<u8>,
    progress: Vec<bool>,
}

impl PieceProgress {
    fn new(size: usize, block_count: usize) -> Self {
        Self {
            piece: vec![0; size],
            progress: vec![false; block_count],
        }
    }

    fn add_block(&mut self, begin: u32, block: Vec<u8>) -> bool {
        let begin_indx = begin as usize;
        let progress_indx = begin_indx / REQUEST_BLOCK_SIZE;

        if begin_indx + block.len() <= self.piece.len() && !self.progress[progress_indx] {
            self.piece[begin_indx..begin_indx + block.len()].copy_from_slice(&block);
            self.progress[progress_indx] = true;

            return true;
        }
        false
    }

    fn is_finished(&self) -> bool {
        self.progress.iter().all(|block| *block)
    }
}

#[derive(Debug)]
pub struct Connection {
    peer: Peer,
    stream: TcpStream,
    choked: bool,
    am_interested: bool,
    layout: PieceLayout,

    tx: mpsc::Sender<ManagerMessage>,

    rx: mpsc::Receiver<ConnectionMessage>,
    conn_tx: mpsc::Sender<ConnectionMessage>,

    // NOTE: Should only be a chain of Messages::Request type
    download_pipeline: VecDeque<Messages>,
    in_flight_requests: Vec<Messages>,

    in_progress: HashMap<u32, PieceProgress>,
    pending_bytes: Arc<AtomicU64>,
}

impl Connection {
    pub async fn initialize(
        layout: PieceLayout,
        raw_info_hash: &[u8],
        raw_peer_id: &[u8],
        peer: Peer,
        tx: mpsc::Sender<ManagerMessage>,
    ) -> std::io::Result<Self> {
        let mut stream = timed_out(
            CONNECT_TIMEOUT,
            TcpStream::connect(peer.address()),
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

        let (conn_tx, rx) = mpsc::channel::<ConnectionMessage>(100);

        Ok(Connection {
            layout,
            tx,
            conn_tx,
            rx,
            stream,
            peer,
            choked: true,
            am_interested: false,
            download_pipeline: VecDeque::new(),
            in_flight_requests: vec![],
            in_progress: HashMap::new(),
            pending_bytes: Arc::default(),
        })
    }

    pub fn create_handle(&self) -> ConnectionHandle {
        ConnectionHandle {
            address: self.peer.address(),
            choked: self.choked,
            is_downloading: false,
            current_piece: None,
            pending_bytes: self.pending_bytes.clone(),
            in_flight_bytes: 0,
            available_pieces: HashSet::new(),

            tx: self.conn_tx.clone(),
        }
    }

    pub async fn serve(&mut self) {
        let mut last_write = Instant::now();
        let mut last_progress = last_write;
        let mut frame_reader = PeerFrameReader::default();
        let bitfield_frame_len = self.layout.piece_count().div_ceil(8) + 1;
        let max_frame_len = DEFAULT_MAX_PEER_FRAME.max(bitfield_frame_len);

        loop {
            tokio::select! {
                _ = tokio::time::sleep_until(last_progress + BLOCK_IDLE_TIMEOUT), if !self.in_flight_requests.is_empty() => {
                    tracing::info!("Peer {} stopped delivering requested blocks", self.peer.address());
                    let _ = self.tx.send(ManagerMessage::Disconnected(self.peer.address())).await;
                    return;
                }
                _ = tokio::time::sleep_until(last_write + KEEPALIVE_INTERVAL) => {
                    Self::write_message(&mut self.stream, &Messages::keepalive(), &mut last_write).await;
                }
                result = frame_reader.read(&mut self.stream, max_frame_len) => {
                    match result {
                        Err(error) => {
                            tracing::info!("Peer {} disconnected: {}", self.peer.address(), error);

                            let _ = self
                                .tx
                                .send(ManagerMessage::Disconnected(self.peer.address()))
                                .await;

                            return;
                        }
                        Ok(message) => match message {
                            Messages::Have(piece_index) => {
                                Self::declare_interest(&mut self.stream, &mut self.am_interested, &mut last_write).await;

                                let _ = self.tx.send(ManagerMessage::PiecesAvailable(
                                    self.peer.address(),
                                    vec![piece_index],
                                )).await;
                            }
                            Messages::Choke => {
                                self.choked = true;

                                tracing::info!("Peer {} choked us", self.peer.address());

                                // A choked peer discards what it was already
                                // asked for, so nothing outstanding is coming.
                                self.download_pipeline.clear();
                                self.in_flight_requests.clear();
                                self.in_progress.clear();

                                let _ = self.tx.send(ManagerMessage::ChokeState(
                                    self.peer.address(),
                                    true,
                                )).await;
                            }
                            Messages::Unchoke => {
                                self.choked = false;

                                tracing::info!("Peer {} unchoked us", self.peer.address());

                                let _ = self.tx.send(ManagerMessage::ChokeState(
                                    self.peer.address(),
                                    false,
                                )).await;
                            }
                            Messages::Bitfield(bitfield) => {
                                let piece_indexes = Bitfield::from(bitfield, self.layout.piece_count())
                                    .get_available_pieces();

                                tracing::info!(
                                    "Peer {} announced {} pieces by bitfield",
                                    self.peer.address(),
                                    piece_indexes.len()
                                );

                                if !piece_indexes.is_empty() {
                                    Self::declare_interest(&mut self.stream, &mut self.am_interested, &mut last_write).await;
                                }

                                let _ = self.tx.send(ManagerMessage::PiecesAvailable(
                                    self.peer.address(),
                                    piece_indexes,
                                )).await;
                            }
                            Messages::Piece(index, begin, block) => {
                                let Some(position) = self.in_flight_requests.iter().position(|request| {
                                    request.get_request_fields() == Some((index, begin, block.len() as u32))
                                }) else {
                                    continue;
                                };
                                self.in_flight_requests.swap_remove(position);
                                let Some(progress) = self.in_progress.get_mut(&index) else {
                                    continue;
                                };
                                let bytes = block.len() as u64;
                                if !progress.add_block(begin, block) {
                                    continue;
                                }
                                self.pending_bytes.fetch_add(bytes, Ordering::Relaxed);
                                last_progress = Instant::now();
                                Self::fill_pipeline(
                                    &mut self.stream,
                                    &mut self.download_pipeline,
                                    &mut self.in_flight_requests,
                                    &mut last_write,
                                ).await;

                                if progress.is_finished() {
                                    let finished = self.in_progress.remove(&index).unwrap();
                                    let message = ManagerMessage::PieceRecieved(self.peer.address(), index, finished.piece);
                                    if self.tx.send(message).await.is_err() {
                                        return;
                                    }
                                    tracing::info!("Piece {} downloaded", index);
                                }
                            }
                            _ => {}
                        }
                    }
                }
                Some(instruction) = self.rx.recv()=> {
                    tracing::info!("Sending -> {:?}", instruction);

                    match instruction {
                        ConnectionMessage::PieceRequest(index) => {
                            if self.in_flight_requests.is_empty() {
                                last_progress = Instant::now();
                            }
                            Self::declare_interest(&mut self.stream, &mut self.am_interested, &mut last_write).await;

                            let blocks = self.layout.blocks(index);

                            tracing::info!("Pipelining {} requests for piece {}", blocks.len(), index);

                            self.in_progress.insert(
                                index,
                                PieceProgress::new(self.layout.piece_size(index), blocks.len()),
                            );

                            for (begin, length) in blocks {
                                self.download_pipeline
                                    .push_back(Messages::Request(index, begin, length));
                            }

                            Self::fill_pipeline(
                                &mut self.stream,
                                &mut self.download_pipeline,
                                &mut self.in_flight_requests,
                                &mut last_write,
                            )
                            .await;
                        }
                        ConnectionMessage::Cancel(index) => {
                            self.download_pipeline
                                .retain(|msg| msg.get_request_fields().unwrap().0 != index);

                            let cancelled: Vec<Messages> = self
                                .in_flight_requests
                                .iter()
                                .filter(|msg| msg.get_request_fields().unwrap().0 == index)
                                .cloned()
                                .collect();

                            for request in cancelled {
                                let (idx, begin, length) = request.get_request_fields().unwrap();
                                Self::write_message(&mut self.stream, &Messages::Cancel(idx, begin, length), &mut last_write).await;
                            }

                            self.in_flight_requests
                                .retain(|msg| msg.get_request_fields().unwrap().0 != index);
                            self.in_progress.remove(&index);

                            Self::fill_pipeline(
                                &mut self.stream,
                                &mut self.download_pipeline,
                                &mut self.in_flight_requests,
                                &mut last_write,
                            )
                            .await;
                        }
                    }

                }

            }
        }
    }

    // BEP 3 unchokes the peers that are interested, so interest has to be
    // declared as soon as the peer announces something worth having. Sending it
    // only alongside the first request leaves the peer with no reason to have
    // unchoked us yet, and a choked peer drops that request on the floor.
    async fn declare_interest(
        stream: &mut TcpStream,
        am_interested: &mut bool,
        last_write: &mut Instant,
    ) {
        if *am_interested {
            return;
        }

        Self::write_message(stream, &Messages::Interested, last_write).await;
        *am_interested = true;
    }

    // Keeps `MAX_OUTBOUND_REQUESTS` blocks on the wire so the peer always has
    // work queued; the pipeline is drained in order, which keeps every block of
    // one piece ahead of the next piece's (BEP 3 strict priority).
    async fn fill_pipeline(
        stream: &mut TcpStream,
        pipeline: &mut VecDeque<Messages>,
        in_flight: &mut Vec<Messages>,
        last_write: &mut Instant,
    ) {
        while in_flight.len() < MAX_OUTBOUND_REQUESTS {
            let Some(request) = pipeline.pop_front() else {
                return;
            };

            Self::write_message(stream, &request, last_write).await;
            in_flight.push(request);
        }
    }

    async fn write_message(stream: &mut TcpStream, message: &Messages, last_write: &mut Instant) {
        let _ = stream.write_all(&message.to_bytes()).await;

        *last_write = Instant::now();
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
    use std::{future::poll_fn, pin::pin, task::Poll, time::Duration};

    use tokio::net::TcpListener;

    use super::*;

    async fn idle_connection() -> (Connection, TcpStream, mpsc::Receiver<ManagerMessage>) {
        connection_with(PieceLayout::new(
            REQUEST_BLOCK_SIZE as u64,
            REQUEST_BLOCK_SIZE as u64,
        ))
        .await
    }

    async fn connection_with(
        layout: PieceLayout,
    ) -> (Connection, TcpStream, mpsc::Receiver<ManagerMessage>) {
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let address = listener.local_addr().unwrap();

        let stream = TcpStream::connect(address).await.unwrap();
        let (peer_side, _) = listener.accept().await.unwrap();

        let (tx, manager_rx) = mpsc::channel(32);
        let (conn_tx, rx) = mpsc::channel(32);

        let connection = Connection {
            peer: Peer {
                ip: "127.0.0.1".to_string(),
                port: address.port(),
            },
            stream,
            choked: true,
            am_interested: false,
            layout,
            tx,
            rx,
            conn_tx,
            download_pipeline: VecDeque::new(),
            in_flight_requests: vec![],
            in_progress: HashMap::new(),
            pending_bytes: Arc::default(),
        };

        (connection, peer_side, manager_rx)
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
    ) -> (Vec<u8>, TcpStream, mpsc::Receiver<ManagerMessage>) {
        let (mut connection, mut peer, manager_rx) = connection_with(layout).await;
        let instructions = connection.conn_tx.clone();

        tokio::spawn(async move { connection.serve().await });

        instructions
            .send(ConnectionMessage::PieceRequest(index))
            .await
            .unwrap();

        let mut received = vec![0u8; bytes];
        peer.read_exact(&mut received).await.unwrap();

        (received, peer, manager_rx)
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
        let (bytes, _peer, _rx) = tokio::time::timeout(
            std::time::Duration::from_secs(2),
            request_and_read(layout, 0, 5 + 32 * 17),
        )
        .await
        .expect("the peer ran out of requests before its first response");
        let requests = requests_in(&bytes);
        assert_eq!(requests.len(), 32);
        assert_eq!(requests[31], (0, 507904, 16384));
    }

    #[tokio::test]
    async fn a_piece_request_can_interleave_with_a_fragmented_peer_frame() {
        let have = Messages::Have(0).to_bytes();
        for split in [2, 6] {
            let (mut connection, mut peer, mut manager) = idle_connection().await;
            let instructions = connection.conn_tx.clone();
            peer.write_all(&have[..split]).await.unwrap();
            connection.stream.readable().await.unwrap();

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

            tokio::time::timeout(Duration::from_secs(2), async {
                tokio::join!(serving, exchange);
            })
            .await
            .unwrap();

            assert!(
                matches!(manager.recv().await, Some(ManagerMessage::PiecesAvailable(_, pieces)) if pieces == [0]),
                "lost the peer frame split at byte {split}"
            );
            assert!(matches!(
                manager.recv().await,
                Some(ManagerMessage::Disconnected(_))
            ));
        }
    }

    #[tokio::test]
    async fn a_frame_with_an_invalid_length_is_rejected() {
        let too_large = (DEFAULT_MAX_PEER_FRAME as u32 + 1).to_be_bytes();
        for (mut frame, kind) in [
            (too_large.as_slice(), io::ErrorKind::InvalidData),
            (&[0, 0, 0, 1, 4], io::ErrorKind::InvalidData),
            (&[0, 0, 0, 1, 7], io::ErrorKind::InvalidData),
            (&[0, 0], io::ErrorKind::UnexpectedEof),
            (&[0, 0, 0, 5, 4], io::ErrorKind::UnexpectedEof),
        ] {
            let error = PeerFrameReader::default()
                .read(&mut frame, DEFAULT_MAX_PEER_FRAME)
                .await
                .unwrap_err();
            assert_eq!(error.kind(), kind);
        }
    }

    #[tokio::test(start_paused = true)]
    async fn outstanding_requests_expire_even_if_the_peer_sends_keepalives() {
        let (_, mut peer, mut manager) = request_and_read(ragged(), 1, 5 + 17).await;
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
        let (mut connection, mut peer, mut manager) = idle_connection().await;
        let instructions = connection.conn_tx.clone();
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
        let (bytes, _peer, _rx) = request_and_read(ragged(), 0, 5 + 17 + 17).await;

        let block = REQUEST_BLOCK_SIZE as u32;

        assert_eq!(requests_in(&bytes), vec![(0, 0, block), (0, block, block)]);
    }

    // The bug this guards: block count came from piece_length, so the short
    // final piece was asked for in 2 full blocks instead of 1 truncated one.
    // The extra request runs past the end of the file and is never answered.
    #[tokio::test(start_paused = true)]
    async fn the_short_final_piece_is_asked_for_exactly_once_and_truncated() {
        let (bytes, mut peer, _rx) = request_and_read(ragged(), 1, 5 + 17).await;

        assert_eq!(requests_in(&bytes), vec![(1, 0, 8192)]);

        // Nothing further is asked for: the next thing on the wire is a keep-alive.
        let mut next = [0u8; 4];
        peer.read_exact(&mut next).await.unwrap();

        assert_eq!(next, [0, 0, 0, 0]);
    }

    #[tokio::test]
    async fn only_requested_blocks_of_the_right_length_count_toward_speed() {
        let (mut connection, mut peer, mut manager) = connection_with(ragged()).await;
        let handle = connection.create_handle();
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
        let (_bytes, mut peer, mut manager_rx) = request_and_read(ragged(), 1, 5 + 17).await;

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
        let (mut connection, mut peer, _manager_rx) = idle_connection().await;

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
        let (mut connection, mut peer, _manager_rx) = idle_connection().await;

        tokio::spawn(async move { connection.serve().await });

        peer.write_all(&Messages::Bitfield(vec![0b0000_0000]).to_bytes())
            .await
            .unwrap();

        let mut next = [0u8; 4];
        peer.read_exact(&mut next).await.unwrap();

        assert_eq!(next, [0, 0, 0, 0]);
    }

    #[tokio::test]
    async fn interest_is_declared_once_however_many_pieces_are_announced() {
        let (mut connection, mut peer, _manager_rx) = idle_connection().await;
        let instructions = connection.conn_tx.clone();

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
        let (mut connection, mut peer, _manager_rx) = idle_connection().await;
        let opened_at = Instant::now();

        tokio::spawn(async move { connection.serve().await });

        let mut received = [0u8; 4];
        peer.read_exact(&mut received).await.unwrap();

        assert_eq!(received, [0, 0, 0, 0]);
        assert_eq!(opened_at.elapsed(), KEEPALIVE_INTERVAL);
    }

    #[tokio::test(start_paused = true)]
    async fn a_request_postpones_the_next_keep_alive_by_a_full_interval() {
        let (mut connection, mut peer, _manager_rx) = idle_connection().await;
        let instructions = connection.conn_tx.clone();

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
}
