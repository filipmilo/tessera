use std::{
    collections::{HashMap, HashSet, VecDeque},
    future::Future,
    io,
    net::{IpAddr, SocketAddr},
    time::Duration,
};

use nanoid::nanoid;
use reqwest::Url;
use tokio::{
    io::{AsyncRead, AsyncWrite},
    net::TcpStream,
    sync::mpsc,
    task::JoinSet,
    time::{self, Instant},
};

use super::{
    bencode::{Bencode, BencodedDictionary},
    constants::{REQUEST_BLOCK_SIZE, TRACKER_TIMEOUT},
    discovery,
    extensions::{
        EXTENDED_HANDSHAKE_ID, LOCAL_METADATA_ID, exchange_handshake, parse_extended_handshake,
        read_extended, write_extended,
    },
    magnet::Magnet,
    tracker::{Event, TrackerError, TrackerRequest, tracker_url},
    utils::sha1,
};

const MAX_METADATA_BYTES: usize = 16 * 1024 * 1024;
const RESOLUTION_TIMEOUT: Duration = Duration::from_secs(120);
const PEER_IDLE_TIMEOUT: Duration = Duration::from_secs(10);
const PEER_CONCURRENCY: usize = 4;
const TRACKER_CONCURRENCY: usize = 4;
const REQUEST_WINDOW: usize = 4;
const UNKNOWN_BYTES_LEFT: u64 = 1;
const ANNOUNCE_PORT: u16 = 6881;

#[derive(Clone, Copy, PartialEq, Eq, Hash)]
struct PeerAttempt {
    address: SocketAddr,
    retry: bool,
}

#[derive(Clone, Copy, PartialEq, Eq)]
struct Progress {
    received: usize,
    total: usize,
}

pub(super) async fn fetch(
    magnet: &Magnet,
    progress: impl Fn(usize, usize),
) -> Result<Vec<u8>, String> {
    time::timeout(RESOLUTION_TIMEOUT, discover_and_fetch(magnet, progress))
        .await
        .map_err(|_| "magnet metadata resolution timed out after 120 seconds")?
}

async fn discover_and_fetch(
    magnet: &Magnet,
    progress: impl Fn(usize, usize),
) -> Result<Vec<u8>, String> {
    let mut tracker_queue: VecDeque<_> = magnet
        .trackers
        .iter()
        .filter_map(|tracker| tracker_url(tracker))
        .map(|url| (url, false))
        .collect();
    if tracker_queue.is_empty() {
        return Err(
            "uncached magnet metadata requires an HTTP, HTTPS or UDP tracker in the link".into(),
        );
    }

    let info_hash = magnet.info_hash;
    let peer_id = format!("-RS0001-{}", nanoid!(12));
    let request = TrackerRequest::from(
        info_hash,
        peer_id.clone(),
        ANNOUNCE_PORT,
        UNKNOWN_BYTES_LEFT,
    )
    .with_event(Event::Started);
    let peer_id: [u8; 20] = peer_id.into_bytes().try_into().expect("20-byte peer ID");

    let mut trackers = JoinSet::new();
    let mut peers = JoinSet::new();
    let mut peer_queue: VecDeque<PeerAttempt> = VecDeque::new();
    let mut seen_peers = HashSet::new();
    let mut tracker_replied = false;
    let (progress_tx, mut progress_rx) = mpsc::channel(PEER_CONCURRENCY * REQUEST_WINDOW);
    let mut attempt_progress = HashMap::<PeerAttempt, Option<Progress>>::new();
    let mut shown = None;

    loop {
        while trackers.len() < TRACKER_CONCURRENCY {
            let Some((url, retry)) = tracker_queue.pop_front() else {
                break;
            };
            let request = request.clone();
            trackers.spawn(async move {
                let result = announce(&request, &url).await;
                (url, retry, result)
            });
        }
        while peers.len() < PEER_CONCURRENCY {
            let Some(attempt) = peer_queue.pop_front() else {
                break;
            };
            let progress_tx = progress_tx.clone();
            attempt_progress.insert(attempt, None);
            peers.spawn(async move {
                let result =
                    fetch_peer(attempt.address, &info_hash, &peer_id, |received, total| {
                        let _ = progress_tx.try_send((attempt, Progress { received, total }));
                    })
                    .await;
                (attempt, result)
            });
        }
        if trackers.is_empty() && peers.is_empty() {
            return Err(if !seen_peers.is_empty() {
                "tracker peers did not provide valid magnet metadata".into()
            } else if tracker_replied {
                "magnet trackers returned no usable peers".into()
            } else {
                "could not obtain peers from the magnet trackers".into()
            });
        }

        tokio::select! {
            result = trackers.join_next(), if !trackers.is_empty() => {
                match result {
                    Some(Ok((_, _, Ok(addresses)))) => {
                        tracker_replied = true;
                        peer_queue.extend(
                            addresses.into_iter()
                                .filter(|address| seen_peers.insert(*address))
                                .map(|address| PeerAttempt { address, retry: false }),
                        );
                    }
                    Some(Ok((url, false, Err(TrackerError::Unreachable(_))))) => {
                        tracker_queue.push_back((url, true));
                    }
                    _ => {}
                }
            }
            result = peers.join_next(), if !peers.is_empty() => {
                if let Some(Ok((attempt, result))) = result {
                    attempt_progress.remove(&attempt);
                    match result {
                        Ok(bytes) => {
                            progress(bytes.len(), bytes.len());
                            return Ok(bytes);
                        }
                        Err(error) if !attempt.retry && retryable_peer_error(&error) => {
                            peer_queue.push_back(PeerAttempt { retry: true, ..attempt });
                        }
                        Err(_) => {}
                    }
                }
            }
            Some((attempt, update)) = progress_rx.recv() => {
                if let Some(current) = attempt_progress.get_mut(&attempt) {
                    *current = Some(update);
                }
            }
        }

        let leading = attempt_progress.values().flatten().copied().max_by(|a, b| {
            let scaled_a = a.received as u64 * b.total as u64;
            let scaled_b = b.received as u64 * a.total as u64;
            scaled_a.cmp(&scaled_b).then(a.total.cmp(&b.total))
        });
        if let Some(leading) = leading
            && shown != Some(leading)
        {
            progress(leading.received, leading.total);
            shown = Some(leading);
        }
    }
}

async fn announce(request: &TrackerRequest, url: &Url) -> Result<Vec<SocketAddr>, TrackerError> {
    let response = time::timeout(TRACKER_TIMEOUT, discovery::fetch_peer_info(request, url))
        .await
        .map_err(|_| TrackerError::Unreachable("timed out".into()))??;
    Ok(response
        .peers
        .into_iter()
        .filter_map(|peer| {
            let ip = peer.ip.parse::<IpAddr>().ok()?.to_canonical();
            (peer.port != 0).then(|| SocketAddr::new(ip, peer.port))
        })
        .filter(discovery::allowed_peer)
        .collect())
}

fn retryable_peer_error(error: &io::Error) -> bool {
    matches!(
        error.kind(),
        io::ErrorKind::TimedOut
            | io::ErrorKind::ConnectionRefused
            | io::ErrorKind::ConnectionReset
            | io::ErrorKind::ConnectionAborted
            | io::ErrorKind::BrokenPipe
            | io::ErrorKind::UnexpectedEof
    )
}

async fn fetch_peer(
    address: SocketAddr,
    info_hash: &[u8; 20],
    peer_id: &[u8; 20],
    progress: impl Fn(usize, usize),
) -> io::Result<Vec<u8>> {
    let mut stream = until(idle_deadline(), TcpStream::connect(address)).await?;
    stream.set_nodelay(true)?;
    until(
        idle_deadline(),
        exchange_handshake(&mut stream, info_hash, peer_id),
    )
    .await?;
    receive_metadata(&mut stream, info_hash, progress).await
}

async fn receive_metadata(
    stream: &mut (impl AsyncRead + AsyncWrite + Unpin),
    info_hash: &[u8; 20],
    progress: impl Fn(usize, usize),
) -> io::Result<Vec<u8>> {
    let mut deadline = idle_deadline();
    let handshake = loop {
        let (id, payload) = until(deadline, read_extended(stream)).await?;
        if id == EXTENDED_HANDSHAKE_ID {
            break parse_extended_handshake(&payload)?;
        }
    };
    let mut extension_id = handshake
        .metadata_id
        .filter(|&id| id != 0)
        .ok_or_else(|| unsupported("peer does not support metadata exchange"))?;
    let total = handshake
        .metadata_size
        .ok_or_else(|| unsupported("peer does not have metadata"))?;
    if !(1..=MAX_METADATA_BYTES).contains(&total) {
        return Err(invalid_data("invalid advertised metadata size"));
    }

    let mut bytes = vec![0; total];
    let piece_count = total.div_ceil(REQUEST_BLOCK_SIZE);
    let mut received_pieces = vec![false; piece_count];
    let mut received_bytes = 0;
    let mut next_piece = REQUEST_WINDOW.min(piece_count);
    progress(0, total);
    deadline = idle_deadline();

    for piece in 0..next_piece {
        until(
            deadline,
            send_message(stream, extension_id, 0, piece as u64),
        )
        .await?;
    }

    while received_bytes < total {
        let (id, payload) = until(deadline, read_extended(stream)).await?;
        match id {
            EXTENDED_HANDSHAKE_ID => {
                let handshake = parse_extended_handshake(&payload)?;
                if handshake.metadata_size.is_some_and(|size| size != total) {
                    return Err(invalid_data("peer changed the advertised metadata size"));
                }
                extension_id = match handshake.metadata_id {
                    Some(0) => return Err(unsupported("peer disabled metadata exchange")),
                    Some(id) => id,
                    None => extension_id,
                };
            }
            LOCAL_METADATA_ID => match parse_metadata_message(&payload)? {
                MetadataMessage::Request(piece) => {
                    until(deadline, send_message(stream, extension_id, 2, piece)).await?;
                }
                MetadataMessage::Data { piece, size, block } => {
                    let piece = requested_piece(piece, next_piece, &received_pieces)?;
                    let start = piece * REQUEST_BLOCK_SIZE;
                    let end = (start + REQUEST_BLOCK_SIZE).min(total);
                    if size != total as u64 || block.len() != end - start {
                        return Err(invalid_data("invalid metadata block size"));
                    }
                    bytes[start..end].copy_from_slice(block);
                    received_pieces[piece] = true;
                    received_bytes += block.len();
                    deadline = idle_deadline();
                    if received_bytes < total {
                        progress(received_bytes, total);
                    }
                    if next_piece < piece_count {
                        until(
                            deadline,
                            send_message(stream, extension_id, 0, next_piece as u64),
                        )
                        .await?;
                        next_piece += 1;
                    }
                }
                MetadataMessage::Reject(piece) => {
                    requested_piece(piece, next_piece, &received_pieces)?;
                    return Err(unsupported("peer rejected the metadata request"));
                }
                MetadataMessage::Unknown => {}
            },
            _ => {}
        }
    }

    if sha1(&bytes).0 != *info_hash {
        return Err(invalid_data("metadata does not match the magnet info hash"));
    }
    Ok(bytes)
}

fn requested_piece(piece: u64, next_piece: usize, received_pieces: &[bool]) -> io::Result<usize> {
    usize::try_from(piece)
        .ok()
        .filter(|&piece| piece < next_piece && !received_pieces[piece])
        .ok_or_else(|| invalid_data("metadata response has an unexpected piece index"))
}

enum MetadataMessage<'a> {
    Request(u64),
    Data {
        piece: u64,
        size: u64,
        block: &'a [u8],
    },
    Reject(u64),
    Unknown,
}

fn parse_metadata_message(payload: &[u8]) -> io::Result<MetadataMessage<'_>> {
    let (header, consumed) = Bencode::decode_dict_prefix(payload).map_err(invalid_data)?;
    let message_type = required_integer(&header, "msg_type")?;
    let block = &payload[consumed..];
    match message_type {
        0 | 2 if !block.is_empty() => Err(invalid_data("unexpected metadata message payload")),
        0 => Ok(MetadataMessage::Request(required_integer(
            &header, "piece",
        )?)),
        1 => Ok(MetadataMessage::Data {
            piece: required_integer(&header, "piece")?,
            size: required_integer(&header, "total_size")?,
            block,
        }),
        2 => Ok(MetadataMessage::Reject(required_integer(&header, "piece")?)),
        _ => Ok(MetadataMessage::Unknown),
    }
}

fn required_integer(dictionary: &BencodedDictionary, key: &str) -> io::Result<u64> {
    dictionary
        .get(key)
        .ok_or_else(|| invalid_data(format!("metadata message lacks {key}")))?
        .try_into_int()
        .map_err(invalid_data)
}

async fn send_message(
    stream: &mut (impl AsyncWrite + Unpin),
    extension_id: u8,
    message_type: u8,
    piece: u64,
) -> io::Result<()> {
    let payload = format!("d8:msg_typei{message_type}e5:piecei{piece}ee");
    write_extended(stream, extension_id, payload.as_bytes()).await
}

fn idle_deadline() -> Instant {
    Instant::now() + PEER_IDLE_TIMEOUT
}

async fn until<T>(
    deadline: Instant,
    operation: impl Future<Output = io::Result<T>>,
) -> io::Result<T> {
    time::timeout_at(deadline, operation)
        .await
        .map_err(|_| io::Error::new(io::ErrorKind::TimedOut, "metadata peer stalled"))?
}

fn invalid_data(message: impl Into<String>) -> io::Error {
    io::Error::new(io::ErrorKind::InvalidData, message.into())
}

fn unsupported(message: &'static str) -> io::Error {
    io::Error::new(io::ErrorKind::Unsupported, message)
}

#[cfg(test)]
mod tests {
    use std::cell::RefCell;

    use tokio::io::DuplexStream;

    use super::*;

    const PEER_METADATA_ID: u8 = 42;

    async fn advertise(peer: &mut DuplexStream, size: usize) {
        let payload = format!("d1:md11:ut_metadatai{PEER_METADATA_ID}ee13:metadata_sizei{size}ee");
        write_extended(peer, EXTENDED_HANDSHAKE_ID, payload.as_bytes())
            .await
            .unwrap();
    }

    async fn expect_request(peer: &mut DuplexStream, piece: usize) {
        let (id, frame) = read_extended(peer).await.unwrap();
        assert_eq!(id, PEER_METADATA_ID);
        assert!(matches!(
            parse_metadata_message(&frame).unwrap(),
            MetadataMessage::Request(index) if index == piece as u64
        ));
    }

    async fn send_block(peer: &mut DuplexStream, id: u8, piece: usize, total: usize, block: &[u8]) {
        let header = format!("d8:msg_typei1e5:piecei{piece}e10:total_sizei{total}ee");
        let payload = [header.as_bytes(), block].concat();
        write_extended(peer, id, &payload).await.unwrap();
    }

    #[tokio::test]
    async fn pipelines_blocks_rejects_requests_and_verifies_out_of_order_metadata() {
        let (mut client, mut peer) = tokio::io::duplex(REQUEST_BLOCK_SIZE + 1024);
        let raw = [vec![b'a'; REQUEST_BLOCK_SIZE], vec![b'b'; 3]].concat();
        let hash = sha1(&raw).0;
        let report = RefCell::new(Vec::new());

        let (result, ()) = tokio::join!(
            receive_metadata(&mut client, &hash, |size, total| {
                report.borrow_mut().push((size, total))
            }),
            async {
                advertise(&mut peer, raw.len()).await;
                expect_request(&mut peer, 0).await;
                expect_request(&mut peer, 1).await;
                send_message(&mut peer, LOCAL_METADATA_ID, 0, 0)
                    .await
                    .unwrap();
                let (id, frame) = read_extended(&mut peer).await.unwrap();
                assert_eq!(id, PEER_METADATA_ID);
                assert!(matches!(
                    parse_metadata_message(&frame).unwrap(),
                    MetadataMessage::Reject(0)
                ));
                write_extended(&mut peer, LOCAL_METADATA_ID, b"d8:msg_typei99ee")
                    .await
                    .unwrap();
                send_block(&mut peer, 17, 1, raw.len(), b"xxx").await;
                send_block(&mut peer, LOCAL_METADATA_ID, 1, raw.len(), b"bbb").await;
                send_block(
                    &mut peer,
                    LOCAL_METADATA_ID,
                    0,
                    raw.len(),
                    &raw[..REQUEST_BLOCK_SIZE],
                )
                .await;
            },
        );

        assert_eq!(result.unwrap(), raw);
        assert_eq!(report.into_inner(), [(0, raw.len()), (3, raw.len())]);
    }

    #[tokio::test]
    async fn dismisses_peers_without_metadata_or_with_invalid_advertised_sizes() {
        for (handshake, expected_kind) in [
            (b"de".to_vec(), io::ErrorKind::Unsupported),
            (
                b"d1:md11:ut_metadatai0eee".to_vec(),
                io::ErrorKind::Unsupported,
            ),
            (
                b"d1:md11:ut_metadatai1eee".to_vec(),
                io::ErrorKind::Unsupported,
            ),
            (
                b"d1:md11:ut_metadatai1ee13:metadata_sizei0ee".to_vec(),
                io::ErrorKind::InvalidData,
            ),
            (
                format!(
                    "d1:md11:ut_metadatai1ee13:metadata_sizei{}ee",
                    MAX_METADATA_BYTES + 1
                )
                .into_bytes(),
                io::ErrorKind::InvalidData,
            ),
        ] {
            let (mut client, mut peer) = tokio::io::duplex(128);
            write_extended(&mut peer, EXTENDED_HANDSHAKE_ID, &handshake)
                .await
                .unwrap();
            let error = receive_metadata(&mut client, &[0; 20], |_, _| unreachable!())
                .await
                .unwrap_err();
            assert_eq!(error.kind(), expected_kind);
        }
    }

    #[tokio::test]
    async fn rejects_wrong_indices_totals_block_lengths_and_hashes() {
        let good_hash = sha1(b"abc").0;
        for (piece, total, block, message) in [
            (1, 3, b"abc".as_slice(), "piece index"),
            (0, 4, b"abc".as_slice(), "block size"),
            (0, 3, b"ab".as_slice(), "block size"),
            (0, 3, b"abcd".as_slice(), "block size"),
            (0, 3, b"bad".as_slice(), "info hash"),
        ] {
            let (mut client, mut peer) = tokio::io::duplex(128);
            let (result, ()) = tokio::join!(
                receive_metadata(&mut client, &good_hash, |received, total| {
                    assert!(received < total)
                }),
                async {
                    advertise(&mut peer, 3).await;
                    expect_request(&mut peer, 0).await;
                    send_block(&mut peer, LOCAL_METADATA_ID, piece, total, block).await;
                },
            );
            let error = result.unwrap_err();
            assert_eq!(error.kind(), io::ErrorKind::InvalidData);
            assert!(error.to_string().contains(message), "{error}");
        }
    }

    #[tokio::test]
    async fn a_peer_rejecting_a_request_does_not_resolve_metadata() {
        let (mut client, mut peer) = tokio::io::duplex(128);
        let (result, ()) =
            tokio::join!(receive_metadata(&mut client, &[0; 20], |_, _| {}), async {
                advertise(&mut peer, 3).await;
                expect_request(&mut peer, 0).await;
                send_message(&mut peer, LOCAL_METADATA_ID, 2, 0)
                    .await
                    .unwrap();
            },);
        let error = result.unwrap_err();
        assert_eq!(error.kind(), io::ErrorKind::Unsupported);
        assert!(error.to_string().contains("rejected"));
    }

    #[tokio::test(start_paused = true)]
    async fn unrelated_extension_traffic_does_not_extend_the_idle_deadline() {
        let (mut client, mut peer) = tokio::io::duplex(128);
        let started = Instant::now();
        let (result, ()) =
            tokio::join!(receive_metadata(&mut client, &[0; 20], |_, _| {}), async {
                advertise(&mut peer, 3).await;
                expect_request(&mut peer, 0).await;
                time::sleep(PEER_IDLE_TIMEOUT / 2).await;
                write_extended(&mut peer, LOCAL_METADATA_ID, b"d8:msg_typei4ee")
                    .await
                    .unwrap();
                time::sleep(PEER_IDLE_TIMEOUT / 2).await;
            },);
        assert_eq!(result.unwrap_err().kind(), io::ErrorKind::TimedOut);
        assert_eq!(started.elapsed(), PEER_IDLE_TIMEOUT);
    }
}
