use std::{io, net::SocketAddr};

use reqwest::Url;
use tokio::net::{UdpSocket, lookup_host};

use super::{Event, NUMBER_OF_WANTED_PEERS, PeerInfo, TrackerError, TrackerRequest};

const PROTOCOL_ID: [u8; 8] = 0x41727101980_u64.to_be_bytes();
const CONNECT: u32 = 0;
const ANNOUNCE: u32 = 1;
const ERROR: u32 = 3;
const URL_DATA: u8 = 2;

impl From<io::Error> for TrackerError {
    fn from(error: io::Error) -> Self {
        Self::Unreachable(error.to_string())
    }
}

pub(super) async fn announce(
    request: &TrackerRequest,
    url: &Url,
) -> Result<PeerInfo, TrackerError> {
    let host = url
        .host_str()
        .zip(url.port())
        .ok_or_else(|| TrackerError::Unreachable("a UDP tracker needs a host and port".into()))?;
    let address = lookup_host(host)
        .await?
        .find(SocketAddr::is_ipv4)
        .ok_or_else(|| TrackerError::Unreachable("no IPv4 address".into()))?;
    announce_to(request, url, address).await
}

pub(super) async fn announce_to(
    request: &TrackerRequest,
    url: &Url,
    address: SocketAddr,
) -> Result<PeerInfo, TrackerError> {
    let socket = UdpSocket::bind("0.0.0.0:0").await?;
    socket.connect(address).await?;
    let mut buffer = vec![0; 65535];
    let connected = exchange(&socket, PROTOCOL_ID, CONNECT, &[], &mut buffer).await?;
    let &connection_id = connected
        .first_chunk::<8>()
        .ok_or_else(|| TrackerError::InvalidResponse("missing UDP connection ID".into()))?;

    let payload = announce_payload(request, url);
    let response = exchange(&socket, connection_id, ANNOUNCE, &payload, &mut buffer).await?;
    let (stats, peers) = response
        .split_first_chunk::<12>()
        .ok_or_else(|| TrackerError::InvalidResponse("incomplete UDP announce response".into()))?;
    let interval = u32::from_be_bytes(stats[..4].try_into().unwrap());
    PeerInfo::from_compact(u64::from(interval), peers).map_err(TrackerError::InvalidResponse)
}

fn announce_payload(request: &TrackerRequest, url: &Url) -> Vec<u8> {
    let event: u32 = match request.event {
        None => 0,
        Some(Event::Completed) => 1,
        Some(Event::Started) => 2,
        Some(Event::Stopped) => 3,
    };
    let mut payload = [
        request.info_hash.as_slice(),
        request.peer_id.as_bytes(),
        &request.transfer.downloaded.to_be_bytes(),
        &request.transfer.left.to_be_bytes(),
        &request.transfer.uploaded.to_be_bytes(),
        &event.to_be_bytes(),
        &0_u32.to_be_bytes(),
        &request.key.to_be_bytes(),
        &(NUMBER_OF_WANTED_PEERS as u32).to_be_bytes(),
        &request.port.to_be_bytes(),
    ]
    .concat();

    let mut data = url.path().to_owned();
    if let Some(query) = url.query() {
        data.push('?');
        data.push_str(query);
    }
    for chunk in data.as_bytes().chunks(255) {
        payload.extend([URL_DATA, chunk.len() as u8]);
        payload.extend_from_slice(chunk);
    }
    payload
}

async fn exchange<'a>(
    socket: &UdpSocket,
    connection_id: [u8; 8],
    action: u32,
    payload: &[u8],
    buffer: &'a mut [u8],
) -> Result<&'a [u8], TrackerError> {
    let transaction = rand::random::<u32>().to_be_bytes();
    let packet = [
        connection_id.as_slice(),
        &action.to_be_bytes(),
        &transaction,
        payload,
    ]
    .concat();
    socket.send(&packet).await?;

    loop {
        let length = socket.recv(buffer).await?;
        if length < 8 || buffer[4..8] != transaction {
            continue;
        }
        let reply = u32::from_be_bytes(buffer[..4].try_into().unwrap());
        let body = &buffer[8..length];
        match reply {
            ERROR => {
                return Err(TrackerError::Refused(
                    String::from_utf8_lossy(body).into_owned(),
                ));
            }
            _ if reply == action => return Ok(body),
            _ => {
                return Err(TrackerError::InvalidResponse(
                    "unexpected UDP action".into(),
                ));
            }
        }
    }
}
