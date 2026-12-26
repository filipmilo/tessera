mod udp;

use std::{
    collections::HashSet,
    error::Error,
    net::{IpAddr, SocketAddr},
    time::Duration,
};

use reqwest::{StatusCode, Url};

use super::{
    bencode::{Bencode, BencodeState, BencodedDictionary},
    constants::NUMBER_OF_WANTED_PEERS,
    discovery,
    utils::percent_encode,
};

const MAX_HTTP_TRACKER_RESPONSE_BYTES: usize = 1024 * 1024;

pub fn tracker_url(value: &str) -> Option<Url> {
    let mut url = Url::parse(value).ok()?;
    url.host_str()?;
    url.set_fragment(None);
    match url.scheme() {
        "http" | "https" => Some(url),
        "udp" if url.port().is_some_and(|port| port != 0) => Some(url),
        _ => None,
    }
}

#[derive(Clone, Copy, Debug)]
pub enum Event {
    Started,
    Stopped,
    Completed,
}

impl Event {
    pub fn as_str(self) -> &'static str {
        match self {
            Self::Started => "started",
            Self::Stopped => "stopped",
            Self::Completed => "completed",
        }
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct Transfer {
    pub uploaded: u64,
    pub downloaded: u64,
    pub left: u64,
}

impl Transfer {
    pub const fn starting(left: u64) -> Self {
        Self {
            uploaded: 0,
            downloaded: 0,
            left,
        }
    }

    pub const fn after_uploading(self, length: u64) -> Self {
        Self {
            uploaded: self.uploaded.saturating_add(length),
            ..self
        }
    }

    pub const fn after_storing(self, length: u64) -> Self {
        Self {
            downloaded: self.downloaded.saturating_add(length),
            left: self.left.saturating_sub(length),
            ..self
        }
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub struct Peer(SocketAddr);

impl Peer {
    pub fn socket_address(self) -> SocketAddr {
        self.0
    }

    pub fn address(&self) -> String {
        self.0.to_string()
    }

    fn from_dictionary_entry(entry: &BencodeState) -> Option<Self> {
        let BencodeState::Dictionary(entry, _) = entry else {
            return None;
        };
        let ip: IpAddr = entry.get("ip")?.try_into_string().ok()?.parse().ok()?;
        let port = u16::try_from(entry.get("port")?.try_into_int().ok()?).ok()?;

        Some(Self::from(SocketAddr::new(ip, port)))
    }
}

impl From<SocketAddr> for Peer {
    fn from(address: SocketAddr) -> Self {
        Self(SocketAddr::new(address.ip().to_canonical(), address.port()))
    }
}

impl From<&[u8; 6]> for Peer {
    fn from(&[a, b, c, d, high, low]: &[u8; 6]) -> Self {
        Self::from(SocketAddr::from((
            [a, b, c, d],
            u16::from_be_bytes([high, low]),
        )))
    }
}

impl From<&[u8; 18]> for Peer {
    fn from(entry: &[u8; 18]) -> Self {
        let [ip @ .., high, low] = *entry;

        Self::from(SocketAddr::from((ip, u16::from_be_bytes([high, low]))))
    }
}

fn compact_peers<const N: usize>(bytes: &[u8], family: &str) -> Result<Vec<Peer>, String>
where
    for<'a> Peer: From<&'a [u8; N]>,
{
    let (entries, remainder) = bytes.as_chunks::<N>();
    if !remainder.is_empty() {
        return Err(format!("incomplete {family} peer address"));
    }

    Ok(entries.iter().map(Peer::from).collect())
}

fn dictionary_peers(entries: &[BencodeState]) -> Result<Vec<Peer>, String> {
    let peers: Vec<_> = entries
        .iter()
        .filter_map(Peer::from_dictionary_entry)
        .filter(|peer| peer.0.port() != 0)
        .collect();
    if peers.is_empty() && !entries.is_empty() {
        return Err("no usable peer in the peer list".into());
    }

    Ok(peers)
}

fn peers_field(value: &BencodeState) -> Result<Vec<Peer>, String> {
    match value {
        BencodeState::List(entries) => dictionary_peers(entries),
        _ => compact_peers::<6>(&value.try_into_string_vec()?, "IPv4"),
    }
}

fn peers6_field(value: &BencodeState) -> Result<Vec<Peer>, String> {
    compact_peers::<18>(&value.try_into_string_vec()?, "IPv6")
}

#[derive(Debug)]
pub struct PeerInfo {
    pub interval: u64,
    pub peers: Vec<Peer>,
}

impl PeerInfo {
    fn new(interval: u64, peers: Vec<Peer>) -> Self {
        let mut seen = HashSet::new();
        let (ipv4, ipv6): (Vec<_>, Vec<_>) = peers
            .into_iter()
            .filter(|peer| peer.0.port() != 0 && seen.insert(*peer))
            .partition(|peer| peer.0.is_ipv4());

        Self {
            interval,
            peers: [ipv4, ipv6].concat(),
        }
    }

    fn from_compact(interval: u64, bytes: &[u8]) -> Result<Self, String> {
        compact_peers::<6>(bytes, "IPv4").map(|peers| Self::new(interval, peers))
    }
}

impl TryFrom<BencodedDictionary> for PeerInfo {
    type Error = String;

    fn try_from(value: BencodedDictionary) -> Result<Self, Self::Error> {
        let invalid = || String::from("Error parsing PeerInfo, not valid.");
        let interval = value.get("interval").ok_or_else(invalid)?.try_into_int()?;
        let listed = value.get("peers").map(peers_field);
        let listed_ipv6 = value.get("peers6").map(peers6_field);
        let peers = match (listed, listed_ipv6) {
            (Some(Ok(peers)), Some(Ok(ipv6))) => [peers, ipv6].concat(),
            (Some(Err(_)), Some(Ok(ipv6))) if !ipv6.is_empty() => ipv6,
            (Some(Ok(peers)), _) | (None, Some(Ok(peers))) => peers,
            (Some(Err(reason)), _) | (None, Some(Err(reason))) => return Err(reason),
            (None, None) => return Err(invalid()),
        };

        Ok(Self::new(interval, peers))
    }
}

#[derive(Debug)]
pub enum TrackerError {
    Refused(String),
    InvalidResponse(String),
    Unreachable(String),
}

impl TrackerError {
    pub(super) fn is_transient_status(status: StatusCode) -> bool {
        status.is_server_error()
            || matches!(
                status,
                StatusCode::REQUEST_TIMEOUT | StatusCode::TOO_MANY_REQUESTS
            )
    }

    pub(super) fn from_status(status: StatusCode) -> Self {
        let reason = format!("HTTP {status}");
        if Self::is_transient_status(status) {
            Self::Unreachable(reason)
        } else {
            Self::Refused(reason)
        }
    }

    pub fn describe(self, url: &Url) -> String {
        let host = url.host_str().unwrap_or_default();
        let port = url
            .port()
            .map(|port| format!(":{port}"))
            .unwrap_or_default();
        let endpoint = format!("{}://{host}{port}", url.scheme());
        match self {
            Self::Refused(reason) => format!("tracker refused the announce: {reason}"),
            Self::InvalidResponse(reason) => {
                format!("invalid tracker response from {endpoint}: {reason}")
            }
            Self::Unreachable(reason) => {
                format!("could not reach the tracker at {endpoint}: {reason}")
            }
        }
    }
}

impl From<reqwest::Error> for TrackerError {
    fn from(error: reqwest::Error) -> Self {
        let error = error.without_url();
        let mut cause: &dyn Error = &error;
        while let Some(source) = cause.source() {
            cause = source;
        }
        Self::Unreachable(cause.to_string())
    }
}

#[derive(Clone, Debug)]
pub struct TrackerRequest {
    info_hash: [u8; 20],
    peer_id: String,
    port: u16,
    transfer: Transfer,
    key: u32,
    event: Option<Event>,
    public_discovery: bool,
}

impl TrackerRequest {
    pub fn from(info_hash: [u8; 20], peer_id: String, port: u16) -> Self {
        Self {
            info_hash,
            peer_id,
            port,
            transfer: Transfer::starting(0),
            key: rand::random(),
            event: None,
            public_discovery: false,
        }
    }

    pub(super) fn with_public_discovery(self) -> Self {
        Self {
            public_discovery: true,
            ..self
        }
    }

    pub fn with_transfer(&self, transfer: Transfer) -> Self {
        Self {
            transfer,
            ..self.clone()
        }
    }

    pub fn with_event(&self, event: Event) -> Self {
        Self {
            event: Some(event),
            ..self.clone()
        }
    }

    pub async fn announce_event(
        self,
        url: &Url,
        event: Event,
        transfer: Transfer,
        limit: Duration,
    ) -> bool {
        let request = self.with_transfer(transfer).with_event(event);
        tracing::info!(
            event = event.as_str(),
            downloaded = transfer.downloaded,
            left = transfer.left,
            "Sending tracker announce"
        );
        let answer = tokio::time::timeout(limit, request.fetch_peer_info(url)).await;

        matches!(answer, Ok(Ok(_)))
    }

    pub(super) fn announce_url(&self, url: &Url) -> String {
        format!(
            "{url}{}info_hash={}&peer_id={}&port={}&uploaded={}&downloaded={}&left={}&compact=1&numwant={}{}",
            if url.query().is_some() { '&' } else { '?' },
            percent_encode(&self.info_hash),
            self.peer_id,
            self.port,
            self.transfer.uploaded,
            self.transfer.downloaded,
            self.transfer.left,
            NUMBER_OF_WANTED_PEERS,
            self.event
                .map(|event| format!("&event={}", event.as_str()))
                .unwrap_or_default(),
        )
    }

    pub async fn fetch_peer_info(&self, url: &Url) -> Result<PeerInfo, TrackerError> {
        if self.public_discovery {
            return discovery::fetch_peer_info(self, url).await;
        }
        if url.scheme() == "udp" {
            return udp::announce(self, url).await;
        }

        let response = reqwest::get(self.announce_url(url)).await?;
        if TrackerError::is_transient_status(response.status()) {
            return Err(TrackerError::from_status(response.status()));
        }
        Self::read_http_response(response).await
    }

    pub(super) async fn fetch_udp_from(
        &self,
        url: &Url,
        address: SocketAddr,
    ) -> Result<PeerInfo, TrackerError> {
        udp::announce_to(self, url, address).await
    }

    pub(super) async fn read_http_response(
        mut response: reqwest::Response,
    ) -> Result<PeerInfo, TrackerError> {
        let response_too_large = || {
            TrackerError::InvalidResponse(format!(
                "response exceeds {MAX_HTTP_TRACKER_RESPONSE_BYTES} bytes"
            ))
        };
        if response
            .content_length()
            .is_some_and(|length| length > MAX_HTTP_TRACKER_RESPONSE_BYTES as u64)
        {
            return Err(response_too_large());
        }

        let mut body = Vec::new();
        while let Some(chunk) = response.chunk().await? {
            if chunk.len() > MAX_HTTP_TRACKER_RESPONSE_BYTES - body.len() {
                return Err(response_too_large());
            }
            body.extend_from_slice(&chunk);
        }

        let decoded = Bencode::decode_dict(body).map_err(TrackerError::InvalidResponse)?;

        if let Some(reason) = decoded.get("failure reason") {
            return Err(TrackerError::Refused(
                reason
                    .try_into_string()
                    .map_err(TrackerError::InvalidResponse)?,
            ));
        }

        PeerInfo::try_from(decoded).map_err(TrackerError::InvalidResponse)
    }
}

#[cfg(test)]
mod tests {
    use tokio::{
        io::{AsyncReadExt, AsyncWriteExt},
        net::TcpListener,
    };

    use super::*;

    fn request() -> TrackerRequest {
        TrackerRequest::from([0xab; 20], "id".into(), 6881).with_transfer(Transfer::starting(8))
    }

    fn endpoint() -> Url {
        Url::parse("http://t/announce").unwrap()
    }

    async fn announce_answered_with(status: &str) -> Result<PeerInfo, TrackerError> {
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let address = listener.local_addr().unwrap();
        let body = "d14:failure reason6:bannede";
        let reply = format!(
            "HTTP/1.1 {status}\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{body}",
            body.len()
        );
        let server = tokio::spawn(async move {
            let (mut stream, _) = listener.accept().await.unwrap();
            let mut request = [0; 4096];
            assert_ne!(stream.read(&mut request).await.unwrap(), 0);
            stream.write_all(reply.as_bytes()).await.unwrap();
        });
        let url = Url::parse(&format!("http://{address}/announce")).unwrap();
        let result = request().fetch_peer_info(&url).await;
        server.await.unwrap();
        result
    }

    #[tokio::test]
    async fn a_busy_tracker_is_unreachable_even_when_it_gives_a_failure_reason() {
        for status in [
            "503 Service Unavailable",
            "408 Request Timeout",
            "429 Too Many Requests",
        ] {
            let result = announce_answered_with(status).await;
            assert!(
                matches!(result, Err(TrackerError::Unreachable(_))),
                "{status}: {result:?}"
            );
        }

        let refused = announce_answered_with("403 Forbidden").await;
        assert!(
            matches!(&refused, Err(TrackerError::Refused(reason)) if reason == "banned"),
            "{refused:?}"
        );
    }

    async fn read_http_response(reply: Vec<u8>) -> Result<PeerInfo, TrackerError> {
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let address = listener.local_addr().unwrap();
        let server = tokio::spawn(async move {
            let (mut stream, _) = listener.accept().await.unwrap();
            let mut request = [0; 4096];
            assert_ne!(stream.read(&mut request).await.unwrap(), 0);
            stream.write_all(&reply).await.unwrap();
        });
        let response = reqwest::get(format!("http://{address}/announce"))
            .await
            .unwrap();
        let result = TrackerRequest::read_http_response(response).await;
        server.await.unwrap();
        result
    }

    #[tokio::test]
    async fn a_small_chunked_response_is_decoded() {
        let response = read_http_response(
            b"HTTP/1.1 200 OK\r\nTransfer-Encoding: chunked\r\nConnection: close\r\n\r\nF\r\nd8:intervali60e\r\nA\r\n5:peers0:e\r\n0\r\n\r\n"
                .to_vec(),
        )
        .await
        .unwrap();

        assert_eq!(response.interval, 60);
        assert!(response.peers.is_empty());
    }

    #[tokio::test]
    async fn an_oversized_declared_response_is_rejected_before_reading_the_body() {
        let reply = format!(
            "HTTP/1.1 200 OK\r\nContent-Length: {}\r\nConnection: close\r\n\r\n",
            MAX_HTTP_TRACKER_RESPONSE_BYTES + 1
        );

        assert!(matches!(
            read_http_response(reply.into_bytes()).await,
            Err(TrackerError::InvalidResponse(reason)) if reason.starts_with("response exceeds")
        ));
    }

    #[tokio::test]
    async fn an_oversized_chunked_response_is_rejected_at_the_limit() {
        let mut reply = format!(
            "HTTP/1.1 200 OK\r\nTransfer-Encoding: chunked\r\nConnection: close\r\n\r\n{MAX_HTTP_TRACKER_RESPONSE_BYTES:X}\r\n"
        )
        .into_bytes();
        reply.resize(reply.len() + MAX_HTTP_TRACKER_RESPONSE_BYTES, b'x');
        reply.extend_from_slice(b"\r\n1\r\nx\r\n0\r\n\r\n");

        assert!(matches!(
            read_http_response(reply).await,
            Err(TrackerError::InvalidResponse(reason)) if reason.starts_with("response exceeds")
        ));
    }

    async fn decode(body: &[u8]) -> Result<PeerInfo, TrackerError> {
        let head = format!(
            "HTTP/1.1 200 OK\r\nContent-Length: {}\r\nConnection: close\r\n\r\n",
            body.len()
        );
        read_http_response([head.as_bytes(), body].concat()).await
    }

    async fn addresses(body: &[u8]) -> Vec<String> {
        decode(body)
            .await
            .unwrap()
            .peers
            .iter()
            .map(Peer::address)
            .collect()
    }

    fn bytes_field(key: &str, value: &[u8]) -> Vec<u8> {
        [
            format!("{}:{key}{}:", key.len(), value.len()).as_bytes(),
            value,
        ]
        .concat()
    }

    fn response(fields: &[Vec<u8>]) -> Vec<u8> {
        [
            b"d8:intervali60e".as_slice(),
            &fields.concat(),
            b"e".as_slice(),
        ]
        .concat()
    }

    fn dictionary_list(entries: &[String]) -> Vec<u8> {
        format!("5:peersl{}e", entries.concat()).into_bytes()
    }

    fn entry(ip: &str, port: i64) -> String {
        format!("d2:ip{}:{ip}4:porti{port}ee", ip.len())
    }

    const V4: [u8; 6] = [8, 8, 4, 4, 0x1a, 0xe1];
    const V6: [u8; 18] = [
        0x26, 0x06, 0x47, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0x11, 0x11, 0x1a, 0xe1,
    ];
    const V4_TEXT: &str = "8.8.4.4:6881";
    const V6_TEXT: &str = "[2606:4700::1111]:6881";

    #[tokio::test]
    async fn compact_ipv6_peers_are_accepted_on_their_own_and_after_ipv4_peers() {
        assert_eq!(
            addresses(&response(&[bytes_field("peers6", &V6)])).await,
            [V6_TEXT]
        );
        assert_eq!(
            addresses(&response(&[
                bytes_field("peers6", &V6),
                bytes_field("peers", &V4)
            ]))
            .await,
            [V4_TEXT, V6_TEXT]
        );
        assert_eq!(
            addresses(&response(&[
                bytes_field("peers", b""),
                bytes_field("peers6", &V6)
            ]))
            .await,
            [V6_TEXT]
        );
    }

    #[tokio::test]
    async fn a_dictionary_list_is_accepted_with_or_without_peer_ids() {
        let with_id = "d2:ip7:8.8.4.47:peer id3:abc4:porti6881ee".to_string();
        let body = response(&[dictionary_list(&[entry("2606:4700::1111", 6881), with_id])]);

        assert_eq!(addresses(&body).await, [V4_TEXT, V6_TEXT]);
    }

    #[tokio::test]
    async fn mapped_and_repeated_addresses_become_one_ipv4_peer() {
        let body = response(&[dictionary_list(&[
            entry("::ffff:8.8.4.4", 6881),
            entry("8.8.4.4", 6881),
        ])]);

        assert_eq!(addresses(&body).await, [V4_TEXT]);
    }

    #[tokio::test]
    async fn unusable_entries_are_skipped() {
        let body = response(&[dictionary_list(&[
            entry("localhost", 6881),
            entry("8.8.8.8", 0),
            entry("8.8.8.8", -1),
            entry("8.8.8.8", 65536 + 6881),
            "d2:ip7:8.8.8.8e".into(),
            "d4:porti6881ee".into(),
            "d2:ipi1e4:porti6881ee".into(),
            "i7e".into(),
            entry("8.8.4.4", 6881),
        ])]);

        assert_eq!(addresses(&body).await, [V4_TEXT]);
    }

    #[tokio::test]
    async fn a_dictionary_list_without_a_usable_entry_is_invalid() {
        let body = response(&[dictionary_list(&[entry("localhost", 6881)])]);

        assert!(matches!(
            decode(&body).await,
            Err(TrackerError::InvalidResponse(_))
        ));
    }

    #[tokio::test]
    async fn compact_entries_without_a_port_are_skipped() {
        let body = response(&[
            bytes_field("peers", &[8, 8, 4, 4, 0, 0]),
            bytes_field("peers6", &[&V6[..16], &[0, 0]].concat()),
        ]);

        assert!(addresses(&body).await.is_empty());
    }

    #[tokio::test]
    async fn one_malformed_list_does_not_hide_the_other() {
        for body in [
            response(&[bytes_field("peers", &V4), bytes_field("peers6", &V6[..17])]),
            response(&[bytes_field("peers", &V4), b"6:peers6i1e".to_vec()]),
        ] {
            assert_eq!(addresses(&body).await, [V4_TEXT]);
        }
        let body = response(&[bytes_field("peers", &V4[..5]), bytes_field("peers6", &V6)]);
        assert_eq!(addresses(&body).await, [V6_TEXT]);
    }

    #[tokio::test]
    async fn responses_without_a_decodable_list_are_invalid() {
        for (body, expected) in [
            (response(&[]), "not valid"),
            (
                response(&[bytes_field("peers", &V4[..5])]),
                "incomplete IPv4",
            ),
            (
                response(&[bytes_field("peers6", &V6[..17])]),
                "incomplete IPv6",
            ),
            (
                response(&[
                    bytes_field("peers", &V4[..5]),
                    bytes_field("peers6", &V6[..17]),
                ]),
                "incomplete IPv4",
            ),
            (
                response(&[bytes_field("peers", &V4[..5]), bytes_field("peers6", b"")]),
                "incomplete IPv4",
            ),
        ] {
            assert!(matches!(
                decode(&body).await,
                Err(TrackerError::InvalidResponse(reason)) if reason.contains(expected)
            ));
        }
    }

    #[test]
    fn an_event_is_appended_to_the_announce_url() {
        assert!(
            request()
                .with_event(Event::Stopped)
                .announce_url(&endpoint())
                .ends_with("&event=stopped")
        );
    }

    #[test]
    fn announce_parameters_extend_an_existing_query() {
        let url = Url::parse("http://t/announce?passkey=secret").unwrap();

        assert!(
            request()
                .announce_url(&url)
                .starts_with("http://t/announce?passkey=secret&info_hash=%ab%ab")
        );
    }

    #[test]
    fn announce_parameters_start_the_query_of_a_plain_url() {
        assert!(
            request()
                .announce_url(&endpoint())
                .starts_with("http://t/announce?info_hash=%ab%ab")
        );
    }

    #[test]
    fn a_request_without_an_event_has_no_event_in_its_url() {
        assert!(!request().announce_url(&endpoint()).contains("event="));
    }
}
