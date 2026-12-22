mod udp;

use std::{error::Error, net::SocketAddr, time::Duration};

use reqwest::Url;

use super::{
    bencode::{Bencode, BencodedDictionary},
    constants::NUMBER_OF_WANTED_PEERS,
    discovery,
    utils::percent_encode,
};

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

#[derive(Debug, Clone)]
pub struct Peer {
    pub ip: String,
    pub port: u16,
}

impl Peer {
    pub fn address(&self) -> String {
        format!("{}:{}", self.ip, self.port)
    }
}

impl TryFrom<BencodedDictionary> for Peer {
    type Error = String;

    fn try_from(value: BencodedDictionary) -> Result<Self, Self::Error> {
        if !value.contains_key("peer id")
            || !value.contains_key("ip")
            || !value.contains_key("port")
        {
            return Err(String::from("Error parsing Peer, not valid."));
        }

        Ok(Peer {
            ip: value.get("ip").unwrap().try_into_string()?,
            port: value.get("port").unwrap().try_into_int()? as u16,
        })
    }
}

impl From<&[u8; 6]> for Peer {
    fn from(&[a, b, c, d, high, low]: &[u8; 6]) -> Self {
        Self {
            ip: format!("{a}.{b}.{c}.{d}"),
            port: u16::from_be_bytes([high, low]),
        }
    }
}

#[derive(Debug)]
pub struct PeerInfo {
    pub interval: u64,
    pub peers: Vec<Peer>,
}

impl PeerInfo {
    fn from_compact(interval: u64, bytes: &[u8]) -> Result<Self, String> {
        let (peers, remainder) = bytes.as_chunks::<6>();
        if !remainder.is_empty() {
            return Err("incomplete IPv4 peer address".into());
        }

        Ok(Self {
            interval,
            peers: peers.iter().map(Peer::from).collect(),
        })
    }

    pub fn ip_v4_peers(&self) -> Vec<Peer> {
        self.peers
            .iter()
            .filter(|peer| !peer.ip.contains(":"))
            .cloned()
            .collect()
    }
}

impl TryFrom<BencodedDictionary> for PeerInfo {
    type Error = String;

    fn try_from(value: BencodedDictionary) -> Result<Self, Self::Error> {
        if !value.contains_key("interval") || !value.contains_key("peers") {
            return Err(String::from("Error parsing PeerInfo, not valid."));
        }

        let interval = value["interval"].try_into_int()?;
        let peers = value["peers"].try_into_string_vec()?;
        Self::from_compact(interval, &peers)
    }
}

#[derive(Debug)]
pub enum TrackerError {
    Refused(String),
    InvalidResponse(String),
    Unreachable(String),
}

impl TrackerError {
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
    uploaded: u64,
    downloaded: u64,
    left: u64,
    key: u32,
    event: Option<Event>,
    public_discovery: bool,
}

impl TrackerRequest {
    pub fn from(info_hash: [u8; 20], peer_id: String, port: u16, left: u64) -> Self {
        Self {
            info_hash,
            peer_id,
            port,
            left,
            uploaded: 0,
            downloaded: 0,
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

    pub fn with_event(&self, event: Event) -> Self {
        Self {
            event: Some(event),
            ..self.clone()
        }
    }

    pub async fn announce_terminal(self, url: &Url, event: Event, downloaded: u64, left: u64) {
        let request = Self {
            downloaded,
            left,
            event: Some(event),
            ..self
        };
        tracing::info!(
            event = event.as_str(),
            downloaded,
            left,
            "Sending tracker announce"
        );
        let _ = tokio::time::timeout(Duration::from_secs(2), request.fetch_peer_info(url)).await;
    }

    pub(super) fn announce_url(&self, url: &Url) -> String {
        format!(
            "{url}{}info_hash={}&peer_id={}&port={}&uploaded={}&downloaded={}&left={}&compact=1&numwant={}{}",
            if url.query().is_some() { '&' } else { '?' },
            percent_encode(&self.info_hash),
            self.peer_id,
            self.port,
            self.uploaded,
            self.downloaded,
            self.left,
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

        Self::read_http_response(reqwest::get(self.announce_url(url)).await?).await
    }

    pub(super) async fn fetch_udp_from(
        &self,
        url: &Url,
        address: SocketAddr,
    ) -> Result<PeerInfo, TrackerError> {
        udp::announce_to(self, url, address).await
    }

    pub(super) async fn read_http_response(
        response: reqwest::Response,
    ) -> Result<PeerInfo, TrackerError> {
        let response = response.bytes().await?;
        let decoded =
            Bencode::decode_dict(response.to_vec()).map_err(TrackerError::InvalidResponse)?;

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
    use super::*;

    fn request() -> TrackerRequest {
        TrackerRequest::from([0xab; 20], "id".into(), 6881, 8)
    }

    fn endpoint() -> Url {
        Url::parse("http://t/announce").unwrap()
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
