use std::time::Duration;

use reqwest::Error;

use super::{
    bencode::{Bencode, BencodedDictionary},
    constants::NUMBER_OF_WANTED_PEERS,
};

pub fn is_http(url: &str) -> bool {
    let url = url.to_ascii_lowercase();
    url.starts_with("http://") || url.starts_with("https://")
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

impl TryFrom<&[u8]> for Peer {
    type Error = String;

    fn try_from(chunk: &[u8]) -> Result<Self, Self::Error> {
        let ip = &chunk[0..4];
        let port = &chunk[4..6];

        Ok(Peer {
            ip: format!("{}.{}.{}.{}", ip[0], ip[1], ip[2], ip[3]),
            port: u16::from_be_bytes(port.try_into().unwrap()),
        })
    }
}

#[derive(Debug)]
pub struct PeerInfo {
    pub interval: u64,
    pub peers: Vec<Peer>,
}

impl PeerInfo {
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

        Ok(PeerInfo {
            interval: value.get("interval").unwrap().try_into_int()?,
            peers: value
                .get("peers")
                .unwrap()
                .try_into_string_vec()?
                .as_chunks::<6>()
                .0
                .iter()
                .map(|chunk| Peer::try_from(chunk.as_slice()))
                .collect::<Result<Vec<Peer>, _>>()?,
        })
    }
}

#[derive(Debug)]
pub enum TrackerResponse {
    Failure(String),
    Success(PeerInfo),
}

#[derive(Clone, Debug)]
pub struct TrackerRequest {
    url: String,
    info_hash: String,
    peer_id: String,
    port: u32,
    uploaded: String,
    downloaded: String,
    left: String,
    compact: bool,
    event: Option<Event>,
}

impl TrackerRequest {
    pub fn from(info_hash: String, peer_id: String, port: u32, left: u64) -> Self {
        Self {
            url: String::new(),
            info_hash,
            peer_id,
            port,
            left: left.to_string(),
            uploaded: "0".into(),
            downloaded: "0".into(),

            // NOTE: Default to compact format to support larger palette of peers.
            compact: true,
            event: None,
        }
    }

    pub fn for_tracker(&self, url: &str) -> Self {
        Self {
            url: url.to_string(),
            ..self.clone()
        }
    }

    pub fn with_event(&self, event: Event) -> Self {
        Self {
            event: Some(event),
            ..self.clone()
        }
    }

    pub async fn announce_terminal(&self, event: Event, downloaded: u64, left: u64) {
        let request = Self {
            downloaded: downloaded.to_string(),
            left: left.to_string(),
            ..self.with_event(event)
        };
        tracing::info!(
            event = event.as_str(),
            downloaded,
            left,
            "Sending tracker announce"
        );
        let _ = tokio::time::timeout(Duration::from_secs(2), reqwest::get(request.announce_url()))
            .await;
    }

    pub fn announce_url(&self) -> String {
        format!(
            "{}{}info_hash={}&peer_id={}&port={}&uploaded={}&downloaded={}&left={}&compact={}&numwant={}{}",
            self.url,
            if self.url.contains('?') { '&' } else { '?' },
            self.info_hash,
            self.peer_id,
            self.port,
            self.uploaded,
            self.downloaded,
            self.left,
            if self.compact { 1 } else { 0 },
            NUMBER_OF_WANTED_PEERS,
            self.event
                .map(|event| format!("&event={}", event.as_str()))
                .unwrap_or_default(),
        )
    }

    pub async fn fetch_peer_info(&self) -> Result<TrackerResponse, Error> {
        let response = reqwest::get(self.announce_url()).await?.bytes().await?;

        let decoded_response = match Bencode::decode_dict(response.to_vec()) {
            Ok(decoded) => decoded,
            Err(err) => return Ok(TrackerResponse::Failure(err)),
        };

        if decoded_response.contains_key("failure reason") {
            return Ok(TrackerResponse::Failure(
                match decoded_response
                    .get("failure reason")
                    .unwrap()
                    .try_into_string()
                {
                    Ok(val) => val,
                    Err(_) => "Failed to parse TrackerResponse.".to_string(),
                },
            ));
        }

        Ok(match PeerInfo::try_from(decoded_response) {
            Ok(parsed_info) => TrackerResponse::Success(parsed_info),
            Err(err) => TrackerResponse::Failure(err),
        })
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn request() -> TrackerRequest {
        TrackerRequest::from("%ab".into(), "id".into(), 6881, 8).for_tracker("http://t/announce")
    }

    #[test]
    fn an_event_is_appended_to_the_announce_url() {
        assert!(
            request()
                .with_event(Event::Stopped)
                .announce_url()
                .ends_with("&event=stopped")
        );
    }

    #[test]
    fn announce_parameters_extend_an_existing_query() {
        let request = TrackerRequest {
            url: "http://t/announce?passkey=secret".into(),
            ..request()
        };

        assert!(
            request
                .announce_url()
                .starts_with("http://t/announce?passkey=secret&info_hash=%ab&")
        );
    }

    #[test]
    fn announce_parameters_start_the_query_of_a_plain_url() {
        assert!(
            request()
                .announce_url()
                .starts_with("http://t/announce?info_hash=%ab&")
        );
    }

    #[test]
    fn a_request_without_an_event_has_no_event_in_its_url() {
        assert!(!request().announce_url().contains("event="));
    }
}
