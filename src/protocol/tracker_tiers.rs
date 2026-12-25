use std::{
    collections::HashSet,
    sync::{Arc, Mutex, MutexGuard, PoisonError},
    time::Duration,
};

use rand::seq::SliceRandom;
use reqwest::Url;
use tokio::task::JoinSet;

use super::{
    constants::{FAREWELL_TIMEOUT, TRACKER_TIMEOUT},
    tracker::{Event, PeerInfo, TrackerError, TrackerRequest, Transfer, tracker_url},
};

#[derive(Debug)]
struct Roster {
    tiers: Vec<Vec<Url>>,
    joined: HashSet<Url>,
    answered: HashSet<Url>,
    told_completed: HashSet<Url>,
    finished_at: Option<Transfer>,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct AnnounceFailure {
    pub reason: String,
    pub is_definitive: bool,
}

#[derive(Clone, Debug)]
pub struct TrackerTiers {
    request: TrackerRequest,
    roster: Arc<Mutex<Roster>>,
    prefer_peers: bool,
}

impl TrackerTiers {
    pub fn new(request: TrackerRequest, tiers: Vec<Vec<String>>) -> Self {
        let tiers = tiers
            .into_iter()
            .map(|tier| {
                let mut tier: Vec<_> = tier.iter().filter_map(|url| tracker_url(url)).collect();
                tier.shuffle(&mut rand::rng());
                tier
            })
            .filter(|tier| !tier.is_empty())
            .collect();

        Self {
            request,
            roster: Arc::new(Mutex::new(Roster {
                tiers,
                joined: HashSet::new(),
                answered: HashSet::new(),
                told_completed: HashSet::new(),
                finished_at: None,
            })),
            prefer_peers: false,
        }
    }

    pub fn with_public_discovery(self) -> Self {
        Self {
            request: self.request.with_public_discovery(),
            prefer_peers: true,
            ..self
        }
    }

    fn roster(&self) -> MutexGuard<'_, Roster> {
        self.roster.lock().unwrap_or_else(PoisonError::into_inner)
    }

    fn promote(&self, url: &Url) {
        let mut roster = self.roster();
        let found = roster.tiers.iter_mut().find_map(|tier| {
            let position = tier.iter().position(|candidate| candidate == url)?;
            Some((tier, position))
        });

        if let Some((tier, position)) = found {
            tier[..=position].rotate_right(1);
        }
    }

    async fn announce_to(
        &self,
        url: &Url,
        transfer: Transfer,
    ) -> Result<PeerInfo, AnnounceFailure> {
        let is_joining = self.roster().joined.insert(url.clone());
        let current = self.request.with_transfer(transfer);
        let request = if is_joining {
            current.with_event(Event::Started)
        } else {
            current
        };

        let result = tokio::time::timeout(TRACKER_TIMEOUT, request.fetch_peer_info(url))
            .await
            .unwrap_or_else(|_| Err(TrackerError::Unreachable("timed out".into())))
            .map_err(|error| AnnounceFailure {
                is_definitive: matches!(error, TrackerError::Refused(_)),
                reason: error.describe(url),
            });

        if result.is_ok() {
            self.roster().answered.insert(url.clone());
        } else if is_joining {
            self.roster().joined.remove(url);
        }

        result
    }

    pub async fn announce(&self, transfer: Transfer) -> Result<PeerInfo, AnnounceFailure> {
        let candidates = self.roster().tiers.concat();
        let mut reasons = Vec::new();
        let mut is_definitive = true;
        let mut empty_response: Option<PeerInfo> = None;

        for url in candidates {
            match self.announce_to(&url, transfer).await {
                Ok(peer_info) if self.prefer_peers && peer_info.peers.is_empty() => {
                    if empty_response
                        .as_ref()
                        .is_none_or(|current| peer_info.interval < current.interval)
                    {
                        empty_response = Some(peer_info);
                    }
                }
                Ok(peer_info) => {
                    self.promote(&url);
                    return Ok(peer_info);
                }
                Err(failure) => {
                    tracing::info!("Announce failed: {}", failure.reason);
                    is_definitive &= failure.is_definitive;
                    if !reasons.contains(&failure.reason) {
                        reasons.push(failure.reason);
                    }
                }
            }
        }

        empty_response.ok_or_else(|| AnnounceFailure {
            reason: if reasons.is_empty() {
                "the torrent lists no supported tracker (HTTP, HTTPS or UDP with a port)"
                    .to_string()
            } else {
                reasons.join("; ")
            },
            is_definitive,
        })
    }

    pub fn download_finished(&self, transfer: Transfer) {
        self.roster().finished_at.get_or_insert(transfer);
    }

    pub fn owes_completed(&self) -> bool {
        let roster = self.roster();

        roster.finished_at.is_some() && !roster.answered.is_subset(&roster.told_completed)
    }

    pub async fn announce_completed(&self, transfer: Transfer) {
        let untold = self.claim_untold(|roster| &roster.answered);
        self.tell_completed(untold, transfer, TRACKER_TIMEOUT).await;
    }

    pub async fn announce_completed_before_leaving(&self, transfer: Transfer) {
        let untold = self.claim_untold(|roster| &roster.joined);
        self.tell_completed(untold, transfer, FAREWELL_TIMEOUT)
            .await;
    }

    fn claim_untold(&self, audience: impl Fn(&Roster) -> &HashSet<Url>) -> Vec<Url> {
        let mut roster = self.roster();
        let untold = audience(&roster)
            .difference(&roster.told_completed)
            .cloned()
            .collect::<Vec<_>>();

        roster.told_completed.extend(untold.iter().cloned());

        untold
    }

    async fn tell_completed(&self, untold: Vec<Url>, transfer: Transfer, limit: Duration) {
        let finished_at = self.roster().finished_at.unwrap_or(transfer);
        let transfer = Transfer {
            uploaded: transfer.uploaded.max(finished_at.uploaded),
            ..finished_at
        };
        let mut announces: JoinSet<Option<Url>> = untold
            .into_iter()
            .map(|url| {
                let request = self.request.clone();
                async move {
                    let accepted = request
                        .announce_event(&url, Event::Completed, transfer, limit)
                        .await;
                    (!accepted).then_some(url)
                }
            })
            .collect();

        while let Some(announced) = announces.join_next().await {
            if let Ok(Some(url)) = announced {
                let mut roster = self.roster();
                roster.answered.remove(&url);
                roster.told_completed.remove(&url);
            }
        }
    }

    pub async fn announce_terminal(&self, event: Event, transfer: Transfer) {
        let mut announces: JoinSet<()> = self
            .roster()
            .joined
            .iter()
            .cloned()
            .map(|url| {
                let request = self.request.clone();
                async move {
                    request
                        .announce_event(&url, event, transfer, FAREWELL_TIMEOUT)
                        .await;
                }
            })
            .collect();

        while announces.join_next().await.is_some() {}
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use tokio::{
        io::{AsyncReadExt, AsyncWriteExt},
        net::{TcpListener, UdpSocket},
    };

    const ACCEPTED: &str = "d8:intervali1800e5:peers6:\x7f\x00\x00\x01\x1a\x0ae";
    const EMPTY: &str = "d8:intervali1800e5:peers0:e";
    const REFUSED: &str = "d14:failure reason6:bannede";
    const NO_USABLE_DICTIONARY: &str = "d8:intervali1800e5:peersld2:ip9:localhost4:porti6881eeee";
    const DICTIONARIES: &str = "d8:intervali1800e5:peersld2:ip9:127.0.0.17:peer id3:abc4:porti6881eed2:ip3:::14:porti6881eeee";
    const UDP_PEERS: &[u8] = b"\0\0\x07\x08\0\0\0\x01\0\0\0\x02\x7f\0\0\x01\x1a\xe1";

    const FRESH: Transfer = Transfer::starting(8);
    const PROGRESSED: Transfer = Transfer {
        uploaded: 2,
        downloaded: 5,
        left: 3,
    };

    fn figures(downloaded: u64, left: u64) -> Transfer {
        Transfer {
            downloaded,
            left,
            ..FRESH
        }
    }

    async fn answer_udp(socket: &UdpSocket, action: u32, body: &[u8]) -> Vec<u8> {
        let mut buffer = [0; 1024];
        let (len, client) = socket.recv_from(&mut buffer).await.unwrap();
        assert_eq!(len, 16);
        assert_eq!(&buffer[..12], b"\0\0\x04\x17\x27\x10\x19\x80\0\0\0\0");

        let mut stale = [b"\0\0\0\x03".as_slice(), &buffer[12..16], b"stale"].concat();
        stale[4] ^= 1;
        socket.send_to(&stale, client).await.unwrap();
        let connect = [b"\0\0\0\0".as_slice(), &buffer[12..16], b"abcdefgh"].concat();
        socket.send_to(&connect, client).await.unwrap();

        let (len, sender) = socket.recv_from(&mut buffer).await.unwrap();
        assert_eq!(sender, client);
        assert_eq!(&buffer[..12], b"abcdefgh\0\0\0\x01");
        let response = [action.to_be_bytes().as_slice(), &buffer[12..16], body].concat();
        socket.send_to(&response, client).await.unwrap();
        buffer[..len].to_vec()
    }

    struct FakeTracker {
        url: String,
        requests: Arc<Mutex<Vec<String>>>,
        body: Arc<Mutex<&'static str>>,
    }

    impl FakeTracker {
        async fn start(body: &'static str) -> Self {
            let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
            let url = format!("http://{}/announce", listener.local_addr().unwrap());
            let requests = Arc::new(Mutex::new(Vec::new()));
            let body = Arc::new(Mutex::new(body));
            let (seen, reply) = (requests.clone(), body.clone());

            tokio::spawn(async move {
                while let Ok((mut stream, _)) = listener.accept().await {
                    let mut buffer = [0; 4096];
                    let length = stream.read(&mut buffer).await.unwrap();
                    let head = String::from_utf8_lossy(&buffer[..length]).into_owned();
                    seen.lock()
                        .unwrap()
                        .push(head.lines().next().unwrap().to_string());
                    let body = *reply.lock().unwrap();
                    let response = format!(
                        "HTTP/1.1 200 OK\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{body}",
                        body.len()
                    );
                    stream.write_all(response.as_bytes()).await.unwrap();
                }
            });

            Self {
                url,
                requests,
                body,
            }
        }

        fn reply_with(&self, body: &'static str) {
            *self.body.lock().unwrap() = body;
        }

        fn events(&self) -> Vec<Option<String>> {
            self.requests
                .lock()
                .unwrap()
                .iter()
                .map(|line| {
                    let (_, event) = line.split_once("&event=")?;
                    event.split_whitespace().next().map(str::to_string)
                })
                .collect()
        }
    }

    fn event(name: &str) -> Option<String> {
        Some(name.to_string())
    }

    fn tiers(tiers: Vec<Vec<&str>>) -> TrackerTiers {
        TrackerTiers::new(
            TrackerRequest::from([0xab; 20], "-RS0001-123456789012".into(), 6881),
            tiers
                .into_iter()
                .map(|tier| tier.into_iter().map(String::from).collect())
                .collect(),
        )
    }

    #[tokio::test]
    async fn an_unreachable_http_tracker_falls_through_to_udp() {
        let socket = UdpSocket::bind("127.0.0.1:0").await.unwrap();
        let url = format!("udp://{}/dir?a=b&c=d", socket.local_addr().unwrap());
        let trackers = tiers(vec![vec!["http://127.0.0.1:1/announce"], vec![&url]]);
        let server = tokio::spawn(async move { answer_udp(&socket, 1, UDP_PEERS).await });

        let info = trackers.announce(FRESH).await.unwrap();
        assert_eq!(info.interval, 1800);
        assert_eq!(info.peers.len(), 1);
        assert_eq!(info.peers[0].address(), "127.0.0.1:6881");
        let request = server.await.unwrap();
        assert_eq!(&request[16..36], &[0xab; 20]);
        assert_eq!(&request[36..56], b"-RS0001-123456789012");
        assert_eq!(&request[56..64], &0_u64.to_be_bytes());
        assert_eq!(&request[64..72], &8_u64.to_be_bytes());
        assert_eq!(&request[72..80], &0_u64.to_be_bytes());
        assert_eq!(&request[80..84], &2_u32.to_be_bytes());
        assert_eq!(&request[92..96], &100_u32.to_be_bytes());
        assert_eq!(&request[96..98], &6881_u16.to_be_bytes());
        assert_eq!(&request[98..], b"\x02\x0c/dir?a=b&c=d");
    }

    #[tokio::test]
    async fn udp_reannounces_and_terminal_events_use_the_same_session() {
        for (event, code, downloaded, left) in [
            (Event::Completed, 1_u32, 8, 0),
            (Event::Stopped, 3_u32, 5, 3),
        ] {
            let socket = UdpSocket::bind("127.0.0.1:0").await.unwrap();
            let url = format!("udp://{}", socket.local_addr().unwrap());
            let trackers = tiers(vec![vec![&url]]);
            let server = tokio::spawn(async move {
                let first = answer_udp(&socket, 1, UDP_PEERS).await;
                let next = answer_udp(&socket, 1, UDP_PEERS).await;
                let last = answer_udp(&socket, 1, UDP_PEERS).await;
                (first, next, last)
            });

            trackers.announce(FRESH).await.unwrap();
            trackers.announce(FRESH).await.unwrap();
            trackers
                .announce_terminal(event, figures(downloaded, left))
                .await;
            let (first, next, last) = tokio::time::timeout(Duration::from_secs(2), server)
                .await
                .unwrap()
                .unwrap();
            assert_eq!(first.len(), 98);
            assert_eq!(&first[88..92], &next[88..92]);
            assert_eq!(&first[88..92], &last[88..92]);
            assert_eq!(&next[80..84], &0_u32.to_be_bytes());
            assert_eq!(&last[80..84], &code.to_be_bytes());
            assert_eq!(&last[56..64], &downloaded.to_be_bytes());
            assert_eq!(&last[64..72], &left.to_be_bytes());
        }
    }

    #[tokio::test]
    async fn invalid_udp_responses_allow_http_fallback() {
        for (action, body) in [(0, UDP_PEERS), (1, &UDP_PEERS[..17]), (1, &[])] {
            let socket = UdpSocket::bind("127.0.0.1:0").await.unwrap();
            let url = format!("udp://{}/announce", socket.local_addr().unwrap());
            let backup = FakeTracker::start(ACCEPTED).await;
            let trackers = tiers(vec![vec![&url], vec![&backup.url]]);
            let server = tokio::spawn(async move { answer_udp(&socket, action, body).await });

            trackers.announce(FRESH).await.unwrap();
            tokio::time::timeout(Duration::from_secs(2), server)
                .await
                .unwrap()
                .unwrap();
            assert_eq!(backup.events(), [event("started")]);
        }
    }

    #[tokio::test]
    async fn a_udp_refusal_reports_the_reason_and_leaves_no_session() {
        let socket = UdpSocket::bind("127.0.0.1:0").await.unwrap();
        let url = format!(
            "udp://{}/announce?passkey=secret",
            socket.local_addr().unwrap()
        );
        let trackers = tiers(vec![vec![&url]]);
        let server = tokio::spawn(async move { answer_udp(&socket, 3, b"denied").await });

        let error = trackers.announce(FRESH).await.unwrap_err().reason;
        assert!(error.contains("denied"), "{error}");
        assert!(!error.contains("secret"), "{error}");
        assert!(trackers.roster().joined.is_empty());
        server.await.unwrap();
    }

    #[tokio::test(start_paused = true)]
    async fn a_silent_udp_tracker_times_out_without_exposing_its_path() {
        let silent = UdpSocket::bind("127.0.0.1:0").await.unwrap();
        let address = silent.local_addr().unwrap();
        let url = format!("udp://{address}/secret/announce");
        let error = tiers(vec![vec![&url]])
            .announce(FRESH)
            .await
            .unwrap_err()
            .reason;

        assert!(error.contains("timed out"), "{error}");
        assert!(error.contains(&address.to_string()), "{error}");
        assert!(!error.contains("secret"), "{error}");
    }

    #[tokio::test]
    async fn connection_errors_include_the_endpoint_and_cause_without_secrets() {
        let url = "http://user:password@127.0.0.1:1/private-key/announce?passkey=secret";
        let error = tiers(vec![vec![url]])
            .announce(FRESH)
            .await
            .unwrap_err()
            .reason;

        assert!(error.contains("127.0.0.1:1"), "{error}");
        assert!(error.to_lowercase().contains("refused"), "{error}");
        for private in [
            "user",
            "password",
            "private-key",
            "secret",
            "info_hash",
            "peer_id",
        ] {
            assert!(!error.contains(private), "{error}");
        }
    }

    #[tokio::test]
    async fn a_refusing_tier_falls_through_to_the_next() {
        let refusing = FakeTracker::start(REFUSED).await;
        let accepting = FakeTracker::start(ACCEPTED).await;
        let trackers = tiers(vec![vec![&refusing.url], vec![&accepting.url]]);

        assert_eq!(trackers.announce(FRESH).await.unwrap().peers.len(), 1);
        assert_eq!(refusing.events(), [event("started")]);
        assert_eq!(accepting.events(), [event("started")]);
    }

    #[tokio::test]
    async fn a_malformed_peer_list_falls_through_to_the_next_tier() {
        for body in [
            NO_USABLE_DICTIONARY,
            "d8:intervali1800e5:peers1:xe",
            "d8:intervali1800e5:peers7:\x7f\x00\x00\x01\x1a\x0axe",
        ] {
            let malformed = FakeTracker::start(body).await;
            let accepting = FakeTracker::start(ACCEPTED).await;
            let trackers = tiers(vec![vec![&malformed.url], vec![&accepting.url]]);

            assert_eq!(
                trackers.announce(FRESH).await.unwrap().peers.len(),
                1,
                "{body:?}"
            );
            assert_eq!(accepting.events(), [event("started")], "{body:?}");
        }
    }

    #[tokio::test]
    async fn a_dictionary_peer_list_is_accepted() {
        let tracker = FakeTracker::start(DICTIONARIES).await;

        let peers = tiers(vec![vec![&tracker.url]])
            .announce(FRESH)
            .await
            .unwrap()
            .peers;

        assert_eq!(
            peers.iter().map(|peer| peer.address()).collect::<Vec<_>>(),
            ["127.0.0.1:6881", "[::1]:6881"]
        );
    }

    #[tokio::test]
    async fn an_empty_compact_peer_list_is_a_success() {
        let primary = FakeTracker::start(EMPTY).await;
        let backup = FakeTracker::start(ACCEPTED).await;
        let trackers = tiers(vec![vec![&primary.url], vec![&backup.url]]);

        assert!(trackers.announce(FRESH).await.unwrap().peers.is_empty());
        assert!(backup.events().is_empty());
    }

    #[tokio::test]
    async fn empty_peer_lists_keep_the_shortest_retry_interval_and_the_tracker_sessions() {
        let primary = FakeTracker::start(EMPTY).await;
        let backup = FakeTracker::start("d8:intervali300e5:peers0:e").await;
        let trackers = TrackerTiers {
            prefer_peers: true,
            ..tiers(vec![vec![&primary.url], vec![&backup.url]])
        };

        let response = trackers.announce(FRESH).await.unwrap();
        assert!(response.peers.is_empty());
        assert_eq!(response.interval, 300);

        backup.reply_with(ACCEPTED);
        assert_eq!(trackers.announce(FRESH).await.unwrap().peers.len(), 1);
        trackers
            .announce_terminal(Event::Completed, figures(8, 0))
            .await;

        for tracker in [primary, backup] {
            assert_eq!(
                tracker.events(),
                [event("started"), None, event("completed")]
            );
        }
    }

    #[tokio::test]
    async fn later_tiers_are_not_contacted_after_a_success() {
        let primary = FakeTracker::start(ACCEPTED).await;
        let backup = FakeTracker::start(ACCEPTED).await;
        let trackers = tiers(vec![vec![&primary.url], vec![&backup.url]]);

        trackers.announce(FRESH).await.unwrap();

        assert!(backup.events().is_empty());
    }

    #[tokio::test]
    async fn a_working_tracker_moves_to_the_front_of_its_own_tier() {
        let accepting = FakeTracker::start(ACCEPTED).await;
        let backup = "http://backup/announce";
        let trackers = tiers(vec![vec![&accepting.url], vec![backup]]);
        let first = Url::parse("http://127.0.0.1:1/a").unwrap();
        let second = Url::parse("http://127.0.0.1:1/b").unwrap();
        let working = Url::parse(&accepting.url).unwrap();
        trackers.roster().tiers[0] = vec![first.clone(), second.clone(), working.clone()];

        trackers.announce(FRESH).await.unwrap();

        assert_eq!(
            trackers.roster().tiers,
            vec![
                vec![working, first, second],
                vec![Url::parse(backup).unwrap()]
            ]
        );
    }

    #[tokio::test]
    async fn started_is_sent_once_to_each_tracker_that_accepts() {
        let primary = FakeTracker::start(ACCEPTED).await;
        let backup = FakeTracker::start(ACCEPTED).await;
        let trackers = tiers(vec![vec![&primary.url], vec![&backup.url]]);

        trackers.announce(FRESH).await.unwrap();
        primary.reply_with(REFUSED);
        trackers.announce(FRESH).await.unwrap();
        trackers.announce(FRESH).await.unwrap();

        assert_eq!(primary.events(), [event("started"), None, None]);
        assert_eq!(backup.events(), [event("started"), None]);
    }

    #[tokio::test]
    async fn terminal_events_reach_only_the_trackers_that_accepted() {
        let refusing = FakeTracker::start(REFUSED).await;
        let accepting = FakeTracker::start(ACCEPTED).await;
        let trackers = tiers(vec![vec![&refusing.url], vec![&accepting.url]]);

        trackers.announce(FRESH).await.unwrap();
        trackers
            .announce_terminal(Event::Completed, figures(8, 0))
            .await;

        assert_eq!(refusing.events(), [event("started")]);
        assert_eq!(accepting.events(), [event("started"), event("completed")]);
    }

    #[tokio::test]
    async fn completion_is_repeated_after_a_later_answer_until_it_is_accepted() {
        let tracker = FakeTracker::start(ACCEPTED).await;
        let trackers = tiers(vec![vec![&tracker.url]]);
        trackers.download_finished(figures(8, 0));
        assert!(!trackers.owes_completed());
        trackers.announce(FRESH).await.unwrap();
        assert!(trackers.owes_completed());

        tracker.reply_with(REFUSED);
        trackers.announce_completed(FRESH).await;
        assert!(!trackers.owes_completed());
        tracker.reply_with(ACCEPTED);
        trackers.announce(PROGRESSED).await.unwrap();
        assert!(trackers.owes_completed());
        trackers.announce_completed(PROGRESSED).await;
        trackers.announce(PROGRESSED).await.unwrap();
        assert!(!trackers.owes_completed());
        trackers.announce_completed_before_leaving(PROGRESSED).await;

        assert_eq!(
            tracker.events(),
            [
                event("started"),
                event("completed"),
                None,
                event("completed"),
                None
            ]
        );
        assert!(
            tracker
                .requests
                .lock()
                .unwrap()
                .iter()
                .filter(|request| request.contains("event=completed"))
                .all(|request| request.contains("left=0&"))
        );
    }

    #[tokio::test]
    async fn an_announce_cancelled_in_flight_is_still_told_we_stopped() {
        let silent = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let url = format!("http://{}/announce", silent.local_addr().unwrap());
        let trackers = tiers(vec![vec![&url]]);

        tokio::select! {
            _ = trackers.announce(FRESH) => panic!("the silent tracker answered"),
            accepted = silent.accept() => drop(accepted.unwrap()),
        }

        let (_, request) = tokio::join!(trackers.announce_terminal(Event::Stopped, FRESH), async {
            let (mut stream, _) = silent.accept().await.unwrap();
            let mut buffer = [0; 4096];
            let length = stream.read(&mut buffer).await.unwrap();
            String::from_utf8_lossy(&buffer[..length]).into_owned()
        });

        assert!(request.contains("event=stopped"), "{request}");
    }

    #[tokio::test(start_paused = true)]
    async fn a_silent_tracker_times_out() {
        let silent = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let url = format!("http://{}/announce", silent.local_addr().unwrap());

        let error = tiers(vec![vec![&url]])
            .announce(FRESH)
            .await
            .unwrap_err()
            .reason;

        assert!(error.contains("timed out"), "{error}");
    }

    #[tokio::test]
    async fn every_distinct_failure_is_reported_once() {
        let refusing = FakeTracker::start(REFUSED).await;
        let also_refusing = FakeTracker::start(REFUSED).await;
        let trackers = tiers(vec![
            vec![&refusing.url, &also_refusing.url],
            vec!["http://127.0.0.1:1/announce"],
        ]);

        let error = trackers.announce(FRESH).await.unwrap_err().reason;

        assert_eq!(error.matches("banned").count(), 1, "{error}");
        assert!(error.contains("could not reach the tracker"), "{error}");
    }

    #[tokio::test]
    async fn a_torrent_with_only_unsupported_trackers_names_the_problem() {
        let error = tiers(vec![vec!["ws://tracker:80/announce"]])
            .announce(FRESH)
            .await
            .unwrap_err()
            .reason;

        assert!(error.contains("no supported tracker"), "{error}");
    }

    async fn is_definitive(urls: Vec<&str>) -> bool {
        tiers(vec![urls])
            .announce(FRESH)
            .await
            .unwrap_err()
            .is_definitive
    }

    #[tokio::test]
    async fn only_refusals_from_every_tracker_are_definitive() {
        let refusing = FakeTracker::start(REFUSED).await;
        let also_refusing = FakeTracker::start(REFUSED).await;
        let malformed = FakeTracker::start(NO_USABLE_DICTIONARY).await;
        let unreachable = "http://127.0.0.1:1/announce";

        assert!(is_definitive(vec![&refusing.url]).await);
        assert!(is_definitive(vec![&refusing.url, &also_refusing.url]).await);
        assert!(is_definitive(vec!["ws://tracker:80/announce"]).await);
        assert!(!is_definitive(vec![&refusing.url, unreachable]).await);
        assert!(!is_definitive(vec![unreachable, &refusing.url]).await);
        assert!(!is_definitive(vec![&refusing.url, &malformed.url]).await);
    }

    #[tokio::test(start_paused = true)]
    async fn a_timeout_is_transient() {
        let silent = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let url = format!("http://{}/announce", silent.local_addr().unwrap());

        assert!(!is_definitive(vec![&url]).await);
    }

    #[tokio::test]
    async fn a_later_http_announce_carries_the_figures_it_is_given() {
        let tracker = FakeTracker::start(ACCEPTED).await;
        let trackers = tiers(vec![vec![&tracker.url]]);

        trackers.announce(FRESH).await.unwrap();
        trackers.announce(PROGRESSED).await.unwrap();

        let requests = tracker.requests.lock().unwrap();
        assert!(
            requests[0].contains("&uploaded=0&downloaded=0&left=8&"),
            "{requests:?}"
        );
        assert!(
            requests[1].contains("&uploaded=2&downloaded=5&left=3&"),
            "{requests:?}"
        );
    }

    #[tokio::test]
    async fn a_later_udp_announce_carries_the_figures_it_is_given() {
        let socket = UdpSocket::bind("127.0.0.1:0").await.unwrap();
        let url = format!("udp://{}", socket.local_addr().unwrap());
        let trackers = tiers(vec![vec![&url]]);
        let server = tokio::spawn(async move {
            answer_udp(&socket, 1, UDP_PEERS).await;
            answer_udp(&socket, 1, UDP_PEERS).await
        });

        trackers.announce(FRESH).await.unwrap();
        trackers.announce(PROGRESSED).await.unwrap();

        let next = server.await.unwrap();
        assert_eq!(&next[56..64], &5_u64.to_be_bytes());
        assert_eq!(&next[64..72], &3_u64.to_be_bytes());
        assert_eq!(&next[72..80], &2_u64.to_be_bytes());
    }
}
