use std::{
    collections::HashSet,
    sync::{Arc, Mutex, MutexGuard, PoisonError},
};

use rand::seq::SliceRandom;
use tokio::task::JoinSet;

use super::{
    constants::TRACKER_TIMEOUT,
    tracker::{Event, PeerInfo, TrackerRequest, TrackerResponse, is_http},
};

#[derive(Debug)]
struct Roster {
    tiers: Vec<Vec<String>>,
    joined: HashSet<String>,
}

#[derive(Clone, Debug)]
pub struct TrackerTiers {
    request: TrackerRequest,
    roster: Arc<Mutex<Roster>>,
}

impl TrackerTiers {
    pub fn new(request: TrackerRequest, tiers: Vec<Vec<String>>) -> Self {
        let tiers = tiers
            .into_iter()
            .map(|tier| {
                let mut tier: Vec<_> = tier.into_iter().filter(|url| is_http(url)).collect();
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
            })),
        }
    }

    fn roster(&self) -> MutexGuard<'_, Roster> {
        self.roster.lock().unwrap_or_else(PoisonError::into_inner)
    }

    fn promote(&self, url: &str) {
        let mut roster = self.roster();
        let found = roster.tiers.iter_mut().find_map(|tier| {
            let position = tier.iter().position(|candidate| candidate == url)?;
            Some((tier, position))
        });

        if let Some((tier, position)) = found {
            tier[..=position].rotate_right(1);
        }
    }

    async fn announce_to(&self, url: &str) -> Result<PeerInfo, String> {
        let request = self.request.for_tracker(url);
        let is_joining = self.roster().joined.insert(url.to_string());
        let request = if is_joining {
            request.with_event(Event::Started)
        } else {
            request
        };

        let result = match tokio::time::timeout(TRACKER_TIMEOUT, request.fetch_peer_info()).await {
            Ok(Ok(TrackerResponse::Success(peer_info))) => Ok(peer_info),
            Ok(Ok(TrackerResponse::Failure(reason))) => {
                Err(format!("tracker refused the announce: {reason}"))
            }
            Ok(Err(error)) => Err(format!(
                "could not reach the tracker: {}",
                error.without_url()
            )),
            Err(_) => Err("could not reach the tracker: timed out".to_string()),
        };

        if is_joining && result.is_err() {
            self.roster().joined.remove(url);
        }

        result
    }

    pub async fn announce(&self) -> Result<PeerInfo, String> {
        let candidates = self.roster().tiers.concat();
        let mut reasons = Vec::new();

        for url in candidates {
            match self.announce_to(&url).await {
                Ok(peer_info) => {
                    self.promote(&url);
                    return Ok(peer_info);
                }
                Err(reason) => {
                    tracing::info!("Announce failed: {reason}");
                    if !reasons.contains(&reason) {
                        reasons.push(reason);
                    }
                }
            }
        }

        Err(if reasons.is_empty() {
            "the torrent lists no HTTP tracker".to_string()
        } else {
            reasons.join("; ")
        })
    }

    pub async fn announce_terminal(&self, event: Event, downloaded: u64, left: u64) {
        let mut announces: JoinSet<()> = self
            .roster()
            .joined
            .iter()
            .map(|url| self.request.for_tracker(url))
            .map(|request| async move { request.announce_terminal(event, downloaded, left).await })
            .collect();

        while announces.join_next().await.is_some() {}
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use tokio::{
        io::{AsyncReadExt, AsyncWriteExt},
        net::TcpListener,
    };

    const ACCEPTED: &str = "d8:intervali1800e5:peers6:\x7f\x00\x00\x01\x1a\x0ae";
    const REFUSED: &str = "d14:failure reason6:bannede";
    const PEERS_AS_DICTIONARIES: &str = "d8:intervali1800e5:peerslee";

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
            TrackerRequest::from("%ab".into(), "id".into(), 6881, 8),
            tiers
                .into_iter()
                .map(|tier| tier.into_iter().map(String::from).collect())
                .collect(),
        )
    }

    #[tokio::test]
    async fn a_refusing_tier_falls_through_to_the_next() {
        let refusing = FakeTracker::start(REFUSED).await;
        let accepting = FakeTracker::start(ACCEPTED).await;
        let trackers = tiers(vec![vec![&refusing.url], vec![&accepting.url]]);

        assert_eq!(trackers.announce().await.unwrap().peers.len(), 1);
        assert_eq!(refusing.events(), [event("started")]);
        assert_eq!(accepting.events(), [event("started")]);
    }

    #[tokio::test]
    async fn a_malformed_peer_list_falls_through_to_the_next_tier() {
        let malformed = FakeTracker::start(PEERS_AS_DICTIONARIES).await;
        let accepting = FakeTracker::start(ACCEPTED).await;
        let trackers = tiers(vec![vec![&malformed.url], vec![&accepting.url]]);

        assert!(trackers.announce().await.is_ok());
    }

    #[tokio::test]
    async fn later_tiers_are_not_contacted_after_a_success() {
        let primary = FakeTracker::start(ACCEPTED).await;
        let backup = FakeTracker::start(ACCEPTED).await;
        let trackers = tiers(vec![vec![&primary.url], vec![&backup.url]]);

        trackers.announce().await.unwrap();

        assert!(backup.events().is_empty());
    }

    #[tokio::test]
    async fn a_working_tracker_moves_to_the_front_of_its_own_tier() {
        let accepting = FakeTracker::start(ACCEPTED).await;
        let backup = "http://backup/announce";
        let trackers = tiers(vec![vec![&accepting.url], vec![backup]]);
        trackers.roster().tiers[0] = vec![
            "http://127.0.0.1:1/a".into(),
            "http://127.0.0.1:1/b".into(),
            accepting.url.clone(),
        ];

        trackers.announce().await.unwrap();

        assert_eq!(
            trackers.roster().tiers,
            vec![
                vec![
                    accepting.url.clone(),
                    "http://127.0.0.1:1/a".into(),
                    "http://127.0.0.1:1/b".into(),
                ],
                vec![backup.to_string()],
            ]
        );
    }

    #[tokio::test]
    async fn started_is_sent_once_to_each_tracker_that_accepts() {
        let primary = FakeTracker::start(ACCEPTED).await;
        let backup = FakeTracker::start(ACCEPTED).await;
        let trackers = tiers(vec![vec![&primary.url], vec![&backup.url]]);

        trackers.announce().await.unwrap();
        primary.reply_with(REFUSED);
        trackers.announce().await.unwrap();
        trackers.announce().await.unwrap();

        assert_eq!(primary.events(), [event("started"), None, None]);
        assert_eq!(backup.events(), [event("started"), None]);
    }

    #[tokio::test]
    async fn terminal_events_reach_only_the_trackers_that_accepted() {
        let refusing = FakeTracker::start(REFUSED).await;
        let accepting = FakeTracker::start(ACCEPTED).await;
        let trackers = tiers(vec![vec![&refusing.url], vec![&accepting.url]]);

        trackers.announce().await.unwrap();
        trackers.announce_terminal(Event::Completed, 8, 0).await;

        assert_eq!(refusing.events(), [event("started")]);
        assert_eq!(accepting.events(), [event("started"), event("completed")]);
    }

    #[tokio::test]
    async fn an_announce_cancelled_in_flight_is_still_told_we_stopped() {
        let silent = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let url = format!("http://{}/announce", silent.local_addr().unwrap());
        let trackers = tiers(vec![vec![&url]]);

        tokio::select! {
            _ = trackers.announce() => panic!("the silent tracker answered"),
            accepted = silent.accept() => drop(accepted.unwrap()),
        }

        let (_, request) = tokio::join!(trackers.announce_terminal(Event::Stopped, 0, 8), async {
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

        let error = tiers(vec![vec![&url]]).announce().await.unwrap_err();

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

        let error = trackers.announce().await.unwrap_err();

        assert_eq!(error.matches("banned").count(), 1, "{error}");
        assert!(error.contains("could not reach the tracker"), "{error}");
    }

    #[tokio::test]
    async fn a_torrent_with_only_udp_trackers_names_the_problem() {
        let error = tiers(vec![vec!["udp://tracker:80/announce"]])
            .announce()
            .await
            .unwrap_err();

        assert!(error.contains("no HTTP tracker"), "{error}");
    }
}
