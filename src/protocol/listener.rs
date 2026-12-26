use std::{
    collections::HashMap,
    ffi::OsString,
    io,
    net::{IpAddr, Ipv4Addr, Ipv6Addr, SocketAddr},
};

use tokio::{net::TcpListener, task::JoinSet, time};

use crate::tui::ProgressEvent;

use super::{
    constants::{
        ACCEPT_RETRY_BASE_DELAY, ACCEPT_RETRY_MAX_DELAY, FALLBACK_LISTEN_PORTS,
        MAX_INCOMING_HANDSHAKES, MAX_INCOMING_PER_HOST,
    },
    tracker::Peer,
};

const LISTEN_ADDRESS_VARIABLE: &str = "TESSERA_LISTEN_ADDRESS";

pub struct Incoming {
    pub socket: Option<TcpListener>,
    pub port: u16,
}

impl Incoming {
    pub fn closed(requested: u16) -> Self {
        Self {
            socket: None,
            port: announced_without_listener(requested),
        }
    }

    pub async fn open(requested: u16) -> (Self, ProgressEvent) {
        let configured = std::env::var_os(LISTEN_ADDRESS_VARIABLE);

        Self::open_on(bind_addresses(configured), requested).await
    }

    async fn open_on(
        addresses: Result<Vec<IpAddr>, String>,
        requested: u16,
    ) -> (Self, ProgressEvent) {
        let bound = match addresses {
            Ok(addresses) => bind_first(&addresses, &candidate_ports(requested)).await,
            Err(reason) => Err(reason),
        };

        match bound {
            Ok((socket, port)) => (
                Self {
                    socket: Some(socket),
                    port,
                },
                ProgressEvent::Listening {
                    port,
                    instead_of: (requested != 0 && requested != port).then_some(requested),
                },
            ),
            Err(reason) => (
                Self::closed(requested),
                ProgressEvent::NotListening { reason },
            ),
        }
    }
}

fn announced_without_listener(requested: u16) -> u16 {
    if requested == 0 {
        *FALLBACK_LISTEN_PORTS.start()
    } else {
        requested
    }
}

fn bind_addresses(configured: Option<OsString>) -> Result<Vec<IpAddr>, String> {
    match configured.filter(|value| !value.is_empty()) {
        Some(value) => value
            .to_str()
            .and_then(|value| value.parse().ok())
            .map(|address| vec![address])
            .ok_or_else(|| format!("{LISTEN_ADDRESS_VARIABLE} is not an IP address")),
        None if cfg!(test) => Ok(vec![Ipv4Addr::LOCALHOST.into()]),
        None => Ok(vec![
            Ipv6Addr::UNSPECIFIED.into(),
            Ipv4Addr::UNSPECIFIED.into(),
        ]),
    }
}

fn candidate_ports(requested: u16) -> Vec<u16> {
    if requested == 0 {
        return vec![0];
    }

    std::iter::once(requested)
        .chain(FALLBACK_LISTEN_PORTS.filter(|&port| port != requested))
        .chain(std::iter::once(0))
        .collect()
}

async fn bind_first(addresses: &[IpAddr], ports: &[u16]) -> Result<(TcpListener, u16), String> {
    let mut failure = "no address to listen on".to_string();

    for &port in ports {
        for &address in addresses {
            let bound = TcpListener::bind(SocketAddr::new(address, port))
                .await
                .and_then(|socket| {
                    let port = socket.local_addr()?.port();
                    Ok((socket, port))
                });

            match bound {
                Ok(bound) => return Ok(bound),
                Err(error) => {
                    failure = error.to_string();
                    if error.kind() == io::ErrorKind::AddrInUse {
                        break;
                    }
                }
            }
        }
    }

    Err(failure)
}

pub async fn accept_peers<Stream, Answer>(
    mut accept: impl AsyncFnMut() -> io::Result<(Stream, SocketAddr)>,
    answer: impl Fn(Stream, Peer) -> Answer,
) where
    Answer: Future<Output = ()> + Send + 'static,
{
    let mut handshakes = JoinSet::new();
    let mut hosts = HashMap::new();
    let mut retry_in = ACCEPT_RETRY_BASE_DELAY;

    loop {
        tokio::select! {
            biased;
            Some(finished) = handshakes.join_next_with_id(), if !handshakes.is_empty() => {
                let id = finished.map_or_else(|error| error.id(), |(id, ())| id);
                hosts.remove(&id);
            }
            accepted = accept(), if handshakes.len() < MAX_INCOMING_HANDSHAKES => {
                match accepted {
                    Ok((stream, address)) => {
                        retry_in = ACCEPT_RETRY_BASE_DELAY;
                        let peer = Peer::from(address);
                        let host = peer.socket_address().ip();
                        let pending = hosts.values().filter(|&&other| other == host).count();

                        if pending < MAX_INCOMING_PER_HOST {
                            let task = handshakes.spawn(answer(stream, peer));
                            hosts.insert(task.id(), host);
                        }
                    }
                    Err(error) => {
                        tracing::warn!("Cannot accept a peer: {error}");
                        time::sleep(retry_in).await;
                        retry_in = retry_in.saturating_mul(2).min(ACCEPT_RETRY_MAX_DELAY);
                    }
                }
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use std::{collections::VecDeque, future::pending};

    use tokio::sync::mpsc;

    use super::*;

    const LOOPBACK: IpAddr = IpAddr::V4(Ipv4Addr::LOCALHOST);

    fn host(last: u8) -> SocketAddr {
        SocketAddr::from(([192, 0, 2, last], 6881))
    }

    async fn started_handshakes(addresses: Vec<SocketAddr>) -> Vec<Peer> {
        let mut queue = VecDeque::from(addresses);
        let (started, mut handshakes) = mpsc::unbounded_channel();
        let accepting = tokio::spawn(accept_peers(
            async move || match queue.pop_front() {
                Some(address) => Ok(((), address)),
                None => pending().await,
            },
            move |(), peer| {
                let _ = started.send(peer);
                pending()
            },
        ));

        time::sleep(ACCEPT_RETRY_MAX_DELAY).await;
        accepting.abort();
        std::iter::from_fn(|| handshakes.try_recv().ok()).collect()
    }

    #[tokio::test(start_paused = true)]
    async fn one_host_cannot_occupy_every_handshake() {
        let flood = std::iter::repeat_n(host(1), 100).chain([host(2)]).collect();

        let started = started_handshakes(flood).await;

        assert_eq!(started.len(), MAX_INCOMING_PER_HOST + 1);
        assert_eq!(started.last(), Some(&Peer::from(host(2))));
    }

    #[tokio::test(start_paused = true)]
    async fn a_mapped_address_counts_as_the_same_host() {
        let mapped: SocketAddr = "[::ffff:192.0.2.1]:5000".parse().unwrap();
        let flood = std::iter::repeat_n(host(1), MAX_INCOMING_PER_HOST)
            .chain([mapped])
            .collect();

        assert_eq!(started_handshakes(flood).await.len(), MAX_INCOMING_PER_HOST);
    }

    #[tokio::test(start_paused = true)]
    async fn only_so_many_handshakes_run_at_once() {
        let crowd = (1..=100).map(host).collect();

        assert_eq!(
            started_handshakes(crowd).await.len(),
            MAX_INCOMING_HANDSHAKES
        );
    }

    #[tokio::test(start_paused = true)]
    async fn finished_handshakes_make_room_for_the_next() {
        let mut queue = (1..=100).map(host).collect::<VecDeque<_>>();
        let (started, mut handshakes) = mpsc::unbounded_channel();
        let accepting = tokio::spawn(accept_peers(
            async move || match queue.pop_front() {
                Some(address) => Ok(((), address)),
                None => pending().await,
            },
            move |(), _| {
                let _ = started.send(());
                time::sleep(ACCEPT_RETRY_BASE_DELAY)
            },
        ));

        for _ in 0..50 {
            time::timeout(ACCEPT_RETRY_MAX_DELAY, handshakes.recv())
                .await
                .expect("the listener stopped accepting")
                .unwrap();
        }
        accepting.abort();
    }

    #[tokio::test(start_paused = true)]
    async fn accept_errors_back_off_without_ending_the_listener() {
        let (attempted, mut attempts) = mpsc::unbounded_channel();
        let mut calls = 0;
        let accepting = tokio::spawn(accept_peers(
            async move || {
                calls += 1;
                let _ = attempted.send(time::Instant::now());
                match calls {
                    1..=8 => Err(io::Error::other("too many open files")),
                    9 => Ok(((), host(1))),
                    10 => Err(io::Error::other("again")),
                    _ => pending().await,
                }
            },
            |(), _| async {},
        ));
        let mut previous = attempts.recv().await.unwrap();
        let mut gaps = Vec::new();

        while gaps.len() < 10 {
            let at = attempts.recv().await.unwrap();
            gaps.push((at - previous).as_millis());
            previous = at;
        }

        assert_eq!(gaps, [100, 200, 400, 800, 1600, 3200, 5000, 5000, 0, 100]);
        accepting.abort();
    }

    #[tokio::test(start_paused = true)]
    async fn ending_the_listener_ends_the_unfinished_handshakes() {
        let mut queue = VecDeque::from([host(1)]);
        let (held, mut released) = mpsc::channel::<()>(1);
        let accepting = tokio::spawn(accept_peers(
            async move || match queue.pop_front() {
                Some(address) => Ok(((), address)),
                None => pending().await,
            },
            move |(), _| {
                let held = held.clone();
                async move {
                    let _held = held;
                    pending::<()>().await;
                }
            },
        ));
        time::sleep(ACCEPT_RETRY_MAX_DELAY).await;

        accepting.abort();

        assert_eq!(released.recv().await, None);
    }

    #[test]
    fn the_requested_port_comes_first_and_any_port_last() {
        assert_eq!(
            candidate_ports(6883),
            [6883, 6881, 6882, 6884, 6885, 6886, 6887, 6888, 6889, 0]
        );
        assert_eq!(candidate_ports(50000).len(), 11);
        assert_eq!(candidate_ports(0), [0]);
    }

    #[test]
    fn the_configured_address_replaces_the_wildcards_and_is_never_guessed() {
        assert_eq!(
            bind_addresses(Some("127.0.0.1".into())).unwrap(),
            [LOOPBACK]
        );
        assert!(bind_addresses(Some("localhost".into())).is_err());
    }

    #[tokio::test]
    async fn a_busy_port_is_replaced_and_reported() {
        let holder = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let busy = holder.local_addr().unwrap().port();

        let (incoming, event) = Incoming::open_on(Ok(vec![LOOPBACK]), busy).await;

        assert_ne!(incoming.port, busy);
        assert!(incoming.socket.is_some());
        assert!(matches!(
            event,
            ProgressEvent::Listening { port, instead_of: Some(requested) }
                if port == incoming.port && requested == busy
        ));
    }

    #[tokio::test]
    async fn any_free_port_is_not_reported_as_a_replacement() {
        let (incoming, event) = Incoming::open_on(Ok(vec![LOOPBACK]), 0).await;

        assert_ne!(incoming.port, 0);
        assert!(matches!(
            event,
            ProgressEvent::Listening {
                instead_of: None,
                ..
            }
        ));
    }

    #[tokio::test]
    async fn without_a_listener_the_requested_port_is_announced_and_never_zero() {
        for (requested, announced) in [(0, 6881), (50000, 50000)] {
            let (incoming, event) = Incoming::open_on(Err("refused".into()), requested).await;

            assert!(incoming.socket.is_none());
            assert_eq!(incoming.port, announced);
            assert!(matches!(event, ProgressEvent::NotListening { .. }));
        }
    }
}
