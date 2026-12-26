use std::{
    env, io,
    net::{IpAddr, SocketAddr},
    sync::Arc,
};

use reqwest::{
    Client, Url,
    dns::{Addrs, Name, Resolve, Resolving},
    redirect::Policy,
};
use tokio::net::lookup_host;

use super::tracker::{Peer, PeerInfo, TrackerError, TrackerRequest};

#[derive(Clone, Copy)]
enum MagnetNetwork {
    Public,
    Trusted,
}

impl MagnetNetwork {
    fn from_env() -> Self {
        if env::var_os("TESSERA_ALLOW_PRIVATE_MAGNET_NETWORK").is_some_and(|value| value == "1") {
            Self::Trusted
        } else {
            Self::Public
        }
    }

    fn allows(self, address: &SocketAddr) -> bool {
        let ip = address.ip().to_canonical();
        address.port() != 0
            && !ip.is_unspecified()
            && !ip.is_multicast()
            && match self {
                Self::Public => is_public(ip),
                Self::Trusted => true,
            }
    }
}

fn is_public(ip: IpAddr) -> bool {
    match ip {
        IpAddr::V4(ip) => !matches!(
            ip.octets(),
            [0 | 10 | 127 | 224..=255, ..]
                | [100, 64..=127, ..]
                | [169, 254, ..]
                | [172, 16..=31, ..]
                | [192, 0, 0 | 2, _]
                | [192, 88, 99, _]
                | [192, 168, ..]
                | [198, 18 | 19, ..]
                | [198, 51, 100, _]
                | [203, 0, 113, _]
        ),
        IpAddr::V6(ip) => {
            let [first, second, ..] = ip.segments();
            (0x2000..=0x3fff).contains(&first)
                && !matches!(
                    (first, second),
                    (0x2001, 0..=0x01ff | 0x0db8) | (0x2002, _) | (0x3fff, 0..=0x0fff)
                )
        }
    }
}

pub(super) fn allowed_peer(address: &SocketAddr) -> bool {
    MagnetNetwork::from_env().allows(address)
}

struct PinnedAddresses {
    host: String,
    addresses: Vec<SocketAddr>,
}

impl Resolve for PinnedAddresses {
    fn resolve(&self, name: Name) -> Resolving {
        let result = if name.as_str() == self.host {
            Ok(Box::new(self.addresses.clone().into_iter()) as Addrs)
        } else {
            Err(io::Error::other("unexpected host in tracker request").into())
        };
        Box::pin(std::future::ready(result))
    }
}

async fn tracker_addresses(
    host: &str,
    port: u16,
    network: MagnetNetwork,
) -> Result<Vec<SocketAddr>, TrackerError> {
    let host = host.trim_start_matches('[').trim_end_matches(']');
    let addresses = lookup_host((host, port))
        .await
        .map_err(|_| TrackerError::Unreachable("tracker host resolution failed".into()))?;
    let addresses: Vec<_> = addresses
        .filter(|address| network.allows(address))
        .map(|address| match address {
            SocketAddr::V4(_) => address,
            SocketAddr::V6(address) => address
                .ip()
                .to_ipv4_mapped()
                .map_or(SocketAddr::V6(address), |ip| (ip, port).into()),
        })
        .collect();
    if addresses.is_empty() {
        return Err(TrackerError::Unreachable(
            "tracker has no permitted magnet network address".into(),
        ));
    }
    Ok(addresses)
}

pub(super) async fn fetch_peer_info(
    request: &TrackerRequest,
    url: &Url,
) -> Result<PeerInfo, TrackerError> {
    announce(request, url, MagnetNetwork::from_env()).await
}

async fn announce(
    request: &TrackerRequest,
    url: &Url,
    network: MagnetNetwork,
) -> Result<PeerInfo, TrackerError> {
    if !matches!(url.scheme(), "http" | "https" | "udp") {
        return Err(TrackerError::Unreachable(
            "unsupported tracker scheme".into(),
        ));
    }
    let (host, port) = url
        .host_str()
        .zip(url.port_or_known_default())
        .filter(|(_, port)| *port != 0)
        .ok_or_else(|| TrackerError::Unreachable("tracker needs a host and port".into()))?;
    let addresses = tracker_addresses(host, port, network).await?;
    let info = if url.scheme() == "udp" {
        let address = addresses
            .into_iter()
            .find(SocketAddr::is_ipv4)
            .ok_or_else(|| TrackerError::Unreachable("tracker has no IPv4 address".into()))?;
        request
            .fetch_udp_from(url, address)
            .await
            .map_err(safe_error)?
    } else {
        let client = Client::builder()
            .no_proxy()
            .redirect(Policy::none())
            .dns_resolver(Arc::new(PinnedAddresses {
                host: host.to_owned(),
                addresses,
            }))
            .build()
            .map_err(|_| TrackerError::Unreachable("could not configure tracker client".into()))?;
        let response = client
            .get(request.announce_url(url))
            .send()
            .await
            .map_err(|_| TrackerError::Unreachable("tracker request failed".into()))?;
        let status = response.status();
        if status.is_redirection() {
            return Err(TrackerError::Refused("magnet tracker redirected".into()));
        }
        if !status.is_success() {
            return Err(TrackerError::from_status(status));
        }
        TrackerRequest::read_http_response(response)
            .await
            .map_err(safe_error)?
    };
    Ok(PeerInfo {
        peers: permitted_peers(info.peers, network),
        ..info
    })
}

fn permitted_peers(peers: Vec<Peer>, network: MagnetNetwork) -> Vec<Peer> {
    peers
        .into_iter()
        .filter(|peer| network.allows(&peer.socket_address()))
        .collect()
}

fn safe_error(error: TrackerError) -> TrackerError {
    match error {
        TrackerError::Refused(_) => TrackerError::Refused("tracker reported a failure".into()),
        TrackerError::InvalidResponse(_) => {
            TrackerError::InvalidResponse("tracker returned malformed data".into())
        }
        TrackerError::Unreachable(_) => TrackerError::Unreachable("tracker request failed".into()),
    }
}

#[cfg(test)]
mod tests {
    use std::time::Duration;

    use crate::protocol::bencode::Bencode;

    use tokio::{
        io::{AsyncReadExt, AsyncWriteExt},
        net::TcpListener,
        task::JoinHandle,
        time::timeout,
    };

    use super::*;
    use crate::protocol::tracker::Transfer;

    fn request() -> TrackerRequest {
        TrackerRequest::from([0xab; 20], "-RS0001-123456789012".into(), 6881)
            .with_transfer(Transfer::starting(8))
    }

    async fn serve_http(status: &str, headers: &str, body: &[u8]) -> (SocketAddr, JoinHandle<()>) {
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let address = listener.local_addr().unwrap();
        let mut response = format!(
            "HTTP/1.1 {status}\r\nContent-Length: {}\r\nConnection: close\r\n{headers}\r\n",
            body.len()
        )
        .into_bytes();
        response.extend_from_slice(body);
        let task = tokio::spawn(async move {
            let (mut stream, _) = listener.accept().await.unwrap();
            let mut buffer = [0; 4096];
            assert_ne!(stream.read(&mut buffer).await.unwrap(), 0);
            stream.write_all(&response).await.unwrap();
        });
        (address, task)
    }

    #[test]
    fn the_public_policy_allows_only_public_unicast_with_a_nonzero_port() {
        for address in [
            "0.0.0.0:6881",
            "10.0.0.1:6881",
            "100.64.0.1:6881",
            "127.0.0.1:6881",
            "169.254.169.254:6881",
            "172.16.0.1:6881",
            "192.0.2.1:6881",
            "192.168.1.1:6881",
            "198.18.0.1:6881",
            "198.51.100.1:6881",
            "203.0.113.1:6881",
            "224.0.0.1:6881",
            "240.0.0.1:6881",
            "255.255.255.255:6881",
            "8.8.8.8:0",
            "[::1]:6881",
            "[::ffff:127.0.0.1]:6881",
            "[64:ff9b::a00:1]:6881",
            "[2001:db8::1]:6881",
            "[2002:7f00:1::]:6881",
            "[3fff::1]:6881",
            "[fc00::1]:6881",
            "[fe80::1]:6881",
            "[ff00::1]:6881",
        ] {
            assert!(
                !MagnetNetwork::Public.allows(&address.parse().unwrap()),
                "{address}"
            );
        }

        for address in [
            "8.8.8.8:6881",
            "[::ffff:8.8.8.8]:6881",
            "[2606:4700::1111]:6881",
        ] {
            assert!(
                MagnetNetwork::Public.allows(&address.parse().unwrap()),
                "{address}"
            );
        }
        assert!(MagnetNetwork::Trusted.allows(&"127.0.0.1:6881".parse().unwrap()));
        assert!(!MagnetNetwork::Trusted.allows(&"127.0.0.1:0".parse().unwrap()));
    }

    #[tokio::test]
    async fn tracker_resolution_blocks_private_and_mapped_addresses_for_both_transports() {
        for endpoint in [
            "http://localhost:12/announce",
            "http://127.1:12/announce",
            "https://[::ffff:127.0.0.1]:12/announce",
            "udp://127.0.0.1:12/announce",
            "udp://[::ffff:127.0.0.1]:12/announce",
        ] {
            let url = Url::parse(endpoint).unwrap();
            let error = announce(&request(), &url, MagnetNetwork::Public)
                .await
                .unwrap_err()
                .describe(&url);
            assert!(
                error.contains("no permitted magnet network address"),
                "{error}"
            );
        }
    }

    fn tracker_peers(entries: &[&str]) -> Vec<Peer> {
        let entries: String = entries
            .iter()
            .map(|ip| format!("d2:ip{}:{ip}4:porti6881ee", ip.len()))
            .collect();
        let body = format!("d8:intervali60e5:peersl{entries}ee").into_bytes();

        PeerInfo::try_from(Bencode::decode_dict(body).unwrap())
            .unwrap()
            .peers
    }

    fn permitted_addresses(entries: &[&str], network: MagnetNetwork) -> Vec<String> {
        permitted_peers(tracker_peers(entries), network)
            .iter()
            .map(Peer::address)
            .collect()
    }

    const PRIVATE: [&str; 7] = [
        "10.0.0.1",
        "192.168.1.1",
        "::1",
        "fe80::1",
        "fc00::1",
        "::ffff:127.0.0.1",
        "::ffff:10.0.0.2",
    ];

    #[test]
    fn a_public_magnet_drops_private_tracker_peers_of_both_families() {
        let entries = [PRIVATE.as_slice(), &["8.8.8.8", "2606:4700::1111"]].concat();

        assert_eq!(
            permitted_addresses(&entries, MagnetNetwork::Public),
            ["8.8.8.8:6881", "[2606:4700::1111]:6881"]
        );
    }

    #[test]
    fn a_trusted_magnet_keeps_private_tracker_peers() {
        assert_eq!(
            permitted_addresses(&PRIVATE, MagnetNetwork::Trusted).len(),
            PRIVATE.len()
        );
    }

    #[tokio::test]
    async fn pinned_resolution_never_falls_back_to_another_host() {
        let address = "8.8.8.8:80".parse().unwrap();
        let resolver = PinnedAddresses {
            host: "tracker.invalid".into(),
            addresses: vec![address],
        };
        let resolved: Vec<_> = resolver
            .resolve("tracker.invalid".parse().unwrap())
            .await
            .unwrap()
            .collect();
        assert_eq!(resolved, [address]);
        assert!(
            resolver
                .resolve("localhost".parse().unwrap())
                .await
                .is_err()
        );
    }

    #[tokio::test]
    async fn magnet_http_never_follows_a_redirect_to_a_private_address() {
        let target = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let redirect = format!(
            "Location: http://{}/secret\r\n",
            target.local_addr().unwrap()
        );
        let (address, server) = serve_http("302 Found", &redirect, b"").await;
        let url = Url::parse(&format!("http://localhost:{}/announce", address.port())).unwrap();

        let error = timeout(
            Duration::from_secs(2),
            announce(&request(), &url, MagnetNetwork::Trusted),
        )
        .await
        .unwrap()
        .unwrap_err()
        .describe(&url);
        server.await.unwrap();

        assert!(error.contains("magnet tracker redirected"), "{error}");
        assert!(!error.contains("secret"), "{error}");
        assert!(
            timeout(Duration::from_millis(50), target.accept())
                .await
                .is_err()
        );
    }

    #[tokio::test]
    async fn busy_or_broken_trackers_are_unreachable_and_other_errors_are_refusals() {
        for (status, transient) in [
            ("500 Internal Server Error", true),
            ("503 Service Unavailable", true),
            ("408 Request Timeout", true),
            ("429 Too Many Requests", true),
            ("400 Bad Request", false),
            ("403 Forbidden", false),
            ("404 Not Found", false),
        ] {
            let (address, server) = serve_http(status, "", b"").await;
            let url = Url::parse(&format!("http://{address}/secret/announce?key=secret")).unwrap();

            let error = announce(&request(), &url, MagnetNetwork::Trusted)
                .await
                .unwrap_err();
            server.await.unwrap();

            assert_eq!(
                matches!(error, TrackerError::Unreachable(_)),
                transient,
                "{status}: {error:?}"
            );
            assert_eq!(
                matches!(error, TrackerError::Refused(_)),
                !transient,
                "{status}: {error:?}"
            );
            assert!(!error.describe(&url).contains("secret"));
        }
    }

    #[tokio::test]
    async fn magnet_http_options_preserve_private_opt_in_and_hide_tracker_supplied_secrets() {
        let (address, server) = serve_http(
            "200 OK",
            "",
            b"d8:intervali1800e5:peers18:\x7f\0\0\x01\x1a\xe1\x08\x08\x08\x08\0\0\xe0\0\0\x01\x1a\xe1\
              6:peers618:\xff\x02\0\0\0\0\0\0\0\0\0\0\0\0\0\x01\x1a\xe1e",
        )
        .await;
        let url = Url::parse(&format!("http://{address}/announce")).unwrap();
        let peers = timeout(
            Duration::from_secs(2),
            announce(&request(), &url, MagnetNetwork::Trusted),
        )
        .await
        .unwrap()
        .unwrap()
        .peers;
        server.await.unwrap();
        assert_eq!(
            peers.iter().map(|peer| peer.address()).collect::<Vec<_>>(),
            ["127.0.0.1:6881"]
        );

        let (address, server) = serve_http("200 OK", "", b"d14:failure reason6:secrete").await;
        let url = Url::parse(&format!(
            "http://user:password@{address}/secret/announce?key=secret"
        ))
        .unwrap();
        let error = timeout(
            Duration::from_secs(2),
            announce(&request(), &url, MagnetNetwork::Trusted),
        )
        .await
        .unwrap()
        .unwrap_err()
        .describe(&url);
        server.await.unwrap();
        assert!(error.contains("tracker reported a failure"), "{error}");
        for private in ["user", "password", "secret"] {
            assert!(!error.contains(private), "{error}");
        }
    }
}
