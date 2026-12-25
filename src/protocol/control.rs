use std::io;
use std::path::{Path, PathBuf};
use std::sync::Arc;
use std::time::Duration;

use std::os::unix::fs::PermissionsExt;
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::{UnixListener, UnixStream};
use tokio::sync::{oneshot, watch};

pub const STOP_REQUEST: &[u8; 5] = b"stop\n";
use tokio::task::{JoinHandle, JoinSet};
use tokio::time::timeout;

use super::hub::Hub;
use crate::tui::ProgressEvent;

pub fn encode_line(event: &ProgressEvent) -> String {
    let mut line = serde_json::to_string(event).expect("progress events must be serializable");
    line.push('\n');
    line
}

pub fn decode_line(line: &str) -> Result<ProgressEvent, String> {
    serde_json::from_str(line).map_err(|error| error.to_string())
}

const CLIENT_DRAIN_TIMEOUT: Duration = Duration::from_millis(500);

pub struct SocketGuard {
    pub(super) download_stop: watch::Sender<bool>,
    path: PathBuf,
    shutdown: Option<oneshot::Sender<()>>,
    server: JoinHandle<()>,
}

impl SocketGuard {
    pub async fn finish(mut self) {
        if let Some(shutdown) = self.shutdown.take() {
            let _ = shutdown.send(());
        }
        let _ = timeout(CLIENT_DRAIN_TIMEOUT, &mut self.server).await;
    }
}

impl Drop for SocketGuard {
    fn drop(&mut self) {
        self.server.abort();
        let _ = std::fs::remove_file(&self.path);
    }
}

fn socket_address(path: &Path) -> io::Result<(PathBuf, Option<std::fs::File>)> {
    #[cfg(target_os = "linux")]
    if std::os::unix::net::SocketAddr::from_pathname(path).is_err()
        && let (Some(parent), Some(name)) = (path.parent(), path.file_name())
    {
        use std::os::fd::AsRawFd;
        let directory = std::fs::File::open(parent)?;
        let alias = PathBuf::from(format!("/proc/self/fd/{}", directory.as_raw_fd()));
        return Ok((alias.join(name), Some(directory)));
    }
    Ok((path.to_owned(), None))
}

pub async fn connect(path: &Path) -> io::Result<UnixStream> {
    let (address, _directory) = socket_address(path)?;
    UnixStream::connect(address).await
}

pub async fn serve(path: PathBuf, hub: Arc<Hub>) -> io::Result<SocketGuard> {
    match std::fs::remove_file(&path) {
        Ok(()) => {}
        Err(error) if error.kind() == io::ErrorKind::NotFound => {}
        Err(error) => return Err(error),
    }
    let (address, _directory) = socket_address(&path)?;
    let listener = UnixListener::bind(address)?;
    std::fs::set_permissions(&path, std::fs::Permissions::from_mode(0o600))?;
    let (download_stop, _) = watch::channel(false);
    let (shutdown, stop) = oneshot::channel();
    let server = tokio::spawn(accept_clients(listener, hub, stop, download_stop.clone()));
    Ok(SocketGuard {
        download_stop,
        path,
        shutdown: Some(shutdown),
        server,
    })
}

async fn accept_clients(
    listener: UnixListener,
    hub: Arc<Hub>,
    mut stop: oneshot::Receiver<()>,
    download_stop: watch::Sender<bool>,
) {
    let mut clients = JoinSet::new();
    loop {
        tokio::select! {
            _ = &mut stop => break,
            _ = clients.join_next(), if !clients.is_empty() => {}
            incoming = listener.accept() => match incoming {
                Ok((client, _)) => {
                    clients.spawn(stream_client(client, Arc::clone(&hub), download_stop.clone()));
                }
                Err(error) => {
                    tracing::warn!(%error, "Cannot accept attached client");
                    break;
                }
            }
        }
    }
    drop(listener);
    while clients.join_next().await.is_some() {}
}

async fn stream_client(mut client: UnixStream, hub: Arc<Hub>, download_stop: watch::Sender<bool>) {
    let (mut reader, mut writer) = client.split();
    let mut input = [0; STOP_REQUEST.len()];
    let mut events = hub.stream();
    tokio::select! {
        _ = async {
            if reader.read_exact(&mut input).await.is_ok() && input == *STOP_REQUEST {
                download_stop.send_replace(true);
                std::future::pending::<()>().await;
            }
        } => {}
        _ = async {
            while let Some(event) = events.recv().await {
                writer.write_all(encode_line(&event).as_bytes()).await?;
            }
            Ok::<(), io::Error>(())
        } => {}
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::tui::{PeerPhase, PeerRow};

    use std::sync::Arc;
    use std::time::Duration;

    use tokio::io::{AsyncBufReadExt, BufReader, Lines};
    use tokio::net::UnixStream;
    use tokio::sync::mpsc;
    use tokio::time::timeout;

    use crate::protocol::hub::{Hub, tests::started};

    type Client = Lines<BufReader<UnixStream>>;

    #[cfg(target_os = "linux")]
    #[tokio::test]
    async fn a_long_state_directory_still_serves_its_socket() {
        let root = tempfile::tempdir().unwrap();
        let dir = root.path().join("a".repeat(110));
        std::fs::create_dir(&dir).unwrap();
        let path = dir.join("a.sock");
        let (tx, rx) = mpsc::unbounded_channel();
        let guard = serve(path.clone(), Arc::new(Hub::spawn(rx))).await.unwrap();
        let mut reader = BufReader::new(super::connect(&path).await.unwrap()).lines();
        tx.send(started(10, 2)).unwrap();
        assert!(matches!(
            read_event(&mut reader).await,
            ProgressEvent::Started {
                already_have: 2,
                ..
            }
        ));
        drop(guard);
        assert!(!path.exists());
    }

    async fn read_event(client: &mut Client) -> ProgressEvent {
        let line = timeout(Duration::from_secs(3), client.next_line())
            .await
            .unwrap()
            .unwrap()
            .unwrap();
        decode_line(&line).unwrap()
    }

    async fn connect(path: &std::path::Path) -> Client {
        BufReader::new(UnixStream::connect(path).await.unwrap()).lines()
    }

    async fn hub_with_snapshot() -> (mpsc::UnboundedSender<ProgressEvent>, Arc<Hub>) {
        let (tx, rx) = mpsc::unbounded_channel();
        let hub = Arc::new(Hub::spawn(rx));
        let (_, mut live) = hub.subscribe();
        tx.send(started(10_000, 0)).unwrap();
        live.recv().await.unwrap();
        (tx, hub)
    }

    #[tokio::test]
    async fn a_client_reads_the_snapshot_then_live_lines() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("x.sock");
        let (tx, hub) = hub_with_snapshot().await;
        let _guard = serve(path.clone(), hub).await.unwrap();
        let mut client = connect(&path).await;
        assert!(matches!(
            read_event(&mut client).await,
            ProgressEvent::Started { .. }
        ));
        tx.send(ProgressEvent::PieceDownloaded).unwrap();
        assert!(matches!(
            read_event(&mut client).await,
            ProgressEvent::PieceDownloaded
        ));
    }

    #[tokio::test]
    async fn a_client_that_disconnects_does_not_stop_the_server() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("x.sock");
        let (tx, hub) = hub_with_snapshot().await;
        let _guard = serve(path.clone(), Arc::clone(&hub)).await.unwrap();
        let mut slow = connect(&path).await;
        assert!(matches!(
            read_event(&mut slow).await,
            ProgressEvent::Started { .. }
        ));
        let (_, mut live) = hub.subscribe();
        tx.send(ProgressEvent::Peers(vec![PeerRow {
            ip: "x".repeat(1024 * 1024),
            phase: PeerPhase::Idle,
            available_pieces: 0,
            in_flight: None,
            in_flight_bytes: None,
            download_rate: 0,
            upload_rate: 0,
        }]))
        .unwrap();
        live.recv().await.unwrap();
        tokio::task::yield_now().await;
        (0..2000).for_each(|_| tx.send(ProgressEvent::PieceDownloaded).unwrap());
        tx.send(ProgressEvent::Peers(vec![])).unwrap();
        tx.send(ProgressEvent::Completed).unwrap();
        drop(tx);

        let mut next = connect(&path).await;
        loop {
            if matches!(read_event(&mut next).await, ProgressEvent::Completed) {
                break;
            }
        }
        drop(slow);
        let mut again = connect(&path).await;
        assert!(matches!(
            read_event(&mut again).await,
            ProgressEvent::Started {
                already_have: 2000,
                ..
            }
        ));
        assert!(matches!(
            read_event(&mut again).await,
            ProgressEvent::Peers(_)
        ));
        assert!(matches!(
            read_event(&mut again).await,
            ProgressEvent::Completed
        ));
    }

    #[tokio::test]
    async fn the_socket_file_is_removed_when_the_guard_drops() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("x.sock");
        let (_, hub) = hub_with_snapshot().await;
        drop(serve(path.clone(), hub).await.unwrap());
        assert!(!path.exists());
    }

    #[tokio::test]
    async fn a_stale_socket_file_is_replaced() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("x.sock");
        let (_, hub) = hub_with_snapshot().await;
        std::fs::write(&path, b"").unwrap();
        let _guard = serve(path.clone(), hub).await.unwrap();
        assert!(UnixStream::connect(path).await.is_ok());
    }

    #[test]
    fn every_event_kind_round_trips() {
        let events = [
            ProgressEvent::Started {
                total_pieces: 3,
                piece_length: 4,
                output_path: "x\ny".into(),
                already_have: 1,
            },
            ProgressEvent::TrackerQuery,
            ProgressEvent::TrackerPeers { count: 2 },
            ProgressEvent::AnnounceFailed {
                reason: "r".into(),
                retry_in_secs: 20,
            },
            ProgressEvent::PeersDiscovered { count: 3 },
            ProgressEvent::BytesReceived(16384),
            ProgressEvent::BytesSent(16384),
            ProgressEvent::PieceDownloaded,
            ProgressEvent::Peers(vec![PeerRow {
                ip: "1.2.3.4".into(),
                phase: PeerPhase::Uploading,
                available_pieces: 2,
                in_flight: Some(1),
                in_flight_bytes: None,
                download_rate: 1,
                upload_rate: 2,
            }]),
            ProgressEvent::HashMismatch { index: 9 },
            ProgressEvent::EndGame,
            ProgressEvent::Seeding,
            ProgressEvent::SeedingStopped,
            ProgressEvent::Failed { reason: "r".into() },
            ProgressEvent::Completed,
        ];

        events.iter().for_each(|event| {
            let line = encode_line(event);
            assert!(line.ends_with('\n') && !line.trim_end().contains('\n'));
            assert_eq!(
                format!("{:?}", decode_line(&line).unwrap()),
                format!("{event:?}")
            );
        });
        assert!(decode_line("{").is_err());
    }
}
