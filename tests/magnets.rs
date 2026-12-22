use std::{
    collections::HashSet,
    fs,
    future::Future,
    io,
    os::unix::fs::{PermissionsExt, symlink},
    path::{Path, PathBuf},
    process::Output,
    time::Duration,
};

use serde_json::{Value, json};
use sha1::{Digest, Sha1};
use tokio::{
    io::{AsyncBufReadExt, AsyncReadExt, AsyncWriteExt, BufReader, Lines},
    net::{TcpListener, TcpStream, UnixStream},
    process::Command,
    sync::oneshot,
    time::{sleep, timeout},
};

const PAYLOAD: &[u8] = b"first piece!";
const FILE_BOUNDARY: usize = 3;
const PIECE_LENGTH: usize = 8;
const METADATA_BLOCK: usize = 16 * 1024;
const PEER_METADATA_ID: u8 = 42;
const STATE_DIR: &str = ".local/state/tessera";
const LIMIT: Duration = Duration::from_secs(20);

struct Torrent {
    info: Vec<u8>,
    hash: [u8; 20],
}

impl Torrent {
    fn new(info: Vec<u8>) -> Self {
        let hash = Sha1::digest(&info).into();
        Self { info, hash }
    }

    fn fixture() -> Self {
        let mut info = format!(
            "d5:filesld6:lengthi{FILE_BOUNDARY}e4:pathl1:aeed6:lengthi{}e4:pathl1:beee4:name7:payload12:piece lengthi{PIECE_LENGTH}e6:pieces40:",
            PAYLOAD.len() - FILE_BOUNDARY
        )
        .into_bytes();
        info.extend(PAYLOAD.chunks(PIECE_LENGTH).flat_map(Sha1::digest));
        info.extend_from_slice(format!("1:z{METADATA_BLOCK}:").as_bytes());
        info.extend(std::iter::repeat_n(b'x', METADATA_BLOCK));
        info.push(b'e');
        Self::new(info)
    }

    fn hash(&self) -> String {
        self.hash.iter().map(|byte| format!("{byte:02x}")).collect()
    }

    fn magnet(&self, tracker: Option<&str>) -> String {
        let mut uri = format!("magnet:?xt=urn:btih:{}&dn=Pending%20name", self.hash());
        if let Some(tracker) = tracker {
            uri.push_str("&tr=");
            uri.push_str(tracker);
        }
        uri
    }

    fn metainfo(&self, tracker: &str) -> Vec<u8> {
        [
            format!("d8:announce{}:{tracker}4:info", tracker.len()).as_bytes(),
            &self.info,
            b"e",
        ]
        .concat()
    }

    fn state_file(&self, home: &Path, suffix: &str) -> PathBuf {
        home.join(STATE_DIR)
            .join(format!("{}.{suffix}", self.hash()))
    }
}

fn tempdir() -> tempfile::TempDir {
    tempfile::Builder::new()
        .prefix("tsm")
        .tempdir_in(fs::canonicalize("/tmp").unwrap())
        .unwrap()
}

fn cli(home: &Path) -> Command {
    let mut command = Command::new(env!("CARGO_BIN_EXE_tessera"));
    command
        .current_dir(home)
        .env_clear()
        .env("HOME", home)
        .env("PATH", home)
        .env("TOKIO_WORKER_THREADS", "2")
        .kill_on_drop(true);
    command
}

fn discovery_cli(home: &Path) -> Command {
    let mut command = cli(home);
    command.env("TESSERA_ALLOW_PRIVATE_MAGNET_NETWORK", "1");
    command
}

async fn within<T>(operation: impl Future<Output = T>) -> T {
    timeout(LIMIT, operation).await.expect("fixture timed out")
}

async fn output(command: &mut Command) -> Output {
    within(command.output()).await.unwrap()
}

async fn run(command: &mut Command) -> String {
    let result = output(command).await;
    assert!(result.status.success(), "{result:?}");
    String::from_utf8(result.stdout).unwrap()
}

async fn records(home: &Path) -> Vec<Value> {
    let stdout = run(cli(home).args(["status", "--json"])).await;
    serde_json::from_str(&stdout).unwrap()
}

async fn wait_for_state(home: &Path, expected: &str) -> Value {
    within(async {
        loop {
            let records = records(home).await;
            assert_eq!(records.len(), 1, "{records:?}");
            if records[0]["status"] == expected {
                return records.into_iter().next().unwrap();
            }
            assert_ne!(records[0]["status"], "failed", "{records:?}");
            sleep(Duration::from_millis(20)).await;
        }
    })
    .await
}

async fn wait_for_worker(home: &Path, torrent: &Torrent) {
    within(async {
        while torrent.state_file(home, "sock").exists() {
            sleep(Duration::from_millis(20)).await;
        }
    })
    .await;
}

fn executable(path: &Path, script: &str) {
    fs::write(path, format!("#!/bin/sh\n{script}\n")).unwrap();
    fs::set_permissions(path, fs::Permissions::from_mode(0o755)).unwrap();
}

fn desktop(home: &Path, config: Value) -> PathBuf {
    let config_dir = home.join(".config/tessera");
    let remote = home.join("remote");
    fs::create_dir_all(&config_dir).unwrap();
    fs::create_dir_all(&remote).unwrap();
    fs::write(config_dir.join("config.json"), config.to_string()).unwrap();
    symlink(env!("CARGO_BIN_EXE_tessera"), home.join("tessera")).unwrap();
    executable(
        &home.join("ssh"),
        r#"
printf '%s\n' "$@" > "$HOME/ssh-args"
[ "$*" = '-o BatchMode=yes -T -- nas tessera receive' ] || exit 42
export HOME="$HOME/remote"
cd "$HOME" || exit 1
exec tessera receive
"#,
    );
    executable(
        &home.join("zenity"),
        r#"
printf '%s\n' "$@" > "$HOME/picker-args"
case "$1 $2" in *' --list') ;; *) exit 2 ;; esac
[ -n "$TESSERA_FIXTURE_CHOICE" ] || exit 1
printf '%s\n' "$TESSERA_FIXTURE_CHOICE"
"#,
    );
    executable(
        &home.join("notify-send"),
        r#"printf '%s\n' "$@" >> "$HOME/notifications""#,
    );
    remote
}

async fn listener() -> TcpListener {
    TcpListener::bind("127.0.0.1:0").await.unwrap()
}

async fn track(tracker: TcpListener, peer_port: Option<u16>) {
    let mut body = if let Some(port) = peer_port {
        let mut body = b"d8:intervali1800e5:peers6:".to_vec();
        body.extend_from_slice(&[127, 0, 0, 1]);
        body.extend_from_slice(&port.to_be_bytes());
        body
    } else {
        b"d8:intervali1800e5:peers0:".to_vec()
    };
    body.push(b'e');
    let header = format!(
        "HTTP/1.1 200 OK\r\nContent-Length: {}\r\nConnection: close\r\n\r\n",
        body.len()
    );
    loop {
        let (mut stream, _) = tracker.accept().await.unwrap();
        let mut request = Vec::new();
        while !request.ends_with(b"\r\n\r\n") {
            match stream.read_u8().await {
                Ok(byte) => request.push(byte),
                Err(_) => break,
            }
        }
        if request.ends_with(b"\r\n\r\n") {
            assert!(request.starts_with(b"GET /announce?info_hash="));
            let _ = stream.write_all(&[header.as_bytes(), &body].concat()).await;
        }
    }
}

async fn handshake(listener: &TcpListener, hash: [u8; 20]) -> TcpStream {
    let (mut stream, _) = listener.accept().await.unwrap();
    let mut request = [0; 68];
    stream.read_exact(&mut request).await.unwrap();
    assert_eq!(&request[..20], b"\x13BitTorrent protocol");
    assert_eq!(request[28..48], hash);
    request[48..].copy_from_slice(b"-TS0001-fixture-peer");
    stream.write_all(&request).await.unwrap();
    stream
}

async fn read_frame(stream: &mut TcpStream) -> Vec<u8> {
    let len = stream.read_u32().await.unwrap();
    assert!(len <= 64 * 1024, "unexpected frame length {len}");
    let mut bytes = vec![0; len as usize];
    stream.read_exact(&mut bytes).await.unwrap();
    bytes
}

async fn send_frame(stream: &mut TcpStream, bytes: &[u8]) {
    stream.write_u32(bytes.len() as u32).await.unwrap();
    stream.write_all(bytes).await.unwrap();
}

async fn metadata_requests(peer: &TcpListener, hash: [u8; 20], size: usize) -> (TcpStream, u8) {
    let mut stream = handshake(peer, hash).await;
    let frame = read_frame(&mut stream).await;
    assert_eq!(&frame[..2], &[20, 0]);
    let mapping = std::str::from_utf8(&frame[2..]).unwrap();
    let (metadata_id, _) = mapping
        .split_once("11:ut_metadatai")
        .and_then(|(_, suffix)| suffix.split_once('e'))
        .unwrap();
    let hello = format!("d1:md11:ut_metadatai{PEER_METADATA_ID}ee13:metadata_sizei{size}ee");
    send_frame(&mut stream, &[&[20, 0], hello.as_bytes()].concat()).await;

    for piece in 0..size.div_ceil(METADATA_BLOCK) {
        let request = format!("d8:msg_typei0e5:piecei{piece}ee");
        assert_eq!(
            read_frame(&mut stream).await,
            [&[20, PEER_METADATA_ID], request.as_bytes()].concat()
        );
    }
    (stream, metadata_id.parse().unwrap())
}

async fn send_metadata(mut stream: TcpStream, client_id: u8, bytes: &[u8]) {
    for (piece, block) in bytes.chunks(METADATA_BLOCK).enumerate().rev() {
        let msg = format!(
            "d8:msg_typei1e5:piecei{piece}e10:total_sizei{}ee",
            bytes.len()
        );
        send_frame(
            &mut stream,
            &[&[20, client_id], msg.as_bytes(), block].concat(),
        )
        .await;
    }
}

async fn send_payload(peer: &TcpListener, hash: [u8; 20], available: &[usize]) {
    let mut stream = handshake(peer, hash).await;
    let bitfield = available
        .iter()
        .fold(0, |bits, piece| bits | (0x80 >> piece));
    send_frame(&mut stream, &[5, bitfield]).await;
    send_frame(&mut stream, &[1]).await;

    let mut sent = HashSet::new();
    while sent.len() < available.len() {
        let request = read_frame(&mut stream).await;
        if request.first() == Some(&6) {
            let field = |start| u32::from_be_bytes(request[start..start + 4].try_into().unwrap());
            let piece = field(1) as usize;
            assert!(
                available.contains(&piece),
                "unexpected request for piece {piece}"
            );
            assert_eq!(field(5), 0);
            let block = PAYLOAD.chunks(PIECE_LENGTH).nth(piece).unwrap();
            assert_eq!(field(9) as usize, block.len());
            send_frame(&mut stream, &[&[7], &request[1..9], block].concat()).await;
            sent.insert(piece);
        }
    }
    while stream.read_u8().await.is_ok() {}
}

async fn observe(remote: &Path, torrent: &Torrent) -> Lines<BufReader<UnixStream>> {
    let socket = UnixStream::connect(torrent.state_file(remote, "sock"))
        .await
        .unwrap();
    BufReader::new(socket).lines()
}

async fn wait_for_event(
    observer: &mut Lines<BufReader<UnixStream>>,
    matches: impl Fn(&Value) -> bool,
) -> Value {
    within(async {
        while let Some(line) = observer.next_line().await.unwrap() {
            let event = serde_json::from_str(&line).unwrap();
            if matches(&event) {
                return event;
            }
        }
        panic!("download closed the observer connection before the expected event");
    })
    .await
}

async fn network() -> (TcpListener, String, tokio::task::JoinHandle<()>) {
    let peer = listener().await;
    let tracker = listener().await;
    let tracker_url = format!("http://{}/announce", tracker.local_addr().unwrap());
    let server = tokio::spawn(track(tracker, Some(peer.local_addr().unwrap().port())));
    (peer, tracker_url, server)
}

#[tokio::test]
async fn magnet_download_tries_the_next_tracker_when_a_response_has_no_usable_peers() {
    for unusable in [None, Some(0)] {
        let dir = tempdir();
        let home = dir.path();
        let destination = home.join("downloads");
        let torrent = Torrent::fixture();
        let first_tracker = listener().await;
        let first_url = format!("http://{}/announce", first_tracker.local_addr().unwrap());
        let first_tracker = tokio::spawn(track(first_tracker, unusable));
        let (peer, second_url, second_tracker) = network().await;
        let uri = format!("{}&tr={second_url}", torrent.magnet(Some(&first_url)));

        let mut command = discovery_cli(home);
        command.args([
            "download",
            "--headless",
            "--dest",
            destination.to_str().unwrap(),
            "--",
            &uri,
        ]);
        let (result, ()) = tokio::join!(
            output(&mut command),
            within(async {
                let (stream, client_id) =
                    metadata_requests(&peer, torrent.hash, torrent.info.len()).await;
                send_metadata(stream, client_id, &torrent.info).await;
                send_payload(&peer, torrent.hash, &[0, 1]).await;
            })
        );

        assert!(result.status.success(), "{result:?}");
        assert_eq!(
            fs::read(destination.join("payload/a")).unwrap(),
            PAYLOAD[..FILE_BOUNDARY]
        );
        assert_eq!(
            fs::read(destination.join("payload/b")).unwrap(),
            PAYLOAD[FILE_BOUNDARY..]
        );
        first_tracker.abort();
        second_tracker.abort();
    }
}

#[tokio::test]
async fn desktop_magnet_downloads_on_ssh_target_and_reopens_from_cache() {
    let dir = tempdir();
    let home = dir.path();
    let selected = home.join("remote/chosen files");
    let alternate = home.join("remote/another's files");
    let remote = desktop(
        home,
        json!({"host": "nas", "destinations": {"Alternate": alternate, "Chosen": selected}}),
    );
    let torrent = Torrent::fixture();
    assert!(torrent.info.len() > METADATA_BLOCK && torrent.info.len() < 2 * METADATA_BLOCK);
    let (peer, tracker_url, tracker) = network().await;
    let uri = torrent.magnet(Some(&tracker_url));
    let expected_info = torrent.info.clone();
    let hash = torrent.hash;
    let (release_metadata, release) = oneshot::channel();
    let peer = tokio::spawn(async move {
        let (stream, client_id) = metadata_requests(&peer, hash, expected_info.len()).await;
        release.await.unwrap();
        send_metadata(stream, client_id, &expected_info).await;
        send_payload(&peer, hash, &[0]).await;
        send_payload(&peer, hash, &[1]).await;
    });

    let launch = run(discovery_cli(home)
        .env("TESSERA_FIXTURE_CHOICE", "1")
        .args(["open", "--", &uri]))
    .await;
    assert!(
        launch.contains("Resolving metadata for Pending name on nas"),
        "{launch}"
    );
    assert!(launch.contains(selected.to_str().unwrap()), "{launch}");
    assert!(launch.contains(&format!("--host nas status {}", torrent.hash())));
    let picker = fs::read_to_string(home.join("picker-args")).unwrap();
    assert!(
        picker.contains(&format!("\n1\nChosen\n{}\n", selected.display())),
        "{picker}"
    );
    let notification = fs::read_to_string(home.join("notifications")).unwrap();
    assert!(
        notification.contains("Resolving metadata for Pending name on nas"),
        "{notification}"
    );

    let pending = wait_for_state(home, "resolving").await;
    assert_eq!(pending["destination"], selected.to_str().unwrap());
    assert!(!selected.exists());
    assert!(!torrent.state_file(&remote, "torrent").exists());
    let mut observer = observe(&remote, &torrent).await;
    let event = wait_for_event(&mut observer, |event| event.get("Resolving").is_some()).await;
    assert_eq!(event["Resolving"]["name"], "Pending name");
    drop(observer);

    let mut observer = observe(&remote, &torrent).await;
    wait_for_event(&mut observer, |event| event.get("Resolving").is_some()).await;
    release_metadata.send(()).unwrap();
    wait_for_event(&mut observer, |event| {
        event["MetadataProgress"]["received"] == torrent.info.len()
            && event["MetadataProgress"]["total"] == torrent.info.len()
    })
    .await;
    wait_for_event(&mut observer, |event| event == "PieceDownloaded").await;
    drop(observer);
    let stopped = run(cli(home).args(["stop", &torrent.hash()])).await;
    assert!(stopped.contains("Download stopped"), "{stopped}");
    let partial = wait_for_state(home, "stopped").await;
    assert_eq!(partial["have"], "80");
    wait_for_worker(&remote, &torrent).await;

    let reopened = run(discovery_cli(home).args([
        "open",
        "--dest",
        alternate.to_str().unwrap(),
        "--",
        &torrent.magnet(None),
    ]))
    .await;
    assert!(reopened.contains(selected.to_str().unwrap()), "{reopened}");

    let completed = wait_for_state(home, "completed").await;
    assert_eq!(completed["name"], "payload");
    assert_eq!(completed["piece_count"], 2);
    assert_eq!(completed["total_length"], PAYLOAD.len());
    assert_eq!(
        fs::read(selected.join("payload/a")).unwrap(),
        PAYLOAD[..FILE_BOUNDARY]
    );
    assert_eq!(
        fs::read(selected.join("payload/b")).unwrap(),
        PAYLOAD[FILE_BOUNDARY..]
    );
    let cache = fs::read(torrent.state_file(&remote, "torrent")).unwrap();
    assert!(cache.ends_with(&[&torrent.info[..], b"e"].concat()));
    assert!(!home.join(".local").exists());
    within(peer).await.unwrap();
    wait_for_worker(&remote, &torrent).await;
    tracker.abort();
    assert!(tracker.await.unwrap_err().is_cancelled());

    let reopened = run(cli(home).args([
        "open",
        "--dest",
        alternate.to_str().unwrap(),
        "--",
        &torrent.magnet(None),
    ]))
    .await;
    assert!(reopened.contains(selected.to_str().unwrap()), "{reopened}");
    let resumed = wait_for_state(home, "completed").await;
    wait_for_worker(&remote, &torrent).await;
    assert_eq!(resumed["destination"], completed["destination"]);
    assert_eq!(resumed["output_id"], completed["output_id"]);
    assert!(!alternate.exists());
}

#[tokio::test]
async fn cancelling_desktop_magnet_never_calls_ssh_or_starts_a_worker() {
    let dir = tempdir();
    let home = dir.path();
    let destination = home.join("remote/downloads");
    let remote = desktop(
        home,
        json!({"host": "nas", "destinations": {"Downloads": destination}}),
    );
    let uri = Torrent::fixture().magnet(None);

    assert!(run(cli(home).args(["open", "--", &uri])).await.is_empty());
    assert!(home.join("picker-args").is_file());
    assert!(!home.join("ssh-args").exists());
    assert!(!home.join("notifications").exists());
    assert!(!home.join(STATE_DIR).exists());
    assert!(!remote.join(STATE_DIR).exists());
    assert!(!destination.exists());
}

#[tokio::test]
async fn file_and_magnet_share_the_lock_and_stop_during_metadata_resolution() {
    let dir = tempdir();
    let home = dir.path();
    let destination = home.join("downloads");
    let alternate = home.join("alternate");
    let torrent = Torrent::fixture();
    let (peer, tracker_url, tracker) = network().await;
    let uri = torrent.magnet(Some(&tracker_url));
    let file = home.join("same hash.torrent");
    fs::write(&file, torrent.metainfo(&tracker_url)).unwrap();
    executable(&home.join("notify-send"), "exit 0");

    run(discovery_cli(home).args(["open", "--dest", destination.to_str().unwrap(), "--", &uri]))
        .await;
    let (mut stream, _) = within(metadata_requests(&peer, torrent.hash, torrent.info.len())).await;
    let resolving = wait_for_state(home, "resolving").await;

    for source in [&uri, file.to_str().unwrap()] {
        let duplicate =
            run(cli(home).args(["open", "--dest", alternate.to_str().unwrap(), "--", source]))
                .await;
        assert!(
            duplicate.contains("Already resolving metadata"),
            "{duplicate}"
        );
        assert!(
            duplicate.contains(destination.to_str().unwrap()),
            "{duplicate}"
        );
    }
    let duplicate_record = wait_for_state(home, "resolving").await;
    assert_eq!(duplicate_record["pid"], resolving["pid"]);

    let stopped = run(cli(home).args(["stop", &torrent.hash()])).await;
    assert!(stopped.contains("Download stopped"), "{stopped}");
    let stopped_record = wait_for_state(home, "stopped").await;
    assert_eq!(stopped_record["destination"], destination.to_str().unwrap());
    wait_for_worker(home, &torrent).await;
    assert_eq!(
        within(stream.read_u8()).await.unwrap_err().kind(),
        io::ErrorKind::UnexpectedEof
    );
    assert!(!destination.exists());
    assert!(!alternate.exists());
    assert!(!torrent.state_file(home, "torrent").exists());
    tracker.abort();
}

#[tokio::test]
async fn invalid_metadata_does_not_create_output_or_cache() {
    let valid = Torrent::fixture();
    let malformed = Torrent::new(b"d4:name7:payloade".to_vec());
    for (torrent, bytes, expected_error) in [
        (&valid, &malformed.info, "valid magnet metadata"),
        (&malformed, &malformed.info, "invalid magnet metainfo"),
    ] {
        let dir = tempdir();
        let home = dir.path();
        let destination = home.join("downloads");
        let (peer, tracker_url, tracker) = network().await;
        let uri = torrent.magnet(Some(&tracker_url));

        let mut command = discovery_cli(home);
        command.args([
            "download",
            "--headless",
            "--dest",
            destination.to_str().unwrap(),
            "--",
            &uri,
        ]);
        let (result, ()) = tokio::join!(
            output(&mut command),
            within(async {
                let (stream, client_id) = metadata_requests(&peer, torrent.hash, bytes.len()).await;
                send_metadata(stream, client_id, bytes).await;
            })
        );

        assert!(!result.status.success(), "{result:?}");
        let state = wait_for_state(home, "failed").await;
        assert!(
            state["error"].as_str().unwrap().contains(expected_error),
            "{state}"
        );
        assert!(!destination.exists());
        assert!(!torrent.state_file(home, "torrent").exists());
        tracker.abort();
    }
}
