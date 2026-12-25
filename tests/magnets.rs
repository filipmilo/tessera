mod support;

use std::{
    collections::HashSet,
    fs,
    future::Future,
    io,
    os::unix::fs::{PermissionsExt, symlink},
    path::{Path, PathBuf},
    process::{Output, Stdio},
    time::Duration,
};

use serde_json::{Value, json};
use sha1::{Digest, Sha1};
use tokio::{
    io::{AsyncBufReadExt, AsyncReadExt, AsyncWriteExt, BufReader, Lines},
    net::{TcpListener, TcpStream, UnixStream},
    process::{Child, Command},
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
const CHOOSER: &str = "Choose a download folder";
const TARGET_PROMPT: &str = "Target > ";
const FOLDER_PROMPT: &str = "Folder > ";
const PATH_PROMPT: &str = "Path > ";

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

fn fixture_command(home: &Path, program: &str) -> Command {
    let mut command = Command::new(program);
    command
        .current_dir(home)
        .env_clear()
        .env("HOME", home)
        .env("PATH", home)
        .env("TOKIO_WORKER_THREADS", "2")
        .env("TESSERA_LISTEN_ADDRESS", "127.0.0.1")
        .kill_on_drop(true);
    command
}

fn cli(home: &Path) -> Command {
    fixture_command(home, env!("CARGO_BIN_EXE_tessera"))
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

fn success(result: Output) -> String {
    assert!(result.status.success(), "{result:?}");
    String::from_utf8(result.stdout).unwrap()
}

async fn run(command: &mut Command) -> String {
    success(output(command).await)
}

struct Terminal {
    child: Child,
    transcript: Vec<u8>,
}

impl Terminal {
    fn command(home: &Path, args: &[&str]) -> Option<Command> {
        let script = "/usr/bin/script";
        if !Path::new(script).is_file() {
            return None;
        }
        let binary = env!("CARGO_BIN_EXE_tessera");
        let mut command = fixture_command(home, script);
        command.env("SHELL", "/bin/sh").env("TERM", "xterm");
        if cfg!(target_os = "linux") {
            let quoted = std::iter::once(binary)
                .chain(args.iter().copied())
                .map(|arg| format!("'{}'", arg.replace('\'', "'\\''")))
                .collect::<Vec<_>>()
                .join(" ");
            command.args(["-q", "-e", "-c", &format!("exec {quoted}"), "/dev/null"]);
        } else if cfg!(target_os = "macos") {
            command.args(["-q", "/dev/null", binary]).args(args);
        } else {
            return None;
        }
        Some(command)
    }

    fn spawn(mut command: Command) -> Self {
        let child = command
            .stdin(Stdio::piped())
            .stdout(Stdio::piped())
            .stderr(Stdio::piped())
            .spawn()
            .unwrap();
        Self {
            child,
            transcript: Vec::new(),
        }
    }

    async fn wait_for(&mut self, text: &str) {
        within(async {
            while !String::from_utf8_lossy(&self.transcript).contains(text) {
                assert!(
                    self.child
                        .stdout
                        .as_mut()
                        .unwrap()
                        .read_buf(&mut self.transcript)
                        .await
                        .unwrap()
                        > 0,
                    "terminal exited without {text:?}: {}",
                    String::from_utf8_lossy(&self.transcript)
                );
            }
        })
        .await;
    }

    async fn enter(&mut self, input: &[u8]) {
        self.child
            .stdin
            .as_mut()
            .unwrap()
            .write_all(input)
            .await
            .unwrap();
    }

    async fn finish(mut self) -> Output {
        let input = self.child.stdin.take();
        let mut result = within(self.child.wait_with_output()).await.unwrap();
        drop(input);
        self.transcript.append(&mut result.stdout);
        result.stdout = self.transcript;
        result
    }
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
    let lock_path = torrent.state_file(home, "lock");
    timeout(LIMIT, async {
        while !support::worker_has_exited(&lock_path) {
            sleep(Duration::from_millis(20)).await;
        }
    })
    .await
    .unwrap_or_else(|_| panic!("worker did not exit: {}", lock_path.display()));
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
        &home.join("notify-send"),
        r#"printf '%s\n' "$@" >> "$HOME/notifications""#,
    );
    remote
}

fn desktop_profiles(home: &Path) -> PathBuf {
    desktop(
        home,
        json!({"targets": [
            {"name": "This computer", "destinations": [
                {"name": "Downloads", "path": home.join("downloads")},
            ]},
            {"name": "Home server", "host": "nas", "destinations": [
                {"name": "Movies", "path": home.join("remote/movies")},
                {"name": "Anime", "path": home.join("remote/anime")},
            ]},
        ]}),
    )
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

    let launch = if let Some(mut command) = Terminal::command(home, &["open", "--", &uri]) {
        command.env("TESSERA_ALLOW_PRIVATE_MAGNET_NETWORK", "1");
        let mut terminal = Terminal::spawn(command);
        terminal.wait_for(FOLDER_PROMPT).await;
        assert!(!home.join("ssh-args").exists());
        terminal.enter(b"2\n").await;
        let transcript = success(terminal.finish().await);
        for expected in [
            "Pending name".to_owned(),
            "SSH nas".to_owned(),
            format!("1) Alternate - {}", alternate.display()),
            format!("2) Chosen - {}", selected.display()),
        ] {
            assert!(transcript.contains(&expected), "{transcript}");
        }
        transcript
    } else {
        run(discovery_cli(home).args(["open", "--dest", selected.to_str().unwrap(), "--", &uri]))
            .await
    };
    assert!(
        launch.contains("Resolving metadata for Pending name on nas"),
        "{launch}"
    );
    assert!(launch.contains(selected.to_str().unwrap()), "{launch}");
    assert!(launch.contains(&format!("--host nas status {}", torrent.hash())));
    assert!(home.join("ssh-args").is_file());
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
async fn terminal_cancellation_and_eof_never_call_ssh_or_start_a_worker() {
    let dir = tempdir();
    let home = dir.path();
    let destination = home.join("remote/downloads");
    let remote = desktop(
        home,
        json!({"host": "nas", "destinations": {"Downloads": destination}}),
    );
    let uri = Torrent::fixture().magnet(None);

    for args in [["open", "--", &uri], ["download", "--", &uri]] {
        for input in [&b"q\n"[..], &b"\x04"[..]] {
            let Some(command) = Terminal::command(home, &args) else {
                return;
            };
            let mut terminal = Terminal::spawn(command);
            terminal.wait_for(FOLDER_PROMPT).await;
            terminal.enter(input).await;
            let transcript = success(terminal.finish().await);
            assert!(transcript.contains("Download canceled"), "{transcript}");
        }
    }
    assert!(!home.join("ssh-args").exists());
    assert!(!home.join("notifications").exists());
    assert!(!home.join(STATE_DIR).exists());
    assert!(!remote.join(STATE_DIR).exists());
    assert!(!destination.exists());
}

#[tokio::test]
async fn opening_a_fresh_magnet_without_a_terminal_requires_an_explicit_destination() {
    let dir = tempdir();
    let home = dir.path();
    let remote = desktop(home, json!({"host": "nas"}));
    let uri = Torrent::fixture().magnet(None);

    let result = output(cli(home).args(["open", "--", &uri])).await;
    let error = String::from_utf8_lossy(&result.stderr);
    assert!(!result.status.success(), "{result:?}");
    assert!(error.contains("--dest"), "{error}");
    assert!(!error.contains(CHOOSER), "{error}");
    assert!(!error.contains("Press Enter to close."), "{error}");
    assert!(result.stdout.is_empty(), "{result:?}");
    assert!(!home.join("ssh-args").exists());
    assert!(!home.join(STATE_DIR).exists());
    assert!(!remote.join(STATE_DIR).exists());
}

#[tokio::test]
async fn a_terminal_handler_keeps_an_open_error_visible_until_enter() {
    let dir = tempdir();
    let home = dir.path();
    let Some(command) = Terminal::command(home, &["open", "--", "magnet:?"]) else {
        return;
    };
    executable(&home.join("notify-send"), "exit 0");

    let mut terminal = Terminal::spawn(command);
    terminal.wait_for("Press Enter to close.").await;
    terminal.enter(b"\n").await;
    let result = terminal.finish().await;
    assert!(!result.status.success(), "{result:?}");
    let transcript = String::from_utf8(result.stdout).unwrap();
    assert!(transcript.contains("error:"), "{transcript}");
}

fn capture_ssh_request(home: &Path, torrent: &Torrent, destination: &Path) {
    let response = json!({"Ok": {
        "outcome": "Complete",
        "pid": 1,
        "info_hash": torrent.hash(),
        "name": "payload",
        "destination": destination,
    }});
    fs::write(home.join("ssh-response"), response.to_string()).unwrap();
    executable(
        &home.join("ssh"),
        r#"
printf '%s\n' "$@" > "$HOME/ssh-args"
/bin/cat > "$HOME/ssh-request" || exit 1
/bin/cat "$HOME/ssh-response"
"#,
    );
}

fn sent_magnet(home: &Path, uri: &str) -> Value {
    let payload = fs::read(home.join("ssh-request")).unwrap();
    let header_len = u32::from_be_bytes(payload[..4].try_into().unwrap()) as usize;
    let (header, body) = payload[4..].split_at(header_len);
    let request: Value = serde_json::from_slice(header).unwrap();
    assert_eq!(request["version"], 2);
    assert_eq!(request["length"], body.len());
    assert_eq!(body, uri.as_bytes());
    request["action"]["Magnet"].clone()
}

#[tokio::test]
async fn desktop_target_choice_limits_folders_to_the_selected_profile() {
    let dir = tempdir();
    let home = dir.path();
    let torrent = Torrent::fixture();
    let uri = torrent.magnet(None);
    let Some(command) = Terminal::command(home, &["open", "--", &uri]) else {
        return;
    };
    let remote = desktop_profiles(home);
    let destination = remote.join("anime");
    capture_ssh_request(home, &torrent, &destination);

    let mut terminal = Terminal::spawn(command);
    terminal.wait_for(TARGET_PROMPT).await;
    assert!(!String::from_utf8_lossy(&terminal.transcript).contains(FOLDER_PROMPT));
    assert!(!home.join("ssh-args").exists());
    terminal.enter(b"2\n").await;
    terminal.wait_for(FOLDER_PROMPT).await;
    assert!(!home.join("ssh-args").exists());
    terminal.enter(b"2\n").await;
    let transcript = success(terminal.finish().await);
    for expected in [
        "Choose a download target".into(),
        "1) This computer".into(),
        "2) Home server (nas)".into(),
        format!("1) Movies - {}", remote.join("movies").display()),
        format!("2) Anime - {}", destination.display()),
        "3) Custom path".into(),
    ] {
        assert!(transcript.contains(&expected), "{transcript}");
    }
    assert!(!transcript.contains("Downloads - "), "{transcript}");
    let ssh_args = fs::read_to_string(home.join("ssh-args")).unwrap();
    assert!(ssh_args.lines().any(|arg| arg == "nas"), "{ssh_args}");
    assert_eq!(sent_magnet(home, &uri)["dest"], json!(destination));
    assert!(!home.join(STATE_DIR).exists());
}

#[tokio::test]
async fn desktop_local_target_starts_a_worker_in_the_selected_folder() {
    let dir = tempdir();
    let home = dir.path();
    let file = "fixture.torrent";
    let Some(command) = Terminal::command(home, &["open", "--", file]) else {
        return;
    };
    let remote = desktop_profiles(home);
    let destination = home.join("downloads");
    let torrent = Torrent::fixture();
    let (peer, tracker_url, tracker) = network().await;
    fs::write(home.join(file), torrent.metainfo(&tracker_url)).unwrap();

    let mut terminal = Terminal::spawn(command);
    terminal.wait_for(TARGET_PROMPT).await;
    terminal.enter(b"1\n").await;
    terminal.wait_for(FOLDER_PROMPT).await;
    terminal.enter(b"1\n").await;
    let transcript = success(terminal.finish().await);
    assert!(
        transcript.contains(&format!("1) Downloads - {}", destination.display())),
        "{transcript}"
    );
    assert!(!transcript.contains("Movies - "), "{transcript}");
    within(send_payload(&peer, torrent.hash, &[0, 1])).await;
    let completed = wait_for_state(home, "completed").await;
    assert_eq!(completed["destination"], json!(destination));
    wait_for_worker(home, &torrent).await;
    assert!(!home.join("ssh-args").exists());
    assert!(!remote.join(STATE_DIR).exists());
    tracker.abort();
}

#[tokio::test]
async fn desktop_profile_flags_skip_their_corresponding_prompts() {
    let dir = tempdir();
    let home = dir.path();
    let torrent = Torrent::fixture();
    let uri = torrent.magnet(None);
    let remote = desktop_profiles(home);
    let destination = remote.join("owner's files");
    let explicit = destination.to_str().unwrap();
    capture_ssh_request(home, &torrent, &destination);

    let Some(command) = Terminal::command(home, &["--local", "open", "--", &uri]) else {
        return;
    };
    let mut terminal = Terminal::spawn(command);
    terminal.wait_for(FOLDER_PROMPT).await;
    terminal.enter(b"q\n").await;
    let transcript = success(terminal.finish().await);
    assert!(!transcript.contains(TARGET_PROMPT), "{transcript}");
    assert!(transcript.contains("1) Downloads - "), "{transcript}");
    assert!(!home.join("ssh-args").exists());

    let command = Terminal::command(home, &["--host", "nas", "open", "--", &uri]).unwrap();
    let mut terminal = Terminal::spawn(command);
    terminal.wait_for(FOLDER_PROMPT).await;
    terminal.enter(b"3\n").await;
    terminal.wait_for(PATH_PROMPT).await;
    assert!(!home.join("ssh-args").exists());
    terminal.enter(format!("{explicit}\n").as_bytes()).await;
    let transcript = success(terminal.finish().await);
    assert!(!transcript.contains(TARGET_PROMPT), "{transcript}");
    assert!(transcript.contains("1) Movies - "), "{transcript}");
    assert_eq!(sent_magnet(home, &uri)["dest"], json!(destination));
    fs::remove_file(home.join("ssh-request")).unwrap();

    let command = Terminal::command(home, &["open", "--dest", explicit, "--", &uri]).unwrap();
    let mut terminal = Terminal::spawn(command);
    terminal.wait_for(TARGET_PROMPT).await;
    terminal.enter(b"2\n").await;
    let transcript = success(terminal.finish().await);
    assert!(!transcript.contains(CHOOSER), "{transcript}");
    assert_eq!(sent_magnet(home, &uri)["dest"], json!(destination));
}

#[tokio::test]
async fn desktop_profile_cancellation_at_any_prompt_starts_nothing() {
    let dir = tempdir();
    let home = dir.path();
    let remote = desktop_profiles(home);
    let uri = Torrent::fixture().magnet(None);

    let choices = [(TARGET_PROMPT, b"2\n"), (FOLDER_PROMPT, b"3\n")];
    for (index, prompt) in [TARGET_PROMPT, FOLDER_PROMPT, PATH_PROMPT]
        .into_iter()
        .enumerate()
    {
        for input in [&b"q\n"[..], &b"\x04"[..]] {
            let Some(command) = Terminal::command(home, &["open", "--", &uri]) else {
                return;
            };
            let mut terminal = Terminal::spawn(command);
            for (prompt, choice) in &choices[..index] {
                terminal.wait_for(prompt).await;
                terminal.enter(*choice).await;
            }
            terminal.wait_for(prompt).await;
            terminal.enter(input).await;
            let transcript = success(terminal.finish().await);
            assert!(transcript.contains("Download canceled"), "{transcript}");
        }
    }
    assert!(!home.join("ssh-args").exists());
    assert!(!home.join("notifications").exists());
    assert!(!home.join(STATE_DIR).exists());
    assert!(!remote.join(STATE_DIR).exists());
}

#[tokio::test]
async fn desktop_profiles_require_an_explicit_target_and_folder_without_a_terminal() {
    let dir = tempdir();
    let home = dir.path();
    let torrent = Torrent::fixture();
    let uri = torrent.magnet(None);
    let remote = desktop_profiles(home);
    let destination = remote.join("movies");
    let explicit = destination.to_str().unwrap();

    for (args, flags) in [
        (vec!["open", &uri], "--local or --host, and --dest"),
        (vec!["open", "--dest", explicit, &uri], "--local or --host"),
        (vec!["--host", "nas", "open", &uri], "--dest"),
    ] {
        let result = output(cli(home).args(args)).await;
        assert!(!result.status.success(), "{result:?}");
        assert!(result.stdout.is_empty(), "{result:?}");
        let error = String::from_utf8_lossy(&result.stderr);
        assert!(error.contains(flags), "{error}");
    }
    assert!(!home.join("ssh-args").exists());
    assert!(!home.join(STATE_DIR).exists());
    assert!(!remote.join(STATE_DIR).exists());

    capture_ssh_request(home, &torrent, &destination);
    run(cli(home).args(["--host", "nas", "open", "--dest", explicit, &uri])).await;
    assert_eq!(sent_magnet(home, &uri)["dest"], json!(destination));
}

#[tokio::test]
async fn direct_terminal_download_sends_the_custom_destination_to_ssh() {
    let dir = tempdir();
    let home = dir.path();
    let torrent = Torrent::fixture();
    let uri = torrent.magnet(None);
    let destination = home.join("remote/owner's files");
    let Some(command) = Terminal::command(home, &["download", &uri]) else {
        return;
    };
    desktop(home, json!({"host": "nas"}));
    capture_ssh_request(home, &torrent, &destination);

    let mut terminal = Terminal::spawn(command);
    terminal.wait_for(FOLDER_PROMPT).await;
    assert!(!home.join("ssh-request").exists());
    terminal
        .enter(format!("{}\n", destination.display()).as_bytes())
        .await;
    let transcript = success(terminal.finish().await);
    assert!(transcript.contains("Already downloaded"), "{transcript}");
    assert_eq!(sent_magnet(home, &uri)["dest"], json!(destination));
}

#[tokio::test]
async fn terminal_download_offers_the_saved_folder_and_open_waits_to_reuse_it() {
    let dir = tempdir();
    let home = dir.path();
    let torrent = Torrent::fixture();
    let uri = torrent.magnet(None);
    let destination = home.join("saved files");
    let file = "fixture.torrent";
    let tracker = listener().await;
    let tracker_url = format!("http://{}/announce", tracker.local_addr().unwrap());
    fs::write(home.join(file), torrent.metainfo(&tracker_url)).unwrap();
    fs::create_dir_all(destination.join("payload")).unwrap();
    fs::write(destination.join("payload/a"), &PAYLOAD[..FILE_BOUNDARY]).unwrap();
    fs::write(destination.join("payload/b"), &PAYLOAD[FILE_BOUNDARY..]).unwrap();
    executable(&home.join("notify-send"), "exit 0");
    run(cli(home).args([
        "download",
        "--headless",
        "--recheck",
        "--dest",
        destination.to_str().unwrap(),
        file,
    ]))
    .await;

    let lock = fs::File::open(torrent.state_file(home, "lock")).unwrap();
    lock.try_lock().unwrap();
    let mut reopen = cli(home);
    reopen.args(["open", "--", &uri]);
    let reopened = tokio::spawn(async move { run(&mut reopen).await });
    sleep(Duration::from_millis(600)).await;
    assert!(!reopened.is_finished());
    drop(lock);
    let reopened = reopened.await.unwrap();
    assert!(
        reopened.contains(destination.to_str().unwrap()),
        "{reopened}"
    );
    wait_for_worker(home, &torrent).await;
    assert_eq!(
        wait_for_state(home, "completed").await["destination"],
        json!(destination)
    );

    if let Some(command) = Terminal::command(home, &["download", "--detach", &uri]) {
        let mut terminal = Terminal::spawn(command);
        terminal.wait_for(FOLDER_PROMPT).await;
        terminal.enter(b"\n").await;
        let transcript = success(terminal.finish().await);
        assert!(
            transcript.contains(&format!("Reuse saved folder - {}", destination.display())),
            "{transcript}"
        );
        wait_for_worker(home, &torrent).await;
        assert_eq!(
            wait_for_state(home, "completed").await["destination"],
            json!(destination)
        );
    }
}

#[tokio::test]
async fn explicit_terminal_destinations_and_headless_downloads_skip_the_chooser() {
    let dir = tempdir();
    let home = dir.path();
    let torrent = Torrent::fixture();
    let uri = torrent.magnet(None);
    let destination = home.join("remote/owner's files");
    let explicit = destination.to_str().unwrap();
    desktop(
        home,
        json!({"host": "nas", "destinations": {"Suggested": explicit}}),
    );
    capture_ssh_request(home, &torrent, &destination);

    for (args, sent_destination) in [
        (vec!["open", "--dest", explicit, &uri], json!(destination)),
        (
            vec!["download", "--dest", explicit, &uri],
            json!(destination),
        ),
        (vec!["download", "--headless", &uri], Value::Null),
    ] {
        let Some(command) = Terminal::command(home, &args) else {
            return;
        };
        let transcript = success(Terminal::spawn(command).finish().await);
        assert!(!transcript.contains(CHOOSER), "{transcript}");
        assert_eq!(sent_magnet(home, &uri)["dest"], sent_destination);
        fs::remove_file(home.join("ssh-request")).unwrap();
    }
}

#[tokio::test]
async fn nonterminal_download_leaves_destination_selection_to_the_target() {
    let dir = tempdir();
    let home = dir.path();
    let torrent = Torrent::fixture();
    let uri = torrent.magnet(None);
    let destination = home.join("remote/downloads");
    desktop(
        home,
        json!({"host": "nas", "destinations": {"Suggested": destination}}),
    );
    capture_ssh_request(home, &torrent, &destination);

    let result = output(cli(home).args(["download", &uri])).await;
    assert!(result.stderr.is_empty(), "{result:?}");
    assert!(!success(result).contains(CHOOSER));
    let args = sent_magnet(home, &uri);
    assert_eq!(args["headless"], true);
    assert_eq!(args["dest"], Value::Null);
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

#[tokio::test]
async fn detached_workers_send_private_tracker_credentials_without_exposing_them() {
    const PASSKEY: &str = "fixture-8a81d5";
    const MAX_MAGNET_BYTES: usize = 64 * 1024;

    for over_ssh in [false, true] {
        let dir = tempdir();
        let home = dir.path();
        let remote = desktop(home, json!({}));
        let target = if over_ssh { &remote } else { home };
        let destination = target.join("downloads");
        let destination = destination.to_str().unwrap();
        let (mut launch, mut stop) = (discovery_cli(home), cli(home));
        if over_ssh {
            launch.args(["--host", "nas", "open"]);
            stop.args(["--host", "nas"]);
        } else {
            launch.args(["--local", "download", "--detach"]);
            stop.arg("--local");
        }
        let torrent = Torrent::fixture();
        let tracker = listener().await;
        let tracker_url = format!(
            "http://{}/announce?passkey={PASSKEY}%252Btail%2526value",
            tracker.local_addr().unwrap()
        );
        let mut uri = format!("{}&padding=", torrent.magnet(Some(&tracker_url)));
        uri.extend(std::iter::repeat_n('x', MAX_MAGNET_BYTES - uri.len()));

        let result = output(launch.args(["--dest", destination, "--", &uri])).await;
        assert!(!String::from_utf8_lossy(&result.stderr).contains(PASSKEY));
        let acknowledgement = success(result);
        assert!(acknowledgement.contains("Resolving metadata for Pending name"));
        assert!(!acknowledgement.contains(PASSKEY));

        let mut request = within(async {
            let (connection, _) = tracker.accept().await.unwrap();
            BufReader::new(connection)
        })
        .await;
        let mut line = String::new();
        within(request.read_line(&mut line)).await.unwrap();
        assert!(
            line.starts_with(&format!(
                "GET /announce?passkey={PASSKEY}%2Btail%26value&info_hash="
            )),
            "{line}"
        );

        let pending = wait_for_state(target, "resolving").await;
        if cfg!(target_os = "linux") {
            let pid = pending["pid"].as_u64().unwrap();
            for field in ["cmdline", "environ"] {
                let value = fs::read(format!("/proc/{pid}/{field}")).unwrap();
                assert!(!value.is_empty());
                assert!(
                    !String::from_utf8_lossy(&value).contains(PASSKEY),
                    "{field}"
                );
            }
        }
        run(stop.args(["stop", &torrent.hash()])).await;
        wait_for_worker(target, &torrent).await;
        let log = fs::read_to_string(target.join(STATE_DIR).join("tessera.log")).unwrap();
        assert!(!log.contains(PASSKEY));
    }
}

fn dashboard(home: &Path, args: &[&str]) -> Option<Terminal> {
    let script = "/usr/bin/script";
    if !Path::new(script).is_file() || !cfg!(any(target_os = "linux", target_os = "macos")) {
        return None;
    }
    let quoted = std::iter::once(env!("CARGO_BIN_EXE_tessera"))
        .chain(args.iter().copied())
        .map(|arg| format!("'{}'", arg.replace('\'', "'\\''")))
        .collect::<Vec<_>>()
        .join(" ");
    let line = format!("/bin/stty cols 100 rows 30; exec {quoted}");
    let mut command = fixture_command(home, script);
    command.env("SHELL", "/bin/sh").env("TERM", "xterm");
    if cfg!(target_os = "linux") {
        command.args(["-q", "-e", "-c", &line, "/dev/null"]);
    } else {
        command.args(["-q", "/dev/null", "/bin/sh", "-c", &line]);
    }
    Some(Terminal::spawn(command))
}

async fn seedable(home: &Path, data: &Path) -> (Torrent, tokio::task::JoinHandle<()>) {
    let torrent = Torrent::fixture();
    let tracker = listener().await;
    let url = format!("http://{}/announce", tracker.local_addr().unwrap());
    let server = tokio::spawn(track(tracker, None));
    fs::write(home.join("seed.torrent"), torrent.metainfo(&url)).unwrap();
    fs::create_dir_all(data.join("payload")).unwrap();
    fs::write(data.join("payload/a"), &PAYLOAD[..FILE_BOUNDARY]).unwrap();
    fs::write(data.join("payload/b"), &PAYLOAD[FILE_BOUNDARY..]).unwrap();
    (torrent, server)
}

struct StopOnDrop(PathBuf);

impl Drop for StopOnDrop {
    fn drop(&mut self) {
        let _ = std::process::Command::new(env!("CARGO_BIN_EXE_tessera"))
            .args(["stop", "payload"])
            .current_dir(&self.0)
            .env_clear()
            .env("HOME", &self.0)
            .output();
    }
}

const SEED: [&str; 7] = [
    "download",
    "seed.torrent",
    "--dest",
    ".",
    "--recheck",
    "--seed",
    "--log-file=seed.log",
];

#[tokio::test]
async fn escape_stops_a_foreground_seeder() {
    let dir = tempdir();
    let home = dir.path();
    let (torrent, _tracker) = seedable(home, home).await;
    let Some(mut terminal) = dashboard(home, &SEED) else {
        return;
    };
    terminal.wait_for("seeding").await;

    terminal.enter(b"\x1b").await;

    let text = success(terminal.finish().await);
    assert!(text.contains("Seeding stopped"), "{text}");
    assert!(
        !text.contains("Cancelled") && !text.contains("Partial"),
        "{text}"
    );
    wait_for_worker(home, &torrent).await;
    assert_eq!(records(home).await[0]["status"], "completed");
}

#[tokio::test]
async fn an_attached_viewer_detaches_on_escape_and_stops_a_seeder_on_s() {
    let dir = tempdir();
    let home = dir.path();
    let (torrent, _tracker) = seedable(home, home).await;
    let attach = ["attach", "payload"];
    if dashboard(home, &["--version"]).is_none() {
        return;
    }
    let _guard = StopOnDrop(home.into());
    run(cli(home).args(SEED).arg("--detach")).await;

    let mut viewer = dashboard(home, &attach).unwrap();
    viewer.wait_for("seeding").await;
    viewer.enter(b"\x1b").await;
    let text = success(viewer.finish().await);
    let still_running = records(home).await[0]["seeding"] == true;
    let mut viewer = dashboard(home, &attach).unwrap();
    viewer.wait_for("seeding").await;
    viewer.enter(b"s").await;
    let stopped = success(viewer.finish().await);

    assert!(text.contains("Detached; seeding continues"), "{text}");
    assert!(still_running);
    assert!(stopped.contains("Seeding stopped"), "{stopped}");
    wait_for_worker(home, &torrent).await;
    let record = records(home).await.remove(0);
    assert_eq!(record["status"], "completed");
    assert!(record.get("seeding").is_none(), "{record}");
}

#[tokio::test]
async fn an_ssh_download_follows_a_seeder_and_leaves_it_running() {
    let dir = tempdir();
    let home = dir.path();
    let remote = home.join("remote");
    let (torrent, _tracker) = seedable(home, &remote).await;
    symlink(env!("CARGO_BIN_EXE_tessera"), home.join("tessera")).unwrap();
    executable(
        &home.join("ssh"),
        r#"
while [ "$1" != nas ]; do
  shift
done
shift
export HOME="$HOME/remote"
cd "$HOME" || exit 1
exec /bin/sh -c "$*"
"#,
    );
    let args = [&["--host", "nas"][..], &SEED[..6]].concat();
    let _guard = StopOnDrop(remote.clone());
    let Some(mut terminal) = dashboard(home, &args) else {
        return;
    };
    terminal.wait_for("seeding").await;

    terminal.enter(b"\x1b").await;

    let text = success(terminal.finish().await);
    let seeding = records(&remote).await[0]["seeding"] == true;
    let stopped = run(cli(&remote).args(["stop", "payload"])).await;
    wait_for_worker(&remote, &torrent).await;
    assert!(text.contains("Seeding payload on nas"), "{text}");
    assert!(text.contains("Detached; seeding continues"), "{text}");
    assert!(seeding);
    assert_eq!(stopped, "Seeding stopped\n");
}
