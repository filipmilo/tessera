mod support;

use std::{
    fs,
    io::{Read, Write},
    net::{TcpListener, TcpStream},
    path::{Path, PathBuf},
    process::{Child, Command, Output, Stdio},
    sync::{Arc, Mutex},
    thread,
    time::{Duration, Instant},
};

use serde_json::Value;
use sha1::{Digest, Sha1};

const PAYLOAD: &[u8] = b"data";
const LIMIT: Duration = Duration::from_secs(20);
const STATE_DIR: &str = ".local/state/tessera";

fn tempdir() -> tempfile::TempDir {
    tempfile::Builder::new()
        .prefix("tss")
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
        .env("TESSERA_LISTEN_ADDRESS", "127.0.0.1");
    command
}

fn success(output: Output) -> String {
    assert!(output.status.success(), "{output:?}");
    String::from_utf8(output.stdout).unwrap()
}

fn run(home: &Path, args: &[&str]) -> String {
    success(cli(home).args(args).output().unwrap())
}

fn eventually<T>(mut attempt: impl FnMut() -> Option<T>) -> T {
    let deadline = Instant::now() + LIMIT;
    loop {
        if let Some(found) = attempt() {
            return found;
        }
        assert!(Instant::now() < deadline, "condition was never met");
        thread::sleep(Duration::from_millis(20));
    }
}

#[derive(Clone)]
struct Tracker {
    url: String,
    requests: Arc<Mutex<Vec<String>>>,
}

impl Tracker {
    fn listing(peer: Option<u16>) -> Self {
        let listener = TcpListener::bind("127.0.0.1:0").unwrap();
        let url = format!("http://{}/announce", listener.local_addr().unwrap());
        let requests = Arc::new(Mutex::new(Vec::new()));
        let seen = Arc::clone(&requests);
        let compact = peer
            .map(|port| [&[127, 0, 0, 1][..], &port.to_be_bytes()].concat())
            .unwrap_or_default();
        let body = [
            format!("d8:intervali1800e5:peers{}:", compact.len()).into_bytes(),
            compact,
            b"e".to_vec(),
        ]
        .concat();
        let header = format!(
            "HTTP/1.1 200 OK\r\nContent-Length: {}\r\nConnection: close\r\n\r\n",
            body.len()
        );
        thread::spawn(move || {
            for mut stream in listener.incoming().flatten() {
                let mut buffer = [0; 4096];
                let length = stream.read(&mut buffer).unwrap_or_default();
                seen.lock()
                    .unwrap()
                    .push(String::from_utf8_lossy(&buffer[..length]).into_owned());
                let _ = stream.write_all(&[header.as_bytes(), &body].concat());
            }
        });
        Self { url, requests }
    }

    fn requests(&self) -> Vec<String> {
        self.requests.lock().unwrap().clone()
    }

    fn count(&self, event: &str) -> usize {
        let wanted = format!("event={event}");
        self.requests()
            .iter()
            .filter(|request| request.contains(&wanted))
            .count()
    }

    fn wait_for(&self, event: &str) {
        eventually(|| (self.count(event) > 0).then_some(()));
    }
}

fn metainfo(tracker: &str) -> Vec<u8> {
    let head = format!(
        "d8:announce{}:{tracker}4:infod6:lengthi{}e4:name11:payload.bin12:piece lengthi4e6:pieces20:",
        tracker.len(),
        PAYLOAD.len()
    );
    [
        head.into_bytes(),
        Sha1::digest(PAYLOAD).to_vec(),
        b"ee".to_vec(),
    ]
    .concat()
}

fn torrent(home: &Path, tracker: &Tracker) {
    fs::write(home.join("sample.torrent"), metainfo(&tracker.url)).unwrap();
}

fn complete_data(dir: &Path) {
    fs::create_dir_all(dir).unwrap();
    fs::write(dir.join("payload.bin"), PAYLOAD).unwrap();
}

fn records(home: &Path) -> Vec<Value> {
    serde_json::from_str(&run(home, &["status", "--json"])).unwrap()
}

fn wait_for_record(home: &Path, matches: impl Fn(&Value) -> bool) -> Value {
    eventually(|| records(home).into_iter().find(|record| matches(record)))
}

fn wait_for_seeding(home: &Path) -> Value {
    wait_for_record(home, |record| record["seeding"] == true)
}

fn assert_finished_seeding(home: &Path) {
    let record = records(home).remove(0);
    assert_eq!(record["status"], "completed", "{record}");
    assert!(record.get("seeding").is_none(), "{record}");
    assert!(record.get("upload_rate").is_none(), "{record}");
}

struct StopOnDrop {
    home: PathBuf,
}

impl StopOnDrop {
    fn new(home: &Path) -> Self {
        Self { home: home.into() }
    }
}

impl Drop for StopOnDrop {
    fn drop(&mut self) {
        let _ = cli(&self.home).args(["stop", "payload"]).output();
    }
}

fn wait_for_worker(home: &Path, record: &Value) {
    let lock = home
        .join(STATE_DIR)
        .join(format!("{}.lock", record["info_hash"].as_str().unwrap()));
    eventually(|| support::worker_has_exited(&lock).then_some(()));
}

struct Foreground(Child);

impl Foreground {
    fn seed(home: &Path, extra: &[&str]) -> Self {
        Self::download(home, &[&["--seed"], extra].concat())
    }

    fn download(home: &Path, extra: &[&str]) -> Self {
        Self(
            cli(home)
                .args(["download", "sample.torrent", "--headless"])
                .args(extra)
                .stdout(Stdio::piped())
                .stderr(Stdio::piped())
                .spawn()
                .unwrap(),
        )
    }

    fn signal(&self, name: &str) {
        let status = Command::new("/bin/kill")
            .args([format!("-{name}"), self.0.id().to_string()])
            .status()
            .unwrap();
        assert!(status.success());
    }

    fn finish(mut self) -> String {
        eventually(|| self.0.try_wait().unwrap().map(|_| ()));
        let mut log = String::new();
        self.0
            .stdout
            .take()
            .unwrap()
            .read_to_string(&mut log)
            .unwrap();
        assert!(self.0.wait().unwrap().success(), "{log}");
        log
    }
}

impl Foreground {
    fn failure(&mut self) -> String {
        let status = eventually(|| self.0.try_wait().unwrap());
        let mut log = String::new();
        self.0
            .stdout
            .take()
            .unwrap()
            .read_to_string(&mut log)
            .unwrap();
        assert!(!status.success(), "{log}");
        log
    }
}

impl Drop for Foreground {
    fn drop(&mut self) {
        let _ = self.0.kill();
        let _ = self.0.wait();
    }
}

fn serve_payload(mut stream: TcpStream) -> std::io::Result<()> {
    let mut handshake = [0; 68];
    stream.read_exact(&mut handshake)?;
    handshake[48..].copy_from_slice(b"-TS0001-fixture-peer");
    stream.write_all(&handshake)?;
    stream.write_all(&[0, 0, 0, 2, 5, 0x80, 0, 0, 0, 1, 1])?;
    loop {
        let mut length = [0; 4];
        stream.read_exact(&mut length)?;
        let mut frame = vec![0; u32::from_be_bytes(length) as usize];
        stream.read_exact(&mut frame)?;
        if frame.first() == Some(&6) {
            let reply = [
                &(9 + PAYLOAD.len() as u32).to_be_bytes()[..],
                &[7],
                &frame[1..9],
                PAYLOAD,
            ]
            .concat();
            stream.write_all(&reply)?;
        }
    }
}

fn payload_peer() -> u16 {
    let listener = TcpListener::bind("127.0.0.1:0").unwrap();
    let port = listener.local_addr().unwrap().port();
    thread::spawn(move || {
        for stream in listener.incoming().flatten() {
            thread::spawn(move || serve_payload(stream));
        }
    });
    port
}

fn announced_port(announce: &str) -> u16 {
    let (_, rest) = announce.split_once("&port=").unwrap();
    rest.split('&').next().unwrap().parse().unwrap()
}

fn info_hash(record: &Value) -> Vec<u8> {
    let hex = record["info_hash"].as_str().unwrap();
    (0..hex.len())
        .step_by(2)
        .map(|start| u8::from_str_radix(&hex[start..start + 2], 16).unwrap())
        .collect()
}

fn read_message(stream: &mut TcpStream) -> Vec<u8> {
    let mut length = [0; 4];
    stream.read_exact(&mut length).unwrap();
    let mut frame = vec![0; u32::from_be_bytes(length) as usize];
    stream.read_exact(&mut frame).unwrap();
    frame
}

fn fetch_payload(port: u16, record: &Value) -> Vec<u8> {
    let mut stream = TcpStream::connect(("127.0.0.1", port)).unwrap();
    stream.set_read_timeout(Some(LIMIT)).unwrap();
    let handshake = [
        &b"\x13BitTorrent protocol"[..],
        &[0; 8],
        &info_hash(record),
        b"-TS0001-fixture-leec",
    ]
    .concat();
    stream.write_all(&handshake).unwrap();
    stream.read_exact(&mut [0; 68]).unwrap();
    assert_eq!(read_message(&mut stream), [5, 0x80]);
    stream.write_all(&[0, 0, 0, 1, 2]).unwrap();
    assert_eq!(read_message(&mut stream), [1]);
    let request = [
        &[0, 0, 0, 13, 6][..],
        &[0; 8],
        &(PAYLOAD.len() as u32).to_be_bytes(),
    ]
    .concat();
    stream.write_all(&request).unwrap();
    let block = read_message(&mut stream);
    assert_eq!(block[..9], [7, 0, 0, 0, 0, 0, 0, 0, 0]);
    block[9..].to_vec()
}

#[test]
fn a_detached_seeder_of_complete_data_reports_and_stops() {
    let dir = tempdir();
    let home = dir.path();
    let tracker = Tracker::listing(None);
    torrent(home, &tracker);
    complete_data(&home.join("out"));
    let _guard = StopOnDrop::new(home);

    let text = run(
        home,
        &[
            "download",
            "sample.torrent",
            "--dest",
            "out",
            "--recheck",
            "--seed",
            "--detach",
        ],
    );

    assert!(text.starts_with("Seeding payload.bin"), "{text}");
    let record = wait_for_seeding(home);
    assert_eq!(record["status"], "completed");
    assert!(run(home, &["status"]).contains("seeding"));
    tracker.wait_for("started");
    let announce = tracker.requests().remove(0);
    assert!(announce.contains("&left=0&"), "{announce}");
    assert_eq!(fetch_payload(announced_port(&announce), &record), PAYLOAD);

    assert_eq!(run(home, &["stop", "payload"]), "Seeding stopped\n");

    wait_for_worker(home, &record);
    let farewell = tracker.requests().pop().unwrap();
    assert!(farewell.contains("&uploaded=4&"), "{farewell}");
    assert_finished_seeding(home);
    assert_eq!(tracker.count("stopped"), 1);
    assert_eq!(tracker.count("completed"), 0);
}

#[test]
fn a_download_finishes_into_seeding_and_announces_completion_once() {
    let dir = tempdir();
    let home = dir.path();
    let tracker = Tracker::listing(Some(payload_peer()));
    torrent(home, &tracker);
    let _guard = StopOnDrop::new(home);

    let text = run(
        home,
        &[
            "download",
            "sample.torrent",
            "--dest",
            "out",
            "--seed",
            "--detach",
        ],
    );

    assert!(text.starts_with("Downloading"), "{text}");
    let record = wait_for_seeding(home);
    assert_eq!(fs::read(home.join("out/payload.bin")).unwrap(), PAYLOAD);
    tracker.wait_for("completed");

    assert_eq!(run(home, &["stop", "payload"]), "Seeding stopped\n");

    wait_for_worker(home, &record);
    assert_finished_seeding(home);
    assert_eq!(tracker.count("completed"), 1);
    assert_eq!(tracker.count("stopped"), 1);
}

#[test]
fn stopping_an_unfinished_seeding_download_is_an_ordinary_stop() {
    let dir = tempdir();
    let home = dir.path();
    let tracker = Tracker::listing(None);
    torrent(home, &tracker);
    let _guard = StopOnDrop::new(home);
    run(
        home,
        &[
            "download",
            "sample.torrent",
            "--dest",
            "out",
            "--seed",
            "--detach",
        ],
    );
    tracker.wait_for("started");

    assert_eq!(run(home, &["stop", "payload"]), "Download stopped\n");

    assert_eq!(records(home)[0]["status"], "stopped");
    assert_eq!(tracker.count("completed"), 0);
}

#[test]
fn interrupting_or_terminating_a_headless_seeder_succeeds() {
    for signal in ["INT", "TERM"] {
        let dir = tempdir();
        let home = dir.path();
        let tracker = Tracker::listing(None);
        torrent(home, &tracker);
        complete_data(&home.join("out"));
        let seeder = Foreground::seed(home, &["--dest", "out", "--recheck"]);
        wait_for_seeding(home);
        tracker.wait_for("started");

        seeder.signal(signal);
        let log = seeder.finish();

        assert!(log.contains("Seeding stopped"), "{log}");
        assert_finished_seeding(home);
        assert_eq!(tracker.count("stopped"), 1, "{signal}");
        assert_eq!(tracker.count("completed"), 0, "{signal}");
    }
}

#[test]
fn a_killed_seeder_reads_as_completed_and_resumes_without_loss() {
    let dir = tempdir();
    let home = dir.path();
    let tracker = Tracker::listing(None);
    torrent(home, &tracker);
    complete_data(&home.join("out"));
    let mut seeder = Foreground::seed(home, &["--dest", "out", "--recheck"]);
    let record = wait_for_seeding(home);
    seeder.0.kill().unwrap();
    seeder.0.wait().unwrap();
    let state = home
        .join(STATE_DIR)
        .join(format!("{}.json", record["info_hash"].as_str().unwrap()));
    let mut stale = records(home).remove(0);
    stale["updated_at"] = "2000-01-01T00:00:00Z".into();
    fs::write(&state, serde_json::to_vec(&stale).unwrap()).unwrap();

    let table = run(home, &["status"]);
    assert!(
        table.contains("completed") && !table.contains("seeding"),
        "{table}"
    );

    let _guard = StopOnDrop::new(home);
    let text = run(
        home,
        &[
            "download",
            "sample.torrent",
            "--dest",
            "out",
            "--seed",
            "--detach",
        ],
    );
    assert!(text.starts_with("Seeding"), "{text}");
    assert!(wait_for_seeding(home)["have"] == "80");
    assert_eq!(fs::read(home.join("out/payload.bin")).unwrap(), PAYLOAD);
    assert_eq!(run(home, &["stop", "payload"]), "Seeding stopped\n");
    assert_eq!(tracker.count("completed"), 0);
}

#[test]
fn opening_a_torrent_that_is_being_seeded_says_so() {
    let dir = tempdir();
    let home = dir.path();
    let tracker = Tracker::listing(None);
    torrent(home, &tracker);
    complete_data(&home.join("out"));
    let config = home.join(".config/tessera");
    fs::create_dir_all(&config).unwrap();
    fs::write(config.join("config.json"), r#"{"dest":"~/out"}"#).unwrap();
    let _guard = StopOnDrop::new(home);
    run(
        home,
        &[
            "download",
            "sample.torrent",
            "--dest",
            "out",
            "--recheck",
            "--seed",
            "--detach",
        ],
    );
    wait_for_seeding(home);

    let text = run(home, &["open", "--", "sample.torrent"]);

    assert!(text.starts_with("Already seeding"), "{text}");
}

#[test]
fn a_seeder_on_an_ssh_host_is_started_and_stopped_from_here() {
    use std::os::unix::fs::{PermissionsExt, symlink};

    let dir = tempdir();
    let home = dir.path();
    let remote = home.join("server");
    let tracker = Tracker::listing(None);
    torrent(home, &tracker);
    complete_data(&remote);
    symlink(env!("CARGO_BIN_EXE_tessera"), home.join("tessera")).unwrap();
    fs::write(
        home.join("ssh"),
        r#"#!/bin/sh
while [ "$1" != nas ]; do
  [ "$#" -gt 1 ] || exit 42
  shift
done
shift
export HOME="$HOME/server"
cd "$HOME" || exit 1
exec /bin/sh -c "$*"
"#,
    )
    .unwrap();
    fs::set_permissions(home.join("ssh"), fs::Permissions::from_mode(0o755)).unwrap();
    let _guard = StopOnDrop::new(&remote);

    let text = run(
        home,
        &[
            "--host",
            "nas",
            "download",
            "sample.torrent",
            "--recheck",
            "--seed",
            "--detach",
            "--dest",
            ".",
        ],
    );

    assert!(text.starts_with("Seeding payload.bin on nas"), "{text}");
    let record = wait_for_seeding(&remote);
    assert_eq!(
        run(home, &["--host", "nas", "stop", "payload"]),
        "Seeding stopped\n"
    );
    wait_for_worker(&remote, &record);
    assert_finished_seeding(&remote);
}

const PIECE_LENGTH: usize = 40_000;
const FILES: [(&str, usize); 5] = [
    ("first.bin", 50_000),
    ("empty.bin", 0),
    ("nested/tiny.bin", 1),
    ("nested/large.bin", 70_001),
    ("last.bin", 30_000),
];

fn total_length() -> usize {
    FILES.iter().map(|(_, length)| length).sum()
}

fn unrepeating_content() -> Vec<u8> {
    (0u32..)
        .flat_map(|block| Sha1::digest(block.to_be_bytes()))
        .take(total_length())
        .collect()
}

fn bencoded(text: &str) -> String {
    format!("{}:{text}", text.len())
}

fn multi_file_metainfo(tracker: &str) -> Vec<u8> {
    let files = FILES
        .iter()
        .map(|(path, length)| {
            let segments = path.split('/').map(bencoded).collect::<String>();
            format!("d6:lengthi{length}e4:pathl{segments}ee")
        })
        .collect::<String>();
    let hashes = unrepeating_content()
        .chunks(PIECE_LENGTH)
        .flat_map(Sha1::digest)
        .collect::<Vec<u8>>();
    let head = format!(
        "d8:announce{}4:infod5:filesl{files}e4:name7:payload12:piece lengthi{PIECE_LENGTH}e6:pieces{}:",
        bencoded(tracker),
        hashes.len()
    );
    [head.into_bytes(), hashes, b"ee".to_vec()].concat()
}

struct Member {
    dir: tempfile::TempDir,
    tracker: Tracker,
}

impl Member {
    fn knowing(peer: Option<u16>) -> Self {
        let dir = tempdir();
        let tracker = Tracker::listing(peer);
        fs::write(
            dir.path().join("sample.torrent"),
            multi_file_metainfo(&tracker.url),
        )
        .unwrap();
        Self { dir, tracker }
    }

    fn home(&self) -> &Path {
        self.dir.path()
    }

    fn file(&self, path: &str) -> PathBuf {
        self.home().join("out/payload").join(path)
    }

    fn resize(&self, path: &str, length: u64) {
        fs::File::options()
            .write(true)
            .open(self.file(path))
            .unwrap()
            .set_len(length)
            .unwrap();
    }

    fn truncate(&self, path: &str) {
        self.resize(path, 10);
    }

    fn restore_length(&self, path: &str) {
        let (_, length) = FILES.iter().find(|(name, _)| *name == path).unwrap();
        self.resize(path, *length as u64);
    }

    fn holding_everything(self) -> Self {
        let content = unrepeating_content();
        FILES.iter().fold(0, |offset, &(path, length)| {
            let file = self.file(path);
            fs::create_dir_all(file.parent().unwrap()).unwrap();
            fs::write(file, &content[offset..offset + length]).unwrap();
            offset + length
        });
        self
    }

    fn listening_port(&self) -> u16 {
        self.tracker.wait_for("started");
        announced_port(&self.tracker.requests()[0])
    }

    fn seed_complete_data(&self) -> Foreground {
        Foreground::seed(self.home(), &["--dest", "out", "--recheck", "--port", "0"])
    }

    fn assert_holds_the_payload(&self) {
        let content = unrepeating_content();
        FILES.iter().fold(0, |offset, &(path, length)| {
            let written = fs::read(self.file(path)).unwrap();
            assert!(
                written == content[offset..offset + length],
                "{path} differs"
            );
            offset + length
        });
    }

    fn assert_failed_visibly(&self) {
        let table = run(self.home(), &["status"]);
        assert!(table.contains("failed — cannot read piece"), "{table}");
        assert!(records(self.home())[0].get("seeding").is_none());
        assert_eq!(self.tracker.count("stopped"), 1);
    }

    fn stop_seeding(&self, seeder: Foreground) {
        assert_eq!(run(self.home(), &["stop", "payload"]), "Seeding stopped\n");
        seeder.finish();
    }

    fn assert_uploaded_everything_without_completing(&self) {
        let farewell = self.tracker.requests().pop().unwrap();
        assert!(farewell.contains("event=stopped"), "{farewell}");
        assert!(farewell.contains("&left=0&"), "{farewell}");
        assert!(
            figure(&farewell, "uploaded") >= total_length(),
            "{farewell}"
        );
        assert_eq!(self.tracker.count("completed"), 0);
    }
}

fn figure(announce: &str, name: &str) -> usize {
    let (_, rest) = announce.split_once(&format!("&{name}=")).unwrap();
    rest.split('&').next().unwrap().parse().unwrap()
}

#[test]
fn a_leecher_downloads_a_multi_file_torrent_from_a_seeder_it_dials() {
    let seeder = Member::knowing(None).holding_everything();
    let seeding = seeder.seed_complete_data();
    let leecher = Member::knowing(Some(seeder.listening_port()));

    Foreground::download(leecher.home(), &["--dest", "out", "--port", "0"]).finish();

    leecher.assert_holds_the_payload();
    assert_eq!(leecher.tracker.count("completed"), 1);
    seeder.stop_seeding(seeding);
    seeder.assert_uploaded_everything_without_completing();
}

#[test]
fn a_leecher_downloads_everything_over_a_connection_the_seeder_opened() {
    let leecher = Member::knowing(None);
    let leeching = Foreground::seed(leecher.home(), &["--dest", "out", "--port", "0"]);
    let seeder = Member::knowing(Some(leecher.listening_port())).holding_everything();
    let seeding = seeder.seed_complete_data();

    wait_for_seeding(leecher.home());
    leecher.tracker.wait_for("completed");

    leecher.assert_holds_the_payload();
    leecher.stop_seeding(leeching);
    assert_eq!(leecher.tracker.count("completed"), 1);
    seeder.stop_seeding(seeding);
    seeder.assert_uploaded_everything_without_completing();
}

#[test]
fn a_download_whose_files_were_truncated_stops_and_recovers_on_the_next_start() {
    let healthy = Member::knowing(None).holding_everything();
    let _healthy = healthy.seed_complete_data();
    let healthy_port = healthy.listening_port();
    let damaged = Member::knowing(None).holding_everything();
    fs::write(damaged.file("last.bin"), []).unwrap();
    let mut downloading = Foreground::download(
        damaged.home(),
        &["--dest", "out", "--recheck", "--port", "0"],
    );
    let leecher = Member::knowing(Some(damaged.listening_port()));
    damaged.truncate("first.bin");

    let _leeching = Foreground::download(leecher.home(), &["--dest", "out", "--port", "0"]);

    assert!(downloading.failure().contains("cannot read piece"));
    damaged.assert_failed_visibly();
    fs::write(
        damaged.home().join("sample.torrent"),
        multi_file_metainfo(&Tracker::listing(Some(healthy_port)).url),
    )
    .unwrap();
    damaged.restore_length("first.bin");
    let log = Foreground::download(damaged.home(), &["--dest", "out", "--port", "0"]).finish();
    assert!(log.contains("already_have=1 "), "{log}");
    damaged.assert_holds_the_payload();
}

#[test]
fn a_seeder_whose_files_were_truncated_fails_visibly_and_recovers_on_the_next_start() {
    let healthy = Member::knowing(None).holding_everything();
    let _healthy = healthy.seed_complete_data();
    let seeder = Member::knowing(Some(healthy.listening_port())).holding_everything();
    let mut seeding = seeder.seed_complete_data();
    let leecher = Member::knowing(Some(seeder.listening_port()));
    seeder.truncate("nested/large.bin");

    let _leeching = Foreground::download(leecher.home(), &["--dest", "out", "--port", "0"]);

    assert!(seeding.failure().contains("cannot read piece"));
    seeder.assert_failed_visibly();
    let log = Foreground::download(seeder.home(), &["--dest", "out", "--port", "0"]).finish();
    assert!(log.contains("already_have=1 "), "{log}");
    seeder.assert_holds_the_payload();
    assert!(records(seeder.home())[0].get("error").is_none());
}

#[test]
fn reopening_a_damaged_seeder_from_the_desktop_leaves_replaced_files_alone() {
    let seeder = Member::knowing(None).holding_everything();
    let mut seeding = seeder.seed_complete_data();
    let leecher = Member::knowing(Some(seeder.listening_port()));
    seeder.truncate("nested/large.bin");
    let _leeching = Foreground::download(leecher.home(), &["--dest", "out", "--port", "0"]);
    seeding.failure();
    seeder.assert_failed_visibly();
    let replaced = seeder.file("nested/large.bin");
    let replacement = vec![b'm'; fs::metadata(&replaced).unwrap().len() as usize + 69_991];
    fs::write(&replaced, &replacement).unwrap();

    let output = cli(seeder.home())
        .args(["open", "--", "sample.torrent"])
        .output()
        .unwrap();

    assert!(!output.status.success(), "{output:?}");
    let refusal = String::from_utf8_lossy(&output.stderr).into_owned();
    assert!(
        refusal.contains("cannot verify the saved files"),
        "{refusal}"
    );
    assert!(fs::read(&replaced).unwrap() == replacement);
}

#[test]
fn a_peer_cannot_grow_the_log_by_repeating_itself() {
    const ROUNDS: usize = 500;
    let leecher = Member::knowing(None);
    let log = leecher.home().join("log");
    let _leeching = Foreground::download(
        leecher.home(),
        &["--dest", "out", "--port", "0", "--log-file", "log"],
    );
    let port = leecher.listening_port();
    let info_hash = info_hash(&records(leecher.home())[0]);
    let connect = || {
        let mut stream = TcpStream::connect(("127.0.0.1", port)).ok()?;
        stream
            .write_all(
                &[
                    &b"\x13BitTorrent protocol"[..],
                    &[0; 8],
                    &info_hash,
                    b"-XX0001-abcdefghijkl",
                ]
                .concat(),
            )
            .ok()?;
        stream.read_exact(&mut [0; 68]).ok()?;
        Some(stream)
    };
    let everything_with_choke_and_interest_flips = [
        &[0, 0, 0, 2, 5, 0xF0][..],
        &[
            &[0, 0, 0, 1, 1][..],
            &[0, 0, 0, 1, 0],
            &[0, 0, 0, 1, 2],
            &[0, 0, 0, 1, 3],
            &[0, 0, 0, 5, 4, 0, 0, 0, 0],
            &[0, 0, 0, 2, 20, 0],
        ]
        .concat()
        .repeat(ROUNDS),
    ]
    .concat();
    let before = fs::metadata(&log).unwrap().len();

    let mut flapping = eventually(connect);
    let mut replies = flapping.try_clone().unwrap();
    let reader = thread::spawn(move || {
        let _ = std::io::copy(&mut replies, &mut std::io::sink());
    });
    flapping
        .write_all(&everything_with_choke_and_interest_flips)
        .unwrap();
    flapping.shutdown(std::net::Shutdown::Write).unwrap();
    reader.join().unwrap();
    (0..50).for_each(|_| drop(eventually(connect)));

    let written = fs::read_to_string(&log).unwrap().split_off(before as usize);
    assert!(
        written.len() < 2_000,
        "{} bytes: {written:.2000}",
        written.len()
    );
}
