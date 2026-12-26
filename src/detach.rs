use std::ffi::{OsStr, OsString};
use std::io::{self, BufRead, BufReader, IsTerminal, Read, Write};
use std::os::unix::process::CommandExt;
use std::path::{Path, PathBuf};
use std::process::{Command, Stdio};

use crate::cli::{APP_NAME, DownloadArgs, Origin};
use crate::display::visible_text;
use crate::protocol::magnet::{MAX_URI_BYTES, Magnet, TorrentSource};

const STARTUP_ACK_ENV: &str = "BT_DETACH_STARTUP_ACK";
const MAGNET_STDIN_ACK: &str = "magnet-stdin";
const MAGNET_STDIN_ARG: &str = "-";

#[derive(Debug, serde::Serialize, serde::Deserialize, Clone, Copy, PartialEq)]
pub enum Startup {
    Resolving,
    ResolvingActive,
    Started,
    Resumed,
    Complete,
    Active,
    Seeding,
    SeedingActive,
}

#[derive(Debug, serde::Serialize, serde::Deserialize)]
pub struct Started {
    pub outcome: Startup,
    pub pid: u32,
    pub info_hash: String,
    pub name: String,
    pub destination: PathBuf,
}

impl Started {
    pub fn message(&self, host: Option<&str>) -> String {
        let action = match self.outcome {
            Startup::Resolving => "Resolving metadata for",
            Startup::ResolvingActive => "Already resolving metadata for",
            Startup::Started => "Downloading",
            Startup::Resumed => "Resuming",
            Startup::Active => "Already downloading",
            Startup::Complete => "Already downloaded",
            Startup::Seeding => "Seeding",
            Startup::SeedingActive => "Already seeding",
        };
        format!(
            "{action} {} on {} → {}",
            visible_text(&self.name),
            host.unwrap_or("this computer"),
            self.destination.display()
        )
    }

    pub fn report(&self, host: Option<&str>, state_dir: Option<&Path>) {
        let tip = status_tip(host, &self.info_hash, state_dir);
        println!(
            "{} (pid {})\nCheck with {tip}",
            self.message(host),
            self.pid
        );
    }
}

pub fn startup_ack_requested() -> bool {
    std::env::var_os(STARTUP_ACK_ENV).is_some()
}

pub fn acknowledge_start(started: &Started) -> Result<(), String> {
    let result = serde_json::to_string(started).map_err(|e| e.to_string())?;
    writeln!(io::stderr().lock(), "{result}")
        .map_err(|error| format!("cannot acknowledge detached startup: {error}"))
}

pub fn status_tip(host: Option<&str>, info_hash: &str, state_dir: Option<&Path>) -> String {
    let target = host.map_or_else(|| "--local".to_owned(), |host| format!("--host {host}"));
    let command = format!("{APP_NAME} {target} status {info_hash}");
    state_dir.map_or_else(
        || command.clone(),
        |dir| {
            let quoted = dir.to_string_lossy().replace('\'', "'\\''");
            format!("{command} --state-dir '{quoted}'")
        },
    )
}

fn detached_argv(
    args: &DownloadArgs,
    state_dir: &Path,
    cwd: &Path,
    source: PathBuf,
) -> Vec<OsString> {
    let state_dir = cwd.join(state_dir);
    let log_path = args.log_file.as_ref().map_or_else(
        || state_dir.join(format!("{APP_NAME}.log")),
        |path| cwd.join(path),
    );
    let mut argv = vec![
        "--local".into(),
        "download".into(),
        source.into_os_string(),
        "--origin".into(),
        match args.origin {
            Origin::Cli => "cli",
            Origin::Desktop => "desktop",
            Origin::RemoteDesktop => "remote-desktop",
        }
        .into(),
        "--state-dir".into(),
        state_dir.into_os_string(),
        "--log-file".into(),
        log_path.into_os_string(),
        "--headless".into(),
    ];
    if let Some(dest) = &args.dest {
        argv.extend(["--dest".into(), cwd.join(dest).into_os_string()]);
    }
    argv.extend(args.recheck.then(|| OsString::from("--recheck")));
    argv.extend(args.seed.then(|| OsString::from("--seed")));
    if let Some(port) = args.port {
        argv.extend(["--port".into(), port.to_string().into()]);
    }
    argv
}

pub fn spawn_detached(
    args: &DownloadArgs,
    state_dir: &Path,
    cwd: &Path,
) -> Result<Started, String> {
    let (source, uri) = match TorrentSource::from_path(&args.torrent)? {
        TorrentSource::File(path) => (cwd.join(path), None),
        TorrentSource::Magnet(magnet) => (MAGNET_STDIN_ARG.into(), Some(magnet.uri)),
    };
    let start = || {
        let mut command = Command::new(std::env::current_exe()?);
        command.args(detached_argv(args, state_dir, cwd, source));
        spawn_background(command, uri.as_deref())
    };
    start().map_err(|error| format!("cannot start detached download: {error}"))
}

pub fn receive_magnet(args: &mut DownloadArgs) -> Result<(), String> {
    if args.torrent != Path::new(MAGNET_STDIN_ARG)
        || std::env::var_os(STARTUP_ACK_ENV).as_deref() != Some(OsStr::new(MAGNET_STDIN_ACK))
    {
        return Ok(());
    }
    let stdin = io::stdin();
    if stdin.is_terminal() {
        return Err("detached magnet worker requires piped stdin".into());
    }
    let mut uri = String::new();
    stdin
        .lock()
        .take((MAX_URI_BYTES + 1) as u64)
        .read_to_string(&mut uri)
        .map_err(|error| format!("cannot read detached magnet URI: {error}"))?;
    args.torrent = Magnet::parse(&uri)?.uri.into();
    Ok(())
}

fn spawn_background(mut command: Command, uri: Option<&str>) -> io::Result<Started> {
    let (ack, stdin) = if uri.is_some() {
        (MAGNET_STDIN_ACK, Stdio::piped())
    } else {
        ("1", Stdio::null())
    };
    let mut child = command
        .env(STARTUP_ACK_ENV, ack)
        .stdin(stdin)
        .stdout(Stdio::null())
        .stderr(Stdio::piped())
        .process_group(0)
        .spawn()?;
    let written = uri.map_or(Ok(()), |uri| {
        child
            .stdin
            .take()
            .expect("piped magnet input")
            .write_all(uri.as_bytes())
    });
    let mut response = String::new();
    BufReader::new(child.stderr.take().expect("piped startup acknowledgement"))
        .read_line(&mut response)?;
    let response = response.trim_end();
    if let Ok(started) = serde_json::from_str(response) {
        return Ok(started);
    }

    let status = child.wait()?;
    Err(io::Error::other(if response.is_empty() {
        written.map_err(|error| {
            io::Error::other(format!("cannot send detached magnet URI: {error}"))
        })?;
        format!("child exited before acknowledging startup ({status})")
    } else {
        response
            .strip_prefix("error: ")
            .unwrap_or(response)
            .to_string()
    }))
}

#[cfg(test)]
mod tests {
    use std::ffi::OsString;
    use std::path::Path;

    use super::detached_argv;
    use crate::cli::{APP_NAME, DownloadArgs};

    use std::fs;
    use std::process::{Command, ExitCode};

    use clap::Parser;

    use super::spawn_background;
    use crate::cli::Cli;
    use crate::protocol::{
        download_task::DownloadTask,
        state::{StatePaths, acquire_lock},
    };

    const TEST_DOWNLOAD_DIR: &str = "TEST_DETACHED_DOWNLOAD_DIR";

    #[test]
    fn startup_message_preserves_punctuation_and_neutralizes_controls() {
        let started = super::Started {
            outcome: super::Startup::Resolving,
            pid: 1,
            info_hash: "a".repeat(40),
            name: "Bob's \"file\"\\.bin\n\u{202e}\x1b".into(),
            destination: "/downloads".into(),
        };
        assert_eq!(
            started.message(None),
            "Resolving metadata for Bob's \"file\"\\.bin  on this computer → /downloads"
        );
    }

    #[tokio::test]
    async fn detached_child() {
        let Some(dir) = std::env::var_os(TEST_DOWNLOAD_DIR).map(std::path::PathBuf::from) else {
            return;
        };
        let cli = Cli::parse_from([
            APP_NAME.into(),
            "--local".into(),
            "download".into(),
            dir.join("sample.torrent").into_os_string(),
            "--headless".into(),
            "--state-dir".into(),
            dir.join("state").into_os_string(),
            "--dest".into(),
            dir.join("out").into_os_string(),
            "--log-file".into(),
            dir.join("state/second.log").into_os_string(),
        ]);
        let code = crate::run(cli).await;
        assert_eq!(code, ExitCode::FAILURE);
    }

    #[test]
    fn duplicate_detach_reports_already_running_without_touching_state_or_data() {
        let dir = tempfile::tempdir().unwrap();
        let torrent = dir.path().join("sample.torrent");
        let metainfo = b"d8:announce18:http://127.0.0.1/a4:infod6:lengthi4e4:name11:payload.bin12:piece lengthi4e6:pieces20:xxxxxxxxxxxxxxxxxxxxee";
        fs::write(&torrent, metainfo).unwrap();
        let (_, hash) = DownloadTask::describe(&torrent).unwrap();
        let state_dir = dir.path().join("state");
        let out_dir = dir.path().join("out");
        fs::create_dir(&state_dir).unwrap();
        fs::create_dir(&out_dir).unwrap();
        let paths = StatePaths::new(&state_dir, &hash);
        let _lock = acquire_lock(&paths.lock).unwrap();
        fs::write(&paths.json, b"saved progress").unwrap();
        fs::write(&paths.torrent, metainfo).unwrap();
        let output = out_dir.join("payload.bin");
        fs::write(&output, b"data").unwrap();
        let mut child = Command::new(std::env::current_exe().unwrap());
        child.args(["--exact", "detach::tests::detached_child", "--nocapture"]);
        child.env(TEST_DOWNLOAD_DIR, dir.path());

        let error = spawn_background(child, None).unwrap_err();

        assert!(error.to_string().contains("already running"), "{error}");
        assert_eq!(fs::read(&paths.json).unwrap(), b"saved progress");
        assert_eq!(fs::read(&paths.torrent).unwrap(), metainfo);
        assert_eq!(fs::read(output).unwrap(), b"data");
        assert!(!paths.sock.exists());
        assert!(!paths.tmp.exists());
        assert!(!state_dir.join("second.log").exists());
    }

    #[test]
    fn status_tip_quotes_a_custom_state_directory() {
        assert_eq!(
            super::status_tip(None, "abcd", None),
            format!("{APP_NAME} --local status abcd")
        );
        assert_eq!(
            super::status_tip(None, "abcd", Some(Path::new("/tmp/owner's state"))),
            format!("{APP_NAME} --local status abcd --state-dir '/tmp/owner'\\''s state'")
        );
    }

    #[test]
    fn detached_argv_is_absolute_and_headless() {
        let args = DownloadArgs {
            torrent: "t.torrent".into(),
            dest: Some(".".into()),
            state_dir: None,
            log_file: None,
            recheck: true,
            port: Some(0),
            seed: true,
            headless: false,
            detach: true,
            origin: Default::default(),
        };
        let cwd = Path::new("/work");
        let argv = detached_argv(&args, Path::new("/state"), cwd, cwd.join(&args.torrent));
        assert_eq!(
            argv,
            [
                "--local",
                "download",
                "/work/t.torrent",
                "--origin",
                "cli",
                "--state-dir",
                "/state",
                "--log-file",
                &format!("/state/{APP_NAME}.log"),
                "--headless",
                "--dest",
                "/work/.",
                "--recheck",
                "--seed",
                "--port",
                "0"
            ]
            .map(OsString::from)
            .to_vec()
        );
    }
}
