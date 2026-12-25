use std::fs::File;
use std::io::{self, IsTerminal, Read, Write};
use std::path::PathBuf;
use std::process::{Command as Process, ExitCode, Output, Stdio};

use crate::cli::{
    AttachArgs, Command, DownloadArgs, Origin, RunMode, StatusArgs, StopArgs, run_mode,
    state_dir_from_env,
};
use crate::detach::{Started, Startup};
use crate::protocol::magnet::{MAX_URI_BYTES, Magnet, TorrentSource};
use crate::{attach, config, download, show_status, start_detached};
use serde::{Deserialize, Serialize};

const MAX_HEADER: usize = 64 * 1024;
const MAX_TORRENT: u64 = 64 * 1024 * 1024;
const VERSION: u8 = 1;
const MAGNET_VERSION: u8 = 2;

#[derive(Serialize, Deserialize)]
enum Action {
    Download(DownloadArgs),
    Magnet(DownloadArgs),
    Status(StatusArgs),
    Stop(StopArgs),
}

impl Action {
    fn version(&self) -> u8 {
        match self {
            Self::Magnet(_) => MAGNET_VERSION,
            Self::Download(_) | Self::Status(_) | Self::Stop(_) => VERSION,
        }
    }
}

#[derive(Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
struct Request {
    version: u8,
    length: u64,
    action: Action,
}

fn ssh(host: &str, terminal: bool) -> Process {
    let mut cmd = Process::new("ssh");
    cmd.args([
        "-o",
        "BatchMode=yes",
        if terminal { "-t" } else { "-T" },
        "--",
        host,
        "tessera",
        "receive",
    ]);
    cmd
}

pub fn run(host: &str, command: Command) -> Result<ExitCode, String> {
    let result = match command {
        Command::Stop(args) => submit(host, Action::Stop(args), Vec::new(), false),
        Command::Attach(args) => terminal(host, args, false),
        Command::Status(args) => submit(host, Action::Status(args), Vec::new(), false),
        Command::Download(mut args) => {
            let mode = run_mode(args.headless, args.detach, io::stdout().is_terminal());
            args.detach = mode != RunMode::Headless;
            args.headless = !args.detach;
            submit_download(host, args, mode == RunMode::Tui)
        }
        Command::Open { .. } | Command::Receive { .. } | Command::InstallDesktop { .. } => {
            unreachable!()
        }
    };
    result.map_err(|e| format!("{host}: {e}"))
}

pub fn open(host: &str, mut args: DownloadArgs) -> Result<ExitCode, String> {
    args.origin = Origin::RemoteDesktop;
    args.detach = true;
    args.headless = false;
    submit_download(host, args, false).map_err(|e| format!("{host}: {e}"))
}

fn terminal(host: &str, args: AttachArgs, follow: bool) -> Result<ExitCode, String> {
    let bytes = serde_json::to_vec(&(VERSION, args, follow)).map_err(|e| e.to_string())?;
    let token = bytes.iter().map(|b| format!("{b:02x}")).collect::<String>();
    let status = ssh(host, true)
        .arg(token)
        .status()
        .map_err(|e| format!("cannot run ssh: {e}"))?;
    Ok(ExitCode::from(status.code().unwrap_or(1) as u8))
}

fn send_request(
    host: &str,
    action: Action,
    bytes: Vec<u8>,
    detached: bool,
) -> Result<Output, String> {
    let header = serde_json::to_vec(&Request {
        version: action.version(),
        length: bytes.len() as u64,
        action,
    })
    .map_err(|e| e.to_string())?;
    if header.len() > MAX_HEADER {
        return Err("request header too large".into());
    }
    let stream = || {
        if detached {
            Stdio::piped()
        } else {
            Stdio::inherit()
        }
    };
    let mut child = ssh(host, false)
        .stdin(Stdio::piped())
        .stderr(stream())
        .stdout(stream())
        .spawn()
        .map_err(|e| format!("cannot run ssh: {e}"))?;
    let mut pipe = child.stdin.take().expect("piped ssh input");
    let writer = std::thread::spawn(move || {
        pipe.write_all(&(header.len() as u32).to_be_bytes())
            .and_then(|_| pipe.write_all(&header))
            .and_then(|_| pipe.write_all(&bytes))
    });
    let output = child.wait_with_output().map_err(|e| format!("ssh: {e}"))?;
    let written = writer.join().map_err(|_| "cannot write SSH request")?;
    if !detached && output.status.success() {
        written.map_err(|e| format!("ssh input: {e}"))?;
    }
    Ok(output)
}

fn download_request(args: DownloadArgs) -> Result<(Action, Vec<u8>), String> {
    match TorrentSource::from_path(&args.torrent)? {
        TorrentSource::File(path) => {
            let mut bytes = Vec::new();
            File::open(path)
                .and_then(|file| file.take(MAX_TORRENT + 1).read_to_end(&mut bytes))
                .map_err(|e| format!("{}: {e}", path.display()))?;
            if bytes.len() as u64 > MAX_TORRENT {
                return Err("torrent too large (64 MiB limit)".into());
            }
            Ok((Action::Download(args), bytes))
        }
        TorrentSource::Magnet(magnet) => Ok((Action::Magnet(args), magnet.uri.into_bytes())),
    }
}

fn submit_download(host: &str, args: DownloadArgs, follow: bool) -> Result<ExitCode, String> {
    let (action, bytes) = download_request(args)?;
    submit(host, action, bytes, follow)
}

fn submit(host: &str, action: Action, bytes: Vec<u8>, follow: bool) -> Result<ExitCode, String> {
    let (desktop, detached, state_dir) = match &action {
        Action::Download(args) | Action::Magnet(args) => (
            args.origin == Origin::RemoteDesktop,
            args.detach,
            args.state_dir.clone(),
        ),
        Action::Status(_) | Action::Stop(_) => (false, false, None),
    };
    let output = send_request(host, action, bytes, detached)?;
    let code = output.status.code().unwrap_or(1) as u8;
    let fail = |message: String| {
        let message = format!("{host}: {message}");
        eprintln!("error: {message}");
        if desktop {
            crate::desktop::notify(&message);
        }
        Ok(ExitCode::from(code.max(1)))
    };
    if !output.stderr.is_empty() {
        let _ = io::stderr().write_all(&output.stderr);
    }
    if code == 127 {
        return fail("remote tessera missing from PATH".into());
    }
    if !detached {
        return Ok(ExitCode::from(code));
    }
    let started = match serde_json::from_slice::<Result<Started, String>>(&output.stdout) {
        Ok(Ok(started)) => started,
        Ok(Err(error)) => return fail(error),
        Err(_) => {
            let tip = crate::detach::status_tip(Some(host), "", state_dir.as_deref());
            let stderr = String::from_utf8_lossy(&output.stderr);
            let diagnostic = if desktop {
                stderr.trim().chars().take(1024).collect::<String>()
            } else {
                String::new()
            };
            return fail(format!(
                "Startup unconfirmed (ssh exit {code}). {diagnostic} Check authentication and compatible Tessera versions. Run {}",
                tip.trim()
            ));
        }
    };
    if desktop {
        crate::desktop::notify(&started.message(Some(host)));
    }
    started.report(Some(host), state_dir.as_deref());
    if code == 0 && follow && started.outcome != Startup::Complete {
        terminal(
            host,
            AttachArgs {
                query: Some(started.info_hash),
                state_dir,
            },
            true,
        )
    } else {
        Ok(ExitCode::from(code))
    }
}

fn read_header(input: &mut impl Read) -> Result<Request, String> {
    let mut size = [0; 4];
    input
        .read_exact(&mut size)
        .map_err(|e| format!("request header: {e}"))?;
    let size = u32::from_be_bytes(size) as usize;
    if size > MAX_HEADER {
        return Err("request header too large".into());
    }
    let mut header = vec![0; size];
    input
        .read_exact(&mut header)
        .map_err(|e| format!("request header: {e}"))?;
    let request: Request = serde_json::from_slice(&header)
        .map_err(|_| "invalid request header or incompatible Tessera request version")?;
    if request.version != request.action.version() {
        return Err("incompatible Tessera request version".into());
    }
    match request.action {
        Action::Magnet(_) if request.length == 0 => Err("missing magnet URI".into()),
        Action::Magnet(_) if request.length > MAX_URI_BYTES as u64 => {
            Err("magnet URI too large".into())
        }
        _ if request.length > MAX_TORRENT => Err("torrent too large".into()),
        _ => Ok(request),
    }
}

fn read_magnet(input: &mut impl Read, length: u64) -> Result<PathBuf, String> {
    let mut bytes = Vec::with_capacity(length as usize);
    let count = input
        .take(length + 1)
        .read_to_end(&mut bytes)
        .map_err(|e| format!("magnet transfer failed: {e}"))? as u64;
    if count < length {
        return Err("truncated magnet URI".into());
    }
    if count > length {
        return Err("unexpected data after magnet URI".into());
    }
    let uri = std::str::from_utf8(&bytes).map_err(|_| "magnet URI must be valid UTF-8")?;
    Magnet::parse(uri).map(|magnet| magnet.uri.into())
}

async fn receive_download(
    mut args: DownloadArgs,
    staged: Option<tempfile::NamedTempFile>,
) -> Result<ExitCode, String> {
    if args.headless {
        return download(args, staged).await;
    }
    let result = (|| {
        if args.origin == Origin::Cli {
            args.dest = Some(config::cli_destination(args.dest)?);
        } else {
            args.origin = Origin::RemoteDesktop;
        }
        let state_dir = state_dir_from_env(args.state_dir.clone())?;
        start_detached(&args, &state_dir)
    })();
    println!(
        "{}",
        serde_json::to_string(&result).map_err(|e| e.to_string())?
    );
    Ok(if result.is_ok() {
        ExitCode::SUCCESS
    } else {
        ExitCode::FAILURE
    })
}

async fn receive_terminal(token: String) -> Result<ExitCode, String> {
    if token.len() > MAX_HEADER * 2 || !token.len().is_multiple_of(2) || !token.is_ascii() {
        return Err("invalid attach request".into());
    }
    let bytes = (0..token.len())
        .step_by(2)
        .map(|i| u8::from_str_radix(&token[i..i + 2], 16))
        .collect::<Result<Vec<_>, _>>()
        .map_err(|e| e.to_string())?;
    let (version, args, follow): (u8, AttachArgs, bool) =
        serde_json::from_slice(&bytes).map_err(|e| e.to_string())?;
    if version != VERSION {
        return Err("incompatible Tessera request version".into());
    }
    attach::run_with_completion(args, follow).await
}

pub async fn receive(terminal: Option<String>) -> Result<ExitCode, String> {
    if let Some(token) = terminal {
        return receive_terminal(token).await;
    }
    let mut input = io::stdin().lock();
    let request = read_header(&mut input)?;
    match request.action {
        Action::Stop(args) if request.length == 0 => attach::stop(args).await,
        Action::Status(args) if request.length == 0 => show_status(args),
        Action::Download(mut args) if args.detach != args.headless => {
            let mut staged =
                tempfile::NamedTempFile::new().map_err(|e| format!("cannot stage torrent: {e}"))?;
            let copied = io::copy(&mut input.take(request.length), &mut staged)
                .map_err(|e| format!("torrent transfer failed: {e}"))?;
            if copied != request.length {
                return Err("truncated torrent".into());
            }
            args.torrent = staged.path().to_owned();
            receive_download(args, Some(staged)).await
        }
        Action::Magnet(mut args) if args.detach != args.headless => {
            args.torrent = read_magnet(&mut input, request.length)?;
            drop(input);
            receive_download(args, None).await
        }
        _ => Err("invalid operation or payload length".into()),
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;

    const URI: &str = "MAGNET:?xt=urn:btih:000102030405060708090a0b0c0d0e0f10111213&dn=Straße&tr=https://tracker.example/a//b?pass=%24token%26value";

    fn framed_header(header: &[u8]) -> Vec<u8> {
        [&(header.len() as u32).to_be_bytes()[..], header].concat()
    }

    #[test]
    fn magnet_request_preserves_the_original_uri_and_target_destination() {
        let args = DownloadArgs {
            torrent: URI.into(),
            dest: Some("/remote/owner's files".into()),
            origin: Origin::RemoteDesktop,
            detach: true,
            ..Default::default()
        };
        let (action, body) = download_request(args).unwrap();
        let header = serde_json::to_vec(&Request {
            version: action.version(),
            length: body.len() as u64,
            action,
        })
        .unwrap();
        assert_eq!(body, URI.as_bytes());
        assert!(!String::from_utf8_lossy(&header).contains("tracker.example"));

        let request = read_header(&mut framed_header(&header).as_slice()).unwrap();
        assert_eq!(request.version, MAGNET_VERSION);
        let Action::Magnet(args) = request.action else {
            panic!("expected magnet request");
        };
        assert!(args.torrent.as_os_str().is_empty());
        assert_eq!(args.dest, Some("/remote/owner's files".into()));
        assert!(args.detach && !args.headless && args.origin == Origin::RemoteDesktop);
        assert_eq!(
            read_magnet(&mut body.as_slice(), request.length)
                .unwrap()
                .as_os_str(),
            URI
        );
    }

    #[test]
    fn existing_torrent_request_format_is_supported() {
        let header = br#"{"version":1,"length":5,"action":{"Download":{"dest":null,"state_dir":null,"log_file":null,"recheck":false,"headless":false,"detach":true,"origin":"Cli"}}}"#;
        let request = read_header(&mut framed_header(header).as_slice()).unwrap();
        assert_eq!(request.length, 5);
        assert!(matches!(request.action, Action::Download(args) if args.detach));
    }

    #[test]
    fn the_listen_port_is_sent_only_when_it_was_chosen() {
        let sent = json!(DownloadArgs::default());
        let chosen = json!(DownloadArgs {
            port: Some(51413),
            ..Default::default()
        });

        assert!(sent.get("port").is_none());
        assert_eq!(chosen["port"], 51413);
        assert_eq!(
            serde_json::from_value::<DownloadArgs>(chosen).unwrap().port,
            Some(51413)
        );
    }

    #[test]
    fn seeding_is_requested_only_when_asked_for() {
        let sent = json!(DownloadArgs::default());
        let chosen = json!(DownloadArgs {
            seed: true,
            ..Default::default()
        });

        assert!(sent.get("seed").is_none());
        assert!(!serde_json::from_value::<DownloadArgs>(sent).unwrap().seed);
        assert!(serde_json::from_value::<DownloadArgs>(chosen).unwrap().seed);
    }

    #[test]
    fn rejects_wrong_version_or_unbounded_magnet_before_reading_the_body() {
        let header = |version, length| {
            json!({
                "version": version,
                "length": length,
                "action": {"Magnet": DownloadArgs::default()},
            })
            .to_string()
        };
        for (version, length, expected) in [
            (VERSION, URI.len(), "incompatible Tessera request version"),
            (MAGNET_VERSION, 0, "missing magnet URI"),
            (MAGNET_VERSION, MAX_URI_BYTES + 1, "magnet URI too large"),
        ] {
            let frame = framed_header(header(version, length).as_bytes());
            assert_eq!(read_header(&mut frame.as_slice()).err().unwrap(), expected);
        }
    }

    #[test]
    fn rejects_ambiguous_sources_without_echoing_request_fields() {
        let args = json!(DownloadArgs::default());
        let mut embedded_source = args.clone();
        embedded_source["torrent"] = json!("private.torrent");
        for header in [
            json!({
                "version": MAGNET_VERSION,
                "length": URI.len(),
                "action": {"Magnet": &args, "Download": &args}
            }),
            json!({
                "version": MAGNET_VERSION,
                "length": URI.len(),
                "action": {"Magnet": embedded_source}
            }),
            json!({
                "version": MAGNET_VERSION,
                "length": URI.len(),
                "action": {"Magnet": args},
                "magnet": URI
            }),
        ] {
            let frame = framed_header(header.to_string().as_bytes());
            assert_eq!(
                read_header(&mut frame.as_slice()).err().unwrap(),
                "invalid request header or incompatible Tessera request version"
            );
        }
    }

    #[test]
    fn rejects_truncated_or_extra_magnet_payload_data() {
        let raw = URI.as_bytes();
        let extra = [raw, b"extra"].concat();
        let length = raw.len() as u64;
        assert_eq!(
            read_magnet(&mut &raw[..raw.len() - 1], length).unwrap_err(),
            "truncated magnet URI"
        );
        assert_eq!(
            read_magnet(&mut extra.as_slice(), length).unwrap_err(),
            "unexpected data after magnet URI"
        );
        assert_eq!(
            read_magnet(&mut &b"\xff"[..], 1).unwrap_err(),
            "magnet URI must be valid UTF-8"
        );
    }
}
