use std::fs::File;
use std::io::{self, IsTerminal, Read, Write};
use std::process::{Command as Process, ExitCode, Output, Stdio};

use crate::cli::{
    AttachArgs, Command, DownloadArgs, RunMode, StatusArgs, StopArgs, run_mode, state_dir_from_env,
};
use crate::detach::{Started, Startup};
use crate::{attach, config, download, show_status, start_detached};
use serde::{Deserialize, Serialize};

const MAX_HEADER: usize = 64 * 1024;
const MAX_TORRENT: u64 = 64 * 1024 * 1024;
const VERSION: u8 = 1;

#[derive(Serialize, Deserialize)]
enum Action {
    Download(DownloadArgs),
    Status(StatusArgs),
    Stop(StopArgs),
}

#[derive(Serialize, Deserialize)]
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
        Command::Stop(args) => submit(host, Action::Stop(args), false),
        Command::Attach(args) => terminal(host, args, false),
        Command::Status(args) => submit(host, Action::Status(args), false),
        Command::Download(mut args) => {
            let mode = run_mode(args.headless, args.detach, io::stdout().is_terminal());
            args.detach = mode != RunMode::Headless;
            args.headless = !args.detach;
            submit(host, Action::Download(args), mode == RunMode::Tui)
        }
        Command::Open { torrent } => submit(
            host,
            Action::Download(crate::desktop::request(torrent, true)),
            false,
        ),
        Command::Receive { .. } | Command::InstallDesktop => unreachable!(),
    };
    result.map_err(|e| format!("{host}: {e}"))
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
        version: VERSION,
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

fn submit(host: &str, action: Action, follow: bool) -> Result<ExitCode, String> {
    let desktop = matches!(&action, Action::Download(args) if args.origin == crate::cli::Origin::RemoteDesktop);
    let (bytes, detached, state_dir) = match &action {
        Action::Download(args) => {
            let mut bytes = Vec::new();
            File::open(&args.torrent)
                .and_then(|file| file.take(MAX_TORRENT + 1).read_to_end(&mut bytes))
                .map_err(|e| format!("{}: {e}", args.torrent.display()))?;
            if bytes.len() as u64 > MAX_TORRENT {
                return Err("torrent too large (64 MiB limit)".into());
            }
            (bytes, args.detach, args.state_dir.clone())
        }
        Action::Status(_) | Action::Stop(_) => (Vec::new(), false, None),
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
    let value: serde_json::Value =
        serde_json::from_slice(&header).map_err(|e| format!("invalid header: {e}"))?;
    if value["version"] != VERSION {
        return Err("incompatible Tessera request version".into());
    }
    let request: Request =
        serde_json::from_value(value).map_err(|e| format!("invalid request: {e}"))?;
    if request.length > MAX_TORRENT {
        return Err("torrent too large".into());
    }
    Ok(request)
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
            if args.headless {
                return download(args, Some(staged)).await;
            }
            let result = (|| {
                if args.origin == crate::cli::Origin::Cli {
                    args.dest = Some(config::cli_destination(args.dest)?);
                } else {
                    args.origin = crate::cli::Origin::RemoteDesktop;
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
        _ => Err("invalid operation or payload length".into()),
    }
}
