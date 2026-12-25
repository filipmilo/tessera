use std::fs::OpenOptions;
use std::io::{self, IsTerminal, Write};
use std::path::Path;
use std::process::ExitCode;
use std::sync::Arc;
use std::time::{Duration, Instant, SystemTime};

use clap::Parser;

use cli::{
    APP_NAME, Cli, Command, DownloadArgs, RunMode, StatusArgs, run_mode, state_dir_from_env,
};
use protocol::{
    download_task::{DownloadTask, LockedDownload, RunningDownload},
    hub::Hub,
};

mod attach;
mod cli;
mod config;
mod desktop;
mod detach;
mod display;
mod headless;
mod protocol;
mod remote;
mod status;
mod tui;

const HANDOVER_LIMIT: Duration = Duration::from_secs(5);
const HANDOVER_POLL: Duration = Duration::from_millis(50);

#[tokio::main]
async fn main() -> ExitCode {
    run(Cli::parse()).await
}

async fn run(cli: Cli) -> ExitCode {
    let open = matches!(cli.command, Command::Open { .. });
    let result = dispatch(cli).await;
    if open && let Err(error) = &result {
        desktop::notify(error);
    }
    let exit_code = report(result);
    if open
        && exit_code != ExitCode::SUCCESS
        && io::stdin().is_terminal()
        && io::stdout().is_terminal()
        && io::stderr().is_terminal()
    {
        eprintln!("Press Enter to close.");
        let _ = io::stdin().read_line(&mut String::new());
    }
    exit_code
}

async fn dispatch(cli: Cli) -> Result<ExitCode, String> {
    let Cli {
        host,
        local,
        command,
    } = cli;
    let command = match command {
        Command::Receive { terminal } => return remote::receive(terminal).await,
        Command::InstallDesktop { .. } if host.is_some() => {
            return Err("install-desktop only installs on this machine. Omit --host".into());
        }
        Command::InstallDesktop { magnet } => return desktop::install(magnet),
        Command::Download(mut args) if local && args.headless => {
            detach::receive_magnet(&mut args)?;
            Command::Download(args)
        }
        Command::Open { torrent, dest } => {
            let Some((args, host)) = desktop::request(torrent, dest, host, local)? else {
                return Ok(ExitCode::SUCCESS);
            };
            return match host.as_deref() {
                Some(host) => remote::open(host, args),
                None => download(args, None).await,
            };
        }
        command => command,
    };
    let host = config::target(host, local)?;
    match (host.as_deref(), command) {
        (host, Command::Download(args)) => {
            let Some(args) = desktop::request_cli(args, host)? else {
                return Ok(ExitCode::SUCCESS);
            };
            match host {
                Some(host) => remote::run(host, Command::Download(args)),
                None => download(args, None).await,
            }
        }
        (Some(host), command) => remote::run(host, command),
        (None, Command::Status(args)) => show_status(args),
        (None, Command::Stop(args)) => attach::stop(args).await,
        (None, Command::Attach(args)) => attach::run(args).await,
        (None, Command::Open { .. } | Command::Receive { .. } | Command::InstallDesktop { .. }) => {
            unreachable!()
        }
    }
}

fn report(result: Result<ExitCode, String>) -> ExitCode {
    match result {
        Ok(exit_code) => exit_code,
        Err(message) => {
            let message = message.replace('\r', "\\r").replace('\n', "\\n");
            eprintln!("error: {message}");
            ExitCode::FAILURE
        }
    }
}

fn show_status(args: StatusArgs) -> Result<ExitCode, String> {
    let state_dir = state_dir_from_env(args.state_dir)?;
    let states = status::load_all(&state_dir)
        .into_iter()
        .filter(|state| {
            args.query
                .as_deref()
                .is_none_or(|query| status::matches(state, query))
        })
        .collect::<Vec<_>>();

    if args.json {
        println!(
            "{}",
            serde_json::to_string_pretty(&states).map_err(|error| error.to_string())?
        );
    } else if states.is_empty() {
        println!("no downloads found in {}", state_dir.display());
    } else {
        print!("{}", status::render_table(&states, SystemTime::now()));
    }
    Ok(ExitCode::SUCCESS)
}

enum Claim {
    Locked(Box<LockedDownload>),
    Active(detach::Started),
}

async fn claim(args: &DownloadArgs, state_dir: &Path) -> Result<Claim, String> {
    let deadline = Instant::now() + HANDOVER_LIMIT;
    let may_wait = args.origin != cli::Origin::Cli && detach::startup_ack_requested();

    loop {
        match DownloadTask::lock(&args.torrent, state_dir) {
            Ok(locked) => return Ok(Claim::Locked(Box::new(locked))),
            Err(error) if !may_wait || error.kind() != io::ErrorKind::WouldBlock => {
                return Err(error.to_string());
            }
            Err(_) => {}
        }
        if let Some(started) = active_download(&args.torrent, state_dir, deadline).await? {
            return Ok(Claim::Active(started));
        }
        if Instant::now() >= deadline {
            return Err("another launch is in progress, check status shortly".into());
        }
        tokio::time::sleep(HANDOVER_POLL).await;
    }
}

async fn active_download(
    torrent: &Path,
    state_dir: &Path,
    deadline: Instant,
) -> Result<Option<detach::Started>, String> {
    let (_, info_hash) = DownloadTask::describe(torrent)?;
    let paths = protocol::state::StatePaths::new(state_dir, &info_hash);
    let Some((state, shown)) = status::load_latest(&paths)?
        .map(|state| {
            let shown = status::shown(&state, SystemTime::now());
            (state, shown)
        })
        .filter(|(state, shown)| state.info_hash == info_hash && shown.is_active())
    else {
        return Ok(None);
    };
    let Some(pid) = state.pid else {
        return Ok(None);
    };
    if !tokio::time::timeout_at(deadline.into(), protocol::control::connect(&paths.sock))
        .await
        .is_ok_and(|result| result.is_ok())
    {
        return Ok(None);
    }
    Ok(Some(detach::Started {
        outcome: match shown {
            status::Shown::Resolving => detach::Startup::ResolvingActive,
            status::Shown::Seeding => detach::Startup::SeedingActive,
            _ => detach::Startup::Active,
        },
        pid,
        destination: state.destination,
        name: state.name,
        info_hash,
    }))
}

async fn download(
    mut args: DownloadArgs,
    staged: Option<tempfile::NamedTempFile>,
) -> Result<ExitCode, String> {
    if args.origin == cli::Origin::Cli {
        args.dest = Some(config::cli_destination(args.dest)?);
    }
    let mode = run_mode(args.headless, args.detach, io::stdout().is_terminal());
    let state_dir = state_dir_from_env(args.state_dir.clone())?;
    let log_path = match mode {
        RunMode::Tui => Some(log_path(&args, &state_dir)),
        RunMode::Headless => args.log_file.clone(),
        RunMode::Detach => {
            let result = start_detached(&args, &state_dir)?;
            if args.origin == cli::Origin::Desktop {
                desktop::notify(&result.message(None));
            }
            let custom = args
                .state_dir
                .as_ref()
                .and_then(|_| std::path::absolute(&state_dir).ok());
            result.report(None, custom.as_deref());
            return Ok(ExitCode::SUCCESS);
        }
    };
    let locked = match claim(&args, &state_dir).await? {
        Claim::Locked(locked) => *locked,
        Claim::Active(started) => {
            detach::acknowledge_start(&started)?;
            return Ok(ExitCode::SUCCESS);
        }
    };
    drop(staged);
    let _log_guard = init_logging(log_path.as_deref())?;
    let (event_tx, event_rx) = tokio::sync::mpsc::unbounded_channel();
    let hub = Arc::new(Hub::spawn(event_rx));
    let progress = hub.forward();
    let notify = args.origin == cli::Origin::Desktop;
    let prepared = locked.serve(args, hub).await.inspect_err(|message| {
        if log_path.is_some() {
            tracing::error!("{message}");
        }
    })?;

    if mode == RunMode::Headless {
        return Ok(headless::exit_code(
            &headless::run_headless(prepared, event_tx, progress, notify).await?,
        ));
    }

    run_tui(prepared, event_tx, progress).await
}

fn start_detached(args: &DownloadArgs, state_dir: &Path) -> Result<detach::Started, String> {
    let cwd = std::env::current_dir()
        .map_err(|error| format!("cannot read current directory: {error}"))?;
    detach::spawn_detached(args, state_dir, &cwd)
}

async fn run_tui(
    prepared: RunningDownload,
    progress_tx: tokio::sync::mpsc::UnboundedSender<tui::ProgressEvent>,
    progress_rx: tokio::sync::mpsc::UnboundedReceiver<tui::ProgressEvent>,
) -> Result<ExitCode, String> {
    let shutdown_tx = prepared.stop_sender();
    let task = tokio::spawn(prepared.run(progress_tx));
    let outcome = run_dashboard(tui::app::App::new(progress_rx, Instant::now()));
    shutdown_tx.send_replace(true);
    let result = task.await.map_err(|error| error.to_string())?;
    let mut summary = outcome?;
    if result == protocol::download_task::Outcome::SeedingStopped
        && summary.reason == tui::summary::ExitReason::Quit
    {
        summary.reason = tui::summary::ExitReason::SeedingStopped;
    }
    if let protocol::download_task::Outcome::Failed(reason) = result
        && !summary.reason.is_failure()
    {
        return Err(reason);
    }
    Ok(show_summary(summary))
}

fn run_dashboard(mut app: tui::app::App) -> Result<tui::summary::Summary, String> {
    color_eyre::install().map_err(|error| error.to_string())?;
    let mut terminal = ratatui::try_init().map_err(|error| error.to_string())?;
    let outcome = app.run(&mut terminal);
    ratatui::restore();
    outcome.map_err(|error| error.to_string())
}

fn show_summary(summary: tui::summary::Summary) -> ExitCode {
    summary.lines().iter().for_each(|line| println!("{line}"));
    if summary.reason.is_failure() {
        ExitCode::FAILURE
    } else {
        ExitCode::SUCCESS
    }
}

fn log_path(args: &DownloadArgs, state_dir: &Path) -> std::path::PathBuf {
    args.log_file
        .clone()
        .unwrap_or_else(|| state_dir.join(format!("{APP_NAME}.log")))
}

fn init_logging(
    path: Option<&Path>,
) -> Result<tracing_appender::non_blocking::WorkerGuard, String> {
    let output: Box<dyn Write + Send> = match path {
        Some(path) => Box::new(
            OpenOptions::new()
                .create(true)
                .append(true)
                .open(path)
                .map_err(|error| format!("cannot open log file {}: {error}", path.display()))?,
        ),
        None => Box::new(io::stdout()),
    };

    let (writer, guard) = tracing_appender::non_blocking(output);
    tracing_subscriber::fmt()
        .with_writer(writer)
        .with_ansi(false)
        .try_init()
        .map_err(|error| format!("cannot start logging: {error}"))?;

    Ok(guard)
}
