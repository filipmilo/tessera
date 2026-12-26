use std::ffi::OsString;
use std::path::PathBuf;

use clap::{Args, Parser, Subcommand};
use serde::{Deserialize, Serialize};

pub const APP_NAME: &str = env!("CARGO_BIN_NAME");

#[derive(Parser)]
#[command(version, about)]
pub struct Cli {
    #[arg(
        long,
        global = true,
        conflicts_with = "local",
        help = "Run on an SSH host instead of the configured target"
    )]
    pub host: Option<String>,
    #[arg(
        long,
        global = true,
        help = "Run on this machine, ignoring the configured host"
    )]
    pub local: bool,
    #[command(subcommand)]
    pub command: Command,
}

#[derive(Subcommand)]
pub enum Command {
    #[command(
        about = "Open a torrent file or magnet URI as a background download with desktop notifications"
    )]
    Open {
        #[arg(
            short,
            long,
            value_name = "DIR",
            help = "Use an absolute output directory on the target and skip the folder prompt"
        )]
        dest: Option<PathBuf>,
        #[arg(
            value_name = "TORRENT",
            help = "Local path to a .torrent file or a BitTorrent v1 magnet URI"
        )]
        torrent: PathBuf,
    },
    #[command(about = "Install desktop handlers for the current user")]
    InstallDesktop {
        #[arg(long, help = "Also install the magnet URI handler")]
        magnet: bool,
    },
    #[command(about = "Download from a torrent file or magnet URI")]
    Download(DownloadArgs),
    #[command(about = "Show saved download status")]
    Status(StatusArgs),
    #[command(about = "Attach the TUI to a running download")]
    Attach(AttachArgs),
    #[command(about = "Stop one running download and keep its progress")]
    Stop(StopArgs),
    #[command(hide = true)]
    Receive { terminal: Option<String> },
}

#[derive(Clone, Copy, Default, PartialEq, clap::ValueEnum, Serialize, Deserialize)]
pub enum Origin {
    #[default]
    Cli,
    Desktop,
    RemoteDesktop,
}

#[derive(Args, Clone, Default, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct DownloadArgs {
    #[arg(
        value_name = "TORRENT",
        help = "Local path to a .torrent file or a BitTorrent v1 magnet URI"
    )]
    #[serde(skip)]
    pub torrent: PathBuf,

    #[arg(
        short,
        long,
        value_name = "DIR",
        help = "Output directory on the target [default: terminal prompt for interactive magnets, otherwise configured dest or .]"
    )]
    pub dest: Option<PathBuf>,

    #[arg(long, value_name = "DIR", help = state_dir_help())]
    pub state_dir: Option<PathBuf>,

    #[arg(long, value_name = "PATH", help = log_file_help())]
    pub log_file: Option<PathBuf>,

    #[arg(
        long,
        help = "Verify existing pieces against the torrent before downloading"
    )]
    pub recheck: bool,

    #[arg(
        long,
        value_name = "PORT",
        help = "Port to accept peers on, 0 for any free port [default: 6881]"
    )]
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub port: Option<u16>,

    #[arg(long, help = "Keep seeding after the download completes")]
    #[serde(default, skip_serializing_if = "std::ops::Not::not")]
    pub seed: bool,

    #[arg(
        long,
        conflicts_with = "detach",
        help = "Run in the foreground without the TUI"
    )]
    pub headless: bool,

    #[arg(long, help = "Start a background download")]
    pub detach: bool,
    #[arg(long, hide = true, value_enum, default_value = "cli")]
    pub origin: Origin,
}

#[derive(Args, Serialize, Deserialize)]
pub struct StatusArgs {
    #[arg(help = "Name substring or info-hash prefix")]
    pub query: Option<String>,
    #[arg(long, help = "Print saved records as JSON")]
    pub json: bool,
    #[arg(long, value_name = "DIR", help = state_dir_help())]
    pub state_dir: Option<PathBuf>,
}

#[derive(Args, Serialize, Deserialize)]
pub struct AttachArgs {
    #[arg(help = "Name substring or info-hash prefix")]
    pub query: Option<String>,
    #[arg(long, value_name = "DIR", help = state_dir_help())]
    pub state_dir: Option<PathBuf>,
}

#[derive(Args, Serialize, Deserialize)]
pub struct StopArgs {
    #[arg(help = "Name substring or info-hash prefix")]
    pub query: String,
    #[arg(long, value_name = "DIR", help = state_dir_help())]
    pub state_dir: Option<PathBuf>,
}

#[derive(Debug, PartialEq)]
pub enum RunMode {
    Tui,
    Headless,
    Detach,
}

pub fn run_mode(headless: bool, detach: bool, stdout_is_terminal: bool) -> RunMode {
    match (headless, detach, stdout_is_terminal) {
        (_, true, _) => RunMode::Detach,
        (false, false, true) => RunMode::Tui,
        _ => RunMode::Headless,
    }
}

pub fn state_dir_env_var() -> String {
    format!("{}_STATE_DIR", APP_NAME.to_uppercase().replace('-', "_"))
}

fn state_dir_help() -> String {
    format!(
        "Directory for state and logs [default: ${env_var}, else $XDG_STATE_HOME/{APP_NAME}, else ~/.local/state/{APP_NAME}]",
        env_var = state_dir_env_var()
    )
}

fn log_file_help() -> String {
    format!(
        "Log file path [default: stdout in headless mode, <state-dir>/{APP_NAME}.log otherwise]"
    )
}

fn non_empty(value: Option<OsString>) -> Option<OsString> {
    value.filter(|value| !value.is_empty())
}

pub fn resolve_state_dir(
    flag: Option<PathBuf>,
    env: Option<OsString>,
    xdg_state_home: Option<OsString>,
    home: Option<OsString>,
) -> Result<PathBuf, String> {
    flag.filter(|flag| !flag.as_os_str().is_empty())
        .or_else(|| non_empty(env).map(PathBuf::from))
        .or_else(|| non_empty(xdg_state_home).map(|xdg| PathBuf::from(xdg).join(APP_NAME)))
        .or_else(|| {
            non_empty(home)
                .map(|home| PathBuf::from(home).join(".local/state").join(APP_NAME))
        })
        .ok_or_else(|| {
            format!(
                "cannot determine the state directory: pass --state-dir or set {}, XDG_STATE_HOME or HOME",
                state_dir_env_var()
            )
        })
}

pub fn configured_state_dir(flag: Option<PathBuf>) -> Result<PathBuf, String> {
    resolve_state_dir(
        flag,
        std::env::var_os(state_dir_env_var()),
        std::env::var_os("XDG_STATE_HOME"),
        std::env::var_os("HOME"),
    )
}

pub fn state_dir_from_env(flag: Option<PathBuf>) -> Result<PathBuf, String> {
    let state_dir = configured_state_dir(flag)?;
    std::fs::create_dir_all(&state_dir).map_err(|error| {
        format!(
            "cannot create state directory {}: {error}",
            state_dir.display()
        )
    })?;
    Ok(state_dir)
}

#[cfg(test)]
mod tests {
    use super::*;
    use clap::{CommandFactory, Parser};
    use std::ffi::OsString;
    use std::path::PathBuf;

    #[test]
    fn run_mode_follows_flags_then_terminal() {
        assert_eq!(run_mode(false, false, true), RunMode::Tui);
        assert_eq!(run_mode(false, false, false), RunMode::Headless);
        assert_eq!(run_mode(true, false, true), RunMode::Headless);
        assert_eq!(run_mode(false, true, true), RunMode::Detach);
    }

    #[test]
    fn headless_and_detach_conflict() {
        assert!(
            Cli::try_parse_from([APP_NAME, "download", "a.torrent", "--headless", "--detach"])
                .is_err()
        );
    }

    #[test]
    fn status_accepts_query_json_and_state_dir() {
        let cli = Cli::try_parse_from([
            APP_NAME,
            "status",
            "debian",
            "--json",
            "--state-dir",
            "/tmp/status",
        ])
        .unwrap();
        let Command::Status(args) = cli.command else {
            panic!("expected status");
        };
        assert_eq!(args.query.as_deref(), Some("debian"));
        assert!(args.json);
        assert_eq!(args.state_dir, Some("/tmp/status".into()));
    }

    #[test]
    fn download_requires_a_torrent() {
        assert!(Cli::try_parse_from([APP_NAME, "download"]).is_err());
    }

    #[test]
    fn download_and_open_preserve_the_magnet_argument() {
        let magnet = "magnet:?xt=urn:btih:000102030405060708090a0b0c0d0e0f10111213&tr=https://tracker.example/a//b";
        for command in ["download", "open"] {
            let cli = Cli::try_parse_from([APP_NAME, command, "--", magnet]).unwrap();
            let torrent = match cli.command {
                Command::Download(args) => args.torrent,
                Command::Open { torrent, .. } => torrent,
                _ => panic!("expected a torrent command"),
            };
            assert_eq!(torrent.as_os_str(), magnet);
        }
    }

    #[test]
    fn omitted_destination_is_unresolved() {
        let Command::Download(args) = Cli::try_parse_from([APP_NAME, "download", "a.torrent"])
            .unwrap()
            .command
        else {
            panic!("expected download");
        };
        assert_eq!(args.dest, None);
        assert_eq!(args.state_dir, None);
    }

    #[test]
    fn the_listen_port_is_optional_and_accepts_zero() {
        let port = |arguments: &[&str]| {
            let command = [APP_NAME, "download", "a.torrent"]
                .into_iter()
                .chain(arguments.iter().copied());
            Cli::try_parse_from(command).map(|cli| match cli.command {
                Command::Download(args) => args.port,
                _ => panic!("expected download"),
            })
        };

        assert_eq!(port(&[]).unwrap(), None);
        assert_eq!(port(&["--port", "0"]).unwrap(), Some(0));
        assert_eq!(port(&["--port", "51413"]).unwrap(), Some(51413));
        assert!(port(&["--port", "65536"]).is_err());
    }

    #[test]
    fn only_download_can_seed() {
        assert!(Cli::try_parse_from([APP_NAME, "download", "a.torrent", "--seed"]).is_ok());
        assert!(Cli::try_parse_from([APP_NAME, "open", "a.torrent", "--seed"]).is_err());
    }

    #[test]
    fn short_dest_flag_is_accepted() {
        let Command::Download(args) =
            Cli::try_parse_from([APP_NAME, "download", "a.torrent", "-d", "/tmp/out"])
                .unwrap()
                .command
        else {
            panic!("expected download");
        };
        assert_eq!(args.dest, Some(PathBuf::from("/tmp/out")));
    }

    #[test]
    fn flag_beats_env_beats_xdg_beats_home() {
        let some = |s: &str| Some(OsString::from(s));
        assert_eq!(
            resolve_state_dir(Some("/f".into()), some("/e"), some("/x"), some("/h")).unwrap(),
            PathBuf::from("/f")
        );
        assert_eq!(
            resolve_state_dir(None, some("/e"), some("/x"), some("/h")).unwrap(),
            PathBuf::from("/e")
        );
        assert_eq!(
            resolve_state_dir(None, None, some("/x"), some("/h")).unwrap(),
            PathBuf::from("/x").join(APP_NAME)
        );
        assert_eq!(
            resolve_state_dir(None, None, None, some("/h")).unwrap(),
            PathBuf::from("/h/.local/state").join(APP_NAME)
        );
    }

    #[test]
    fn empty_env_values_count_as_unset() {
        let empty = || Some(OsString::new());
        let some = |s: &str| Some(OsString::from(s));
        assert_eq!(
            resolve_state_dir(None, empty(), empty(), some("/h")).unwrap(),
            PathBuf::from("/h/.local/state").join(APP_NAME)
        );
        assert!(resolve_state_dir(None, empty(), empty(), empty()).is_err());
    }

    #[test]
    fn an_empty_state_dir_flag_counts_as_unset() {
        assert_eq!(
            resolve_state_dir(Some(PathBuf::new()), None, None, Some("/h".into())).unwrap(),
            PathBuf::from("/h/.local/state").join(APP_NAME)
        );
    }

    #[test]
    fn no_home_and_no_override_is_an_error() {
        assert!(resolve_state_dir(None, None, None, None).is_err());
    }

    #[test]
    fn env_var_name_is_derived_from_the_binary_name() {
        assert!(state_dir_env_var().ends_with("_STATE_DIR"));
        assert!(!state_dir_env_var().contains('-'));
    }

    #[test]
    fn download_help_names_every_argument_and_the_env_var() {
        let help = Cli::command()
            .find_subcommand_mut("download")
            .unwrap()
            .render_long_help()
            .to_string();
        assert!(help.contains("--dest"));
        assert!(help.contains("--state-dir"));
        assert!(help.contains("--log-file"));
        assert!(help.contains("--port"));
        assert!(help.contains("--seed"));
        assert!(help.contains("BitTorrent v1 magnet URI"));
        assert!(help.contains(&state_dir_env_var()));
    }

    #[test]
    fn state_dir_from_env_creates_the_directory() {
        let parent = tempfile::tempdir().unwrap();
        let target = parent.path().join("state");
        let resolved = state_dir_from_env(Some(target.clone())).unwrap();
        assert_eq!(resolved, target);
        assert!(target.is_dir());
    }
}
