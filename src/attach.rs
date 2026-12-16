use std::process::ExitCode;
use std::time::{Instant, SystemTime};

use tokio::io::{AsyncBufReadExt, BufReader};
use tokio::net::UnixStream;
use tokio::sync::mpsc;

use crate::cli::{AttachArgs, state_dir_from_env};
use crate::protocol::{
    control::decode_line,
    state::{StatePaths, TorrentState},
};
use crate::status::{Shown, load_all, matches, shown};
use crate::tui::app::App;
use crate::{run_dashboard, show_summary};

pub fn pick_target(
    states: &[TorrentState],
    query: Option<&str>,
    now: SystemTime,
) -> Result<TorrentState, String> {
    let candidates: Vec<_> = states
        .iter()
        .filter(|state| {
            shown(state, now) == Shown::Downloading
                && query.is_none_or(|query| matches(state, query))
        })
        .collect();

    match candidates.as_slice() {
        [] => Err("no running download matches".into()),
        [state] => Ok((*state).clone()),
        several => {
            let listing = several
                .iter()
                .map(|state| {
                    let name = state.name.escape_debug();
                    let prefix: String = state.info_hash.chars().take(8).collect();
                    format!("{name} ({})", prefix.escape_debug())
                })
                .collect::<Vec<_>>()
                .join("\n");
            Err(format!("multiple running downloads match:\n{listing}"))
        }
    }
}

pub async fn run(args: AttachArgs) -> Result<ExitCode, String> {
    let dir = state_dir_from_env(args.state_dir)?;
    let states = load_all(&dir);
    let target = match pick_target(&states, args.query.as_deref(), SystemTime::now()) {
        Ok(target) => target,
        Err(message) => {
            eprintln!("error: {message}");
            return Ok(ExitCode::FAILURE);
        }
    };
    if target.info_hash.len() != 40
        || !target
            .info_hash
            .bytes()
            .all(|byte| byte.is_ascii_hexdigit())
    {
        return Err("invalid info hash in download state".into());
    }
    let path = StatePaths::new(&dir, &target.info_hash).sock;
    let socket = UnixStream::connect(&path)
        .await
        .map_err(|error| format!("cannot attach to {}: {error}", path.display()))?;
    let (tx, rx) = mpsc::unbounded_channel();
    let reader = tokio::spawn(async move {
        let mut lines = BufReader::new(socket).lines();
        while let Ok(Some(line)) = lines.next_line().await {
            let Ok(event) = decode_line(&line) else { break };
            if tx.send(event).is_err() {
                break;
            }
        }
    });
    let outcome = run_dashboard(App::new_attached(rx, Instant::now()));
    reader.abort();
    outcome.map(show_summary)
}

#[cfg(test)]
mod tests {
    use std::time::{Duration, UNIX_EPOCH};

    use super::*;
    use crate::protocol::state::{STATE_VERSION, Status};

    fn now() -> SystemTime {
        UNIX_EPOCH + Duration::from_secs(1_800_000_000)
    }

    fn running(name: &str, hash: &str) -> TorrentState {
        TorrentState {
            version: STATE_VERSION,
            info_hash: hash.into(),
            name: name.into(),
            destination: "/tmp/out".into(),
            total_length: 4,
            piece_length: 4,
            piece_count: 1,
            have: "00".into(),
            status: Status::Downloading,
            updated_at: humantime::format_rfc3339_seconds(now()).to_string(),
            download_rate: None,
            peers_live: None,
            pid: None,
        }
    }

    fn completed(name: &str, hash: &str) -> TorrentState {
        TorrentState {
            status: Status::Completed,
            ..running(name, hash)
        }
    }

    #[test]
    fn one_running_match_is_picked() {
        let states = [running("debian", "8a19"), completed("ubuntu", "77aa")];
        assert_eq!(pick_target(&states, None, now()).unwrap().info_hash, "8a19");
    }

    #[test]
    fn several_running_matches_are_listed_not_guessed() {
        let states = [running("debian", "8a19"), running("ubuntu", "77aa")];
        let error = pick_target(&states, None, now()).unwrap_err();
        assert!(error.contains("\ndebian (8a19)\nubuntu (77aa)"));
        assert_eq!(
            pick_target(&states, Some("DEB"), now()).unwrap().info_hash,
            "8a19"
        );
        assert_eq!(
            pick_target(&states, Some("77"), now()).unwrap().name,
            "ubuntu"
        );
    }

    #[test]
    fn nothing_running_is_an_error() {
        assert_eq!(
            pick_target(&[completed("ubuntu", "77aa")], None, now()).unwrap_err(),
            "no running download matches"
        );
        assert!(
            pick_target(
                &[running("ubuntu", "77aa")],
                None,
                now() + Duration::from_secs(16)
            )
            .is_err()
        );
    }
}
