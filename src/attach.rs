use std::path::Path;
use std::process::ExitCode;
use std::time::{Instant, SystemTime};

use crate::cli::StopArgs;
use crate::display::visible_text;
use crate::protocol::control::STOP_REQUEST;
use crate::tui::ProgressEvent;
use tokio::io::{AsyncBufReadExt, AsyncWriteExt, BufReader, Lines};
use tokio::net::UnixStream;
use tokio::net::unix::{ReadHalf, WriteHalf};
use tokio::sync::mpsc;
use tokio::sync::oneshot;

use crate::cli::{AttachArgs, state_dir_from_env};
use crate::protocol::{
    control::{connect, decode_line},
    state::{StatePaths, TorrentState},
};
use crate::status::{load_all, matches, shown};
use crate::tui::app::App;
use crate::{run_dashboard, show_summary};

async fn connect_target(dir: &Path, target: &TorrentState) -> Result<UnixStream, String> {
    if target.info_hash.len() != 40
        || !target
            .info_hash
            .bytes()
            .all(|byte| byte.is_ascii_hexdigit())
    {
        return Err("invalid info hash in download state".into());
    }
    let path = StatePaths::new(dir, &target.info_hash).sock;
    connect(&path).await.map_err(|error| {
        format!("cannot attach to {}: {error}", path.display())
            .replace('\r', "\\r")
            .replace('\n', "\\n")
    })
}

async fn select_socket(
    dir: &Path,
    states: &[TorrentState],
    query: Option<&str>,
    now: SystemTime,
) -> Result<UnixStream, String> {
    let candidates: Vec<_> = states
        .iter()
        .filter(|state| {
            shown(state, now).is_active() && query.is_none_or(|query| matches(state, query))
        })
        .collect();

    if let [state] = candidates.as_slice() {
        return connect_target(dir, state).await;
    }

    let mut connected = Vec::new();
    for state in candidates {
        if let Ok(socket) = connect_target(dir, state).await {
            connected.push((state, socket));
        }
    }

    match connected.len() {
        0 => Err("no running download matches".into()),
        1 => Ok(connected.pop().unwrap().1),
        _ => {
            let listing = connected
                .iter()
                .map(|(state, _)| {
                    let name = visible_text(&state.name);
                    let prefix: String = state.info_hash.chars().take(8).collect();
                    format!("{name} ({})", visible_text(&prefix))
                })
                .collect::<Vec<_>>()
                .join("\n");
            Err(format!("multiple running downloads match:\n{listing}"))
        }
    }
}

async fn request_stop(
    writer: &mut WriteHalf<'_>,
    lines: &mut Lines<BufReader<ReadHalf<'_>>>,
) -> Result<ProgressEvent, String> {
    tokio::time::timeout(std::time::Duration::from_secs(10), async {
        writer
            .write_all(STOP_REQUEST)
            .await
            .map_err(|e| format!("cannot request stop: {e}"))?;
        while let Some(line) = lines
            .next_line()
            .await
            .map_err(|e| format!("cannot confirm stop: {e}"))?
        {
            let event = decode_line(&line)?;
            if matches!(
                event,
                ProgressEvent::Stopped
                    | ProgressEvent::SeedingStopped
                    | ProgressEvent::Completed
                    | ProgressEvent::Failed { .. }
            ) {
                return Ok(event);
            }
        }
        Err(
            "worker disconnected without confirming stop. It may be running an older version"
                .into(),
        )
    })
    .await
    .map_err(|_| "timed out waiting for stop confirmation".to_string())?
}

pub async fn stop(args: StopArgs) -> Result<ExitCode, String> {
    if args.query.trim().is_empty() {
        return Err("provide a download name or info-hash prefix".into());
    }
    let dir = state_dir_from_env(args.state_dir)?;
    let mut socket =
        select_socket(&dir, &load_all(&dir), Some(&args.query), SystemTime::now()).await?;
    let (reader, mut writer) = socket.split();
    match request_stop(&mut writer, &mut BufReader::new(reader).lines()).await? {
        ProgressEvent::Stopped => println!("Download stopped"),
        ProgressEvent::SeedingStopped => println!("Seeding stopped"),
        ProgressEvent::Failed { reason } => return Err(reason),
        ProgressEvent::Completed => return Err("download already completed".into()),
        _ => unreachable!(),
    }
    Ok(ExitCode::SUCCESS)
}

pub async fn run(args: AttachArgs) -> Result<ExitCode, String> {
    run_with_completion(args, false).await
}

pub async fn run_with_completion(args: AttachArgs, follow: bool) -> Result<ExitCode, String> {
    let dir = state_dir_from_env(args.state_dir.clone())?;
    let states = load_all(&dir)
        .into_iter()
        .filter(|state| !follow || args.query.as_ref() == Some(&state.info_hash))
        .collect::<Vec<_>>();
    let mut socket = match select_socket(&dir, &states, args.query.as_deref(), SystemTime::now())
        .await
    {
        Ok(socket) => socket,
        Err(message) => {
            if follow
                && let Some(hash) = &args.query
                && let Some(state) = load_all(&dir)
                    .into_iter()
                    .find(|s| s.info_hash == *hash && !shown(s, SystemTime::now()).is_active())
            {
                print!(
                    "{}",
                    crate::status::render_table(std::slice::from_ref(&state), SystemTime::now())
                );
                return Ok(
                    if state.status == crate::protocol::state::Status::Completed {
                        ExitCode::SUCCESS
                    } else {
                        ExitCode::FAILURE
                    },
                );
            }
            eprintln!("error: {message}");
            return Ok(ExitCode::FAILURE);
        }
    };
    let (tx, rx) = mpsc::unbounded_channel();
    let (stop_tx, mut stop_rx) = oneshot::channel();
    let reader = tokio::spawn(async move {
        let (reader, mut writer) = socket.split();
        let mut lines = BufReader::new(reader).lines();
        loop {
            let event = tokio::select! {
                requested = &mut stop_rx => {
                    if requested.is_ok() {
                        let event = request_stop(&mut writer, &mut lines).await.unwrap_or_else(|reason| ProgressEvent::Failed { reason });
                        let _ = tx.send(event);
                    }
                    break;
                }
                line = lines.next_line() => {
                    let Ok(Some(line)) = line else {break};
                    let Ok(event) = decode_line(&line) else {break};
                    event
                }
            };
            if tx.send(event).is_err() {
                break;
            }
        }
    });
    let outcome = run_dashboard(App::new_attached(rx, Instant::now(), stop_tx));
    reader.abort();
    outcome.map(show_summary)
}

#[cfg(test)]
mod tests {
    use std::time::{Duration, UNIX_EPOCH};

    use tokio::io::AsyncWriteExt;
    use tokio::net::UnixListener;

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
            upload_rate: None,
            seeding: false,
            pid: None,
            output_id: None,
            error: None,
            verified_at: None,
        }
    }

    fn completed(name: &str, hash: &str) -> TorrentState {
        TorrentState {
            status: Status::Completed,
            ..running(name, hash)
        }
    }

    fn listen(dir: &Path, state: &TorrentState) -> UnixListener {
        UnixListener::bind(StatePaths::new(dir, &state.info_hash).sock).unwrap()
    }

    #[tokio::test]
    async fn crashed_download_does_not_hide_a_live_socket() {
        let dir = tempfile::tempdir().unwrap();
        let states = [
            running("crashed", &"a".repeat(40)),
            running("live", &"b".repeat(40)),
        ];
        drop(listen(dir.path(), &states[0]));
        let listener = listen(dir.path(), &states[1]);

        let socket = select_socket(dir.path(), &states, None, now())
            .await
            .unwrap();
        let (mut server, _) = listener.accept().await.unwrap();
        server.write_all(b"snapshot\n").await.unwrap();
        assert_eq!(
            tokio::time::timeout(
                Duration::from_secs(1),
                BufReader::new(socket).lines().next_line()
            )
            .await
            .unwrap()
            .unwrap()
            .as_deref(),
            Some("snapshot")
        );
    }

    #[tokio::test]
    async fn ambiguity_lists_only_reachable_downloads() {
        let dir = tempfile::tempdir().unwrap();
        let states = [
            running("Bob's \"file\".bin", &"a".repeat(40)),
            running("crashed", &"b".repeat(40)),
            running("second", &"c".repeat(40)),
        ];
        let _first = listen(dir.path(), &states[0]);
        drop(listen(dir.path(), &states[1]));
        let _second = listen(dir.path(), &states[2]);

        assert_eq!(
            select_socket(dir.path(), &states, None, now())
                .await
                .unwrap_err(),
            "multiple running downloads match:\nBob's \"file\".bin (aaaaaaaa)\nsecond (cccccccc)"
        );
    }

    #[tokio::test]
    async fn completed_downloads_are_ignored_even_with_a_listening_socket() {
        let dir = tempfile::tempdir().unwrap();
        let states = [
            running("debian", &"a".repeat(40)),
            completed("ubuntu", &"b".repeat(40)),
        ];
        let _running = listen(dir.path(), &states[0]);
        let _completed = listen(dir.path(), &states[1]);

        assert!(
            select_socket(dir.path(), &states, None, now())
                .await
                .is_ok()
        );
    }

    #[tokio::test]
    async fn queries_filter_downloads_by_name_or_hash_prefix() {
        let dir = tempfile::tempdir().unwrap();
        let states = [
            running("debian", &"a".repeat(40)),
            running("ubuntu", &"b".repeat(40)),
        ];
        let _debian = listen(dir.path(), &states[0]);
        let _ubuntu = listen(dir.path(), &states[1]);

        for query in ["DEB", "bb"] {
            assert!(
                select_socket(dir.path(), &states, Some(query), now())
                    .await
                    .is_ok()
            );
        }
    }

    #[tokio::test]
    async fn old_state_is_ignored_even_with_a_listening_socket() {
        let dir = tempfile::tempdir().unwrap();
        let states = [running("ubuntu", &"a".repeat(40))];
        let _listener = listen(dir.path(), &states[0]);

        assert_eq!(
            select_socket(dir.path(), &states, None, now() + Duration::from_secs(16))
                .await
                .unwrap_err(),
            "no running download matches"
        );
    }

    #[tokio::test]
    async fn malformed_hash_is_rejected_before_connecting() {
        let dir = tempfile::tempdir().unwrap();
        let states = [running("invalid", &"g".repeat(40))];
        let _listener = listen(dir.path(), &states[0]);

        assert_eq!(
            select_socket(dir.path(), &states, None, now())
                .await
                .unwrap_err(),
            "invalid info hash in download state"
        );
    }
}
