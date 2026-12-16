use std::process::ExitCode;
use std::sync::mpsc::{self, Receiver};

use tokio::signal::{
    ctrl_c,
    unix::{SignalKind, signal},
};
use tokio::sync::watch;

use crate::protocol::download_task::{Outcome, PreparedDownload};
use crate::tui::ProgressEvent;

pub fn exit_code(outcome: &Outcome) -> ExitCode {
    match outcome {
        Outcome::Completed | Outcome::Stopped => ExitCode::SUCCESS,
        Outcome::Failed(_) => ExitCode::FAILURE,
    }
}

pub async fn run_headless(prepared: PreparedDownload) -> Outcome {
    let outcome = match signal(SignalKind::terminate()) {
        Ok(terminate) => run_until_signal(prepared, terminate).await,
        Err(error) => Outcome::Failed(format!("cannot listen for SIGTERM: {error}")),
    };

    match &outcome {
        Outcome::Completed => tracing::info!("Download completed"),
        Outcome::Stopped => tracing::info!("Download stopped"),
        Outcome::Failed(reason) => tracing::error!("{reason}"),
    }
    outcome
}

async fn run_until_signal(
    prepared: PreparedDownload,
    mut terminate: tokio::signal::unix::Signal,
) -> Outcome {
    let (shutdown_tx, shutdown_rx) = watch::channel(false);
    let (progress_tx, progress_rx) = mpsc::channel();
    let progress = tokio::task::spawn_blocking(move || log_progress(progress_rx));
    let mut download = std::pin::pin!(prepared.run(progress_tx, shutdown_rx));

    let outcome = tokio::select! {
        biased;
        interrupt = ctrl_c() => {
            let _ = shutdown_tx.send(true);
            let outcome = download.await;
            interrupt.map_or_else(
                |error| Outcome::Failed(format!("cannot listen for SIGINT: {error}")),
                |()| outcome,
            )
        }
        _ = terminate.recv() => {
            let _ = shutdown_tx.send(true);
            download.await
        }
        outcome = &mut download => outcome,
    };
    let _ = progress.await;
    outcome
}

fn log_progress(progress: Receiver<ProgressEvent>) {
    let (mut downloaded, mut total, mut received) = (0, 0, 0usize);
    for event in progress {
        if let Some(line) = event.log_line() {
            tracing::info!("{line}");
        }
        match event {
            ProgressEvent::Started {
                already_have,
                total_pieces,
                ..
            } => {
                downloaded = already_have;
                total = total_pieces;
            }
            ProgressEvent::PieceDownloaded => {
                downloaded += 1;
                received += 1;
                if received.is_multiple_of(10) {
                    tracing::info!("Downloaded {downloaded}/{total} pieces");
                }
            }
            _ => {}
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn only_failure_exits_non_zero() {
        assert_eq!(exit_code(&Outcome::Completed), ExitCode::SUCCESS);
        assert_eq!(exit_code(&Outcome::Stopped), ExitCode::SUCCESS);
        assert_eq!(exit_code(&Outcome::Failed("x".into())), ExitCode::FAILURE);
    }
}
