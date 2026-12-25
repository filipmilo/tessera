use std::process::ExitCode;

use tokio::signal::{
    ctrl_c,
    unix::{SignalKind, signal},
};
use tokio::sync::mpsc::{UnboundedReceiver, UnboundedSender};

use crate::detach::{acknowledge_start, startup_ack_requested};
use crate::protocol::download_task::{Outcome, RunningDownload};
use crate::tui::ProgressEvent;

pub fn exit_code(outcome: &Outcome) -> ExitCode {
    match outcome {
        Outcome::Completed | Outcome::Stopped | Outcome::SeedingStopped => ExitCode::SUCCESS,
        Outcome::Failed(_) => ExitCode::FAILURE,
    }
}

pub async fn run_headless(
    prepared: RunningDownload,
    progress_tx: UnboundedSender<ProgressEvent>,
    progress_rx: UnboundedReceiver<ProgressEvent>,
    notify: bool,
) -> Result<Outcome, String> {
    let terminate = signal(SignalKind::terminate())
        .map_err(|error| format!("cannot listen for SIGTERM: {error}"))?;
    let announced = if startup_ack_requested() {
        let started = prepared.startup();
        acknowledge_start(started)?;
        (notify && started.outcome != crate::detach::Startup::Complete)
            .then(|| started.name.clone())
    } else {
        None
    };

    let outcome = run_until_signal(prepared, terminate, progress_tx, progress_rx).await;

    match &outcome {
        Outcome::Completed => tracing::info!("Download completed"),
        Outcome::Stopped => tracing::info!("Download stopped"),
        Outcome::SeedingStopped => tracing::info!("Seeding stopped"),
        Outcome::Failed(reason) => tracing::error!("{reason}"),
    }
    if let Some(name) = announced {
        let message = match &outcome {
            Outcome::Failed(reason) => format!("Download failed for {name}: {reason}"),
            Outcome::Completed => format!("Download completed for {name}"),
            Outcome::Stopped => format!("Download stopped for {name}"),
            Outcome::SeedingStopped => format!("Seeding stopped for {name}"),
        };
        crate::desktop::notify(&message);
    }
    Ok(outcome)
}

async fn run_until_signal(
    prepared: RunningDownload,
    mut terminate: tokio::signal::unix::Signal,
    progress_tx: UnboundedSender<ProgressEvent>,
    progress_rx: UnboundedReceiver<ProgressEvent>,
) -> Outcome {
    let shutdown_tx = prepared.stop_sender();
    let progress = tokio::spawn(log_progress(progress_rx));
    let mut download = std::pin::pin!(prepared.run(progress_tx));

    let outcome = tokio::select! {
        biased;
        interrupt = ctrl_c() => {
            shutdown_tx.send_replace(true);
            let outcome = download.await;
            interrupt.map_or_else(
                |error| Outcome::Failed(format!("cannot listen for SIGINT: {error}")),
                |()| outcome,
            )
        }
        _ = terminate.recv() => {
            shutdown_tx.send_replace(true);
            download.await
        }
        outcome = &mut download => outcome,
    };
    let _ = progress.await;
    outcome
}

async fn log_progress(mut progress: UnboundedReceiver<ProgressEvent>) {
    let (mut downloaded, mut total, mut received) = (0, 0, 0usize);
    while let Some(event) = progress.recv().await {
        if let Some(line) = event.log_line() {
            tracing::info!("{line}");
        }
        match event {
            ProgressEvent::MetadataProgress { received, total }
                if received == total || received.is_multiple_of(256 * 1024) =>
            {
                tracing::info!("Received {received}/{total} metadata bytes");
            }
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
        assert_eq!(exit_code(&Outcome::SeedingStopped), ExitCode::SUCCESS);
        assert_eq!(exit_code(&Outcome::Failed("x".into())), ExitCode::FAILURE);
    }
}
