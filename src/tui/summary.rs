use std::time::Duration;

use super::stats::{format_bytes, format_duration, format_rate};

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum ExitReason {
    Completed,
    Stopped,
    SeedingStopped,
    Quit,
    Detached,
    Disconnected,
    Failed(String),
}

impl ExitReason {
    pub fn is_failure(&self) -> bool {
        matches!(self, Self::Failed(_))
    }
}

#[derive(Debug)]
pub struct Summary {
    pub reason: ExitReason,
    pub downloaded_pieces: usize,
    pub total_pieces: usize,
    pub bytes: u64,
    pub uploaded: u64,
    pub elapsed: Duration,
    pub output_path: String,
    pub seeding: bool,
}

impl Summary {
    pub fn lines(&self) -> Vec<String> {
        let (headline, destination) = match &self.reason {
            ExitReason::SeedingStopped => ("Seeding stopped".to_string(), "Saved to"),
            ExitReason::Stopped | ExitReason::Quit if self.seeding => {
                ("Seeding stopped".to_string(), "Saved to")
            }
            ExitReason::Detached if self.seeding => {
                ("Detached; seeding continues".to_string(), "Saved to")
            }
            ExitReason::Disconnected if self.seeding => {
                ("The seeder is no longer running".to_string(), "Saved to")
            }
            ExitReason::Failed(reason) if self.seeding => {
                (format!("Seeding failed — {reason}"), "Saved to")
            }
            ExitReason::Completed => ("Download complete".to_string(), "Saved to"),
            ExitReason::Stopped => ("Download stopped".to_string(), "Partial file"),
            ExitReason::Quit => ("Cancelled by user".to_string(), "Partial file"),
            ExitReason::Detached => ("Detached; the download keeps running".to_string(), "Output"),
            ExitReason::Disconnected => ("The download is no longer running".to_string(), "Output"),
            ExitReason::Failed(reason) => (format!("Download failed — {reason}"), "Partial file"),
        };

        if self.total_pieces == 0 {
            return vec![headline, "Torrent metadata unavailable".into()];
        }

        let uploaded =
            (self.uploaded > 0).then(|| format!("Uploaded {}", format_bytes(self.uploaded)));

        [
            Some(format!(
                "{headline} — {}/{} pieces ({:.1}%)",
                self.downloaded_pieces,
                self.total_pieces,
                self.percentage()
            )),
            Some(format!(
                "Transferred {} in {} (avg {})",
                format_bytes(self.bytes),
                format_duration(Some(self.elapsed)),
                format_rate(self.average_rate())
            )),
            uploaded,
            Some(format!("{destination}: {}", self.output_path)),
        ]
        .into_iter()
        .flatten()
        .collect()
    }

    fn percentage(&self) -> f64 {
        self.downloaded_pieces as f64 / self.total_pieces as f64 * 100.0
    }

    fn average_rate(&self) -> Option<f64> {
        let elapsed = self.elapsed.as_secs_f64();

        (elapsed > 0.0).then_some(self.bytes as f64 / elapsed)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn summary(reason: ExitReason, downloaded_pieces: usize) -> Summary {
        Summary {
            reason,
            downloaded_pieces,
            total_pieces: 100,
            bytes: downloaded_pieces as u64 * 262_144,
            uploaded: 0,
            elapsed: Duration::from_secs(10),
            output_path: "debian-13.2.0-amd64-netinst.iso".to_string(),
            seeding: false,
        }
    }

    fn joined(summary: &Summary) -> String {
        summary.lines().join("\n")
    }

    #[test]
    fn announces_a_finished_download_without_calling_it_cancelled() {
        let text = joined(&summary(ExitReason::Completed, 100));

        assert!(text.contains("complete"), "{text}");
        assert!(!text.to_lowercase().contains("cancel"), "{text}");
    }

    #[test]
    fn distinguishes_an_early_quit_from_a_finished_download() {
        let text = joined(&summary(ExitReason::Quit, 25));

        assert!(text.to_lowercase().contains("cancel"), "{text}");
        assert!(!text.contains("complete"), "{text}");
    }

    #[test]
    fn a_failed_download_states_the_reason_and_is_not_called_complete_or_cancelled() {
        let text = joined(&summary(
            ExitReason::Failed("tracker refused".to_string()),
            0,
        ));

        assert!(text.contains("failed"), "{text}");
        assert!(text.contains("tracker refused"), "{text}");
        assert!(!text.contains("complete"), "{text}");
        assert!(!text.to_lowercase().contains("cancel"), "{text}");
    }

    #[test]
    fn only_a_failed_exit_counts_as_a_failure() {
        assert!(ExitReason::Failed("x".to_string()).is_failure());
        assert!(!ExitReason::Completed.is_failure());
        assert!(!ExitReason::Quit.is_failure());
    }

    #[test]
    fn reports_partial_progress_when_the_user_quits_early() {
        let text = joined(&summary(ExitReason::Quit, 25));

        assert!(text.contains("25/100"), "{text}");
        assert!(text.contains("25.0%"), "{text}");
    }

    #[test]
    fn reports_elapsed_time_and_average_rate() {
        let text = joined(&summary(ExitReason::Completed, 100));

        assert!(text.contains("10s"), "{text}");
        assert!(text.contains("2.5 MiB/s"), "{text}");
    }

    #[test]
    fn reports_uploaded_bytes_only_when_there_are_some() {
        let quiet = summary(ExitReason::Completed, 100);
        let seeded = Summary {
            uploaded: 3 * 1024 * 1024,
            ..summary(ExitReason::Completed, 100)
        };

        assert!(!joined(&quiet).contains("Uploaded"));
        assert!(joined(&seeded).contains("Uploaded 3.0 MiB"));
    }

    #[test]
    fn always_names_the_output_file() {
        for reason in [
            ExitReason::Completed,
            ExitReason::Quit,
            ExitReason::Failed("tracker refused".to_string()),
        ] {
            let text = joined(&summary(reason.clone(), 50));

            assert!(
                text.contains("debian-13.2.0-amd64-netinst.iso"),
                "{reason:?}: {text}"
            );
        }
    }

    #[test]
    fn a_seeder_is_never_called_cancelled_or_partial() {
        for reason in [
            ExitReason::Quit,
            ExitReason::Stopped,
            ExitReason::SeedingStopped,
            ExitReason::Detached,
            ExitReason::Disconnected,
            ExitReason::Failed("tracker refused".to_string()),
        ] {
            let text = joined(&Summary {
                seeding: true,
                ..summary(reason.clone(), 100)
            });

            assert!(text.to_lowercase().contains("seed"), "{reason:?}: {text}");
            assert!(text.contains("Saved to"), "{reason:?}: {text}");
            assert!(
                !text.contains("Cancelled") && !text.contains("Partial"),
                "{text}"
            );
        }
    }

    #[test]
    fn survives_a_quit_before_the_torrent_metadata_arrived() {
        let empty = Summary {
            reason: ExitReason::Quit,
            downloaded_pieces: 0,
            total_pieces: 0,
            bytes: 0,
            uploaded: 0,
            elapsed: Duration::ZERO,
            output_path: String::new(),
            seeding: false,
        };

        assert!(
            empty
                .lines()
                .join("\n")
                .contains("Torrent metadata unavailable")
        );
    }
}
