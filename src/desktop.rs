use crate::cli::{DownloadArgs, Origin};
use std::{
    env, fs,
    path::PathBuf,
    process::{Command, ExitCode, Stdio},
};

pub fn request(torrent: PathBuf, remote: bool) -> DownloadArgs {
    DownloadArgs {
        torrent,
        detach: true,
        origin: if remote {
            Origin::RemoteDesktop
        } else {
            Origin::Desktop
        },
        ..Default::default()
    }
}

pub fn notify(message: &str) {
    let result = Command::new("notify-send")
        .args(["-a", "Tessera", "--", "Tessera", message])
        .stdin(Stdio::null())
        .stdout(Stdio::null())
        .stderr(Stdio::null())
        .status();
    if !matches!(result, Ok(status) if status.success()) {
        let warning = format!("desktop notification unavailable ({result:?})");
        if crate::detach::startup_ack_requested() {
            tracing::warn!("{warning}");
        } else {
            eprintln!("{warning}");
        }
    }
}

pub fn install() -> Result<ExitCode, String> {
    let data = env::var_os("XDG_DATA_HOME")
        .map(PathBuf::from)
        .filter(|p| p.is_absolute())
        .or_else(|| {
            env::var_os("HOME")
                .map(PathBuf::from)
                .filter(|p| p.is_absolute())
                .map(|home| home.join(".local/share"))
        })
        .ok_or("cannot locate desktop applications directory")?;
    let dir = data.join("applications");
    let path = dir.join("tessera.desktop");
    let binary = env::current_exe().map_err(|e| e.to_string())?;
    let exec = binary
        .to_str()
        .filter(|p| !p.contains(['\r', '\n', '%', '"', '`', '$', '\\']))
        .ok_or("install tessera at a simple UTF-8 path before installing the desktop entry")?;
    let file = format!(
        "[Desktop Entry]\nType=Application\nName=Tessera\nExec=\"{exec}\" open -- %f\nTerminal=false\nNoDisplay=true\nMimeType=application/x-bittorrent;\n"
    );
    fs::create_dir_all(&dir)
        .and_then(|_| fs::write(&path, file))
        .map_err(|e| format!("{}: {e}", path.display()))?;
    if !Command::new("update-desktop-database")
        .arg(&dir)
        .status()
        .is_ok_and(|s| s.success())
    {
        eprintln!(
            "Could not refresh the desktop MIME cache. Refresh it before selecting a file handler."
        );
    }
    println!(
        "Installed {}. Choose Tessera as the torrent handler in your file manager.",
        path.display()
    );
    Ok(ExitCode::SUCCESS)
}
