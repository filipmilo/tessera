use crate::{
    cli::{DownloadArgs, Origin, configured_state_dir},
    config,
    protocol::{
        download_task::DownloadTask,
        magnet::TorrentSource,
        state::{self, STATE_VERSION, StatePaths},
    },
};
use std::{
    env, fs, io,
    io::IsTerminal,
    path::{Path, PathBuf},
    process::{Command, ExitCode, Stdio},
};

mod chooser;

pub fn request(
    torrent: PathBuf,
    dest: Option<PathBuf>,
    host: Option<&str>,
) -> Result<Option<DownloadArgs>, String> {
    let torrent = local_source(torrent)?;
    let source = TorrentSource::from_path(&torrent)?;
    let dest = match dest {
        Some(dest) => Some(absolute_destination(dest)?),
        None => {
            let presets = config::named_destinations()?;
            if presets.is_empty() && matches!(source, TorrentSource::File(_)) {
                None
            } else {
                let (name, info_hash) = DownloadTask::describe(&torrent)?;
                if host.is_none() && saved_destination(&info_hash, None).is_some() {
                    None
                } else {
                    let Some(dest) = chooser::choose(&name, host, &presets, None)? else {
                        return Ok(None);
                    };
                    Some(dest)
                }
            }
        }
    };
    Ok(Some(DownloadArgs {
        torrent,
        dest,
        detach: true,
        origin: if host.is_some() {
            Origin::RemoteDesktop
        } else {
            Origin::Desktop
        },
        ..Default::default()
    }))
}

pub fn request_cli(
    mut args: DownloadArgs,
    host: Option<&str>,
) -> Result<Option<DownloadArgs>, String> {
    if args.origin != Origin::Cli
        || args.dest.is_some()
        || args.headless
        || !chooser::available()
        || !io::stdout().is_terminal()
    {
        return Ok(Some(args));
    }
    if matches!(
        TorrentSource::from_path(&args.torrent)?,
        TorrentSource::File(_)
    ) {
        return Ok(Some(args));
    }

    let (name, info_hash) = DownloadTask::describe(&args.torrent)?;
    let presets = config::named_destinations()?;
    let saved = if host.is_none() {
        saved_destination(&info_hash, args.state_dir.clone())
    } else {
        None
    };
    let Some(dest) = chooser::choose(&name, host, &presets, saved.as_deref())? else {
        return Ok(None);
    };
    args.dest = Some(dest);
    Ok(Some(args))
}

fn local_source(source: PathBuf) -> Result<PathBuf, String> {
    let Some(uri) = source.to_str().filter(|source| {
        source
            .get(..7)
            .is_some_and(|prefix| prefix.eq_ignore_ascii_case("file://"))
    }) else {
        return Ok(source);
    };
    reqwest::Url::parse(uri)
        .ok()
        .filter(|url| url.query().is_none() && url.fragment().is_none())
        .and_then(|url| url.to_file_path().ok())
        .ok_or_else(|| "expected a local file URI".into())
}

fn saved_destination(info_hash: &str, state_dir: Option<PathBuf>) -> Option<PathBuf> {
    configured_state_dir(state_dir)
        .ok()
        .and_then(|dir| {
            state::load(&StatePaths::new(&dir, info_hash).json)
                .ok()
                .flatten()
        })
        .filter(|state| {
            state.version == STATE_VERSION
                && state.info_hash == info_hash
                && config::valid_desktop_destination(&state.destination)
        })
        .map(|state| state.destination)
}

fn absolute_destination(dest: PathBuf) -> Result<PathBuf, String> {
    if config::valid_desktop_destination(&dest) {
        Ok(dest)
    } else {
        Err("choose an absolute output directory on the download target".into())
    }
}

fn visible_text(text: &str) -> String {
    text.chars()
        .filter_map(|character| match character {
            space if space.is_whitespace() => Some(' '),
            control if control.is_control() => None,
            '\u{061c}'
            | '\u{200e}'..='\u{200f}'
            | '\u{202a}'..='\u{202e}'
            | '\u{2066}'..='\u{2069}' => None,
            printable => Some(printable),
        })
        .collect()
}

fn escape_markup(text: &str) -> String {
    text.replace('&', "&amp;")
        .replace('<', "&lt;")
        .replace('>', "&gt;")
}

pub fn notify(message: &str) {
    let result = Command::new("notify-send")
        .args(["-a", "Tessera", "--", "Tessera"])
        .arg(escape_markup(&visible_text(message)))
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

pub fn install(magnet: bool) -> Result<ExitCode, String> {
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
    let binary = env::current_exe().map_err(|e| e.to_string())?;
    let exec = binary
        .to_str()
        .filter(|p| !p.contains(['\r', '\n', '%', '"', '`', '$', '\\']))
        .ok_or("install tessera at a simple UTF-8 path before installing the desktop entry")?;
    fs::create_dir_all(&dir).map_err(|e| format!("{}: {e}", dir.display()))?;
    let torrent_entry = write_entry(
        &dir,
        exec,
        "tessera.desktop",
        "%f",
        "application/x-bittorrent",
    )?;
    let magnet_entry = magnet
        .then(|| {
            write_entry(
                &dir,
                exec,
                "tessera-magnet.desktop",
                "%u",
                "x-scheme-handler/magnet",
            )
        })
        .transpose()?;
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
        torrent_entry.display()
    );
    if let Some(path) = magnet_entry {
        println!(
            "Installed {}. Choose Tessera as the magnet handler in your desktop settings or run xdg-mime default tessera-magnet.desktop x-scheme-handler/magnet.",
            path.display()
        );
    }
    Ok(ExitCode::SUCCESS)
}

fn write_entry(
    dir: &Path,
    exec: &str,
    filename: &str,
    field_code: &str,
    mime: &str,
) -> Result<PathBuf, String> {
    let path = dir.join(filename);
    let entry = format!(
        "[Desktop Entry]\nType=Application\nName=Tessera\nExec=\"{exec}\" open -- {field_code}\nTerminal=true\nNoDisplay=true\nMimeType={mime};\n"
    );
    fs::write(&path, entry).map_err(|e| format!("{}: {e}", path.display()))?;
    Ok(path)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn desktop_file_uris_decode_local_paths_only() {
        assert_eq!(
            local_source("file://localhost/tmp/a%20b%23c.torrent".into()).unwrap(),
            Path::new("/tmp/a b#c.torrent")
        );
        assert!(local_source("file://remote/tmp/a.torrent".into()).is_err());
        assert!(local_source("file:///tmp/a.torrent#fragment".into()).is_err());
        assert_eq!(
            local_source("magnet:?dn=sample".into()).unwrap(),
            Path::new("magnet:?dn=sample")
        );
    }

    #[test]
    fn messages_render_untrusted_text_without_interpreting_markup() {
        assert_eq!(
            escape_markup(&visible_text("2 < 5 &\n\u{202e}\x1b>")),
            "2 &lt; 5 &amp; &gt;"
        );
    }
}
