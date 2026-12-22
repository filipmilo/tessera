use std::{
    io::{self, BufRead, IsTerminal, Write},
    path::{Path, PathBuf},
};

use super::visible_text;
use crate::config;

pub(super) fn available() -> bool {
    io::stdin().is_terminal() && io::stderr().is_terminal()
}

pub(super) fn choose(
    name: &str,
    host: Option<&str>,
    presets: &[(String, PathBuf)],
    saved: Option<&Path>,
) -> Result<Option<PathBuf>, String> {
    if !available() {
        return Err(
            "choosing a download folder requires a terminal. Pass --dest to select a folder".into(),
        );
    }
    let default = if let Some(path) = saved {
        Some(("Reuse saved folder", path.to_owned()))
    } else if host.is_none() {
        config::destination(false)
            .ok()
            .filter(|path| config::valid_desktop_destination(path))
            .map(|path| ("Use configured folder", path))
    } else {
        None
    };
    prompt(
        &mut io::stdin().lock(),
        &mut io::stderr().lock(),
        name,
        host,
        presets,
        default,
    )
    .map_err(|error| format!("cannot use the destination prompt: {error}"))
}

fn prompt(
    input: &mut impl BufRead,
    output: &mut impl Write,
    name: &str,
    host: Option<&str>,
    presets: &[(String, PathBuf)],
    default: Option<(&str, PathBuf)>,
) -> io::Result<Option<PathBuf>> {
    let name: String = visible_text(name).chars().take(200).collect();
    let name = match name.trim() {
        "" => "Unnamed torrent",
        name => name,
    };
    let target = host.map_or_else(
        || "this computer".into(),
        |host| format!("SSH {}", visible_text(host)),
    );
    writeln!(output, "Tessera · Choose a download folder")?;
    writeln!(output, "  Download  {name}")?;
    writeln!(output, "  Target    {target}\n")?;
    for (index, (label, path)) in presets.iter().enumerate() {
        let label = visible_text(label);
        let path = visible_text(&path.to_string_lossy());
        writeln!(output, "  {}) {label} — {path}", index + 1)?;
    }
    if let Some((label, path)) = &default {
        let path = visible_text(&path.to_string_lossy());
        writeln!(output, "  Enter) {label} — {path}")?;
    }

    let instructions = if presets.is_empty() {
        "Enter an absolute path or q to cancel."
    } else {
        "Enter an absolute path, a choice number, or q to cancel."
    };
    writeln!(output, "{instructions}")?;
    let mut line = String::new();
    loop {
        write!(output, "Folder > ")?;
        output.flush()?;
        line.clear();
        let choice = match input.read_line(&mut line) {
            Ok(0) => break,
            Ok(_) => line.trim(),
            Err(error) if error.kind() == io::ErrorKind::Interrupted => break,
            Err(error) => return Err(error),
        };
        if choice.eq_ignore_ascii_case("q") {
            break;
        }
        if choice.is_empty()
            && let Some((_, path)) = default
        {
            return Ok(Some(path));
        }
        if let Some((_, path)) = choice
            .parse::<usize>()
            .ok()
            .and_then(|number| number.checked_sub(1))
            .and_then(|index| presets.get(index))
        {
            return Ok(Some(path.clone()));
        }
        let path = Path::new(line.trim_end_matches(['\r', '\n']));
        if config::valid_desktop_destination(path) {
            return Ok(Some(path.to_owned()));
        }
        writeln!(output, "Invalid folder choice. {instructions}")?;
    }
    writeln!(output, "\nDownload canceled.")?;
    Ok(None)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn retries_invalid_choices_and_preserves_custom_path_spaces() {
        let mut output = Vec::new();
        let result = prompt(
            &mut &b"5\nrelative\n/srv/my folder \r\n"[..],
            &mut output,
            "Sample",
            Some("seedbox"),
            &[("Movies".into(), "/srv/Movies".into())],
            None,
        )
        .unwrap();
        assert_eq!(result.as_deref(), Some(Path::new("/srv/my folder ")));
        let output = String::from_utf8(output).unwrap();
        assert!(output.contains("Target    SSH seedbox"));
        assert!(output.contains("1) Movies — /srv/Movies"));
        assert_eq!(output.matches("Invalid folder choice.").count(), 2);
    }

    #[test]
    fn renders_safe_text_without_changing_selected_preset() {
        let path = PathBuf::from("/srv/\x1b\nMovies");
        let mut output = Vec::new();
        let result = prompt(
            &mut &b"1\n"[..],
            &mut output,
            "Sam\u{202e}ple\tVideo\x1b",
            None,
            &[("Mov\u{200e}ies".into(), path.clone())],
            None,
        )
        .unwrap();
        assert_eq!(result, Some(path));
        let output = String::from_utf8(output).unwrap();
        assert!(output.contains("Download  Sample Video"));
        assert!(output.contains("1) Movies — /srv/ Movies"));
        assert!(!output.contains(['\x1b', '\u{202e}', '\u{200e}']));
    }

    #[test]
    fn enter_accepts_default_and_quit_or_eof_cancels() {
        for (input, expected) in [
            ("\n", Some(PathBuf::from("/downloads"))),
            ("q\n", None),
            ("", None),
        ] {
            let mut output = Vec::new();
            let result = prompt(
                &mut input.as_bytes(),
                &mut output,
                "Sample",
                None,
                &[],
                Some(("Use configured folder", "/downloads".into())),
            )
            .unwrap();
            assert_eq!(result, expected);
            let output = String::from_utf8(output).unwrap();
            assert!(output.contains("Enter) Use configured folder — /downloads"));
            assert_eq!(output.contains("Download canceled."), expected.is_none());
        }
    }
}
