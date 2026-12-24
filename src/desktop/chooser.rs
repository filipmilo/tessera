use std::{
    io::{self, BufRead, IsTerminal, Write},
    path::{Path, PathBuf},
};

use crate::config::{DesktopTarget, valid_desktop_destination};
use crate::display::visible_text;

const REOPEN_NOTE: &str = "Reopened downloads keep their saved folder.";

pub(super) fn available() -> bool {
    io::stdin().is_terminal() && io::stderr().is_terminal()
}

pub(super) fn choose_target(
    name: &str,
    targets: Vec<DesktopTarget>,
) -> Result<Option<DesktopTarget>, String> {
    let choice = target_prompt(
        &mut io::stdin().lock(),
        &mut io::stderr().lock(),
        name,
        &targets,
    )
    .map_err(|error| format!("cannot use the download target prompt: {error}"))?;
    Ok(choice.and_then(|index| targets.into_iter().nth(index)))
}

pub(super) fn target_label(target: &DesktopTarget) -> String {
    match target.host.as_deref() {
        Some(host) => format!("{} ({host})", target.name),
        None => target.name.clone(),
    }
}

pub(super) fn choose_folder(
    name: &str,
    target: &str,
    presets: &[(String, PathBuf)],
    default: Option<(&str, PathBuf)>,
    show_reopen_note: bool,
) -> Result<Option<PathBuf>, String> {
    if !available() {
        return Err(
            "choosing a download folder requires a terminal. Pass --dest to select a folder".into(),
        );
    }
    folder_prompt(
        &mut io::stdin().lock(),
        &mut io::stderr().lock(),
        name,
        target,
        presets,
        default,
        show_reopen_note,
    )
    .map_err(|error| format!("cannot use the destination prompt: {error}"))
}

fn torrent_name(name: &str) -> String {
    let name: String = visible_text(name).chars().take(200).collect();
    match name.trim() {
        "" => "Unnamed torrent".into(),
        name => name.into(),
    }
}

fn target_prompt(
    input: &mut impl BufRead,
    output: &mut impl Write,
    name: &str,
    targets: &[DesktopTarget],
) -> io::Result<Option<usize>> {
    writeln!(output, "Tessera - Choose a download target")?;
    writeln!(output, "  Download  {}\n", torrent_name(name))?;
    for (index, target) in targets.iter().enumerate() {
        writeln!(
            output,
            "  {}) {}",
            index + 1,
            visible_text(&target_label(target))
        )?;
    }

    let instructions = "Enter a choice number or q to cancel.";
    writeln!(output, "{REOPEN_NOTE}")?;
    writeln!(output, "{instructions}")?;
    let mut line = String::new();
    while read_choice(input, output, "Target", &mut line)? {
        if let Some(index) = choice_index(&line).filter(|index| *index < targets.len()) {
            return Ok(Some(index));
        }
        writeln!(output, "Invalid target choice. {instructions}")?;
    }
    Ok(None)
}

fn folder_prompt(
    input: &mut impl BufRead,
    output: &mut impl Write,
    name: &str,
    target: &str,
    presets: &[(String, PathBuf)],
    default: Option<(&str, PathBuf)>,
    show_reopen_note: bool,
) -> io::Result<Option<PathBuf>> {
    writeln!(output, "Tessera - Choose a download folder")?;
    writeln!(output, "  Download  {}", torrent_name(name))?;
    writeln!(output, "  Target    {}\n", visible_text(target))?;
    for (index, (label, path)) in presets.iter().enumerate() {
        let label = visible_text(label);
        let path = visible_text(&path.to_string_lossy());
        writeln!(output, "  {}) {label} - {path}", index + 1)?;
    }
    writeln!(output, "  {}) Custom path", presets.len() + 1)?;
    if let Some((label, path)) = &default {
        let path = visible_text(&path.to_string_lossy());
        writeln!(output, "  Enter) {label} - {path}")?;
    }

    let instructions = "Enter a choice number, an absolute path, or q to cancel.";
    let mut line = String::new();
    if show_reopen_note {
        writeln!(output, "{REOPEN_NOTE}")?;
    }
    writeln!(output, "{instructions}")?;
    while read_choice(input, output, "Folder", &mut line)? {
        if line.trim().is_empty()
            && let Some((_, path)) = default
        {
            return Ok(Some(path));
        }
        if let Some(index) = choice_index(&line) {
            if let Some((_, path)) = presets.get(index) {
                return Ok(Some(path.clone()));
            }
            if index == presets.len() {
                return custom_path_prompt(input, output);
            }
        }
        if let Some(path) = absolute_path(&line) {
            return Ok(Some(path));
        }
        writeln!(output, "Invalid folder choice. {instructions}")?;
    }
    Ok(None)
}

fn custom_path_prompt(
    input: &mut impl BufRead,
    output: &mut impl Write,
) -> io::Result<Option<PathBuf>> {
    let instructions = "Enter an absolute path or q to cancel.";
    let mut line = String::new();
    writeln!(output, "{instructions}")?;
    while read_choice(input, output, "Path", &mut line)? {
        if let Some(path) = absolute_path(&line) {
            return Ok(Some(path));
        }
        writeln!(output, "Invalid folder choice. {instructions}")?;
    }
    Ok(None)
}

fn absolute_path(line: &str) -> Option<PathBuf> {
    let path = Path::new(line.trim_end_matches(['\r', '\n']));
    valid_desktop_destination(path).then(|| path.to_owned())
}

fn choice_index(line: &str) -> Option<usize> {
    line.trim().parse::<usize>().ok()?.checked_sub(1)
}

fn read_choice(
    input: &mut impl BufRead,
    output: &mut impl Write,
    prompt: &str,
    line: &mut String,
) -> io::Result<bool> {
    write!(output, "{prompt} > ")?;
    output.flush()?;
    line.clear();
    match input.read_line(line) {
        Ok(count) if count > 0 && !line.trim().eq_ignore_ascii_case("q") => return Ok(true),
        Ok(_) => (),
        Err(error) if error.kind() == io::ErrorKind::Interrupted => (),
        Err(error) => return Err(error),
    }
    writeln!(output, "\nDownload canceled.")?;
    Ok(false)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn target_prompt_retries_invalid_input_and_displays_sanitized_target_names() {
        let targets = [
            DesktopTarget {
                name: "This computer".into(),
                host: None,
                destinations: Vec::new(),
            },
            DesktopTarget {
                name: "Home \u{202e}server".into(),
                host: Some("seedbox".into()),
                destinations: Vec::new(),
            },
        ];
        let mut output = Vec::new();
        let result = target_prompt(
            &mut &b"0\n/srv/downloads\n2\n"[..],
            &mut output,
            "Sample",
            &targets,
        )
        .unwrap();
        assert_eq!(result, Some(1));
        let output = String::from_utf8(output).unwrap();
        assert!(output.contains("1) This computer"));
        assert!(output.contains("2) Home server (seedbox)"));
        assert_eq!(output.matches("Invalid target choice.").count(), 2);
    }

    #[test]
    fn direct_absolute_paths_preserve_spaces() {
        let mut output = Vec::new();
        let result = folder_prompt(
            &mut &b"5\nrelative\n/srv/my folder \r\n"[..],
            &mut output,
            "Sample",
            "SSH seedbox",
            &[("Movies".into(), "/srv/Movies".into())],
            None,
            false,
        )
        .unwrap();
        assert_eq!(result.as_deref(), Some(Path::new("/srv/my folder ")));
        let output = String::from_utf8(output).unwrap();
        assert!(output.contains("Target    SSH seedbox"));
        assert!(output.contains("1) Movies - /srv/Movies"));
        assert!(output.contains("2) Custom path"));
        assert_eq!(output.matches("Invalid folder choice.").count(), 2);
    }

    #[test]
    fn custom_path_number_prompts_for_an_absolute_path() {
        let mut output = Vec::new();
        let result = folder_prompt(
            &mut &b"2\nrelative\n/srv/anime\n"[..],
            &mut output,
            "Sample",
            "Home server (seedbox)",
            &[("Movies".into(), "/srv/Movies".into())],
            None,
            true,
        )
        .unwrap();
        assert_eq!(result.as_deref(), Some(Path::new("/srv/anime")));
        let output = String::from_utf8(output).unwrap();
        assert!(output.contains("Path > "));
        assert!(output.contains(REOPEN_NOTE));
        assert_eq!(output.matches("Invalid folder choice.").count(), 1);
    }

    #[test]
    fn renders_safe_text_without_changing_selected_preset() {
        let path = PathBuf::from("/srv/\x1b\nMovies");
        let mut output = Vec::new();
        let result = folder_prompt(
            &mut &b"1\n"[..],
            &mut output,
            "Sam\u{202e}ple\tVideo\x1b",
            "this computer",
            &[("Mov\u{200e}ies".into(), path.clone())],
            None,
            false,
        )
        .unwrap();
        assert_eq!(result, Some(path));
        let output = String::from_utf8(output).unwrap();
        assert!(output.contains("Download  Sample Video"));
        assert!(output.contains("1) Movies - /srv/ Movies"));
        assert!(!output.contains(['\x1b', '\u{202e}', '\u{200e}']));
    }

    #[test]
    fn enter_accepts_default() {
        let mut output = Vec::new();
        let result = folder_prompt(
            &mut &b"\n"[..],
            &mut output,
            "Sample",
            "this computer",
            &[],
            Some(("Use configured folder", "/downloads".into())),
            false,
        )
        .unwrap();
        assert_eq!(result.as_deref(), Some(Path::new("/downloads")));
        let output = String::from_utf8(output).unwrap();
        assert!(output.contains("Enter) Use configured folder - /downloads"));
    }

    #[test]
    fn quit_or_eof_cancels_at_each_prompt() {
        for input in ["q\n", ""] {
            let mut output = Vec::new();
            assert_eq!(
                target_prompt(&mut input.as_bytes(), &mut output, "Sample", &[]).unwrap(),
                None
            );
            assert_eq!(
                folder_prompt(
                    &mut input.as_bytes(),
                    &mut output,
                    "Sample",
                    "this computer",
                    &[],
                    None,
                    false,
                )
                .unwrap(),
                None
            );
            assert_eq!(
                custom_path_prompt(&mut input.as_bytes(), &mut output).unwrap(),
                None
            );
            assert_eq!(
                String::from_utf8(output)
                    .unwrap()
                    .matches("Download canceled.")
                    .count(),
                3
            );
        }
    }
}
