use serde_json::{Map, Value};
use std::{
    env, fs,
    path::{Path, PathBuf},
};

fn absolute_env(key: &str) -> Option<PathBuf> {
    env::var_os(key)
        .map(PathBuf::from)
        .filter(|path| path.is_absolute())
}

fn path() -> Option<PathBuf> {
    absolute_env("XDG_CONFIG_HOME")
        .or_else(|| absolute_env("HOME").map(|home| home.join(".config")))
        .map(|dir| dir.join("tessera/config.json"))
}

fn settings() -> Result<Map<String, Value>, String> {
    let Some(path) = path() else {
        return Ok(Map::new());
    };
    let bytes = match fs::read(&path) {
        Ok(bytes) => bytes,
        Err(error) if error.kind() == std::io::ErrorKind::NotFound => return Ok(Map::new()),
        Err(error) => return Err(format!("{}: {error}", path.display())),
    };
    serde_json::from_slice(&bytes).map_err(|error| format!("{}: {error}", path.display()))
}

fn setting(key: &str) -> Result<Option<String>, String> {
    settings()?
        .get(key)
        .map(|value| {
            value
                .as_str()
                .map(str::to_owned)
                .ok_or_else(|| format!("{}: {key} must be a string", config_name()))
        })
        .transpose()
}

pub fn valid_desktop_destination(path: &Path) -> bool {
    path.is_absolute() && path.to_str().is_some_and(|text| !text.contains('\0'))
}

pub fn named_destinations() -> Result<Vec<(String, PathBuf)>, String> {
    let Some(value) = settings()?.remove("destinations") else {
        return Ok(Vec::new());
    };
    parse_destinations(&value).map_err(|error| format!("{}: {error}", config_name()))
}

fn parse_destinations(value: &Value) -> Result<Vec<(String, PathBuf)>, String> {
    let destinations = value
        .as_object()
        .ok_or("destinations must map names to absolute paths on the download target")?;
    let mut entries = destinations
        .iter()
        .map(|(name, value)| {
            if name.trim().is_empty() || name.chars().any(char::is_control) {
                return Err("destination names must contain printable text".into());
            }
            let path = value
                .as_str()
                .map(PathBuf::from)
                .filter(|path| valid_desktop_destination(path))
                .ok_or_else(|| format!("destination {name:?} must be an absolute path"))?;
            Ok((name.clone(), path))
        })
        .collect::<Result<Vec<_>, String>>()?;
    entries.sort_unstable_by(|(left, _), (right, _)| left.cmp(right));
    Ok(entries)
}

fn valid_host(host: &str) -> bool {
    let valid = |part: &str| {
        !part.is_empty()
            && !part.starts_with('-')
            && part
                .bytes()
                .all(|b| b.is_ascii_alphanumeric() || b"._-".contains(&b))
    };
    let (user, machine) = host
        .split_once('@')
        .map_or((None, host), |(user, host)| (Some(user), host));
    user.is_none_or(valid) && (valid(machine) || machine.parse::<std::net::Ipv6Addr>().is_ok())
}

pub fn target(host: Option<String>, local: bool) -> Result<Option<String>, String> {
    if local && host.is_some() {
        return Err("choose either --local or --host".into());
    }
    if local {
        return Ok(None);
    }
    let source = if host.is_some() {
        "--host".into()
    } else {
        config_name()
    };
    let selected = match host {
        Some(host) => Some(host),
        None => setting("host")?,
    };
    match selected {
        Some(host) if !valid_host(&host) => Err(format!(
            "{source}: expected an SSH host alias or [user@]hostname"
        )),
        other => Ok(other),
    }
}

fn config_name() -> String {
    path().map_or_else(
        || "~/.config/tessera/config.json".into(),
        |p| p.display().to_string(),
    )
}

pub fn destination(desktop: bool) -> Result<PathBuf, String> {
    match setting("dest")? {
        Some(dest) if dest.starts_with('/') => Ok(dest.into()),
        Some(dest) if dest.starts_with("~/") => absolute_env("HOME")
            .map(|home| home.join(dest.trim_start_matches('~').trim_start_matches('/')))
            .ok_or_else(|| format!("{}: cannot expand dest without HOME", config_name())),
        Some(_) => Err(format!(
            "{}: dest must be absolute or start with ~/",
            config_name()
        )),
        None if desktop => Err(format!(
            "set a destination in {}, for example {{\"dest\":\"~/Downloads/Torrents\"}}",
            config_name()
        )),
        None => Ok(".".into()),
    }
}

pub fn cli_destination(explicit: Option<PathBuf>) -> Result<PathBuf, String> {
    if let Some(dest) = explicit {
        return Ok(dest);
    }
    let dest = destination(false)?;
    if let Some(parent) = dest.parent().filter(|p| !p.as_os_str().is_empty()) {
        fs::create_dir_all(parent)
            .map_err(|e| format!("cannot create parent of {}: {e}", dest.display()))?;
    }
    Ok(dest)
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;

    #[test]
    fn destination_shortcuts_use_absolute_paths_on_the_target() {
        assert_eq!(
            parse_destinations(&json!({"Shows": "/srv/TV Series", "Anime": "/media/anime"}))
                .unwrap(),
            [
                ("Anime".into(), PathBuf::from("/media/anime")),
                ("Shows".into(), PathBuf::from("/srv/TV Series")),
            ]
        );
        for invalid in [
            json!(["/srv/movies"]),
            json!({"Movies": "~/movies"}),
            json!({"Movies": 23}),
            json!({"Movies": "/srv/\0movies"}),
            json!({"": "/srv/movies"}),
            json!({"\nMovies": "/srv/movies"}),
        ] {
            assert!(parse_destinations(&invalid).is_err(), "{invalid}");
        }
    }
}
