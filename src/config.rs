use serde_json::{Map, Value};
use std::{env, fs, path::PathBuf};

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

fn setting(key: &str) -> Result<Option<String>, String> {
    let Some(path) = path() else { return Ok(None) };
    let invalid = |error: String| format!("{}: {error}", path.display());
    let bytes = match fs::read(&path) {
        Ok(bytes) => bytes,
        Err(error) if error.kind() == std::io::ErrorKind::NotFound => return Ok(None),
        Err(error) => return Err(invalid(error.to_string())),
    };
    let config: Map<String, Value> =
        serde_json::from_slice(&bytes).map_err(|e| invalid(e.to_string()))?;
    config
        .get(key)
        .map(|value| {
            value
                .as_str()
                .map(str::to_owned)
                .ok_or_else(|| invalid(format!("{key} must be a string")))
        })
        .transpose()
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
