use serde::Deserialize;
use serde_json::{Map, Value};
use std::{
    collections::HashSet,
    env, fs,
    path::{Path, PathBuf},
};

#[derive(Debug, PartialEq, Eq)]
pub struct DesktopTarget {
    pub name: String,
    pub host: Option<String>,
    pub destinations: Vec<(String, PathBuf)>,
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct TargetSettings {
    name: String,
    host: Option<String>,
    #[serde(default)]
    destinations: Vec<DestinationSettings>,
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct DestinationSettings {
    name: String,
    path: String,
}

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

pub fn desktop_targets() -> Result<Option<Vec<DesktopTarget>>, String> {
    settings()?
        .get("targets")
        .map(parse_targets)
        .transpose()
        .map_err(|error| format!("{}: {error}", config_name()))
}

pub fn desktop_target(host: Option<&str>) -> Result<DesktopTarget, String> {
    resolve_desktop_target(&settings()?, host)
        .map_err(|error| format!("{}: {error}", config_name()))
}

fn resolve_desktop_target(
    settings: &Map<String, Value>,
    host: Option<&str>,
) -> Result<DesktopTarget, String> {
    let mut target = DesktopTarget {
        name: if host.is_some() {
            "SSH".into()
        } else {
            "This computer".into()
        },
        host: host.map(str::to_owned),
        destinations: Vec::new(),
    };
    if let Some(configured) = settings.get("targets") {
        return Ok(parse_targets(configured)?
            .into_iter()
            .find(|candidate| candidate.host.as_deref() == host)
            .unwrap_or(target));
    }

    let matches_legacy_target = match settings.get("host") {
        Some(Value::String(configured)) => host == Some(configured.as_str()),
        Some(_) => false,
        None => host.is_none(),
    };
    if matches_legacy_target && let Some(destinations) = settings.get("destinations") {
        target.destinations = parse_destinations(destinations)?;
    }
    Ok(target)
}

fn parse_targets(value: &Value) -> Result<Vec<DesktopTarget>, String> {
    let targets = Vec::<TargetSettings>::deserialize(value)
        .map_err(|error| format!("invalid targets: {error}"))?;
    if targets.is_empty() {
        return Err("targets must contain at least one download target".into());
    }

    let mut hosts = HashSet::new();
    targets
        .into_iter()
        .map(|target| {
            let TargetSettings {
                name,
                host,
                destinations,
            } = target;
            if !valid_name(&name) {
                return Err("target names must contain printable text".into());
            }
            if host.as_deref().is_some_and(|host| !valid_host(host)) {
                return Err(format!(
                    "target {name:?} must use an SSH host alias or [user@]hostname"
                ));
            }
            if !hosts.insert(host.clone()) {
                return Err(match host {
                    Some(host) => format!("more than one target uses SSH host {host:?}"),
                    None => "more than one target is configured for this computer".into(),
                });
            }

            let mut names = HashSet::new();
            let destinations = destinations
                .iter()
                .map(|destination| {
                    let DestinationSettings { name, path } = destination;
                    if !names.insert(name) {
                        return Err(format!("duplicate destination name {name:?}"));
                    }
                    named_destination(name, Some(path))
                })
                .collect::<Result<_, _>>()
                .map_err(|error| format!("target {name:?}: {error}"))?;
            Ok(DesktopTarget {
                name,
                host,
                destinations,
            })
        })
        .collect()
}

fn parse_destinations(value: &Value) -> Result<Vec<(String, PathBuf)>, String> {
    let destinations = value
        .as_object()
        .ok_or("destinations must map names to absolute paths on the download target")?;
    let mut entries = destinations
        .iter()
        .map(|(name, value)| named_destination(name, value.as_str()))
        .collect::<Result<Vec<_>, String>>()?;
    entries.sort_unstable_by(|(left, _), (right, _)| left.cmp(right));
    Ok(entries)
}

fn valid_name(name: &str) -> bool {
    !name.trim().is_empty() && !name.chars().any(char::is_control)
}

fn named_destination(name: &str, path: Option<&str>) -> Result<(String, PathBuf), String> {
    if !valid_name(name) {
        return Err("destination names must contain printable text".into());
    }
    let path = path
        .map(PathBuf::from)
        .filter(|path| valid_desktop_destination(path))
        .ok_or_else(|| format!("destination {name:?} must be an absolute path"))?;
    Ok((name.to_owned(), path))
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

    #[test]
    fn targets_and_destinations_keep_config_order() {
        let settings = json!({
            "host": "legacy-host",
            "destinations": {"Legacy": "/legacy"},
            "targets": [
                {
                    "name": "Home server",
                    "host": "tessera",
                    "destinations": [
                        {"name": "Videos", "path": "/srv/video"},
                        {"name": "Archives", "path": "/srv/archive"}
                    ]
                },
                {"name": "This computer"}
            ]
        });
        let settings = settings.as_object().unwrap();
        let targets = parse_targets(&settings["targets"]).unwrap();
        assert_eq!(
            targets,
            [
                DesktopTarget {
                    name: "Home server".into(),
                    host: Some("tessera".into()),
                    destinations: vec![
                        ("Videos".into(), "/srv/video".into()),
                        ("Archives".into(), "/srv/archive".into())
                    ],
                },
                DesktopTarget {
                    name: "This computer".into(),
                    host: None,
                    destinations: Vec::new(),
                }
            ]
        );
        assert_eq!(
            resolve_desktop_target(settings, Some("tessera")).unwrap(),
            targets[0]
        );
        assert_eq!(resolve_desktop_target(settings, None).unwrap(), targets[1]);
        for host in ["legacy-host", "unknown"] {
            let target = resolve_desktop_target(settings, Some(host)).unwrap();
            assert_eq!(target.host.as_deref(), Some(host));
            assert!(target.destinations.is_empty());
        }
    }

    #[test]
    fn invalid_target_settings_are_errors() {
        for invalid in [
            json!([]),
            json!({"Home server": "tessera"}),
            json!([{"host": "tessera"}]),
            json!([{"name": " "}]),
            json!([{"name": "Home server", "host": "-invalid"}]),
            json!([{"name": "Home server", "hots": "tessera"}]),
            json!([{"name": "Local"}, {"name": "This computer"}]),
            json!([{"name": "A", "host": "tessera"}, {"name": "B", "host": "tessera"}]),
            json!([{"name": "Local", "destinations": {"Downloads": "/downloads"}}]),
            json!([{"name": "Local", "destinations": [{"name": "Movies", "path": "movies"}]}]),
            json!([{"name": "Local", "destinations": [
                {"name": "Movies", "path": "/movies"},
                {"name": "Movies", "path": "/more-movies"}
            ]}]),
        ] {
            assert!(parse_targets(&invalid).is_err(), "{invalid}");
        }
    }

    #[test]
    fn legacy_destinations_are_only_offered_on_the_configured_target() {
        let mut settings = json!({
            "host": "tessera",
            "dest": "~/Downloads",
            "destinations": {"Videos": "/srv/video", "Archives": "/srv/archive"}
        });
        let settings = settings.as_object_mut().unwrap();
        let expected = [
            ("Archives".into(), "/srv/archive".into()),
            ("Videos".into(), "/srv/video".into()),
        ];
        assert_eq!(
            resolve_desktop_target(settings, Some("tessera"))
                .unwrap()
                .destinations,
            expected
        );
        for other in [None, Some("elsewhere")] {
            assert!(
                resolve_desktop_target(settings, other)
                    .unwrap()
                    .destinations
                    .is_empty()
            );
        }
        settings.remove("host");
        assert_eq!(
            resolve_desktop_target(settings, None).unwrap().destinations,
            expected
        );
    }
}
