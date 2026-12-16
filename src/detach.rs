use std::ffi::OsString;
use std::os::unix::process::CommandExt;
use std::path::Path;
use std::process::{Command, Stdio};

use crate::cli::{APP_NAME, DownloadArgs};

pub fn detached_argv(args: &DownloadArgs, state_dir: &Path, cwd: &Path) -> Vec<OsString> {
    let state_dir = cwd.join(state_dir);
    let log_path = args.log_file.as_ref().map_or_else(
        || state_dir.join(format!("{APP_NAME}.log")),
        |path| cwd.join(path),
    );
    let mut argv = vec![
        "download".into(),
        cwd.join(&args.torrent).into_os_string(),
        "--dest".into(),
        cwd.join(&args.dest).into_os_string(),
        "--state-dir".into(),
        state_dir.into_os_string(),
        "--log-file".into(),
        log_path.into_os_string(),
        "--headless".into(),
    ];
    argv.extend(args.recheck.then(|| OsString::from("--recheck")));
    argv
}

pub fn spawn_detached(argv: Vec<OsString>) -> std::io::Result<u32> {
    Command::new(std::env::current_exe()?)
        .args(argv)
        .stdin(Stdio::null())
        .stdout(Stdio::null())
        .stderr(Stdio::null())
        .process_group(0)
        .spawn()
        .map(|child| child.id())
}

#[cfg(test)]
mod tests {
    use std::ffi::OsString;
    use std::path::Path;

    use super::detached_argv;
    use crate::cli::{APP_NAME, DownloadArgs};

    #[test]
    fn detached_argv_is_absolute_and_headless() {
        let args = DownloadArgs {
            torrent: "t.torrent".into(),
            dest: ".".into(),
            state_dir: None,
            log_file: None,
            recheck: true,
            headless: false,
            detach: true,
        };
        let argv = detached_argv(&args, Path::new("/state"), Path::new("/work"));
        assert_eq!(
            argv,
            [
                "download",
                "/work/t.torrent",
                "--dest",
                "/work/.",
                "--state-dir",
                "/state",
                "--log-file",
                &format!("/state/{APP_NAME}.log"),
                "--headless",
                "--recheck"
            ]
            .map(OsString::from)
            .to_vec()
        );
    }
}
