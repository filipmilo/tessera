mod support;

use std::{
    fs,
    path::Path,
    process::{Command, Output},
    thread,
    time::{Duration, Instant},
};

fn tempdir() -> std::io::Result<tempfile::TempDir> {
    tempfile::Builder::new()
        .prefix("ts")
        .tempdir_in(fs::canonicalize("/tmp")?)
}

fn cli(home: &Path) -> Command {
    let mut cmd = Command::new(env!("CARGO_BIN_EXE_tessera"));
    cmd.current_dir(home)
        .env_clear()
        .env("HOME", home)
        .env("PATH", home)
        .env("XDG_CONFIG_HOME", "relative")
        .env("TOKIO_WORKER_THREADS", "2")
        .env("TESSERA_LISTEN_ADDRESS", "127.0.0.1");
    cmd
}

fn config(home: &Path, json: &str) {
    let dir = home.join(".config/tessera");
    fs::create_dir_all(&dir).unwrap();
    fs::write(dir.join("config.json"), json).unwrap();
}

fn success(output: Output) -> String {
    assert!(output.status.success(), "{output:?}");
    String::from_utf8(output.stdout).unwrap()
}

fn failure(output: Output) -> String {
    assert!(!output.status.success(), "{output:?}");
    String::from_utf8(output.stderr).unwrap()
}

fn fixture(home: &Path) {
    let bytes = b"d8:announce18:http://127.0.0.1/a4:infod6:lengthi4e4:name11:payload.bin12:piece lengthi4e6:pieces20:\xa1\x7c\x9a\xaa\x61\xe8\x0a\x1b\xf7\x1d\x0d\x85\x0a\xf4\xe5\xba\xa9\x80\x0b\xbdee";
    fs::write(home.join("sample file.torrent"), bytes).unwrap();
}

fn completed(home: &Path, dest: &str) {
    fs::create_dir_all(home.join(dest)).unwrap();
    fs::write(home.join(dest).join("payload.bin"), b"data").unwrap();
}

fn records(home: &Path) -> serde_json::Value {
    serde_json::from_str(&success(
        cli(home).args(["status", "--json"]).output().unwrap(),
    ))
    .unwrap()
}

#[test]
fn configuration_selects_only_needed_keys() {
    let dir = tempdir().unwrap();
    let h = dir.path();
    config(h, "{");
    assert!(failure(cli(h).arg("status").output().unwrap()).contains("config.json"));
    success(cli(h).args(["--local", "status"]).output().unwrap());
    config(h, r#"{"dest":7}"#);
    assert_eq!(records(h), serde_json::json!([]));
    for host in ["", "-V", "host name", "a@b@c", "host;echo"] {
        config(h, &format!(r#"{{"host":"{host}"}}"#));
        assert!(failure(cli(h).arg("status").output().unwrap()).contains("host"));
    }
    failure(
        cli(h)
            .args(["--host", "nas", "--local", "status"])
            .output()
            .unwrap(),
    );
}

#[test]
fn destination_works_in_worker_and_explicit_dot_wins() {
    let dir = tempdir().unwrap();
    let h = dir.path();
    fixture(h);
    completed(h, "some files");
    config(h, r#"{"dest":"~/some files"}"#);
    let args = ["download", "sample file.torrent", "--recheck"];
    success(cli(h).args(args).arg("--detach").output().unwrap());
    assert_eq!(
        records(h)[0]["destination"],
        h.join("some files").to_str().unwrap()
    );
    assert_eq!(records(h)[0]["status"], "completed");
    completed(h, ".");
    config(h, r#"{"dest":"relative"}"#);
    assert!(failure(cli(h).args(args).output().unwrap()).contains("config.json"));
    success(
        cli(h)
            .args(args)
            .args(["--dest", ".", "--state-dir", "other"])
            .output()
            .unwrap(),
    );
    assert!(
        fs::read_dir(h.join("other"))
            .unwrap()
            .any(|e| e.unwrap().path().extension().unwrap() == "json")
    );
}

#[test]
fn detached_reports_actual_path_and_target() {
    let dir = tempdir().unwrap();
    let h = dir.path();
    fixture(h);
    completed(h, ".");
    let text = success(
        cli(h)
            .args(["download", "sample file.torrent", "--recheck", "--detach"])
            .output()
            .unwrap(),
    );
    assert!(text.contains(h.to_str().unwrap()), "{text}");
    assert!(text.contains("tessera --local status 3222feb9"), "{text}");
}

fn executable(path: &Path, script: &str) {
    use std::os::unix::fs::PermissionsExt;
    fs::write(path, format!("#!/bin/sh\n{script}\n")).unwrap();
    fs::set_permissions(path, fs::Permissions::from_mode(0o755)).unwrap();
}

fn pair() -> tempfile::TempDir {
    let dir = tempdir().unwrap();
    let h = dir.path();
    let remote = h.join("server");
    fixture(h);
    completed(&remote, "server's files");
    config(h, r#"{"host":"nas","dest":"/unused"}"#);
    config(&remote, r#"{"host":"another","dest":"~/server's files"}"#);
    std::os::unix::fs::symlink(env!("CARGO_BIN_EXE_tessera"), h.join("tessera")).unwrap();
    executable(
        &h.join("ssh"),
        r#"
while [ "$1" != nas ]; do
  [ "$#" -gt 1 ] || exit 42
  shift
done
shift
export HOME="$HOME/server"
cd "$HOME" || exit 1
exec /bin/sh -c "$*"
"#,
    );
    dir
}

#[test]
fn remote_detached_uses_remote_home_and_preserves_metadata() {
    let dir = pair();
    let h = dir.path();
    let output = success(
        cli(h)
            .args(["download", "sample file.torrent", "--detach", "--recheck"])
            .output()
            .unwrap(),
    );
    assert!(output.contains("--host nas status 3222feb9"), "{output}");
    let state = records(h);
    assert_eq!(state[0]["status"], "completed");
    assert_eq!(
        state[0]["destination"],
        h.join("server/server's files").to_str().unwrap()
    );
    let hash = state[0]["info_hash"].as_str().unwrap();
    assert_eq!(
        fs::read(h.join("sample file.torrent")).unwrap(),
        fs::read(h.join(format!("server/.local/state/tessera/{hash}.torrent"))).unwrap()
    );
    assert!(!h.join(".local").exists());
    let output = success(
        cli(h)
            .args(["--local", "status", "--json"])
            .output()
            .unwrap(),
    );
    assert_eq!(output.trim(), "[]");
}

#[test]
fn remote_headless_forwards_output_and_attach_keeps_quoted_queries() {
    let dir = pair();
    let h = dir.path();
    let text = success(
        cli(h)
            .args(["download", "sample file.torrent", "--headless", "--recheck"])
            .output()
            .unwrap(),
    );
    assert!(text.contains("Download completed"), "{text}");
    assert!(
        text.contains(
            h.join("server/server's files/payload.bin")
                .to_str()
                .unwrap()
        ),
        "{text}"
    );
    let error = failure(
        cli(h)
            .args(["attach", "can't match", "--state-dir", "one's state"])
            .output()
            .unwrap(),
    );
    assert!(error.contains("no running download"), "{error}");
    assert!(h.join("server/one's state").exists());
}

#[test]
fn remote_errors_never_fall_back() {
    let dir = pair();
    let h = dir.path();
    for (script, expected) in [
        ("exit 127", "tessera"),
        ("exit 255", "unconfirmed"),
        ("exit 0", "unconfirmed"),
    ] {
        executable(&h.join("ssh"), script);
        let message = failure(
            cli(h)
                .args(["download", "sample file.torrent", "--detach"])
                .output()
                .unwrap(),
        );
        assert!(
            message.contains(expected) && message.contains("nas"),
            "{message}"
        );
    }
    assert!(!h.join(".local").exists());
}

#[test]
fn remote_invalid_frames_are_rejected_before_launch() {
    use std::io::Write;
    use std::process::Stdio;
    let dir = tempdir().unwrap();
    for (bytes, expected) in [
        (vec![0, 0, 0, 1], "header"),
        (vec![1, 0, 0, 0], "large"),
        (
            [&[0, 0, 0, 13][..], br#"{"version":2}"#].concat(),
            "version",
        ),
    ] {
        let mut child = cli(dir.path())
            .arg("receive")
            .stdin(Stdio::piped())
            .stderr(Stdio::piped())
            .spawn()
            .unwrap();
        child.stdin.take().unwrap().write_all(&bytes).unwrap();
        let message = failure(child.wait_with_output().unwrap());
        assert!(message.contains(expected), "{message}");
    }
}

fn open(home: &Path) -> Output {
    cli(home)
        .args(["open", "--", "sample file.torrent"])
        .output()
        .unwrap()
}

#[test]
fn desktop_requires_destination_and_protects_occupied_output() {
    let dir = tempdir().unwrap();
    let h = dir.path();
    fixture(h);
    executable(&h.join("notify-send"), r#"echo "$*" >> "$HOME/notices""#);
    assert!(failure(open(h)).contains("config.json"));
    assert!(!h.join("payload.bin").exists());
    config(h, r#"{"dest":"~/out"}"#);
    fs::create_dir(h.join("out")).unwrap();
    fs::write(h.join("out/payload.bin"), b"unrelated").unwrap();
    assert!(failure(open(h)).contains("occupied"));
    assert_eq!(fs::read(h.join("out/payload.bin")).unwrap(), b"unrelated");
    assert!(
        fs::read_to_string(h.join("notices"))
            .unwrap()
            .contains("occupied")
    );
}

#[test]
fn desktop_reopen_waits_for_a_finishing_launch_to_let_go() {
    let dir = tempdir().unwrap();
    let h = dir.path();
    fixture(h);
    completed(h, "out");
    success(
        cli(h)
            .args([
                "download",
                "sample file.torrent",
                "--headless",
                "--recheck",
                "--dest",
                "out",
            ])
            .output()
            .unwrap(),
    );
    let lock = fs::File::open(h.join(format!(".local/state/tessera/{HASH}.lock"))).unwrap();
    lock.try_lock().unwrap();
    let finishing = std::thread::spawn(move || {
        std::thread::sleep(std::time::Duration::from_millis(600));
        drop(lock);
    });

    let text = success(open(h));

    assert!(text.contains("Already downloaded"), "{text}");
    finishing.join().unwrap();
}

#[test]
fn desktop_remote_reopens_on_server_and_reports_here() {
    let dir = pair();
    let h = dir.path();
    executable(&h.join("notify-send"), r#"echo "$*" >> "$HOME/notices""#);
    success(
        cli(h)
            .args(["download", "sample file.torrent", "--headless", "--recheck"])
            .output()
            .unwrap(),
    );
    config(&h.join("server"), r#"{"dest":"~/new"}"#);
    assert!(success(open(h)).contains("Already downloaded"));
    let notices = fs::read_to_string(h.join("notices")).unwrap();
    assert!(
        notices.contains("nas") && notices.contains("Already downloaded"),
        "{notices}"
    );
    assert!(!h.join("server/notices").exists());
    assert!(!h.join("server/new").exists());
    let lock_path = h.join(format!("server/.local/state/tessera/{HASH}.lock"));
    let deadline = Instant::now() + Duration::from_secs(20);
    while !support::worker_has_exited(&lock_path) {
        assert!(
            Instant::now() < deadline,
            "worker did not exit: {lock_path:?}"
        );
        thread::sleep(Duration::from_millis(20));
    }
    fs::rename(h.join("server/server's files"), h.join("moved")).unwrap();
    assert!(failure(open(h)).contains("server's files"));
    assert!(!h.join("server/new").exists());
    assert!(!h.join("server/server's files").exists());
}

fn silent_tracker(h: &Path) -> std::net::TcpListener {
    let listener = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
    let url = format!("http://{}/a", listener.local_addr().unwrap());
    let file = h.join("sample file.torrent");
    let bytes = fs::read(&file).unwrap();
    fs::write(
        file,
        [
            format!("d8:announce{}:{url}", url.len()).as_bytes(),
            &bytes[32..],
        ]
        .concat(),
    )
    .unwrap();
    listener
}

#[test]
fn remote_stop_uses_the_requested_state_directory_and_hash_prefix() {
    let dir = pair();
    let h = dir.path();
    let _listener = silent_tracker(h);
    success(
        cli(h)
            .args([
                "download",
                "sample file.torrent",
                "--detach",
                "--dest",
                "out",
                "--state-dir",
                "custom",
            ])
            .output()
            .unwrap(),
    );
    success(
        cli(h)
            .args(["stop", &HASH[..8], "--state-dir", "custom"])
            .output()
            .unwrap(),
    );
    let state = fs::read(h.join(format!("server/custom/{HASH}.json"))).unwrap();
    assert_eq!(
        serde_json::from_slice::<serde_json::Value>(&state).unwrap()["status"],
        "stopped"
    );
}

#[test]
fn stop_requires_a_match_and_preserves_the_partial_file() {
    let dir = tempdir().unwrap();
    let h = dir.path();
    fixture(h);
    let _listener = silent_tracker(h);
    success(
        cli(h)
            .args([
                "download",
                "sample file.torrent",
                "--detach",
                "--dest",
                "out",
            ])
            .output()
            .unwrap(),
    );
    failure(cli(h).args(["stop", ""]).output().unwrap());
    failure(cli(h).args(["stop", "other"]).output().unwrap());
    assert_eq!(records(h)[0]["status"], "downloading");
    assert!(success(cli(h).args(["stop", "PAYLO"]).output().unwrap()).contains("stopped"));
    assert_eq!(records(h)[0]["status"], "stopped");
    assert!(h.join("out/payload.bin").exists());
    failure(cli(h).args(["stop", "PAYLO"]).output().unwrap());
}

#[test]
fn desktop_local_starts_exclusively_and_reports_active() {
    let dir = tempdir().unwrap();
    let h = dir.path();
    fixture(h);
    config(h, r#"{"dest":"~/new/nested"}"#);
    let listener = silent_tracker(h);
    let text = success(open(h));
    assert!(text.contains("Downloading"), "{text}");
    assert_eq!(
        fs::metadata(h.join("new/nested/payload.bin"))
            .unwrap()
            .len(),
        4
    );
    assert!(success(open(h)).contains("Already downloading"));
    assert_eq!(records(h).as_array().unwrap().len(), 1);
    drop(listener);
    assert!(success(cli(h).args(["stop", "PAYLO"]).output().unwrap()).contains("stopped"));
    assert_eq!(records(h)[0]["status"], "stopped");
}

#[test]
fn desktop_installs_terminal_handlers_with_the_requested_mime_types() {
    let dir = tempdir().unwrap();
    let h = dir.path();
    let install = || {
        let mut command = cli(h);
        command.arg("install-desktop").env("XDG_DATA_HOME", h);
        command
    };
    let applications = h.join("applications");
    let torrent_entry = applications.join("tessera.desktop");
    let magnet_entry = applications.join("tessera-magnet.desktop");

    success(install().output().unwrap());
    assert!(torrent_entry.is_file());
    assert!(!magnet_entry.exists());

    success(install().arg("--magnet").output().unwrap());
    let binary = fs::canonicalize(env!("CARGO_BIN_EXE_tessera")).unwrap();
    for (file, field_code, mime_type) in [
        (torrent_entry, "%f", "application/x-bittorrent"),
        (magnet_entry, "%u", "x-scheme-handler/magnet"),
    ] {
        let entry = fs::read_to_string(&file).unwrap();
        let exec = format!("Exec=\"{}\" open -- {field_code}", binary.display());
        assert!(entry.lines().any(|line| line == exec), "{entry}");
        assert!(entry.lines().any(|line| line == "Terminal=true"), "{entry}");
        assert!(
            entry
                .lines()
                .any(|line| line == format!("MimeType={mime_type};")),
            "{entry}"
        );
        if let Ok(output) = Command::new("desktop-file-validate").arg(&file).output() {
            success(output);
        }
    }
}

const HASH: &str = "3222feb9fd2faf7a5c0cb9fd9b1f21b6e83b0770";

#[test]
fn desktop_reopen_does_not_resize_replacement() {
    let dir = tempdir().unwrap();
    let h = dir.path();
    fixture(h);
    completed(h, ".");
    success(
        cli(h)
            .args(["download", "sample file.torrent", "--headless", "--recheck"])
            .output()
            .unwrap(),
    );
    fs::write(h.join("payload.bin"), b"unrelated replacement").unwrap();
    let output = open(h);
    assert_eq!(
        fs::read(h.join("payload.bin")).unwrap(),
        b"unrelated replacement"
    );
    failure(output);
}

#[test]
fn desktop_failed_startup_leaves_destination_available() {
    let dir = tempdir().unwrap();
    let h = dir.path();
    fixture(h);
    config(h, r#"{"dest":"~/out"}"#);
    fs::create_dir_all(h.join(format!(".local/state/tessera/{HASH}.torrent"))).unwrap();
    assert!(failure(open(h)).contains("cache metainfo"));
    assert!(!h.join("out/payload.bin").exists());
}

#[test]
fn desktop_locked_without_a_published_job_does_not_claim_success() {
    let dir = tempdir().unwrap();
    let h = dir.path();
    fixture(h);
    let state = h.join(".local/state/tessera");
    fs::create_dir_all(&state).unwrap();
    let lock = fs::File::create(state.join(format!("{HASH}.lock"))).unwrap();
    lock.lock().unwrap();
    assert!(failure(open(h)).contains("in progress"));
}

#[test]
fn remote_desktop_surfaces_ssh_diagnostic() {
    let dir = pair();
    let h = dir.path();
    executable(&h.join("notify-send"), r#"echo "$*" >> "$HOME/notices""#);
    executable(
        &h.join("ssh"),
        "echo 'Permission denied (publickey)' >&2; exit 255",
    );
    failure(open(h));
    assert!(
        fs::read_to_string(h.join("notices"))
            .unwrap()
            .contains("Permission denied")
    );
}

#[test]
fn detached_nested_destination_and_absolute_tip() {
    let dir = tempdir().unwrap();
    let h = dir.path();
    fixture(h);
    config(h, r#"{"dest":"~/a/b/c"}"#);
    let text = success(
        cli(h)
            .args([
                "download",
                "sample file.torrent",
                "--detach",
                "--state-dir",
                "other",
            ])
            .output()
            .unwrap(),
    );
    assert!(text.contains(h.join("other").to_str().unwrap()), "{text}");
    assert!(h.join("a/b/c/payload.bin").is_file());
    success(
        cli(h)
            .args(["stop", "PAYLO", "--state-dir", "other"])
            .output()
            .unwrap(),
    );
}

#[test]
fn desktop_refuses_an_existing_multifile_directory() {
    let dir = tempdir().unwrap();
    let h = dir.path();
    config(h, r#"{"dest":"~/out"}"#);
    fs::create_dir_all(h.join("out/root")).unwrap();
    fs::write(h.join("sample file.torrent"),b"d8:announce18:http://127.0.0.1/a4:infod5:filesld6:lengthi4e4:pathl1:aeee4:name4:root12:piece lengthi4e6:pieces20:xxxxxxxxxxxxxxxxxxxxee").unwrap();
    assert!(failure(open(h)).contains("occupied"));
    assert!(!h.join("out/root/a").exists());
}

#[test]
fn configuration_rejects_split_target_flags() {
    let dir = tempdir().unwrap();
    let output = cli(dir.path())
        .args(["--host", "nas", "status", "--local"])
        .output()
        .unwrap();
    failure(output);
    assert!(!dir.path().join(".local").exists());
}

#[test]
fn remote_rejects_truncated_and_oversize_payloads() {
    use std::io::Write;
    use std::process::Stdio;
    let dir = tempdir().unwrap();
    let h = dir.path();
    for (length, expected) in [(20, "truncated torrent"), (67108865, "too large")] {
        let header=serde_json::json!({"version":1,"length":length,"action":{"Download":{"dest":null,"state_dir":null,"log_file":null,"recheck":false,"headless":false,"detach":true,"origin":"Cli"}}}).to_string();
        let mut child = cli(h)
            .arg("receive")
            .env("TMPDIR", h)
            .stdin(Stdio::piped())
            .stderr(Stdio::piped())
            .spawn()
            .unwrap();
        let input = [
            &(header.len() as u32).to_be_bytes()[..],
            header.as_bytes(),
            b"short",
        ]
        .concat();
        child.stdin.take().unwrap().write_all(&input).unwrap();
        let message = failure(child.wait_with_output().unwrap());
        assert!(message.contains(expected), "{message}");
        assert_eq!(fs::read_dir(h).unwrap().count(), 0);
    }
}

#[test]
fn configuration_explicit_host_beats_xdg_default() {
    let dir = pair();
    let h = dir.path();
    config(h, r#"{"host":"bad host"}"#);
    let xdg = h.join("xdg");
    fs::create_dir_all(xdg.join("tessera")).unwrap();
    fs::write(xdg.join("tessera/config.json"), r#"{"host":"other"}"#).unwrap();
    success(
        cli(h)
            .env("XDG_CONFIG_HOME", &xdg)
            .args(["status", "--host", "nas", "--json"])
            .output()
            .unwrap(),
    );
    assert!(h.join("server/.local/state/tessera").exists());
    assert!(!h.join(".local").exists());
}

#[test]
fn desktop_reopen_rejects_a_same_size_replacement_with_an_old_timestamp() {
    let dir = tempdir().unwrap();
    let h = dir.path();
    fixture(h);
    completed(h, ".");
    success(
        cli(h)
            .args(["download", "sample file.torrent", "--headless", "--recheck"])
            .output()
            .unwrap(),
    );
    let path = h.join("payload.bin");
    fs::rename(&path, h.join("archived")).unwrap();
    fs::write(&path, b"mine").unwrap();
    fs::File::open(&path)
        .unwrap()
        .set_modified(std::time::UNIX_EPOCH)
        .unwrap();
    let before = records(h);
    assert!(failure(open(h)).contains("replaced"));
    assert_eq!(records(h), before);
    assert_eq!(fs::read(path).unwrap(), b"mine");
}

#[test]
fn desktop_first_checkpoint_failure_releases_only_its_new_output() {
    let dir = tempdir().unwrap();
    let h = dir.path();
    fixture(h);
    config(h, r#"{"dest":"~/out"}"#);
    let state = h.join(".local/state/tessera");
    fs::create_dir_all(state.join(format!("{HASH}.json.tmp"))).unwrap();
    failure(open(h));
    assert!(!h.join("out/payload.bin").exists());
    assert!(!state.join(format!("{HASH}.json")).exists());
}

#[test]
fn desktop_partial_multifile_creation_does_not_leave_an_occupied_root() {
    let dir = tempdir().unwrap();
    let h = dir.path();
    config(h, r#"{"dest":"~/out"}"#);
    let long = "b".repeat(300);
    let metainfo = format!(
        "d8:announce18:http://127.0.0.1/a4:infod5:filesld6:lengthi2e4:pathl1:x1:aeed6:lengthi2e4:pathl300:{long}eee4:name4:root12:piece lengthi4e6:pieces20:xxxxxxxxxxxxxxxxxxxxee"
    );
    fs::write(h.join("sample file.torrent"), metainfo).unwrap();
    failure(open(h));
    assert!(!h.join("out/root").exists());
}

#[test]
fn remote_errors_preserve_ssh_status_and_diagnostics() {
    let dir = pair();
    let h = dir.path();
    for (code, args) in [
        (127, vec!["status"]),
        (255, vec!["open", "sample file.torrent"]),
    ] {
        executable(
            &h.join("ssh"),
            &format!("echo 'transport diagnostic' >&2; exit {code}"),
        );
        let output = cli(h).args(args).output().unwrap();
        assert_eq!(output.status.code(), Some(code));
        assert!(failure(output).contains("transport diagnostic"));
    }
}

#[test]
fn install_desktop_rejects_explicit_remote_target() {
    let dir = tempdir().unwrap();
    let h = dir.path();
    failure(
        cli(h)
            .args(["--host", "nas", "install-desktop"])
            .output()
            .unwrap(),
    );
    assert!(!h.join(".local/share/applications/tessera.desktop").exists());
}

#[test]
fn desktop_rechecks_edits_even_if_the_modified_time_is_restored() {
    let dir = tempdir().unwrap();
    let h = dir.path();
    fixture(h);
    completed(h, ".");
    success(
        cli(h)
            .args(["download", "sample file.torrent", "--headless", "--recheck"])
            .output()
            .unwrap(),
    );
    let path = h.join("payload.bin");
    let stamp = std::time::UNIX_EPOCH;
    let checkpoint = h.join(format!(".local/state/tessera/{HASH}.json"));
    fs::File::open(checkpoint)
        .unwrap()
        .set_modified(stamp + std::time::Duration::from_secs(1))
        .unwrap();
    fs::write(&path, b"mine").unwrap();
    fs::File::open(&path).unwrap().set_modified(stamp).unwrap();
    assert!(failure(open(h)).contains("cannot verify"));
    assert_eq!(fs::read(path).unwrap(), b"mine");
}

#[test]
fn desktop_rechecks_completed_legacy_state_before_recording_identity() {
    let dir = tempdir().unwrap();
    let h = dir.path();
    fixture(h);
    completed(h, ".");
    success(
        cli(h)
            .args(["download", "sample file.torrent", "--headless", "--recheck"])
            .output()
            .unwrap(),
    );
    let mut old = records(h)[0].clone();
    old.as_object_mut().unwrap().remove("output_id");
    fs::write(
        h.join(format!(".local/state/tessera/{HASH}.json")),
        old.to_string(),
    )
    .unwrap();
    assert!(success(open(h)).contains("Already downloaded"));
    assert!(records(h)[0]["output_id"].is_string());
}
