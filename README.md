# tessera

## What it is

A Rust BitTorrent client that downloads single- and multi-file torrents, resumes saved downloads, and shows progress in a live terminal dashboard. Downloads can also run in the foreground without a dashboard or as detached background processes. Start them on this machine or on a server over SSH, including from the Linux desktop.

Watch Tessera download and verify a 1.6 GiB Proxmox VE ISO from local peers in this 42-second time-lapse.

<picture>
  <source media="(prefers-reduced-motion: reduce)" srcset="docs/assets/tessera-demo-still.png">
  <img src="docs/assets/tessera-demo.gif" alt="Tessera's terminal dashboard shows peer connections, transfer speed and progress until all 3,255 pieces are verified.">
</picture>

[Full HD video (MP4)](docs/assets/tessera-demo.mp4) · [Text snapshot](docs/assets/tui.txt)

## Install

Until the first release, install from Git or build locally. The [Releases page](https://github.com/filipmilo/bittorrent-protocol/releases) will carry these archives and matching `.sha256` files. Replace `<tag>` with the complete version tag, including the leading `v`.

| Platform | Archive |
| --- | --- |
| Linux x86-64 | `tessera-<tag>-x86_64-unknown-linux-musl.tar.gz` |
| Linux ARM64 | `tessera-<tag>-aarch64-unknown-linux-musl.tar.gz` |
| Apple Silicon, when available | `tessera-<tag>-aarch64-apple-darwin.tar.gz` |

After downloading a matching archive and checksum, run `shasum -a 256 -c "$ARCHIVE.sha256"` with `ARCHIVE` set to the archive filename. If it passes, extract with `tar -xzf "$ARCHIVE"` and place the `tessera` executable on your `PATH`.

Install from Git with Cargo.

```sh
cargo install --locked --git https://github.com/filipmilo/bittorrent-protocol.git
```

### Build from source

Use a Linux or macOS Rust toolchain (the manifest declares Rust 1.89 or newer).

```sh
git clone https://github.com/filipmilo/bittorrent-protocol.git
cd bittorrent-protocol
cargo build --locked --release
export PATH="$PWD/target/release:$PATH"
```

## Usage

Use a local BitTorrent v1 `.torrent` file with an HTTP, HTTPS or IPv4 UDP tracker and active seeders. Set `TORRENT` to its path. To follow the detached example, choose a download that will still be running when you attach.

```sh
TORRENT="$HOME/example.torrent"
DEST="$HOME/Downloads/bittorrent"
STATE="$HOME/.local/state/bittorrent-walkthrough"
mkdir -p "$DEST" "$STATE"
tessera download "$TORRENT" --dest "$DEST" --state-dir "$STATE" --detach
tessera status --state-dir "$STATE"
tessera attach --state-dir "$STATE"
```

In the attached TUI, press **S** to stop the download and save progress or **Esc** to detach and leave it running. Without `--detach`, a local download opens the TUI on a terminal, where **Esc** stops the download. Pass `--headless` to run in the foreground without the TUI. Redirecting stdout or running without a terminal also selects headless mode.

`status` lists saved downloads. Add `--json` for the raw state records. `status` and `attach` accept a case-insensitive name substring or info-hash prefix as their optional query. `stop` requires a query. Both `attach` and `stop` require exactly one matching active download. If several are listed, retry with a specific hash prefix.

The CLI uses `--dest`, then the configured destination, then the current directory. Use the same destination and state directory when resuming. The state directory is chosen from `--state-dir`, `TESSERA_STATE_DIR`, `$XDG_STATE_HOME/tessera`, then `~/.local/state/tessera`. It stores a JSON progress record, a copy of the torrent, a lock and a live Unix socket keyed by info hash. A saved download that has gone more than 15 seconds without an update appears as `interrupted` in the status table.

The dashboard shows the piece number under `IN FLIGHT` and the bytes received for that piece under `RECEIVED`. Transfer speed includes incoming blocks. The piece count and saved progress advance after verification and writing to disk. A peer with outstanding requests gets 90 seconds to deliver the next valid block before Tessera disconnects and releases its requests.

To stop a download from another terminal, use a name or hash prefix from `status`, for example `tessera stop debian --state-dir "$STATE"`. The worker must support stop requests. Resume by repeating the download command with the same destination and state directory.

Foreground headless logs go to stdout by default. TUI and detached downloads default to `tessera.log` in the state directory. Use `--log-file` to choose a different path.

If you used a development build before the rename, pass `--state-dir` with your previous state directory to reuse those checkpoints. Keep each torrent’s output separate.

To resume, rerun `download` with the same torrent, destination and state directory. The client reuses compatible saved pieces, checks the files if saved progress cannot be trusted, and verifies newly downloaded pieces. Pass `--recheck` to verify existing data against the piece hashes, for example after editing or replacing files. Only one download process can hold a torrent's lock in a given state directory.

### Choose a default folder and host

Create `~/.config/tessera/config.json` on the machine where you run commands. If `XDG_CONFIG_HOME` is absolute, use `$XDG_CONFIG_HOME/tessera/config.json` instead. Both fields are optional. For local downloads only, omit `host`.

```json
{
  "host": "nas",
  "dest": "~/Downloads/Torrents"
}
```

With this setting, `download`, `open`, `status`, `attach` and `stop` default to the SSH alias `nas`. Use `--local` for this computer or `--host user@server` to select another machine for one command. Changing the default leaves existing jobs and data on their original machine.

Each machine uses its own `dest`. Set it to an absolute path or one beginning with `~/`. For example, put the following in the SSH user's config on the server.

```json
{
  "dest": "/media/downloads"
}
```

### Run over SSH

Install the same Tessera build version on both machines. The client uses the system SSH configuration with batch mode enabled. Verify that a noninteractive command can find the remote executable and finish without a prompt. Substitute your SSH alias for `nas`.

```sh
ssh -o BatchMode=yes nas tessera --version
tessera --host nas download "$TORRENT" --detach
tessera --host nas status --json
tessera --host nas attach debian
tessera --host nas stop debian
tessera --local status
```

The input file stays on the initiating machine. Tessera sends its metadata over SSH (up to 64 MiB). The remote account contacts trackers and peers and stores the files, progress and logs. `--dest`, `--state-dir` and `--log-file` apply on the selected machine. Use absolute paths on the server to avoid local shell expansion and ambiguity over the remote working directory. An explicit `--dest .` chooses that working directory.

| Launch | What happens |
| --- | --- |
| Interactive local `download` | Esc stops the foreground download. |
| Interactive remote `download` | Starts a detached worker and attaches to it. Esc closes the view and the worker continues. |
| `download --detach` or `open` | Returns once the worker reports startup. Use the printed status command to check the result. |
| `download --headless` or non-terminal stdout without `--detach` | Runs in the foreground. Keep the SSH connection open. |

Tessera never falls back to another machine on failure. If startup is unconfirmed, check `tessera --host nas status` before retrying. A server that terminates user processes at logout can also terminate detached jobs. Verify the server's session policy before relying on unattended downloads.

### Open torrent files on Linux

Configure `dest` on the target machine first. Install Tessera at a stable location and run the following on the desktop. The optional `notify-send` tool supplies notifications and `update-desktop-database` refreshes the MIME cache.

```sh
tessera install-desktop
tessera open -- "$TORRENT"
```

The installer runs locally even when a default host is configured. It rejects an explicit `--host` and writes `tessera.desktop` under `$XDG_DATA_HOME/applications` (default `~/.local/share/applications`). It records the current executable path. Rerun it if you move the binary. Choose Tessera for torrent files in your file manager, or run `xdg-mime default tessera.desktop application/x-bittorrent` to set the default explicitly. Magnet associations stay unchanged.

Saving a file leaves it idle. Open it in the file manager or browser downloads list to start. Browser auto-open is optional. The launcher reports startup, duplicates and errors on your desktop. Local workers also notify on completion or failure. Use `status` or `attach` for later remote progress. Downloads still work without a notification service.

A desktop reopen on the same target uses the saved folder even after the default changes. Tessera checks the saved identity of the output files before writing to them. If files are missing, replaced or resized, inspect them before resuming. Older state files without an output identity still load. To resume an incomplete download from an older version, verify the path and run `tessera download "$TORRENT" --dest "$DEST" --recheck` on the correct target. A fresh desktop open refuses an occupied output file or top-level directory. For a different location, choose an empty folder with `download --dest`. Manual downloads may resize existing files.

### Command help

```text
A BitTorrent client with a terminal dashboard, written in Rust

Usage: tessera [OPTIONS] <COMMAND>

Commands:
  open             Open a torrent as a background download with desktop notifications
  install-desktop  Install the torrent file handler for the current desktop user
  download         Download a torrent
  status           Show saved download status
  attach           Attach the TUI to a running download
  stop             Stop one running download and keep its progress
  help             Print this message or the help of the given subcommand(s)

Options:
      --host <HOST>  Run on an SSH host instead of the configured target
      --local        Run on this machine, ignoring the configured host
  -h, --help         Print help
  -V, --version      Print version
```

```text
Download a torrent

Usage: tessera download [OPTIONS] <TORRENT>

Arguments:
  <TORRENT>  Local path to a .torrent file

Options:
  -d, --dest <DIR>       Output directory on the target [default: configured dest or .]
      --host <HOST>      Run on an SSH host instead of the configured target
      --local            Run on this machine, ignoring the configured host
      --state-dir <DIR>  Directory for state and logs [default: $TESSERA_STATE_DIR, else $XDG_STATE_HOME/tessera, else ~/.local/state/tessera]
      --log-file <PATH>  Log file path [default: stdout in headless mode, <state-dir>/tessera.log otherwise]
      --recheck          Verify existing pieces against the torrent before downloading
      --headless         Run in the foreground without the TUI
      --detach           Start a background download
  -h, --help             Print help
```

```text
Open a torrent as a background download with desktop notifications

Usage: tessera open [OPTIONS] <TORRENT>

Arguments:
  <TORRENT>  Local path to a .torrent file

Options:
      --host <HOST>  Run on an SSH host instead of the configured target
      --local        Run on this machine, ignoring the configured host
  -h, --help         Print help
```

```text
Install the torrent file handler for the current desktop user

Usage: tessera install-desktop [OPTIONS]

Options:
      --host <HOST>  Run on an SSH host instead of the configured target
      --local        Run on this machine, ignoring the configured host
  -h, --help         Print help
```

```text
Show saved download status

Usage: tessera status [OPTIONS] [QUERY]

Arguments:
  [QUERY]  Name substring or info-hash prefix

Options:
      --host <HOST>      Run on an SSH host instead of the configured target
      --json             Print saved records as JSON
      --local            Run on this machine, ignoring the configured host
      --state-dir <DIR>  Directory for state and logs [default: $TESSERA_STATE_DIR, else $XDG_STATE_HOME/tessera, else ~/.local/state/tessera]
  -h, --help             Print help
```

```text
Attach the TUI to a running download

Usage: tessera attach [OPTIONS] [QUERY]

Arguments:
  [QUERY]  Name substring or info-hash prefix

Options:
      --host <HOST>      Run on an SSH host instead of the configured target
      --state-dir <DIR>  Directory for state and logs [default: $TESSERA_STATE_DIR, else $XDG_STATE_HOME/tessera, else ~/.local/state/tessera]
      --local            Run on this machine, ignoring the configured host
  -h, --help             Print help
```

```text
Stop one running download and keep its progress

Usage: tessera stop [OPTIONS] <QUERY>

Arguments:
  <QUERY>  Name substring or info-hash prefix

Options:
      --host <HOST>      Run on an SSH host instead of the configured target
      --state-dir <DIR>  Directory for state and logs [default: $TESSERA_STATE_DIR, else $XDG_STATE_HOME/tessera, else ~/.local/state/tessera]
      --local            Run on this machine, ignoring the configured host
  -h, --help             Print help
```

## Running in a container

There is no published container image yet. For a local Linux image, put the built binary on the image's `PATH` and use a runtime compatible with your build. The example uses the local image name `tessera:local` and the `DEST`, `STATE` and `TORRENT` variables from the walkthrough.

```sh
docker run --rm \
  -v "$DEST:/downloads" \
  -v "$STATE:/state" \
  -v "$TORRENT:/input.torrent:ro" \
  -e TESSERA_STATE_DIR=/state \
  --entrypoint tessera tessera:local \
  download /input.torrent --dest /downloads --headless
```

Keep both writable mounts to resume across container runs. The state mount also holds progress and any logs explicitly directed there.

## Protocol support

The client is leech-only. It connects to peers to download and has no incoming peer listener or upload support.

Tessera tries trackers in tier order. If a tracker fails or takes more than 15 seconds to respond, Tessera tries the next one. UDP tracker URLs need an explicit port. UDP announces go directly to the tracker, so an HTTP proxy does not carry them.

| Feature | BEP | Status |
| --- | --- | --- |
| Bencode and metainfo (`.torrent`) parsing | [3](https://www.bittorrent.org/beps/bep_0003.html) | ✅ Supported |
| Single-file and multi-file torrents | [3](https://www.bittorrent.org/beps/bep_0003.html) | ✅ Supported |
| HTTP and HTTPS tracker announces with periodic re-announces | [3](https://www.bittorrent.org/beps/bep_0003.html) | ✅ Supported |
| IPv4 UDP tracker announces with path and query support | [15](https://www.bittorrent.org/beps/bep_0015.html), [41](https://www.bittorrent.org/beps/bep_0041.html) | ✅ Supported |
| Multi-tracker `announce-list` | [12](https://www.bittorrent.org/beps/bep_0012.html) | ✅ Supported |
| Compact peer lists | [23](https://www.bittorrent.org/beps/bep_0023.html) | ✅ Supported |
| Peer handshake and download-side messages (choke, unchoke, interested, have, bitfield, request, piece, cancel) | [3](https://www.bittorrent.org/beps/bep_0003.html) | ✅ Supported |
| Keep-alives | [3](https://www.bittorrent.org/beps/bep_0003.html) | ✅ Supported |
| Request pipelining | — | ✅ Supported |
| Rarest-first piece selection (random first pieces) | — | ✅ Supported |
| End-game mode | — | ✅ Supported |
| SHA-1 piece verification with retry on mismatch | [3](https://www.bittorrent.org/beps/bep_0003.html) | ✅ Supported |
| Sparse preallocation of files | — | ✅ Supported |
| Resume from saved progress | — | ✅ Supported |
| Incoming connections (nothing listens on the announced port) | [3](https://www.bittorrent.org/beps/bep_0003.html) | ❌ Missing |
| Uploading / seeding (peer requests are not served, no choking algorithm) | [3](https://www.bittorrent.org/beps/bep_0003.html) | ❌ Missing |
| DHT | [5](https://www.bittorrent.org/beps/bep_0005.html) | ❌ Missing |
| Peer exchange (PEX) | [11](https://www.bittorrent.org/beps/bep_0011.html) | ❌ Missing |
| Magnet links and metadata exchange | [9](https://www.bittorrent.org/beps/bep_0009.html) | ❌ Missing |
| IPv6 peers (filtered out) | [7](https://www.bittorrent.org/beps/bep_0007.html) | ❌ Missing |
| Fast extension | [6](https://www.bittorrent.org/beps/bep_0006.html) | ❌ Missing |
| Protocol encryption (MSE/PE) | — | ❌ Missing |
| Padding files | [47](https://www.bittorrent.org/beps/bep_0047.html) | ❌ Missing |
| BitTorrent v2 | [52](https://www.bittorrent.org/beps/bep_0052.html) | ❌ Missing |
| Selective file download | — | ❌ Missing |
| Bandwidth limits | — | ❌ Missing |
| Managing many torrents in one process | — | ❌ Missing |

## Architecture

[`src/main.rs`](src/main.rs) routes CLI commands and initializes logging and the dashboard.

[`cli`](src/cli.rs) defines the commands and resolves the state directory and download mode.

[`config`](src/config.rs) selects the execution target and destination from flags and per-user settings.

[`remote`](src/remote.rs) submits metadata and queries over SSH and opens a terminal for remote dashboards.

[`desktop`](src/desktop.rs) installs the Linux file handler and reports launch outcomes.

[`detach`](src/detach.rs) launches a background headless process and waits for its startup acknowledgment.

[`headless`](src/headless.rs) runs foreground downloads without a TUI, logs progress and requests a graceful stop on shutdown signals.

[`status`](src/status.rs) reads saved state and formats the progress table, including interrupted downloads.

[`attach`](src/attach.rs) selects an active download and forwards its Unix-socket progress stream to the dashboard.

[`protocol`](src/protocol/) parses metainfo, announces to trackers and manages peer connections, piece selection, verification and storage. It also manages saved progress, resume and the progress stream for attached clients.

[`tui`](src/tui/) renders progress, peer activity, event logs and the exit summary from progress events.

## Contributing and license

See [CONTRIBUTING.md](CONTRIBUTING.md) for build checks, code style and commit conventions.

Choose either the [MIT License](LICENSE-MIT) or the [Apache License, Version 2.0](LICENSE-APACHE).
