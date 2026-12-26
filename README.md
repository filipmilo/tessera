# tessera

## What it is

A Rust BitTorrent v1 client that downloads single- and multi-file torrents from `.torrent` files and magnet links, resumes saved downloads, uploads to other peers, and shows progress in a live terminal dashboard. It can keep seeding after a download completes. Downloads can also run in the foreground without a dashboard or as detached background processes. Start them on this machine or on a server over SSH, including from desktop file and link handlers.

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

Without a destination prompt, `download` uses `--dest`, then the configured destination, then the current directory. Use the same destination and state directory when resuming. The state directory is chosen from `--state-dir`, `TESSERA_STATE_DIR`, `$XDG_STATE_HOME/tessera`, then `~/.local/state/tessera`. It stores a JSON progress record, a copy of the torrent, a lock and a live Unix socket keyed by info hash. A saved download that has gone more than 15 seconds without an update appears as `interrupted` in the status table.

The dashboard shows the piece number under `IN FLIGHT` and the bytes received for that piece under `RECEIVED`. `DOWN` and `UP` show the transfer rate for each peer. Narrow terminals leave out `IN FLIGHT` and `RECEIVED`. Download speed includes incoming blocks. The piece count and saved progress advance after verification and writing to disk. A peer with outstanding requests gets 90 seconds to deliver the next valid block before Tessera disconnects and releases its requests.

To stop a download from another terminal, use a name or hash prefix from `status`, for example `tessera stop debian --state-dir "$STATE"`. The worker must support stop requests. Resume by repeating the download command with the same destination and state directory.

Foreground headless logs go to stdout by default. TUI and detached downloads default to `tessera.log` in the state directory. Use `--log-file` to choose a different path.

If you used a development build before the rename, pass `--state-dir` with your previous state directory to reuse those checkpoints. Keep each torrent’s output separate.

To resume, rerun `download` with the same torrent, destination and state directory. The client reuses compatible saved pieces, checks the files if saved progress cannot be trusted, and verifies newly downloaded pieces. Pass `--recheck` to verify existing data against the piece hashes, for example after editing or replacing files. Only one download process can hold a torrent's lock in a given state directory. If a file turns out to be shorter than expected while its pieces are being uploaded, the job stops with an error, and the next start rechecks the files and downloads what is missing.

### Seed

Tessera uploads verified pieces to interested peers while it downloads, and stops when the download completes. Pass `download --seed` to keep serving the data afterwards, or to serve data that is already complete. `open` has no seeding option.

```sh
tessera download "$TORRENT" --dest "$DEST" --seed --detach
```

Files that Tessera has no saved state for, such as files downloaded by another client, need `--recheck`. It verifies them against the piece hashes before seeding. Point `--dest` at the directory that contains the file or the torrent's top-level folder. `--recheck` resizes files whose length differs and fetches any piece that fails verification, so keep a copy of data you cannot replace.

```sh
tessera download "$TORRENT" --dest "$DEST" --recheck --seed
```

`status` shows a seeding job as `seeding` with its upload rate. Stop it with `tessera stop`, or with Esc in a foreground dashboard. In an attached dashboard Esc only detaches.

The choking policy is a simple placeholder. At most four interested peers are unchoked at a time, in the order they connected, and each keeps its slot while it stays connected and interested. There is no rate-based ranking, optimistic unchoke, anti-snubbing or upload limit, so a slow or idle peer can hold a slot while others wait.

### Let peers connect to you

Tessera accepts incoming peer connections on port 6881. If that port is busy it tries 6881 to 6889 and then any free port, and it reports the one in use. Pass `--port` to ask for a different one. Set `TESSERA_LISTEN_ADDRESS` to an IP address to listen on that address only.

Peers can only connect to you if they can reach your listening port. Behind a router, forward that TCP port to the machine running Tessera, using the same port number on both sides, and allow it through any firewall. Tessera announces the port it listens on and does not set up forwarding with UPnP or NAT-PMP. Give each download that runs at the same time its own `--port` and forwarding rule. Without forwarding, Tessera can still exchange data over the connections it opens itself.

### Download from a magnet link

Copy the full magnet link, including its `tr` tracker parameters, and quote it in the shell. For a public test download, choose the aarch64 **ROOTFS - glibc - 20250202** magnet for `void-aarch64-ROOTFS-20250202.tar.xz`. Its v1 info hash is `fb731a527a349cc61c6381c37dae97173d1c069d`. [Void Linux magnets on FOSS Torrents](https://fosstorrents.com/distributions/void-linux/)

Set `MAGNET` to the copied link. In a terminal, run the first command to choose a folder and open the foreground dashboard, or use the second command to choose a folder and start a background download.

```sh
tessera --local download --state-dir "$STATE" -- "$MAGNET"
tessera --local download --state-dir "$STATE" --detach -- "$MAGNET"
```

Type an absolute folder path or the number of a configured folder. When the prompt shows a saved or configured local folder next to **Enter**, press **Enter** to select it. Type `q` and press Enter or send EOF with Ctrl+D to cancel before a worker starts.

Pass `--dest` to skip the prompt. `download --headless` also skips the prompt, as does running `download` with any standard stream outside a terminal. For unattended downloads, pass the destination explicitly.

```sh
tessera --local download --dest "$DEST" --state-dir "$STATE" --detach -- "$MAGNET"
tessera --local status --state-dir "$STATE"
tessera --local attach --state-dir "$STATE"
```

A v1 link has an `xt=urn:btih:…` info hash. For a new magnet, Tessera needs a supported tracker in the link and a peer that serves metadata. It supports HTTP, HTTPS and IPv4 UDP trackers with an explicit port for UDP. DHT and peer exchange are unavailable. Use a corresponding `.torrent` file or a magnet with a supported tracker if a trackerless magnet fails.

`status` shows `resolving metadata` while the worker looks up peers and verifies metainfo. At this stage the displayed name comes from the link, or defaults to the info hash. Attach or stop by hash prefix if the name is ambiguous or changes after resolution. Once metadata is verified, the status changes to `downloading`, and later to `completed`, `stopped` or `failed`. The status table marks a stale active job `interrupted`. View the saved status with `--json` and check the worker log for failure details.

Tessera caches verified metainfo as `<info-hash>.torrent` in the state directory and checks it against the link on reuse. A trackerless link can reopen a cached download if the cache has a supported tracker. Supported trackers in a new link take precedence over cached trackers. Resume with the same destination and state directory.

Magnet tracker and peer connections use public addresses by default. For a trusted link that needs private network access, set `TESSERA_ALLOW_PRIVATE_MAGNET_NETWORK=1` in the worker's environment. For a local CLI launch, prefix `tessera` with the setting. For desktop launches, set it in the launching session. For SSH downloads, set it in the remote noninteractive environment. A local setting applies to local workers only. Keep the state directory private to the download account because cached tracker URLs can contain credentials.

### Choose a default folder and host

Create `~/.config/tessera/config.json` on the machine where you run commands. If `XDG_CONFIG_HOME` is absolute, use `$XDG_CONFIG_HOME/tessera/config.json` instead. Both fields are optional. For local downloads only, omit `host`.

```json
{
  "host": "nas",
  "dest": "~/Downloads/Torrents"
}
```

With this setting, `download`, `status`, `attach` and `stop` default to the SSH alias `nas`. Use `--local` for this computer or `--host user@server` to select another machine for one command. Changing the default leaves existing jobs and data on their original machine.

Each machine uses its own `dest`. Set it to an absolute path or one beginning with `~/`. For example, put the following in the SSH user's config on the server.

```json
{
  "dest": "/media/downloads"
}
```

If you omit `targets`, use a top-level `destinations` map for named folders on the default target. Each value is an absolute path on that machine. For this example, `nas` is the launcher's default SSH host.

```json
{
  "host": "nas",
  "destinations": {
    "Linux images": "/media/downloads/linux",
    "Archives": "/media/downloads/archives"
  }
}
```

The download account needs write access to the chosen folder or its parent, and to the state directory.

### Run over SSH

Install the same Tessera build on both machines. Both builds must support magnet requests for SSH magnet downloads. The client uses the system SSH configuration with batch mode enabled. Verify that a noninteractive command can find the remote executable and finish without a prompt. Substitute your SSH alias for `nas`.

```sh
ssh -o BatchMode=yes nas tessera --version
tessera --host nas download "$TORRENT" --detach
tessera --host nas download --dest /media/downloads --detach -- "$MAGNET"
tessera --host nas status --json
tessera --host nas attach debian
tessera --host nas stop debian
tessera --local status
```

Tessera sends the `.torrent` metainfo (up to 64 MiB) or the magnet URI (up to 64 KiB) over SSH. The remote worker resolves magnet metadata, contacts trackers and peers, and stores the files, progress and logs. `--dest`, `--state-dir` and `--log-file` apply on the selected machine. Use absolute paths on the server to avoid local shell expansion and ambiguity over the remote working directory. An explicit `download --dest .` chooses that working directory. An interactive magnet command without `--dest` prompts on your machine for a folder on the server.

| Launch | What happens |
| --- | --- |
| Interactive local `download` | Esc stops the foreground download. |
| Interactive remote `download` | Starts a detached worker and attaches to it. Esc closes the view and the worker continues. |
| `download --detach` or `open` | Returns once the worker reports startup. Use the printed status command to check the result. |
| `download --headless` or non-terminal stdout without `--detach` | Runs in the foreground. Keep the SSH connection open. |

Tessera never falls back to another machine on failure. If startup is unconfirmed, check `tessera --host nas status` before retrying. A server that terminates user processes at logout can also terminate detached jobs. Verify the server's session policy before relying on unattended downloads.

### Open torrents and magnet links on the Linux desktop

Install Tessera at a stable location on your `PATH`. `notify-send` is optional and supplies desktop notifications when a notification service is running. The installer uses `update-desktop-database`, when available, to refresh the MIME cache. Run the installer in your desktop account, even when downloads run on a server.

```sh
tessera install-desktop
xdg-mime default tessera.desktop application/x-bittorrent
```

To opt in to opening browser magnet links in Tessera, install the separate handler and select it in your desktop settings or with `xdg-mime`.

```sh
tessera install-desktop --magnet
xdg-mime default tessera-magnet.desktop x-scheme-handler/magnet
xdg-mime query default x-scheme-handler/magnet
```

The installer writes `tessera.desktop`, plus `tessera-magnet.desktop` when requested, under `$XDG_DATA_HOME/applications` (default `~/.local/share/applications`). The entries set `Terminal=true` and invoke `tessera open` using the recorded executable path. Rerun the appropriate installer command if you move the binary. Open a saved `.torrent` in the file manager or click a magnet link in your browser and accept its prompt to open Tessera. Saving a `.torrent` leaves it idle until you open it.

### Choose desktop targets and folders

Add a `targets` list to `config.json` on the computer where you open torrents and magnet links. Each entry needs a display `name`. Omit `host` for this computer or set it to an SSH alias or `user@hostname`. List each machine once and give each folder within a target a distinct name. The menus follow the order in the file.

```json
{
  "targets": [
    {
      "name": "This computer",
      "destinations": [
        { "name": "Downloads", "path": "/home/alex/Downloads" },
        { "name": "Videos", "path": "/home/alex/Videos" }
      ]
    },
    {
      "name": "Home server",
      "host": "tessera",
      "destinations": [
        { "name": "Movies", "path": "/srv/media/Movies" },
        { "name": "Shows", "path": "/srv/media/Shows" },
        { "name": "Anime", "path": "/srv/media/Anime" },
        { "name": "Oldies", "path": "/srv/media/Oldies" }
      ]
    }
  ]
}
```

Replace `/home/alex` with your local home directory, for example `/Users/alex` on macOS. Use the actual absolute paths on your server and replace the SSH alias `tessera` if needed. You can omit a target's `destinations` to enter paths by hand. Interactive `download` commands for magnet links use the presets for the selected machine.

### Use the desktop launch command in a terminal

With `targets` configured, open a `.torrent` file or magnet link from your desktop or run `tessera open -- "$MAGNET"`. Enter the number for **This computer** or **Home server (tessera)**, then choose one of that machine's folders. Type an absolute path directly or select **Custom path** to enter one. Press **Enter** to accept a default when listed. Type `q` and press Enter or use Ctrl+D at any prompt to cancel before a worker starts.

Use `--local` or `--host` to skip the target prompt. Use `--dest` with an absolute path to skip the folder prompt. With `targets` configured, running `open` without a terminal requires both a target flag and `--dest`.

```sh
tessera --local open --dest "$DEST" -- "$MAGNET"
tessera --host tessera open --dest /srv/media/Movies -- "$MAGNET"
tessera --host tessera status
tessera --host tessera attach
```

If you omit `targets`, `open` uses the top-level `host` or runs locally when `host` is absent. It asks for a folder for magnets and for `.torrent` files when the selected machine has named folders. A `.torrent` file without named folders uses the target's configured `dest`. When running without a terminal, supply `--dest` for launches that would ask for a folder.

`open` starts a background worker and reports startup, duplicate launches and errors. When a desktop notification service is available, local workers also send completion or failure notifications. Use `status` or `attach` on the same target to monitor progress.

A desktop reopen on the same target keeps the saved folder. A local reopen skips the folder prompt when Tessera finds a saved destination. An SSH reopen can still prompt for a folder, and the remote worker uses the saved folder. Tessera checks existing files before resuming. If files are missing, replaced or resized, inspect them before resuming. Older state files without an output identity still load. To resume an incomplete download from an older version, verify the path and run `tessera download "$TORRENT" --dest "$DEST" --recheck` on the correct target. A fresh desktop open refuses an occupied output file or top-level directory. For a different location, choose an empty folder with `download --dest`. Manual downloads may resize existing files.

### Open torrents and magnet links on macOS

To add a desktop handler on macOS, run the optional installer from the source checkout with the absolute path to the Tessera binary.

```sh
./packaging/macos/install-handler "/absolute/path/to/tessera"
```

The installer creates `~/Applications/Tessera Terminal.app`, which launches `tessera open` in Terminal. Select **Tessera Terminal** in Finder's **Open With** menu for `.torrent` files. To send a magnet link directly to the app, use macOS's `open` command.

```sh
open -a "$HOME/Applications/Tessera Terminal.app" "$MAGNET"
```

To make Tessera Terminal the default magnet handler with duti installed, run `duti -s io.github.filipmilo.tessera.terminal magnet`. [duti manual](https://github.com/moretension/duti/blob/master/duti.1)

If you move the Tessera binary, move the existing app aside and rerun the installer with the new path.

### Command help

```text
A BitTorrent client with a terminal dashboard, written in Rust

Usage: tessera [OPTIONS] <COMMAND>

Commands:
  open             Open a torrent file or magnet URI as a background download with desktop notifications
  install-desktop  Install desktop handlers for the current user
  download         Download from a torrent file or magnet URI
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
Download from a torrent file or magnet URI

Usage: tessera download [OPTIONS] <TORRENT>

Arguments:
  <TORRENT>  Local path to a .torrent file or a BitTorrent v1 magnet URI

Options:
  -d, --dest <DIR>       Output directory on the target [default: terminal prompt for interactive magnets, otherwise configured dest or .]
      --host <HOST>      Run on an SSH host instead of the configured target
      --local            Run on this machine, ignoring the configured host
      --state-dir <DIR>  Directory for state and logs [default: $TESSERA_STATE_DIR, else $XDG_STATE_HOME/tessera, else ~/.local/state/tessera]
      --log-file <PATH>  Log file path [default: stdout in headless mode, <state-dir>/tessera.log otherwise]
      --recheck          Verify existing pieces against the torrent before downloading
      --port <PORT>      Port to accept peers on, 0 for any free port [default: 6881]
      --seed             Keep seeding after the download completes
      --headless         Run in the foreground without the TUI
      --detach           Start a background download
  -h, --help             Print help
```

```text
Open a torrent file or magnet URI as a background download with desktop notifications

Usage: tessera open [OPTIONS] <TORRENT>

Arguments:
  <TORRENT>  Local path to a .torrent file or a BitTorrent v1 magnet URI

Options:
  -d, --dest <DIR>   Use an absolute output directory on the target and skip the folder prompt
      --host <HOST>  Run on an SSH host instead of the configured target
      --local        Run on this machine, ignoring the configured host
  -h, --help         Print help
```

```text
Install desktop handlers for the current user

Usage: tessera install-desktop [OPTIONS]

Options:
      --host <HOST>  Run on an SSH host instead of the configured target
      --magnet       Also install the magnet URI handler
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
  -p 6881:6881 \
  -v "$DEST:/downloads" \
  -v "$STATE:/state" \
  -v "$TORRENT:/input.torrent:ro" \
  -e TESSERA_STATE_DIR=/state \
  --entrypoint tessera tessera:local \
  download /input.torrent --dest /downloads --headless
```

The `-p` option publishes the port that peers connect to. Use the same number inside and outside the container, because Tessera announces the port it listens on inside. To use another one, change both sides of `-p` and pass the same number to `--port`. If the port is busy inside the container, Tessera moves to another port that is not published. Add `--seed` to keep the container serving after the download completes.

Keep both writable mounts to resume across container runs. The state mount also holds progress and any logs explicitly directed there.

## Protocol support

The client exchanges pieces with peers it dials and with peers that connect to it. It uploads while downloading, and keeps seeding after completion only with `download --seed`.

Tessera tries trackers in tier order. If a tracker fails or takes more than 15 seconds to respond, Tessera tries the next one. UDP tracker URLs need an explicit port. UDP announces go directly to the tracker, so an HTTP proxy does not carry them. Announces report the bytes uploaded and verified in this session and the bytes left.

A download does not wait for the first tracker answer before it can be stopped or followed. If the first announce fails, Tessera retries after 10 seconds and doubles the wait up to 5 minutes until a tracker answers. The download fails instead if every tracker refuses the announce while no peer is connected, or if the torrent lists no supported tracker.

Tessera keeps up to 50 peers connected or connecting and remembers up to 200 addresses per download. It redials a peer that fails or disconnects after 15 seconds, doubling the wait after each further failure up to five minutes. A verified piece from that peer resets the wait. A peer that sends nothing for 150 seconds, or leaves a requested block outstanding for 90 seconds without progress, is disconnected. One that keeps sending other messages in the meantime may be given 30 seconds longer. A peer that sends three pieces that fail verification is banned until Tessera exits. For a peer that connected to Tessera, the ban covers its IP address. Peers that connect to Tessera can take at most 35 of the 50 slots, and at most five per IP address.

When all 50 slots are taken and another address is ready to be dialled, Tessera disconnects a peer that has been unhelpful for three minutes. A peer is helpful while Tessera is fetching from it or uploading to it, and, during seeding, while it is interested in the data. The longest unhelpful peer goes first, and the next one only when no dial is in progress. When the slots open to incoming peers are full, a new one can take the place of an incoming peer that has been unhelpful for three minutes.

While seeding, Tessera disconnects peers that already have every piece and does not dial them again during that run.

While downloading with fewer than 20 dialled peers connected, or fewer than the slots that incoming peers leave free, Tessera asks the tracker for more before the next regular announce. These requests are at least 60 seconds apart. The gap doubles towards the tracker's own interval while requests fail or list no new address. It drops back to 60 seconds when a new address appears, or after a regular announce, which only happens once a full interval passes without a request. A seeding job announces only at the tracker's interval.

HTTP trackers can return IPv4 and IPv6 peers in compact or dictionary form. Entries that give a host name instead of an IP address are skipped.

| Feature | BEP | Status |
| --- | --- | --- |
| Bencode and metainfo (`.torrent`) parsing | [3](https://www.bittorrent.org/beps/bep_0003.html) | ✅ Supported |
| Single-file and multi-file torrents | [3](https://www.bittorrent.org/beps/bep_0003.html) | ✅ Supported |
| HTTP and HTTPS tracker announces with periodic re-announces | [3](https://www.bittorrent.org/beps/bep_0003.html) | ✅ Supported |
| IPv4 UDP tracker announces with path and query support | [15](https://www.bittorrent.org/beps/bep_0015.html), [41](https://www.bittorrent.org/beps/bep_0041.html) | ✅ Supported |
| IPv6 peers from HTTP and HTTPS trackers | [7](https://www.bittorrent.org/beps/bep_0007.html) | ✅ Supported |
| IPv6 UDP tracker announces | [15](https://www.bittorrent.org/beps/bep_0015.html) | ❌ Missing |
| Multi-tracker `announce-list` | [12](https://www.bittorrent.org/beps/bep_0012.html) | ✅ Supported |
| Compact and dictionary peer lists | [3](https://www.bittorrent.org/beps/bep_0003.html), [23](https://www.bittorrent.org/beps/bep_0023.html) | ✅ Supported |
| Peer handshake and messages (choke, unchoke, interested, have, bitfield, request, piece, cancel) | [3](https://www.bittorrent.org/beps/bep_0003.html) | ✅ Supported |
| Keep-alives and inactivity timeout | [3](https://www.bittorrent.org/beps/bep_0003.html) | ✅ Supported |
| Redialling lost peers with backoff | — | ✅ Supported |
| Request pipelining | — | ✅ Supported |
| Rarest-first piece selection (random first pieces) | — | ✅ Supported |
| End-game mode | — | ✅ Supported |
| SHA-1 piece verification with retry on mismatch and bans for repeat offenders | [3](https://www.bittorrent.org/beps/bep_0003.html) | ✅ Supported |
| Sparse preallocation of files | — | ✅ Supported |
| Resume from saved progress | — | ✅ Supported |
| Incoming connections | [3](https://www.bittorrent.org/beps/bep_0003.html) | ✅ Supported |
| Uploading, and seeding with `--seed` | [3](https://www.bittorrent.org/beps/bep_0003.html) | ✅ Supported |
| Choking algorithm (rate-based, optimistic unchoke, anti-snubbing) | [3](https://www.bittorrent.org/beps/bep_0003.html) | ❌ Missing, four fixed upload slots as a placeholder |
| DHT | [5](https://www.bittorrent.org/beps/bep_0005.html) | ❌ Missing |
| Peer exchange (PEX) | [11](https://www.bittorrent.org/beps/bep_0011.html) | ❌ Missing |
| BitTorrent v1 magnet links and metadata exchange | [9](https://www.bittorrent.org/beps/bep_0009.html), [10](https://www.bittorrent.org/beps/bep_0010.html) | ✅ Supported with trackers or verified cached metainfo |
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

[`desktop`](src/desktop.rs) installs the Linux desktop handlers, prompts for a download folder and reports launch outcomes.

[`detach`](src/detach.rs) launches a background headless process and waits for its startup acknowledgment.

[`headless`](src/headless.rs) runs foreground downloads without a TUI, logs progress and requests a graceful stop on shutdown signals.

[`status`](src/status.rs) reads saved state and formats the progress table, including interrupted downloads.

[`attach`](src/attach.rs) selects an active download and forwards its Unix-socket progress stream to the dashboard.

[`protocol`](src/protocol/) parses metainfo, announces to trackers and manages peer connections, piece selection, verification and storage. It also manages saved progress, resume and the progress stream for attached clients.

[`tui`](src/tui/) renders progress, peer activity, event logs and the exit summary from progress events.

## Contributing and license

See [CONTRIBUTING.md](CONTRIBUTING.md) for build checks, code style and commit conventions.

See [magnet lifecycle verification](verification/README.md) for the formal model and its checks.

Choose either the [MIT License](LICENSE-MIT) or the [Apache License, Version 2.0](LICENSE-APACHE).
