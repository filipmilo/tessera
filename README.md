# tessera

A BitTorrent client for Linux and macOS with a live terminal dashboard, written in Rust.

- Downloads from `.torrent` files and magnet links
- Resumes where it left off and verifies every new piece
- Runs in the foreground or in the background
- Downloads on this computer or on a server over SSH
- Opens torrents and magnet links from your desktop

Tessera only downloads. It does not upload or seed, and it supports BitTorrent v1. Magnet links need a tracker, because DHT and peer exchange are not available. See [protocol support](#protocol-support).

<picture>
  <source media="(prefers-reduced-motion: reduce)" srcset="docs/assets/tessera-demo-still.png">
  <img src="docs/assets/tessera-demo.gif" alt="Tessera's terminal dashboard shows peer connections, transfer speed and progress until all 3,255 pieces are verified.">
</picture>

A 1.6 GiB Proxmox VE ISO downloaded from local peers, as a 42-second time-lapse. [Full HD video](docs/assets/tessera-demo.mp4) · [Text snapshot](docs/assets/tui.txt)

## Contents

- [Install](#install)
- [Quick start](#quick-start)
- [Manage downloads](#manage-downloads)
- [Magnet links](#magnet-links)
- [Configuration](#configuration)
- [Download on a server over SSH](#download-on-a-server-over-ssh)
- [Desktop integration](#desktop-integration)
- [Running in a container](#running-in-a-container)
- [Troubleshooting](#troubleshooting)
- [Reference](#reference)

## Install

### Prebuilt binary

Pick your platform.

| Platform | `TARGET` |
| --- | --- |
| Linux x86-64 | `x86_64-unknown-linux-musl` |
| Linux ARM64 | `aarch64-unknown-linux-musl` |
| macOS on Apple Silicon | `aarch64-apple-darwin` |

Some releases may lack the Apple Silicon archive. In that case, [install with Cargo](#with-cargo).

Set `TAG` to the latest version on the [Releases page](https://github.com/filipmilo/bittorrent-protocol/releases) and `TARGET` to your platform, then run the whole block. It downloads the archive, checks its checksum and installs `tessera` into `~/.local/bin`.

```sh
TAG=v0.4.0
TARGET=x86_64-unknown-linux-musl
ARCHIVE="tessera-$TAG-$TARGET.tar.gz"
URL="https://github.com/filipmilo/bittorrent-protocol/releases/download/$TAG"

curl -fL -O "$URL/$ARCHIVE" -O "$URL/$ARCHIVE.sha256" &&
  { sha256sum -c "$ARCHIVE.sha256" || shasum -a 256 -c "$ARCHIVE.sha256"; } &&
  tar -xzf "$ARCHIVE" &&
  mkdir -p ~/.local/bin &&
  install -m 755 tessera ~/.local/bin/
```

Make sure `~/.local/bin` is on your `PATH`, then check the install.

```sh
tessera --version
```

### With Cargo

This needs Rust 1.89 or newer. Use it on Intel Macs, which have no prebuilt archive.

```sh
cargo install --locked --git https://github.com/filipmilo/bittorrent-protocol.git
```

### From source

```sh
git clone https://github.com/filipmilo/bittorrent-protocol.git
cd bittorrent-protocol
cargo build --locked --release
export PATH="$PWD/target/release:$PATH"
```

## Quick start

Download a `.torrent` file into your Downloads folder.

```sh
tessera download ~/Downloads/example.torrent --dest ~/Downloads
```

Download a magnet link. Keep the quotes, because magnet links contain characters your shell would interpret. Tessera asks where to save it.

```sh
tessera download "PASTE_MAGNET_LINK_HERE"
```

Either command opens the dashboard.

| Key | Download running in this terminal | Attached view (`tessera attach`, or `download` on a server) |
| --- | --- | --- |
| `Esc` | Stops the download and saves progress | Closes the view, the download keeps running |
| `S` | Does nothing | Stops the download and saves progress |

`Ctrl+C` does nothing in the dashboard.

In the peer table, `IN FLIGHT` is the piece a peer is sending and `RECEIVED` is how much of it has arrived. The piece count advances once a piece is verified and written to disk. A peer that owes data gets 90 seconds to deliver the next block before Tessera disconnects it and asks others.

## Manage downloads

### Run in the background

Add `--detach` to start a download and get your terminal back.

```sh
tessera download ~/Downloads/example.torrent --dest ~/Downloads --detach
```

### Check, watch and stop

```sh
tessera status
tessera attach example
tessera stop example
```

`example` stands for part of the download's name, ignoring case, or the start of its info hash. `attach` and `stop` must match exactly one running download. If several match, use a longer piece of the hash shown by `status`. `status` and `attach` also work without a search term, and `status --json` prints the raw records.

### Resume

Run the same `download` command again, with the same torrent, destination and state directory. Tessera reuses the saved pieces, and checks the files if it cannot trust the saved progress.

If you edited or replaced files, add `--recheck` to verify everything on disk.

```sh
tessera download ~/Downloads/example.torrent --dest ~/Downloads --recheck
```

> [!WARNING]
> `download` writes into the folder you give it and may resize existing files that have the same names.

### Run without the dashboard

`--headless` runs in the foreground and prints logs, which suits scripts and services. Tessera also does this when its output is redirected. Press `Ctrl+C` or send `SIGTERM` to stop it and save progress. Pass `--dest` so the location is explicit.

```sh
tessera download ~/Downloads/example.torrent --dest ~/Downloads --headless
```

## Magnet links

Copy the whole link, including the `tr=` parameters that name its trackers, and quote it. The [quick start](#quick-start) downloads one in the dashboard. This starts one in the background.

```sh
tessera download --dest ~/Downloads --detach -- "PASTE_MAGNET_LINK_HERE"
```

To try a public download, copy the aarch64 **ROOTFS - glibc - 20250202** magnet from [Void Linux on FOSS Torrents](https://fosstorrents.com/distributions/void-linux/). Its info hash is `fb731a527a349cc61c6381c37dae97173d1c069d`.

### Choosing a folder

Without `--dest`, a magnet download in a terminal asks where to save. Type an absolute path or the number of a listed folder. Press `Enter` to accept a default when one is shown, or `q` or `Ctrl+D` to cancel. `--headless` and non-terminal runs skip the question.

### What a magnet link needs

- A BitTorrent v1 info hash, which looks like `xt=urn:btih:…`
- An HTTP, HTTPS or IPv4 UDP tracker. UDP tracker URLs need an explicit port.
- A peer that can send the torrent's metadata

While Tessera fetches the metadata, `status` shows `resolving metadata` and may list the download by its info hash. It then moves to `downloading`, and later to `completed`, `stopped` or `failed`.

Verified metadata is cached as `<info-hash>.torrent` in the state directory, so a link without trackers can reopen a download whose cached copy has one. Trackers in a new link take priority over cached ones.

### Private networks

Magnet downloads only connect to public addresses by default. For a link you trust that needs your private network, set `TESSERA_ALLOW_PRIVATE_MAGNET_NETWORK=1` wherever the download actually runs. That means the launching session for desktop launches, and the server's noninteractive environment for SSH downloads.

```sh
TESSERA_ALLOW_PRIVATE_MAGNET_NETWORK=1 tessera --local download "PASTE_MAGNET_LINK_HERE"
```

Keep the state directory private to your account, because cached tracker URLs can contain credentials.

## Configuration

Settings are optional. They live in `~/.config/tessera/config.json`, or in `$XDG_CONFIG_HOME/tessera/config.json` when that variable is an absolute path. Create the file on the computer where you type the commands.

### Default folder and server

```json
{
  "host": "nas",
  "dest": "~/Downloads/Torrents"
}
```

| Setting | Effect |
| --- | --- |
| `host` | `download`, `status`, `attach` and `stop` run on this SSH host. Leave it out to download on this computer. |
| `dest` | Where downloads are saved when you don't pass `--dest` and Tessera doesn't ask. Use an absolute path or one starting with `~/`. Without it, `download` uses the current folder. [Desktop launches](#desktop-integration) of `.torrent` files need it unless you have named folders or `targets`. |

Override the host for one command with `--local` or `--host user@server`. Changing the default leaves existing downloads on their original machine.

Each machine reads `dest` from its own config file. To set the folder on a server, put this in the SSH user's config there.

```json
{
  "dest": "/media/downloads"
}
```

The account that runs the download needs write access to the folder or its parent, and to the state directory.

### Named folders

Give folders short names to pick them from a numbered menu. Paths must be absolute on the machine that downloads. These folders belong to the default `host`, or to this computer if there is none.

```json
{
  "host": "nas",
  "destinations": {
    "Linux images": "/media/downloads/linux",
    "Archives": "/media/downloads/archives"
  }
}
```

### Several machines

Use `targets` to choose a machine and a folder each time you open something from your desktop or with `tessera open`. Once `targets` is present, the top-level `destinations` setting is ignored.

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
        { "name": "Shows", "path": "/srv/media/Shows" }
      ]
    }
  ]
}
```

- Every target needs a `name`. Leave out `host` for this computer, or set it to an SSH alias or `user@hostname`.
- List each machine once, and give its folders distinct names.
- Menus follow the order in the file.
- Replace the example paths with real ones. On macOS, a home folder looks like `/Users/alex`.
- Leave out `destinations` to type paths by hand.

`targets` does not change which machine `download`, `status`, `attach` and `stop` use. That is still the top-level `host`. Magnet downloads started with `download` offer the folders listed for that machine.

## Download on a server over SSH

The server does the downloading and keeps the files, progress and logs. Your computer only sends the torrent or magnet link and shows the dashboard.

Install the same Tessera version on both machines. Tessera uses your SSH configuration and cannot answer password prompts, so first check that this works without asking for anything. Replace `nas` with your SSH alias.

```sh
ssh -o BatchMode=yes nas tessera --version
```

Then add `--host` to the usual commands.

```sh
tessera --host nas download ~/Downloads/example.torrent --dest /media/downloads
tessera --host nas download --dest /media/downloads --detach -- "PASTE_MAGNET_LINK_HERE"
tessera --host nas status
tessera --host nas attach example
tessera --host nas stop example
```

| How you start it | What happens |
| --- | --- |
| `download` in a terminal | Starts in the background on the server and attaches. `Esc` closes the view and the download continues. |
| `download --detach` or `open` | Returns once the server reports that it started. Use the printed status command to check the result. |
| `download --headless`, or redirected output without `--detach` | Runs in the foreground, so keep the SSH connection open. |

- `--dest`, `--state-dir` and `--log-file` refer to paths on the server. Use absolute paths, so your local shell doesn't expand `~` to your own home folder.
- A magnet download started in a terminal without `--dest` asks on your computer for a folder on the server.
- A local `.torrent` file (up to 64 MiB) or magnet link (up to 64 KiB) is sent over SSH.
- Tessera never falls back to another machine. If it can't confirm that a download started, run `status` before retrying.
- Some servers kill your processes when you log out. Check that before leaving a download unattended.

## Desktop integration

Opening a torrent from your desktop opens a terminal, asks any questions it needs, and starts the download in the background.

First set a default folder in the [config file](#configuration) on the machine that downloads. Without `dest`, [named folders](#named-folders) or [`targets`](#several-machines), opening a `.torrent` file fails with `set a destination`.

```json
{
  "dest": "~/Downloads/Torrents"
}
```

### Linux

Put `tessera` in a permanent location, then run these commands in your desktop account, even if downloads run on a server.

```sh
tessera install-desktop
xdg-mime default tessera.desktop application/x-bittorrent
```

To also open magnet links from your browser, run these.

```sh
tessera install-desktop --magnet
xdg-mime default tessera-magnet.desktop x-scheme-handler/magnet
xdg-mime query default x-scheme-handler/magnet
```

The handlers are written to `~/.local/share/applications`, or `$XDG_DATA_HOME/applications`. They remember where the binary is, so run the install command again if you move it.

With `notify-send` and a notification service, you also get desktop notifications. Downloads on this computer report when they complete or fail. Downloads on a server do not.

### macOS

The handler installer is part of the source code, so clone the repository first.

```sh
git clone https://github.com/filipmilo/bittorrent-protocol.git
cd bittorrent-protocol
./packaging/macos/install-handler "$(command -v tessera)"
```

This creates `~/Applications/Tessera Terminal.app`. For `.torrent` files, choose **Tessera Terminal** from Finder's **Open With** menu. To send it a magnet link, use `open`.

```sh
open -a "$HOME/Applications/Tessera Terminal.app" "PASTE_MAGNET_LINK_HERE"
```

To make it the default magnet handler, install [duti](https://github.com/moretension/duti/blob/master/duti.1) and run this.

```sh
duti -s io.github.filipmilo.tessera.terminal magnet
```

If you move the binary, move the old app aside and run the installer again.

### The `open` command

Desktop handlers run `tessera open`, which you can also run yourself.

```sh
tessera open -- "PASTE_MAGNET_LINK_HERE"
```

With `targets` configured, you choose a machine and then a folder. Without them, `open` uses the configured `host` or this computer, and asks for a folder for magnet links, and for `.torrent` files when that machine has named folders. Other `.torrent` files are saved to that machine's `dest`.

Skip the questions with `--local` or `--host` and an absolute `--dest`. Running `open` without a terminal requires `--dest` whenever it would ask for a folder, and also `--local` or `--host` when `targets` is configured.

```sh
tessera --local open --dest "$HOME/Downloads" -- "PASTE_MAGNET_LINK_HERE"
tessera --host tessera open --dest /srv/media/Movies -- "PASTE_MAGNET_LINK_HERE"
```

Opening the same torrent again on the same machine reuses its saved folder. A local reopen doesn't ask. An SSH reopen may still ask, but the server keeps using the saved folder.

Unlike `download`, a new download started with `open` refuses to write over an existing file or folder of the same name. To save it elsewhere, pass `download --dest` with an empty folder.

## Running in a container

There is no published image yet. Build a Linux image that has the `tessera` binary on its `PATH`. This example calls it `tessera:local`.

```sh
mkdir -p "$HOME/Downloads" "$HOME/.local/state/tessera-container"

docker run --rm \
  -v "$HOME/Downloads:/downloads" \
  -v "$HOME/.local/state/tessera-container:/state" \
  -v "$HOME/Downloads/example.torrent:/input.torrent:ro" \
  -e TESSERA_STATE_DIR=/state \
  --entrypoint tessera tessera:local \
  download /input.torrent --dest /downloads --headless
```

Keep both writable mounts so that later runs can resume.

## Troubleshooting

| Problem | What to do |
| --- | --- |
| Opening a torrent fails with `set a destination` | Add `dest` to the config file on the machine that downloads. |
| A magnet link without trackers fails | Use a `.torrent` file, or a magnet link with a supported tracker. |
| `attach` or `stop` matches several downloads | Use a longer piece of the info hash from `status`. |
| `status` shows `failed` | Check `tessera.log` in the state directory and run `tessera status --json`. |
| `status` shows `interrupted` | The download hasn't reported for more than 15 seconds. Check the log, then run the same `download` command again. |
| Saved files are missing, replaced or resized | Inspect them, then resume with `download --recheck`. |
| Resuming a download from an older version | Check the folder, then run `download` with `--dest` and `--recheck` on the same machine. |
| Downloads from a pre-release build are missing | Pass your previous state directory with `--state-dir`. |
| `stop` has no effect on an old download | The process that runs it must support stop requests. |
| A desktop handler stopped working | Run the handler installer again, especially if you moved the binary. |

## Reference

### State and logs

Tessera keeps each download's progress record, a copy of the torrent, a lock and a socket in the state directory. The first of these that is set wins.

1. `--state-dir`
2. `TESSERA_STATE_DIR`
3. `$XDG_STATE_HOME/tessera`
4. `~/.local/state/tessera`

Only one process can download a given torrent per state directory. Use a separate output location for each torrent.

Headless downloads in the foreground log to standard output. Dashboard and background downloads log to `tessera.log` in the state directory. Change this with `--log-file`.

### Command help

<details>
<summary><code>tessera --help</code></summary>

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

</details>

<details>
<summary><code>tessera download --help</code></summary>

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
      --headless         Run in the foreground without the TUI
      --detach           Start a background download
  -h, --help             Print help
```

</details>

<details>
<summary><code>tessera open --help</code></summary>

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

</details>

<details>
<summary><code>tessera install-desktop --help</code></summary>

```text
Install desktop handlers for the current user

Usage: tessera install-desktop [OPTIONS]

Options:
      --host <HOST>  Run on an SSH host instead of the configured target
      --magnet       Also install the magnet URI handler
      --local        Run on this machine, ignoring the configured host
  -h, --help         Print help
```

</details>

<details>
<summary><code>tessera status --help</code></summary>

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

</details>

<details>
<summary><code>tessera attach --help</code></summary>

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

</details>

<details>
<summary><code>tessera stop --help</code></summary>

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

</details>

### Protocol support

Tessera tries trackers tier by tier and moves to the next one if a tracker fails or takes more than 15 seconds. UDP announces go straight to the tracker, so an HTTP proxy does not carry them.

| Supported | BEP |
| --- | --- |
| `.torrent` parsing, single-file and multi-file | [3](https://www.bittorrent.org/beps/bep_0003.html) |
| HTTP and HTTPS tracker announces with periodic re-announces | [3](https://www.bittorrent.org/beps/bep_0003.html) |
| IPv4 UDP tracker announces, including path and query | [15](https://www.bittorrent.org/beps/bep_0015.html), [41](https://www.bittorrent.org/beps/bep_0041.html) |
| Multiple trackers (`announce-list`) | [12](https://www.bittorrent.org/beps/bep_0012.html) |
| Compact peer lists | [23](https://www.bittorrent.org/beps/bep_0023.html) |
| Peer handshake, download-side messages and keep-alives | [3](https://www.bittorrent.org/beps/bep_0003.html) |
| SHA-1 piece verification with retry on mismatch | [3](https://www.bittorrent.org/beps/bep_0003.html) |
| v1 magnet links and metadata exchange, with trackers or verified cached metadata | [9](https://www.bittorrent.org/beps/bep_0009.html), [10](https://www.bittorrent.org/beps/bep_0010.html) |
| Request pipelining, rarest-first selection (random first pieces), end-game mode | |
| Sparse file preallocation and resume | |

| Not supported | BEP |
| --- | --- |
| Uploading, seeding and incoming connections | [3](https://www.bittorrent.org/beps/bep_0003.html) |
| DHT | [5](https://www.bittorrent.org/beps/bep_0005.html) |
| Peer exchange (PEX) | [11](https://www.bittorrent.org/beps/bep_0011.html) |
| IPv6 peers | [7](https://www.bittorrent.org/beps/bep_0007.html) |
| Fast extension | [6](https://www.bittorrent.org/beps/bep_0006.html) |
| Padding files | [47](https://www.bittorrent.org/beps/bep_0047.html) |
| BitTorrent v2 | [52](https://www.bittorrent.org/beps/bep_0052.html) |
| Protocol encryption (MSE/PE) | |
| Selective file download | |
| Bandwidth limits | |
| Several torrents in one process | |

### Architecture

| Path | Responsibility |
| --- | --- |
| [`src/main.rs`](src/main.rs) | Routes commands and sets up logging and the dashboard |
| [`src/cli.rs`](src/cli.rs) | Commands, flags, state directory and download mode |
| [`src/config.rs`](src/config.rs) | Picks the machine and folder from flags and settings |
| [`src/remote.rs`](src/remote.rs) | Sends requests over SSH and opens remote dashboards |
| [`src/desktop.rs`](src/desktop.rs) | Linux desktop handlers, folder prompts and launch results |
| [`src/detach.rs`](src/detach.rs) | Starts background downloads and waits for them to confirm |
| [`src/headless.rs`](src/headless.rs) | Foreground downloads without a dashboard and graceful shutdown |
| [`src/status.rs`](src/status.rs) | Reads saved state and formats the status table |
| [`src/attach.rs`](src/attach.rs) | Connects the dashboard to a running download |
| [`src/protocol/`](src/protocol/) | Metainfo, trackers, peers, piece selection, verification, storage and resume |
| [`src/tui/`](src/tui/) | Dashboard and exit summary |

## Contributing and license

See [CONTRIBUTING.md](CONTRIBUTING.md) for build checks, code style and commit conventions, and [magnet lifecycle verification](verification/README.md) for the formal model and its checks.

Choose either the [MIT License](LICENSE-MIT) or the [Apache License, Version 2.0](LICENSE-APACHE).
