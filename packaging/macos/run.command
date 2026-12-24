#!/bin/sh
set -eu

case "$0" in
    /tmp/tessera.????????/open.command|/private/tmp/tessera.????????/open.command)
        request_dir=${0%/*} ;;
    *) printf 'Run this script through the Tessera Terminal app.\n' >&2; exit 1 ;;
esac

remove_request() {
    /bin/rm -f "$request_dir/request" "$request_dir/tessera-path" "$request_dir/open.command"
    /bin/rmdir "$request_dir"
}

trap remove_request EXIT
trap 'exit 1' HUP INT TERM

request=$(/bin/cat "$request_dir/request" && printf .)
tessera=$(/bin/cat "$request_dir/tessera-path" && printf .)
request=${request%.}
tessera=${tessera%.}

remove_request
trap - EXIT
exec "$tessera" open -- "$request"
