#!/bin/sh
set -eu
cd "$(dirname "$0")"
export GOWORK=off
build_dir=$(mktemp -d ./.banbot-build.XXXXXX)
trap 'rm -f "$build_dir/banbot"; rmdir "$build_dir"' EXIT
trap 'exit 1' HUP INT TERM
go build -mod=mod -trimpath -o "$build_dir/banbot" .
mv -f "$build_dir/banbot" banbot
