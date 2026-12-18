#!/usr/bin/env bash
# Скачивает входы сборки рядом с исходниками MMDB.
set -euo pipefail
cd "$(dirname "$0")/../.."
mkdir -p "$PWD/.build/tmp" "$PWD/.build/go-cache" "$PWD/.build/gomod"
export TMPDIR="$PWD/.build/tmp"
export GOCACHE="$PWD/.build/go-cache"
export GOMODCACHE="$PWD/.build/gomod"
export GOTOOLCHAIN=local
python3 scripts/build.py toolchain go
MMDB_POSTGRES_VARIANT=p91 P1_PROFILE=p10-local python3 scripts/build.py source
go mod download
go mod verify
