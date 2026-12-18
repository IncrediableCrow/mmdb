#!/usr/bin/env bash
# Проверка unit в выделенном root, без изменения PID 1 и /etc хоста.
set -euo pipefail
unit=$(realpath "$(dirname "$0")/mmdb.service")
prefix=$(realpath "$1")
root=$(realpath -m "$2")
[[ ! -e "$root" ]]
mkdir -p "$root/usr/lib/systemd" "$root/etc/mmdb/active/bin"
cp -a /usr/lib/systemd/system "$root/usr/lib/systemd/"
install -m 0644 "$unit" "$root/usr/lib/systemd/system/mmdb.service"
install -m 0755 "$prefix/bin/mmdbctl" "$root/etc/mmdb/active/bin/mmdbctl"
systemd-analyze verify --root="$root" --recursive-errors=no --man=no mmdb.service
