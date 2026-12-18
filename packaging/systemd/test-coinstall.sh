#!/usr/bin/env bash
# Тест shared unit/config в отдельном rpmdb. Scriptlets требуют native root
# и systemd manager, поэтому здесь проверяется исключительно payload.
set -euo pipefail
started=$(date +%s%N)
trap 'echo "duration_ms=$((($(date +%s%N)-started)/1000000))"' EXIT
old=$(realpath "$1")
new=$(realpath "$2")
root=$(realpath -m "$3")
[[ ! -e "$root" ]]
mkdir -p "$root"
rpm --root "$root" --initdb
rpm --root "$root" -i --nodeps --noscripts "$old" "$new"
mapfile -t installed < <(rpm --root "$root" -q --qf '%{VERSION}-%{RELEASE}\n' mmdb-runtime-p13)
[[ ${#installed[@]} == 2 ]]
old_evr=$(rpm -qp --qf '%{VERSION}-%{RELEASE}' "$old")
new_evr=$(rpm -qp --qf '%{VERSION}-%{RELEASE}' "$new")
unit="$root/usr/lib/systemd/system/mmdb.service"
config="$root/etc/mmdb/runtime.conf"
[[ -f "$unit" && -f "$config" ]]
printf '\n# operator fixture\n' >> "$config"
mkdir -p "$root/var/lib/mmdb"
printf 'preserve\n' > "$root/var/lib/mmdb/fixture"
ln -s "/opt/mmdb-p13/$new_evr" "$root/etc/mmdb/active"
sha256sum "$unit" "$config" "$root/var/lib/mmdb/fixture" > "$root/before.sha256"
rpm --root "$root" -e --nodeps --noscripts "mmdb-runtime-p13-$old_evr"
sha256sum -c "$root/before.sha256"
[[ $(readlink "$root/etc/mmdb/active") == "/opt/mmdb-p13/$new_evr" ]]
[[ -f "$root/opt/mmdb-p13/$new_evr/bin/mmdbctl" ]]
[[ ! -d "$root/opt/mmdb-p13/$old_evr" ]]
rpm --root "$root" -e --nodeps --noscripts "mmdb-runtime-p13-$new_evr"
[[ -f "$root/var/lib/mmdb/fixture" && ! -e "$unit" ]]
[[ -f "$config.rpmsave" || -f "$config" ]]
echo 'PASS: isolated side-by-side payload, operator config and data preservation'
