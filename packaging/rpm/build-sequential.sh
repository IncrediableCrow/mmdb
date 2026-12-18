#!/usr/bin/env bash
# Сборка из локального source tree для архитектуры текущего OL10.
set -euo pipefail
cd "$(dirname "$0")/../.."
root=$PWD
out="$root/.build/rpm-preview"
arch=$(uname -m)
case "$arch" in
  x86_64|aarch64) ;;
  *) echo "Неподдерживаемая архитектура: $arch" >&2; exit 1 ;;
esac
if [[ "$arch" != x86_64 && "${MMDB_RPM_NATIVE_SMOKE:-}" != 1 ]]; then
  echo "Для целевого RPM требуется x86_64. Для локальной проверки укажите MMDB_RPM_NATIVE_SMOKE=1." >&2
  exit 1
fi
mkdir -p "$out"/{tmp,TOP/{BUILD,RPMS,SOURCES,SPECS,SRPMS},artifacts/"$arch"}
export TMPDIR="$out/tmp"
make integration-cluster
build="$root/.build/p91-p10-local"
stage=$(mktemp -d "$TMPDIR/payload.XXXXXX")
trap 'rm -rf -- "$stage"' EXIT
mkdir -p "$stage"/{pg,bin}
cp -a "$build/install"/{bin,lib,share} "$stage/pg/"
install -m 0755 "$root/.build/mmdbctl" "$stage/bin/mmdbctl"
install -m 0644 "$build/postgres-build.json" "$stage/postgres-build.json"
case "$arch" in
  x86_64) machine='Advanced Micro Devices X86-64' ;;
  aarch64) machine=AArch64 ;;
esac
find "$stage/pg" "$stage/bin" -type f -print0 > "$stage/elf-files"
while IFS= read -r -d '' file; do
  if header=$(LC_ALL=C readelf -h "$file" 2>/dev/null); then
    if ! grep -F "$machine" <<<"$header" >/dev/null; then
      echo "Несовместимый ELF: $file" >&2
      exit 1
    fi
  fi
done < "$stage/elf-files"
# Сохраняем поиск библиотек внутри RPM при переносе с build host.
while IFS= read -r -d '' file; do
  if chrpath -l "$file" >/dev/null 2>&1; then
    relative=$(realpath --relative-to="$(dirname "$file")" "$stage/pg/lib")
    chrpath -r "\$ORIGIN/$relative" "$file"
  fi
done < "$stage/elf-files"
python3 - "$stage" <<'PYMANIFEST'
import hashlib
import json
import sys
from pathlib import Path

stage = Path(sys.argv[1])
manifest = stage / "postgres-build.json"
data = json.loads(manifest.read_text())
data["build_tree_server_sha256"] = data["server_sha256"]
data["server_sha256"] = hashlib.sha256((stage / "pg/bin/postgres").read_bytes()).hexdigest()
manifest.write_text(json.dumps(data, ensure_ascii=False, indent=2) + "\n")
PYMANIFEST
# Расширение проверяет SHA-256 PostgreSQL при загрузке.
mkdir "$stage/extension"
cp "$build/extension"/{Makefile,*.c,*.h,*.control,*.sql} "$stage/extension/"
server_sha=$(sha256sum "$stage/pg/bin/postgres")
sed -i "s/^#define MMDB_SERVER_SHA256 .*/#define MMDB_SERVER_SHA256 \"${server_sha%% *}\"/" "$stage/extension/p1_build.h"
make -C "$stage/extension" all
install -m 0755 "$stage/extension/mmdb.so" "$stage/pg/lib/postgresql/mmdb.so"
if chrpath -l "$stage/pg/lib/postgresql/mmdb.so" >/dev/null 2>&1; then
  chrpath -r '$ORIGIN/..' "$stage/pg/lib/postgresql/mmdb.so"
fi
LC_ALL=C readelf -h "$stage/pg/lib/postgresql/mmdb.so" | grep -F "$machine"
archive="$out/TOP/SOURCES/mmdb-experimental-preview-0.1.0-$arch.tar.gz"
tar --sort=name --mtime=@0 --owner=0 --group=0 --numeric-owner -czf "$archive" -C "$stage" pg bin postgres-build.json
rpmbuild -bb --define "_topdir $out/TOP" --define "_tmppath $out/tmp" --define "source_date_epoch_from_changelog 0" packaging/rpm/mmdb-sequential.spec
output="$out/artifacts/$arch"
package=$(rpm -q --specfile --qf '%{NAME}-%{VERSION}-%{RELEASE}.%{ARCH}.rpm' packaging/rpm/mmdb-sequential.spec)
install -m 0644 "$out/TOP/RPMS/$arch/$package" "$stage/postgres-build.json" "$output/"
(
  cd "$output"
  sha256sum "$package" > SHA256SUMS
  rpm -qpi "$package" > rpm-info.txt
  rpm -qpR "$package" > rpm-requires.txt
  rpm -qpl "$package" > rpm-files.txt
)
