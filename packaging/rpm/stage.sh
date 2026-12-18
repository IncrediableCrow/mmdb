#!/usr/bin/env bash
# Формирует отдельный RPM payload с точными bindings ABI 5.
set -euo pipefail
repo=$PWD
build=$(realpath "$1")
stage=$2
mode=$3
[[ ! -e "$stage" ]] || { echo 'Payload уже существует' >&2; exit 1; }
mkdir -p "$stage"/{pg,bin}
cp -a "$repo/licenses" "$stage/"
cp "$repo/THIRD_PARTY_NOTICES.md" "$stage/"
# Проверяем источники extension и сервер до копирования и relocation.
python3 - "$build" <<'PY'
import hashlib,json,sys
from pathlib import Path
b=Path(sys.argv[1]);m=json.loads(Path('protocol/manifest/versions.json').read_text());stamp=json.loads((b/'postgres-build.json').read_text());expected=m['postgres_p122a']
def sha(p):return hashlib.sha256(p.read_bytes()).hexdigest()
assert stamp['postgres']['version']=='18.4' and stamp['patch']==expected
assert stamp['server_sha256']==sha(b/'install/bin/postgres')
for f,d in expected['extension_files'].items():assert sha(b/'extension'/f)==d,f
for f,d in expected['files'].items():assert sha(b/'patched'/f)==d,f
PY
cp -a "$build/install/"{bin,lib,share,include} "$stage/pg/"
install -m 0755 "$repo/.p13-mmdbctl" "$stage/bin/mmdbctl"
cp "$build/postgres-build.json" "$stage/postgres-build.json"
case $(uname -m) in
 x86_64) machine='Advanced Micro Devices X86-64';;
 aarch64) machine=AArch64;;
 *) exit 1;;
esac
# Относительный RUNPATH для частных PostgreSQL libraries, без host prefix.
while IFS= read -r -d '' file; do
 if header=$(LC_ALL=C readelf -h "$file" 2>/dev/null); then
  grep -Fq "$machine" <<<"$header" || { echo "Несовместимый ELF $file" >&2; exit 1; }
  if chrpath -l "$file" >/dev/null 2>&1; then
   relative=$(realpath --relative-to="$(dirname "$file")" "$stage/pg/lib")
   chrpath -r "\$ORIGIN/$relative" "$file"
  fi
 fi
done < <(python3 - "$stage" <<'PYELF'
import os,sys
from pathlib import Path
for p in Path(sys.argv[1]).rglob('*'):
    if p.is_file() and not p.is_symlink():
        with p.open('rb') as f:
            if f.read(4)==b'\x7fELF':
                sys.stdout.buffer.write(os.fsencode(p)+b'\0')
PYELF
)
ext=$(mktemp -d "${TMPDIR:?}/p13-extension.XXXXXX")
trap 'rm -rf -- "$ext"' EXIT
cp "$build/extension/"{Makefile,*.c,*.h,*.control,*.sql} "$ext/"
server=$(sha256sum "$stage/pg/bin/postgres"); server=${server%% *}
sed -i "s/^#define MMDB_SERVER_SHA256 .*/#define MMDB_SERVER_SHA256 \"$server\"/" "$ext/p1_build.h"
make -C "$ext" all
install -m 0755 "$ext/mmdb.so" "$stage/pg/lib/postgresql/mmdb.so"
if chrpath -l "$stage/pg/lib/postgresql/mmdb.so" >/dev/null 2>&1; then
 chrpath -r '$ORIGIN/..' "$stage/pg/lib/postgresql/mmdb.so"
fi
LC_ALL=C readelf -h "$stage/pg/lib/postgresql/mmdb.so" | grep -F "$machine"
install -m 0644 "$build/postgresql-18.4/COPYRIGHT" "$stage/postgresql-COPYRIGHT"
python3 - "$stage" "$mode" <<'PY'
import hashlib,json,sys,os
from pathlib import Path
stage=Path(sys.argv[1]);stamp_path=stage/'postgres-build.json';stamp=json.loads(stamp_path.read_text())
def sha(p):return hashlib.sha256(p.read_bytes()).hexdigest()
stamp['build_tree_server_sha256']=stamp['server_sha256'];stamp['server_sha256']=sha(stage/'pg/bin/postgres');stamp['extension_sha256']=sha(stage/'pg/lib/postgresql/mmdb.so')
stamp_path.write_text(json.dumps(stamp,ensure_ascii=False,indent=2)+'\n')
provenance=dict(format=1,build_mode=sys.argv[2],mmdb_version='0.1.0-dev',postgres_version='18.4',hook_abi=5,patch_set='p122a-core-1',architecture=stamp['architecture'],protocol=1,snapshot_formats=list(range(12,17)),snapshot_profiles={'sequential':12,'variant_a':15,'variant_b':16},source_archive_sha256=os.environ['MMDB_P13_SOURCE_SHA'],postgres_source_sha256=stamp['postgres']['sha256'],go_mod_sha256=sha(Path('go.mod')),go_sum_sha256=sha(Path('go.sum')),version_manifest_sha256=sha(Path('protocol/manifest/versions.json')),server_sha256=stamp['server_sha256'],extension_sha256=stamp['extension_sha256'],controller_sha256=sha(stage/'bin/mmdbctl'),experimental_activation_default=False)
(stage/'build-provenance.json').write_text(json.dumps(provenance,ensure_ascii=False,indent=2)+'\n')
PY
