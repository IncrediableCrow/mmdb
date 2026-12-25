#!/usr/bin/env bash
# Создаёт source bundle с pinned Go modules и RPM/SRPM для текущей OL10.
set -euo pipefail
cd "$(dirname "$0")/../.."
root=$PWD
. /etc/os-release
[[ "$ID" == ol && "${VERSION_ID%%.*}" == 10 ]] || { echo 'Требуется OL10' >&2; exit 1; }
case $(uname -m) in x86_64|aarch64);; *) exit 1;; esac
: "${PG_SOURCE_ARCHIVE:?Укажите проверенный PostgreSQL 18.4 source archive}"
source=$(realpath "$PG_SOURCE_ARCHIVE")
expected=$(python3 -c 'import json;print(json.load(open("protocol/manifest/versions.json"))["postgres"]["sha256"])')
printf '%s  %s\n' "$expected" "$source" | sha256sum -c -
out=${MMDB_P13_RPM_OUT:-"$root/.build/p13/rpm"}
[[ ! -e "$out" ]] || { echo "Каталог сборки уже существует $out" >&2; exit 1; }
mkdir -p "$out"/{tmp,TOP/{BUILD,BUILDROOT,RPMS,SOURCES,SPECS,SRPMS},artifacts}
export TMPDIR="$out/tmp" GOCACHE=${GOCACHE:-"$root/.build/go-cache"} GOMODCACHE=${GOMODCACHE:-"$root/.build/gomod"} GOTOOLCHAIN=local
python3 scripts/build.py toolchain go
go mod download
go mod verify
src="$out/tmp/mmdb-p13-0.1.0"
mkdir -p "$src/packaging/rpm"
cp -a src protocol scripts tests Makefile go.mod go.sum README.md THIRD_PARTY_NOTICES.md licenses "$src/"
cp -a packaging/systemd "$src/packaging/"
cp -a packaging/bootstrap packaging/monitoring "$src/packaging/"
cp packaging/rpm/{stage.sh,build-deps.sh,go-toolchain.py,test-package.py,test-cluster.py,prepare-three-nodes.py} "$src/packaging/rpm/"
find "$src" -type d -name __pycache__ -prune -exec rm -rf {} +
go mod vendor -o "$src/vendor"
archive="$out/TOP/SOURCES/mmdb-p13-0.1.0.tar.gz"
tar --sort=name --mtime="@${SOURCE_DATE_EPOCH:-0}" --owner=0 --group=0 --numeric-owner -cf - -C "$out/tmp" mmdb-p13-0.1.0 | gzip -n > "$archive"
cp "$source" "$out/TOP/SOURCES/postgresql-18.4.tar.bz2"
cp packaging/rpm/mmdb-runtime.spec "$out/TOP/SPECS/"
args=(-ba --define "_topdir $out/TOP" --define "_tmppath $out/tmp" --define "source_date_epoch_from_changelog 0" --define "_smp_build_ncpus ${JOBS:-8}")
if [[ -n "${MMDB_P13_REUSE_CORE:-}" ]]; then
 args+=(--define "p13_reuse_core $(realpath "$MMDB_P13_REUSE_CORE")")
fi
rpmbuild "${args[@]}" "$out/TOP/SPECS/mmdb-runtime.spec"
find "$out/TOP/RPMS" "$out/TOP/SRPMS" -type f -name '*.rpm' -exec cp {} "$out/artifacts/" \;
(cd "$out/artifacts"; sha256sum *.rpm > SHA256SUMS; for rpm_file in *.rpm; do rpm -qpi "$rpm_file" > "$rpm_file.info"; rpm -qpR "$rpm_file" > "$rpm_file.requires"; rpm -qpl "$rpm_file" > "$rpm_file.files"; done)
sha256sum "$archive" "$out/TOP/SOURCES/postgresql-18.4.tar.bz2" > "$out/artifacts/SOURCE-SHA256SUMS"
rpm -q $(packaging/rpm/build-deps.sh --print) > "$out/artifacts/build-dependencies.txt"
go version > "$out/artifacts/go-version.txt"

# Публикуем также точные manifests из готового runtime RPM.
runtime=$(find "$out/artifacts" -maxdepth 1 -name 'mmdb-runtime-p13-*.rpm' ! -name '*-devel-*' ! -name '*.src.rpm')
version=$(rpm -qp --qf '%{VERSION}-%{RELEASE}' "$runtime")
for manifest in build-provenance.json postgres-build.json; do
 rpm2cpio "$runtime" | cpio -i --quiet --to-stdout "./opt/mmdb-p13/$version/$manifest" > "$out/artifacts/$manifest"
 python3 -m json.tool "$out/artifacts/$manifest" >/dev/null
done
(cd "$out/artifacts"; sha256sum build-provenance.json postgres-build.json > MANIFEST-SHA256SUMS)

# Доставка выполняется отдельно, после applicable qualification.
echo "После квалификации: python3 packaging/rpm/deliver-runtime.py '$runtime' --qualified-sha256 <SHA256>"
