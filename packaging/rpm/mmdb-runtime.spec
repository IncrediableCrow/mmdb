Name: mmdb-runtime-p13
Version: 0.1.0
Release: 0.13.p13%{?dist}
Summary: MMDB PostgreSQL 18.4 ABI 5 packaging candidate
License: PostgreSQL AND MIT AND Apache-2.0 AND BSD-3-Clause
Source0: mmdb-p13-%{version}.tar.gz
Source1: postgresql-18.4.tar.bz2
ExclusiveArch: x86_64 aarch64
BuildRequires: gcc, glibc-devel, make, binutils, chrpath, openssl-devel
BuildRequires: bison, flex, m4, patch, perl, python3, tar, gzip, bzip2
BuildRequires: diffutils, findutils, coreutils
# Go 1.26.4 — отдельный pinned toolchain, проверяется в %build.
Requires: systemd, python3, openssl, util-linux, iproute
Provides: mmdb = %{version}-%{release}
AutoReqProv: yes
%global debug_package %{nil}
# Версионный prefix не должен создавать общесистемные build-id links.
%global _build_id_links none
%global __provides_exclude ^lib(ecpg|ecpg_compat|pgtypes|pq|pqwalreceiver)[.]so
%global __requires_exclude ^lib(ecpg|ecpg_compat|pgtypes|pq|pqwalreceiver)[.]so
# Нельзя менять server ELF после exact SHA binding extension.
%global __os_install_post %{nil}
%global product_prefix /opt/mmdb-p13/%{version}-%{release}

%description
Кандидат продуктовой упаковки MMDB, PostgreSQL 18.4 p122a-core-1, ABI 5.
Экспериментальные профили выключены по умолчанию. Bootstrap, запуск,
обновление и удаление данных не выполняются scriptlets пакета.

%package devel
Summary: Matching MMDB PostgreSQL headers and PGXS
Requires: %{name}%{?_isa} = %{version}-%{release}
%description devel
Server headers и PGXS соответствующей версии ABI 5.

%prep
%setup -q -n mmdb-p13-%{version}

%build
mkdir -p .build/tmp .build/go-cache .build/gomod
export TMPDIR="$PWD/.build/tmp" GOCACHE="${GOCACHE:-$PWD/.build/go-cache}" GOMODCACHE="${GOMODCACHE:-$PWD/.build/gomod}"
export GOTOOLCHAIN=local GOPROXY=off GOFLAGS=-mod=vendor
python3 scripts/build.py toolchain go
# Сохраняем pin принятых configure/compiler options; RPM автоматически
# экспортирует CC/CFLAGS. Сборка отклоняет их даже при совпадающем GCC.
unset CC CFLAGS CPPFLAGS LDFLAGS DESTDIR CXX CXXFLAGS PKG_CONFIG_PATH
export MMDB_POSTGRES_VARIANT=p122a P1_PROFILE=p13 PG_SOURCE_ARCHIVE="%{SOURCE1}"
export JOBS=%{?_smp_build_ncpus}%{!?_smp_build_ncpus:4}
%if 0%{?p13_reuse_core:1}
# Только диагностическая упаковка уже построенного из pinned sources core.
build="%{p13_reuse_core}"
mode=development-source-build-reuse
%else
python3 scripts/build.py client-trial-extension
build="$PWD/.build/p122a-p13"
mode=source-rpm-build
%endif
go build -trimpath -buildvcs=false -o .p13-mmdbctl ./src/cli
export MMDB_P13_SOURCE_SHA=$(sha256sum "%{SOURCE0}" | cut -d ' ' -f 1)
bash packaging/rpm/stage.sh "$build" "$PWD/.p13-payload" "$mode"

%install
install -d "%{buildroot}%{product_prefix}"
cp -a .p13-payload/. "%{buildroot}%{product_prefix}/"
install -D -m 0755 packaging/bootstrap/mmdbctl "%{buildroot}/usr/bin/mmdbctl"
install -d "%{buildroot}%{product_prefix}/share/monitoring"
install -m 0644 packaging/monitoring/{prometheus.yml,alerts.yml,grafana.json} "%{buildroot}%{product_prefix}/share/monitoring/"
install -D -m 0644 packaging/bootstrap/mmdb.conf "%{buildroot}/etc/mmdb/mmdb.conf"
install -D -m 0644 packaging/bootstrap/membership.py "%{buildroot}%{product_prefix}/libexec/membership.py"
install -D -m 0644 packaging/bootstrap/offline_upgrade.py "%{buildroot}%{product_prefix}/libexec/offline_upgrade.py"
install -D -m 0644 packaging/bootstrap/managed_recovery.py "%{buildroot}%{product_prefix}/libexec/managed_recovery.py"
install -D -m 0644 packaging/bootstrap/versions.py "%{buildroot}%{product_prefix}/libexec/versions.py"
install -D -m 0644 packaging/bootstrap/initialize.py "%{buildroot}%{product_prefix}/libexec/initialize.py"
install -D -m 0644 packaging/systemd/mmdb.service "%{buildroot}/usr/lib/systemd/system/mmdb.service"
install -D -m 0644 packaging/systemd/mmdb-sysusers.conf "%{buildroot}/usr/lib/sysusers.d/mmdb.conf"
install -D -m 0640 packaging/systemd/runtime.conf "%{buildroot}/etc/mmdb/runtime.conf"

%post
# Первый clean install выбирает единственный prefix. При наличии
# нескольких версий оператор сохраняет прежний выбор.
if [ ! -e /etc/mmdb/active ] && [ ! -L /etc/mmdb/active ] && [ ! -e /etc/mmdb/config.json ]; then
    set -- /opt/mmdb-p13/*/bin/mmdbctl
    if [ "$#" -eq 1 ] && [ -x "$1" ] && [ "$1" = "%{product_prefix}/bin/mmdbctl" ]; then
        ln -s "%{product_prefix}" /etc/mmdb/active || exit 1
    fi
fi
# systemd-sysusers сохраняет существующую identity. Активный prefix выбирает оператор.
if [ -x /usr/bin/systemd-sysusers ]; then
    /usr/bin/systemd-sysusers /usr/lib/sysusers.d/mmdb.conf || exit 1
fi
if [ -d /run/systemd/system ]; then
    /usr/bin/systemctl daemon-reload || :
fi

%preun
# RPM -U/erase не должен удалять выбранный installation prefix.
if [ "$(readlink -f /etc/mmdb/active 2>/dev/null || :)" = "%{product_prefix}" ]; then
    echo 'Активная версия MMDB: сначала завершите offline upgrade' >&2
    exit 1
fi
# Пока состояние transition не опубликовано на всех voters, оба prefix
# служат доказательствами exact retry и должны оставаться установленными.
python3 - "%{product_prefix}" <<'PYGUARD' || exit 1
import json
import sys
from pathlib import Path
try:
    defaults = json.loads(Path("/etc/mmdb/mmdb.conf").read_text())
    path = Path(defaults["state_root"]) / "initialization/offline-upgrade.json"
    try:
        journal = json.loads(path.read_text())
    except FileNotFoundError:
        sys.exit(0)
    if journal["phase"] not in ("START_REQUESTED", "COMPLETED", "CANCELLED"):
        prefixes = {str(Path(journal[name]["postgres_prefix"]).parent)
                    for name in ("old_config", "new_config")}
        if sys.argv[1] in prefixes:
            sys.exit("MMDB upgrade in progress")
except FileNotFoundError:
    sys.exit(0)
except (OSError, ValueError, KeyError) as error:
    sys.exit("MMDB installation state: " + str(error))
PYGUARD

%postun
if [ -d /run/systemd/system ]; then
    /usr/bin/systemctl daemon-reload || :
fi

%files
/usr/bin/mmdbctl
%config(noreplace) /etc/mmdb/mmdb.conf
%{product_prefix}/libexec
%dir %{product_prefix}/share
%{product_prefix}/share/monitoring
/usr/lib/systemd/system/mmdb.service
/usr/lib/sysusers.d/mmdb.conf
%dir /etc/mmdb
%config(noreplace) /etc/mmdb/runtime.conf
%dir /opt/mmdb-p13
%dir %{product_prefix}
%dir %{product_prefix}/pg
%{product_prefix}/bin
%{product_prefix}/pg/bin
%{product_prefix}/pg/lib
%exclude %{product_prefix}/pg/lib/postgresql/pgxs
%{product_prefix}/pg/share
%{product_prefix}/postgres-build.json
%{product_prefix}/build-provenance.json
%license %{product_prefix}/postgresql-COPYRIGHT
%license %{product_prefix}/licenses
%license %{product_prefix}/THIRD_PARTY_NOTICES.md

%files devel
%{product_prefix}/pg/include
%{product_prefix}/pg/lib/postgresql/pgxs
