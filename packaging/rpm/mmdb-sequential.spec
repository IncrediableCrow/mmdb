Name: mmdb-experimental-preview
Version: 0.1.0
Release: 0.7.preview%{?dist}
Summary: MMDB experimental local-profile binaries
License: PostgreSQL AND MIT AND Apache-2.0 AND BSD-3-Clause
Source0: %{name}-%{version}-%{_arch}.tar.gz
ExclusiveArch: x86_64 aarch64
AutoReqProv: yes
%global debug_package %{nil}
# Частные библиотеки под /opt доступны пакетным ELF через RUNPATH.
%global __provides_exclude ^lib(ecpg|ecpg_compat|pgtypes|pq|pqwalreceiver)[.]so
%global __requires_exclude ^lib(ecpg|ecpg_compat|pgtypes|pq|pqwalreceiver)[.]so
# Контроллер сверяет SHA-256 PostgreSQL с manifest после установки.
%global __os_install_post %{nil}

%description
Изолированная сборка PostgreSQL 18.4 p91-core-1 и MMDB для экспериментов.
Профиль p10-local активируется через конфигурацию и bootstrap вручную.

%prep
%setup -q -c -T
tar -xf %{SOURCE0}

%build

%install
install -d "%{buildroot}/opt/mmdb-preview"
cp -a pg bin postgres-build.json "%{buildroot}/opt/mmdb-preview/"

%files
/opt/mmdb-preview
