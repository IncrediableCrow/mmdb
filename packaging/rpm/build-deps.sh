#!/usr/bin/env bash
# Предназначен для чистого OL10 build host. Runtime dependencies выводит RPM.
set -euo pipefail
. /etc/os-release
[[ "$ID" == ol && "${VERSION_ID%%.*}" == 10 ]] || exit 1
case $(uname -m) in x86_64|aarch64);; *) exit 1;; esac
packages=(rpm-build redhat-rpm-config gcc glibc-devel make binutils chrpath openssl-devel openssl util-linux bison flex m4 patch perl python3 tar gzip bzip2 cpio diffutils findutils coreutils ca-certificates)
if [[ ${1:-} == --print ]]; then printf '%s\n' "${packages[@]}"; exit 0; fi
dnf install -y "${packages[@]}"
rpm -q "${packages[@]}"
echo 'Установите Go 1.26.4 обычным пользователем: python3 packaging/rpm/go-toolchain.py .build/p13/toolchain'
