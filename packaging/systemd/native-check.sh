#!/usr/bin/env bash
# Только чтение состояния уже запущенного voter с инфраструктурной PKI.
set -euo pipefail
[[ $(cat /proc/1/comm) == systemd ]]
systemctl is-active mmdb
end=$((SECONDS+90))
until timeout 20 mmdbctl status --json; do
    (( SECONDS < end )) || exit 2
    sleep 2
done
systemctl show mmdb -p MainPID -p ControlGroup -p Result -p NRestarts
