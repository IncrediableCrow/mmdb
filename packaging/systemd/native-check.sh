#!/usr/bin/env bash
# Выполнять на выделенном OL10 voter, после agreed drain если узел уже работал.
set -euo pipefail
[[ $(ps -p 1 -o comm=) == systemd ]]
systemctl cat mmdb
systemctl start mmdb
systemctl is-active mmdb
# Type=exec означает только startup процесса.
end=$((SECONDS+90))
while ! runuser -u mmdb-preview -- /etc/mmdb/active/bin/mmdbctl cluster health /etc/mmdb/config.json; do
    (( SECONDS < end )) || exit 1
    sleep 1
done
# Quorum может отсутствовать при последовательном запуске voters.
end=$((SECONDS+90))
while ! runuser -u mmdb-preview -- /etc/mmdb/active/bin/mmdbctl cluster readiness /etc/mmdb/config.json; do
    (( SECONDS < end )) || exit 2
    sleep 1
done
systemctl show mmdb -p MainPID -p ControlGroup -p Result -p NRestarts
journalctl -u mmdb --no-pager -n 100
# Плановая остановка выполняется отдельно, после agreed stop-execute.
