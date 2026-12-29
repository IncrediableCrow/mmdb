# MMDB

MMDB — экспериментальная распределённая multi-master система на базе PostgreSQL 18.4. Она позволяет выполнять поддерживаемые SQL-транзакции на нескольких независимых участниках кластера, согласовывать их результаты и восстанавливать данные после отказов.

## Независимые измерения на трёх серверах

[Инструкция к mmdb-bench](packaging/bench/QUICKSTART.txt) описывает установку
RPM 0.20 с готовой PKI, безопасные проверки, профили, запуск и сверку.
Для сборки автономного инструмента из корня репозитория выполните

```bash
python3 -B packaging/bench/test_bench.py
python3 -B packaging/bench/build.py mmdb-bench.pyz
./mmdb-bench.pyz guide
```

Сервер работает независимо от инструмента. Базовый сценарий использует
три локальных генератора libpq с общим идентификатором и временем начала.
Для проверки установленных SSH-программ отдельно задайте
`mmdb-bench preflight --no-ssh`. Обычная проверка допускает их наличие.
Для синхронного mixed на трёх узлах задайте общий `--start-at`, новый
`--run-id`, `--prepare-budget 180` и `--all-voters`. Раздел 7 инструкции
описывает проверку готовности, сбор частичных результатов и безопасное
продолжение подготовки. Измеряемые запросы выполняются однократно.


## Quick Start

На трёх новых серверах Oracle Linux 10 необходимы одинаковая версия MMDB,
взаимная доступность TCP 57431 и 57432, однозначно разрешаемые IPv4-адреса.
Администратор запускает init от root с одного из участников.

### Предварительно установленные сертификаты

Установите сертификаты корпоративной PKI и одинаковую политику `bootstrap_peers`
на трёх участниках. Порядок подготовки файлов и пример политики приведены
в разделе [Сертификаты](#сертификаты). SSH для этого режима не требуется.
На каждом сервере при наличии настроенного репозитория RPM выполните:

```sh
dnf install mmdb
systemctl enable --now mmdb
```

Сервис нового узла ожидает инициализацию. На любом из трёх серверов:

```sh
mmdbctl init db1.example.net db2.example.net db3.example.net --profile multimaster
mmdbctl status
```

### Автоматическая подготовка сертификатов

Для этого режима требуется дополнительный пакет openssh-clients и заранее
настроенный доверенный SSH-доступ root ко всем трём узлам, с проверенными host
keys и неинтерактивной аутентификацией. После установки MMDB и запуска сервиса:

```sh
mmdbctl init node-1 node-2 node-3 --generate-certs --profile multimaster
mmdbctl status
```

`multimaster` явно выбирает конкурентный экспериментальный профиль.
Обычный init без `--profile` сохраняет последовательный профиль и выключенные
experimental flags. `--generate-certs` создаёт CA на первом по IPv4 узле,
закрытые ключи участников создаются локально. После подготовки используется
native mTLS management. Продление generated certificates требует отдельной
административной процедуры. При отсутствующей или недействительной
предоставленной PKI init завершится ошибкой. Повтор той же команды продолжает
durable bootstrap либо сообщает о завершённой установке.

```sh
mmdbctl health --json
mmdbctl nodes --json
```

Проверки на независимых физических серверах с systemd остаются открытыми.
Локальный сетевой стенд использует реальные mTLS, PostgreSQL и GCS.

## Назначение и возможности

Система предназначена для исследования согласованной записи в кластере PostgreSQL с независимыми узлами в нескольких ЦОД. Клиенты используют стандартный PostgreSQL wire protocol, Simple Query и Extended Query. Специальный драйвер, обязательные transaction keys и изменения клиентских приложений не требуются.

Реализованы распределённые транзакции, certification, ordered apply, восстановление IST и логическая передача snapshot (S1), динамическое управление membership, runtime fencing, automatic retention и compaction сегментированного GCS WAL. Все распределённые экспериментальные режимы требуют явной активации оператором.

## Архитектура

Каждый voter содержит собственную PGDATA, PostgreSQL с MMDB extension, локальный runtime Global Communication Service (GCS) и долговечное состояние GCS. Участники согласовывают команды через Raft. Для кластера из трёх voters требуется большинство из двух.

```mermaid
flowchart TB
    C[Стандартные PostgreSQL clients]
    C --> A[PostgreSQL + MMDB extension A]
    C --> B[PostgreSQL + MMDB extension B]
    C --> D[PostgreSQL + MMDB extension C]
    A <--> G1[GCS A]
    B <--> G2[GCS B]
    D <--> G3[GCS C]
    G1 <-->|Raft mTLS| G2
    G2 <-->|Raft mTLS| G3
    G3 <-->|Raft mTLS| G1
    G1 --> S1[(WAL, snapshot, archive)]
    G2 --> S2[(WAL, snapshot, archive)]
    G3 --> S3[(WAL, snapshot, archive)]
```

GCS хранит согласованные полномочия исполнения, immutable decisions, canonical MWS, receipts и непрерывный RELEASE. PostgreSQL атомарно фиксирует пользовательский эффект, marker и локальный prefix. Archive сохраняет авторитетную историю результатов, а независимая attestation и recovery pins защищают материал, необходимый для восстановления.

## Транзакционная модель

Основной конкурентный профиль допускает несколько speculative execution domains и единственное право финализации до strict RELEASE. Дополнительный экспериментальный профиль допускает не более двух pending ordered positions с одним правом Decide и проверенным durable predecessor на origin.

```mermaid
sequenceDiagram
    participant C as Клиент
    participant P as PostgreSQL origin
    participant G as Raft GCS
    participant Q as PostgreSQL peer
    C->>P: SQL / COMMIT
    P->>G: Applicable execution authority
    P->>P: Exact statement cut и MWS capture
    P->>G: Certification и Decide
    G-->>P: Immutable agreed COMMIT
    P->>P: Original PostgreSQL COMMIT / WAL
    G->>Q: Ordered apply
    P->>G: Durable receipt
    Q->>G: Durable receipt
    G->>G: Contiguous strict RELEASE
    G-->>P: Exact outcome
    P-->>C: Successful COMMIT
    P->>G: Exact post-lock closure
```

Certification проверяет зависимости исходных statement read cuts и execution floor. Canonical MWS и original FullTransactionId сохраняются неизменными. При конфликте транзакция может получить согласованный ordered ABORT. COMMIT становится необратимым после agreed Decide. Strict RELEASE требует два distinct applicable durable receipts и продвижение без пропусков. Успешный клиентский COMMIT требует также original local completion. Повторный recovery effect сам по себе такого подтверждения не даёт.

При потере ответа клиент может получить UNKNOWN. Новый SQL представляет отдельную попытку, поэтому автоматический повтор неизвестного результата опасен. При наличии идентификатора операции административный exact lookup позволяет проверить согласованный исход. Протокол сохраняет необходимые completion obligations независимо от клиентского READY.

### SQL и ограничения

Поддерживается READ COMMITTED, проверенные формы INSERT, UPDATE, DELETE и SELECT на зарегистрированных bootstrap-таблицах `public.accounts` и `public.accounts_aux`, implicit и explicit транзакции, независимые ключи и conservative relation dependencies. Произвольные таблицы, distributed DDL, foreign keys, пользовательские triggers, deferred constraints, locking SELECT и другие уровни изоляции не квалифицированы. Предельный canonical MWS в конкурентном профиле составляет 4096 байт, до 64 операций и 64 read dependencies. Два execution domains на voter и шесть на кластер. Exact snapshot visibility требует applicable RELEASE и точной runtime authority.

## Отказоустойчивость

При потере одного voter здоровая пара может завершать immutable obligations и новые транзакции при достижимой авторитетной готовности. Потеря origin после Decide требует ordered replay и durable receipts; исход решения сохраняется. Смена Raft leader допускает exact retry. При потере quorum согласование новых решений прекращается до восстановления большинства.

IST применяет необходимый непрерывный suffix. S1 восстанавливает PGDATA из сертифицированного логического baseline и authoritative suffix, проверяет новую generation и публикует READY только с применимым доказательством. Replacement использует согласованные membership transitions. Runtime fencing исключает stale authority. Работающий процесс и доступный TCP-порт не доказывают READY.

## Системные требования

- Oracle Linux 10, PostgreSQL 18.4 с точным набором patches и hook ABI 5 для конкурентного профиля.
- RPM рассчитан на x86_64 и aarch64. Сборка и локальные проверки x86_64 выполнялись в OL10 userspace под QEMU. Native physical-server qualification для обеих архитектур остаётся открытой.
- Минимум три voters, независимые PGDATA и GCS volumes. Двусторонняя TCP-доступность peer endpoints, mTLS, DNS или статические адреса и согласованные часы.
- Дисковый запас включает PGDATA, PostgreSQL WAL, GCS WAL и snapshots, authoritative archive, staging S1, предыдущие поколения с recovery pins и temporary files. Измеряйте свободные блоки и inode при обычной работе и восстановлении. Универсальный гарантированный объём пока не установлен.

## Сборка

Из корня репозитория на Oracle Linux 10 установите системные зависимости и pinned Go toolchain.

```sh
sudo packaging/rpm/build-deps.sh
python3 packaging/rpm/go-toolchain.py .build/toolchain
# Добавьте bin из пути, напечатанного предыдущей командой, в PATH.
export PATH="$(pwd)/.build/toolchain/bin:$PATH"
mkdir -p .build/tmp .build/go-cache .build/gomod
export TMPDIR="$PWD/.build/tmp" GOCACHE="$PWD/.build/go-cache" GOMODCACHE="$PWD/.build/gomod"
go mod download
go mod verify
make go
make concurrent-cluster
```

Версии и SHA256 исходных архивов, patches, результатов их применения и Go dependencies закреплены в [manifest](protocol/manifest/versions.json), [go.mod](go.mod) и [go.sum](go.sum). Сборка загружает PostgreSQL 18.4 из закреплённого upstream source archive. Go 1.26.4 обязателен.

## RPM

```sh
MMDB_POSTGRES_VARIANT=p122a P1_PROFILE=p13 python3 scripts/build.py source
PG_SOURCE_ARCHIVE="$PWD/.build/p122a-p13/postgresql-18.4.tar.bz2" packaging/rpm/build.sh
cd .build/p13/rpm/artifacts
sha256sum -c SHA256SUMS
sudo dnf install ./mmdb-runtime-p13-0.1.0-0.10.p13.el10."$(uname -m)".rpm
rpm -V mmdb-runtime-p13
```

Сборка создаёт runtime RPM, matching devel RPM с headers и PGXS, SRPM, manifests и SHA256. Runtime prefix версионный, например `/opt/mmdb-p13/0.1.0-0.8.p13.el10`. Проверяйте `postgres-build.json` и `build-provenance.json` перед установкой. ABI extension привязан к server SHA256. Для разработки установите devel RPM той же версии.

Установка и удаление RPM сохраняют пользовательские state directories. RPM устанавливает unified systemd unit, конфигурацию по умолчанию и CLI в PATH. При первой установке единственной версии на чистой системе RPM создаёт ссылку active. Для последующих версий применяется отдельная процедура [offline upgrade](#offline-upgrade-и-rollback).

## Offline upgrade и rollback

Полное административное окно поддерживает квалифицированные пары runtime
с тремя исходными voters и профилем multimaster. Сравниваются exact SHA256
server, extension и runtime, manifest PostgreSQL 18.4, hook ABI 5, protocol
и форматы snapshot. Для иных пар, другого membership и SQL профиля требуется
отдельная квалификация. Native systemd qualification остаётся открытой.

Локально подтверждены exact offline pairs 0.7↔0.8, 0.8↔0.9 и 0.9↔0.10
с одинаковыми PostgreSQL 18.4/ABI 5 artifacts. Для пары 0.9↔0.10
используется CLI установленной версии 0.10 по versioned prefix.
Перед rollback 0.9→0.8 или 0.10→0.9 управляющий компонент проверяет старым reader
immutable snapshot/WAL и archive в согласованном STOP_ALLOWED окне,
до остановки участников. Если архив содержит `maintenance-restart-close`,
reader 0.8 возвращает `INCOMPATIBLE_PERSISTED_STATE`. Reader 0.9 поддерживает
этот тип операции. При отказе проверки rollback запрещён, требуется exact cancellation обычного
upgrade lease командой `upgrade --cancel` на координаторе, затем отмена
локальных подготовленных стадий на остальных voters. Целевой runtime
не активируется. История не переписывается. Native qualification
и rollback частично опубликованных установок остаются отдельными границами.

Следующий пример относится только к экспериментальной паре 0.20↔0.21
для x86_64. Используйте контроллер 0.21 в обоих направлениях.
Контрольные суммы runtime RPM

- 0.20 `4d170faf47fe5f51180f5454e5b6783889b1bb19fbf9c7ba189bf19a6676d632`
- 0.21 `ab89f970165da152fa0f4d9111e0a7f87dde7b2b8f756d652b9a1cefba19044c`

При rollback до выдачи STOPPED контроллер проверяет, что читатель
0.20 открывает изолированное представление текущего состояния. При
отказе остановите переход и сохраните диагностику. Не подменяйте
postgres_prefix, CURRENT или active вручную.

На каждом сервере установите новый пакет рядом с прежним через
`rpm -i`, предварительно установив его runtime dependencies.
`rpm -U` может удалить прежний versioned prefix. Для side-by-side
установки не используйте автоматическую замену NEVR через DNF.

```sh
sudo rpm -i ./mmdb-runtime-p13-0.1.0-0.21.p13.el10."$(uname -m)".rpm
/opt/mmdb-p13/0.1.0-0.21.p13.el10/bin/mmdbctl versions --json
```

Для перехода 0.20↔0.21 административный CLI вызывается из установленного
prefix 0.21 в обоих направлениях.
Ниже `ctl` обозначает этот путь. Все стадии выполняются локально на
каждом сервере под root. Management plane при полной остановке runtime
недоступен, поэтому внешняя инфраструктура передаёт между серверами
только подписанные JSON свидетельства. SSH и передача private keys не
требуются.

```sh
ctl=/opt/mmdb-p13/0.1.0-0.21.p13.el10/bin/mmdbctl
sudo "$ctl" upgrade --check --to 0.1.0-0.21.p13.el10 --json > checked.json
```

Каждый из трёх результатов содержит `proof`. Соберите соответствующий
bundle из трёх файлов, полученных с разных voters. Подписи проверяются
по действующим сертификатам кластера. Пример сборки bundle средствами
Python 3:

```sh
python3 -c 'import json,sys; print(json.dumps([json.load(open(p))["proof"] for p in sys.argv[1:]]))'     checked-1.json checked-2.json checked-3.json > checked-all.json
```

1. На одном voter выполните `sudo "$ctl" upgrade --prepare --to 0.1.0-0.21.p13.el10 --proofs checked-all.json --json`.
   Полученный `operation_id` передайте двум другим voters, которые выполняют
   ту же команду с `--operation-id ID`. Согласованный drain закрывает новые
   execution permissions, завершая существующие immutable obligations.
   Каждый voter сохраняет точное окно и persistent systemd mask.
2. Соберите три `PREPARED` proof по тому же правилу в `prepared-all.json`.
   На каждом сервере выполните `sudo "$ctl" upgrade --stop --proofs prepared-all.json --json`.
   После остановки проверяются runtime lock, отсутствие postmaster,
   согласованный snapshot и committed WAL suffix, exact lease и RELEASE.
3. Соберите три `STOPPED` proof в `stopped-all.json`.
   На каждом сервере выполните `sudo "$ctl" upgrade --to 0.1.0-0.21.p13.el10 --proofs stopped-all.json --json`.
   Публикация installation record, внутренней конфигурации и active
   выполняется под persistent mask. Повтор продолжает тот же переход.
4. Соберите три `INSTALLED` proof в `installed-all.json`.
   На каждом сервере выполните `sudo "$ctl" upgrade --activate --proofs installed-all.json --json`.
   Сервис может быть запущен после проверки установок всех трёх voters.
   Проверьте согласованное состояние через `mmdbctl upgrade-status --json`
   и `mmdbctl status --json`. `START_REQUESTED` означает запуск service,
   `COMPLETED` требует quorum, READY всех voters и закрытый lease.

При прерывании сохраните все полученные proof и повторите ту же стадию.
`upgrade-status` показывает durable локальный progress, selected active,
версию в config и installation record отдельно. `installation_consistent=false`
означает незавершённое переключение. Ошибки
`UPGRADE_IN_PROGRESS`, `ALL_VOTER_PROOFS_REQUIRED`,
`CONFLICTING_UPGRADE_INTENT`, `INCOMPATIBLE_PERSISTED_STATE` и
`ARTIFACT_INTEGRITY_FAILURE` требуют устранения соответствующего
препятствия. До стадии остановки доступна отмена
`upgrade --cancel` с прежним target, сначала на владельце согласованного
lease, затем на остальных. Если часть voters уже остановлена,
продолжайте согласованную операцию.

После полного запуска допускается проверка обратного перехода к исходной
версии: `sudo "$ctl" rollback --check --to 0.1.0-0.20.p13.el10 --json`.
Для rollback используются те же стадии и evidence с командой
`rollback` и прежним target. Смена программы сохраняет пользовательские
данные и согласованные COMMIT. Rollback частично опубликованного
перехода до запуска ещё не квалифицирован. Не удаляйте активный RPM,
преждевременно не снимайте mask и не запускайте старый runtime напрямую.
После завершения окна удаляйте только неактивный NEVR.

## Развёртывание

### Автоматическое начальное развёртывание

Используйте Quick Start. Параметры стандартной установки находятся
в `/etc/mmdb/mmdb.conf`. Сервисный пользователь `mmdb-preview` хранит
durable initialization plan, внутренний config и сгенерированные сертификаты
в закрытом `/var/lib/mmdb/initialization`; PGDATA и GCS находятся в
`/var/lib/mmdb/state/<member>/`, временные IPC — в `/run/mmdb/ipc`.
Порты PostgreSQL назначаются от 56431 по member ID. PostgreSQL слушает loopback.
Для нового кластера init включает существующий automatic S1 fallback
при необходимости восстановления утраченной PGDATA.

### Сертификаты

На каждом участнике разместите PEM-файлы:

| Файл | Содержимое | Владелец и mode |
| --- | --- | --- |
| `/etc/mmdb/pki/ca.crt` | Доверенные root CA из инфраструктурного trust store | `root:mmdb-preview`, 0640 |
| `/etc/mmdb/pki/node.crt` | Leaf, затем intermediate CA в порядке цепочки | `root:mmdb-preview`, 0640 |
| `/etc/mmdb/pki/node.key` | Соответствующий закрытый ключ PEM без интерактивного пароля | `mmdb-preview:mmdb-preview`, 0600 |

Каталог `/etc/mmdb/pki` может принадлежать `root:mmdb-preview` с mode 0750.
Родительские каталоги должны допускать проход сервисного пользователя и
оставаться недоступными ему для изменения. Не устанавливайте CA private key
на узлы. Для leaf нужны валидная цепочка, EKU `serverAuth, clientAuth` и
хотя бы одна точная identity участника. При init по FQDN нужен соответствующий
DNS SAN, при init по IP — соответствующий IP SAN. Для replacement требуется
IP SAN нового endpoint, при вызове по FQDN нужен также DNS SAN. Можно включать
несколько DNS SAN и общий сервисный alias. Общий alias нельзя записывать
как identity узла в политике. Используются точные SAN, wildcard и Subject CN
полномочий не предоставляют.

Политику доставьте независимо от входящих запросов init, например через
Ansible из доверенного inventory. Добавьте поля в существующий JSON
`/etc/mmdb/mmdb.conf` и сохраните остальные настройки. Каждая пара
`bootstrap_peers` связывает advertised IPv4 с отдельным точным DNS SAN
или с IP SAN. Вариант с IP использует сам IPv4 в качестве значения.
`replacement_addresses` необязателен. Перед replacement добавьте новый
адрес в доверенную конфигурацию инициатора и кандидата. Если среди surviving
voters уже есть replacements, добавьте их адреса на кандидате.

```json
{
  "bootstrap_peers": {
    "192.0.2.11": "db1.example.net",
    "192.0.2.12": "db2.example.net",
    "192.0.2.13": "db3.example.net"
  },
  "replacement_addresses": ["192.0.2.14"]
}
```

Разрешите выдачу этих точных DNS и IP только соответствующим серверам.
Доверенный корпоративный CA удостоверяет SAN, политика определяет право
на bootstrap. MMDB назначает cluster ID, member IDs и generation.
После создания кластера bootstrap policy хранится в durable plan. Действующие
кластеры с `urn:mmdb:<cluster>:<member>` сохраняют legacy policy. Переход
существующей legacy установки на SAN policy в месте эксплуатации не
поддерживается.

Проверка сертификата на первом узле:

```sh
cd /etc/mmdb/pki
openssl x509 -in node.crt -noout -subject -dates -ext subjectAltName,extendedKeyUsage
openssl verify -CAfile ca.crt -untrusted node.crt -purpose sslserver -verify_hostname db1.example.net node.crt
openssl verify -CAfile ca.crt -untrusted node.crt -purpose sslclient -verify_ip 192.0.2.11 node.crt
openssl x509 -in node.crt -noout -pubkey | openssl dgst -sha256
openssl pkey -in node.key -pubout | openssl dgst -sha256
```

Последние две команды должны вывести одинаковые SHA256 открытого ключа.
Отсутствие intermediate в `node.crt` или неправильный anchor в `ca.crt`
даёт отказ цепочки. При `BOOTSTRAP_POLICY_REQUIRED` проверьте наличие
`bootstrap_peers`. При `PEER_NOT_AUTHORIZED` или
`PEER_IDENTITY_AMBIGUOUS` сравните SAN с точной политикой и адресами
кластера. При отказе hostname проверьте именно имя из команды init.

В Vault с настроенным issuer и ролью, ограниченной именами узла, можно подписать
CSR с локально созданным ключом. Настройте роль на обе EKU и разрешите конкретные
IP и DNS. Выполняйте команды в закрытом каталоге с `umask 077`.

```sh
umask 077
openssl genpkey -algorithm EC -pkeyopt ec_paramgen_curve:secp384r1 -out node.key
openssl req -new -key node.key -subj /CN=db1.example.net -out node.csr
vault write -format=json pki_int/sign/mmdb-node csr=@node.csr \
  common_name=db1.example.net alt_names=service.example.net ip_sans=192.0.2.11 > certificate.json
jq -r '.data.certificate, .data.ca_chain[]' certificate.json > node.crt
```

Установите доверенный root отдельно в `ca.crt`. При доставке цепочки
уберите root из `node.crt`, оставив leaf первым. [Vault PKI API](https://developer.hashicorp.com/vault/api-docs/secret/pki).

Для собственного тестового CA OpenSSL может подписать тот же CSR:

```sh
cat > node.ext <<'EOF'
basicConstraints=critical,CA:FALSE
keyUsage=critical,digitalSignature,keyEncipherment,keyAgreement
extendedKeyUsage=serverAuth,clientAuth
subjectAltName=DNS:db1.example.net,DNS:service.example.net,IP:192.0.2.11
EOF
openssl x509 -req -sha384 -in node.csr -CA intermediate.crt -CAkey intermediate.key \
  -CAcreateserial -days 14 -extfile node.ext -out leaf.crt
cat leaf.crt intermediate.crt > node.crt
```

При ротации leaf или ключа сохраняйте SAN согласованного узла и trust anchor.
Проверьте новую пару, затем остановите один voter через согласованный pre-stop,
замените файлы с указанными правами и запустите сервис. Дождитесь READY перед
ротацией следующего voter. Для участника, принятого через replacement,
можно перевыпустить leaf с прежним ключом. Для смены ключа такого
участника выполните согласованный replacement на другом разрешённом
endpoint. Смена agreed IP выполняется как replacement,
а не редактированием durable plan или installation record. Обратная
установка runtime 0.10 для кластера, созданного с SAN policy, не поддерживается.

`--dry-run` выполняет проверку доступности, совместимости и identity без создания кластера.
`--config` позволяет указать другое расположение defaults для лабораторного
стенда. Для автоматизации используйте `--json`. `health` проверяет доступность
локального служебного IPC без Raft barrier. `status` дополнительно проверяет
согласованное состояние и admission. Код 0 означает доступный health или
готовый локальный член, 2 — недостаточно readiness evidence либо ожидание
init, 1 — ошибка конфигурации, IPC или административной операции.
`nodes` показывает согласованные наблюдения. При отсутствии evidence lag
возвращается как null. Имена DNS разрешаются в единственный сертифицированный IPv4.

| Endpoint | TCP порт | Направление | Аутентификация |
| --- | --- | --- | --- |
| Management | 57432 | Между узлами, до и после init | mTLS 1.3 по политике SAN участников |
| GCS/Raft и recovery transfer | 57431 | Между членами после bootstrap | mTLS, согласованный membership |
| PostgreSQL | 56431–56434 | Локальные SQL клиенты | PostgreSQL TLS и аутентификация |
| SSH | По конфигурации инфраструктуры | Только явный режим подготовки PKI | Проверенные SSH host keys |

Разрешите входящие и исходящие TCP 57431/57432 между доверенными узлами.
Management listener управляется supervisor, адрес и порт задаются через
`management_address` и `management_port` в mmdb.conf. При отсутствии quorum
он остаётся доступен, операции с согласованным состоянием требуют quorum.
API ограничен типизированными операциями и не предоставляет удалённый shell.

Init резервирует единую identity на всех трёх участниках до bootstrap.
При прерывании повторите ту же команду с любым порядком тех же адресов.
Детерминированный координатор и его durable initialization plan должны быть доступны до полного завершения
bootstrap. При утрате identity существующего участника требуется recovery. Повторный init не создаёт для него новый genesis. Не удаляйте initialization state, частичный PGDATA или ключи для
устранения ошибки. При конфликте identity операция прекращается. Смена
профиля существующего кластера требует отдельной процедуры.

Для SQL используйте стандартный psql локально с файлом
`/var/lib/mmdb/state/client.pgpass` и портом своего member. Выдавайте пароль
приложениям только после успешной инициализации.

### Управление составом

```sh
mmdbctl nodes --json
mmdbctl replace node-3 node-4 --json
```

Текущий consensus contract поддерживает три voters и согласованную замену
через временный learner. Независимые `add` и `remove` отклоняются.
Новый узел должен ожидать init и иметь ту же версию. В инфраструктурном
профиле требуется его точный IP SAN и предварительная авторизация через
`replacement_addresses`. ID выделяет MMDB. Legacy профиль использует URI
с allocator ID и выделенную CA. Команду replace
выполняют с выжившего READY voter; повтор с теми же адресами сверяет
согласованный lease и продолжает операцию. Новый участник самостоятельно
подтверждает назначение у двух surviving voters, затем существующий механизм
recovery выполняет transfer и promotion. Удалённый участник сохраняет
локальные файлы. Потеря полной локальной identity требует доверенного
replacement или отдельного восстановления; новый genesis не создаётся.

### Низкоуровневая установка и диагностика

На доверенной машине создайте конфигурации и отдельные mTLS credentials для трёх узлов с доступными peer endpoints.

```sh
python3 packaging/rpm/prepare-three-nodes.py ./cluster-config demo node-a.example node-b.example node-c.example
```

На каждом узле создайте выделенного служебного пользователя и каталоги.

```sh
id mmdb-preview >/dev/null 2>&1 || sudo useradd --system --user-group --no-create-home --shell /sbin/nologin mmdb-preview
sudo install -d -m 0750 -o root -g mmdb-preview /etc/mmdb-preview
sudo install -d -m 0700 -o mmdb-preview -g mmdb-preview /var/lib/mmdb-preview
```

Передайте по защищённому каналу только индивидуальный комплект
`node.pem`, `node.key`, `ca.pem`, `config.json` и общий
`bootstrap-password`. CA key оставьте на доверенной машине. Генератор выпускает
тестовые сертификаты сроком 30 дней. В каждом полученном config до bootstrap
установите `postgres_prefix` в
`/opt/mmdb-p13/0.1.0-0.7.p13.el10/pg`. Из защищённого staging-каталога
соответствующего узла выполните:

```sh
sudo install -m 0640 -o root -g mmdb-preview config.json ca.pem node.pem /etc/mmdb-preview/
sudo install -m 0600 -o mmdb-preview -g mmdb-preview node.key bootstrap-password /etc/mmdb-preview/
sudo runuser -u mmdb-preview -- /opt/mmdb-p13/0.1.0-0.7.p13.el10/bin/mmdbctl cluster validate /etc/mmdb-preview/config.json
sudo runuser -u mmdb-preview -- sh -c '
  MMDB_BOOTSTRAP_PASSWORD=$(cat /etc/mmdb-preview/bootstrap-password) || exit 1
  export MMDB_BOOTSTRAP_PASSWORD
  exec /opt/mmdb-p13/0.1.0-0.7.p13.el10/bin/mmdbctl cluster bootstrap /etc/mmdb-preview/config.json
'
sudo runuser -u mmdb-preview -- /opt/mmdb-p13/0.1.0-0.7.p13.el10/bin/mmdbctl cluster run /etc/mmdb-preview/config.json
```

В следующих примерах выполняйте административные команды и psql от имени
`mmdb-preview`, установив PATH к bin установленного MMDB и переменную CONFIG
в `/etc/mmdb-preview/config.json`. В шагах с несколькими узлами используйте
соответствующий локальный config и member ID.

Запускайте runtime на всех трёх узлах. Bootstrap выполняется один раз для нового кластера. В отдельной сессии проверяйте `mmdbctl cluster status "$CONFIG"`, quorum, membership и локальную `Eligible=true`. PostgreSQL слушает loopback; используйте SQL-клиент локально.

### Первичная подготовка archive и активация

Для экспериментальной distributed обработки требуется durable authoritative snapshot и действующий incremental archive. На новом пустом стенде выполните административную подготовку до выдачи доступа приложениям.

1. В одной административной сессии SQL выполните `SELECT mmdb_client.register_transaction('KEY', 'INTENT');`, затем `/*mmdb:key=KEY*/ BEGIN;`, `INSERT INTO public.accounts (id, shard, amount) VALUES (1001, 1, 20);` и `COMMIT;`. Для KEY используйте новые 32 hex-символа, для INTENT новые 64 hex-символа. Этот специальный вызов относится исключительно к начальной подготовке archive.
2. На первом voter выполните `mmdbctl cluster checkpoint-v3 CONFIG 1`. Полученный `Manifest.ID` передайте другим voters командой `mmdbctl cluster checkpoint-v3 CONFIG MEMBER CHECKPOINT`.
3. На всех трёх выполните `mmdbctl cluster retention-baseline CONFIG MEMBER CHECKPOINT`. На первом запустите `mmdbctl cluster retention-start CONFIG CHECKPOINT OPERATION EPOCH`, используя новый operation ID и epoch из `retention-status`. Дождитесь `Local.Published` всех voters. Выполните `mmdbctl cluster archive-stage CONFIG MEMBER` на каждом, затем `archive-retire CONFIG 1` и `archive-anchor CONFIG 1` на первом. Проверьте `ActiveArchiveVersion=1`.
4. Создайте вторую административную запись тем же способом с новыми KEY и INTENT, заменив INSERT на UPDATE строки 1001. Повторите checkpoint и retention с новым operation ID. На первом выполните `archive-delta-stage CONFIG 1`, на всех `archive-delta-ack CONFIG MEMBER`, на первом `archive-retire CONFIG 1`. Проверьте `ActiveArchiveVersion=2`.
5. На всех выполните `mmdbctl cluster compact-state CONFIG MEMBER` и проверьте durable publication. Остановите все три runtime командой `mmdbctl cluster stop CONFIG` без пользовательской нагрузки. Запустите их под служебным пользователем с одинаковыми opt-in flags:

```sh
export MMDB_ATOMIC_AUTO_TRIAL=1 MMDB_RELEASE_FRESHNESS_TRIAL=1
export MMDB_P122D_EXECUTION=1 MMDB_P122E_COMMIT=1
mmdbctl cluster run "$CONFIG"
```

После exact READY используйте обычный PostgreSQL client без дополнительных параметров MMDB.

```sh
PGPASSFILE=/var/lib/mmdb-preview/state/client.pgpass \
  /opt/mmdb-p13/0.1.0-0.7.p13.el10/pg/bin/psql -X -v VERBOSITY=verbose \
  "host=127.0.0.1 port=56431 dbname=probe user=mmdb_user sslmode=require"
```

Укажите локальный порт из config. Выполните INSERT на первом voter, UPDATE на втором и DELETE на третьем, проверяя exact пользовательские данные на всех участниках после каждого COMMIT.

## Управление через systemd

Один независимый voter обслуживается одним `mmdb.service`.
GCS, PostgreSQL, recovery и maintenance принадлежат runtime MMDB.
Не запускайте отдельный PostgreSQL service для той же PGDATA.

RPM создаёт служебную учётную запись `mmdb-preview`, если она отсутствует.
Systemd создаёт частные `/run/mmdb` и `/var/lib/mmdb`. При низкоуровневой
установке можно выбрать `state_dir=/var/lib/mmdb/state` и
`ipc_dir=/run/mmdb/ipc` **до bootstrap**. Перед bootstrap подготовьте
родительские каталоги с владельцем mmdb-preview и mode 0700. Для существующей
установки сохраняйте прежние пути, UID, config и installation record.
Изменение только места config.json допустимо при неизменном содержимом.

Для низкоуровневого legacy bootstrap на остановленном подготовленном узле установите ссылку выбранной версии
и её фактическую конфигурацию. Команды выполняет оператор:

```sh
test -L /etc/mmdb/active || sudo ln -s /opt/mmdb-p13/0.1.0-0.7.p13.el10 /etc/mmdb/active
sudo install -m 0640 -o root -g mmdb-preview /etc/mmdb-preview/config.json /etc/mmdb/config.json
sudo systemctl daemon-reload
sudo systemctl enable mmdb
sudo systemctl start mmdb
sudo systemctl status mmdb
sudo journalctl -u mmdb -f
```

Первая команда предназначена для первоначального выбора версии.
При обновлении используйте описанную ниже процедуру offline upgrade. RPM сохраняет существующий выбор версии, пользовательские данные и конфигурацию.

Серверные opt-in flags задаются в `/etc/mmdb/runtime.conf`. По умолчанию
они выключены. Для уже подготовленного archive перенесите в этот файл
ровно тот набор flags, с которым работает кластер. Reload не поддерживается.

```sh
sudo runuser -u mmdb-preview -- /etc/mmdb/active/bin/mmdbctl cluster health /etc/mmdb/config.json
sudo runuser -u mmdb-preview -- /etc/mmdb/active/bin/mmdbctl cluster readiness /etc/mmdb/config.json
```

Обе команды возвращают JSON версии 1. `health` сообщает о локальном
runtime, наблюдаемом PostgreSQL и GCS без Raft barrier; exit 0 означает
ответ IPC, exit 1 — недоступность или ошибку. `readiness` выполняет
ограниченную authoritative проверку quorum, exact READY и локального
наблюдения; exit 0 означает eligibility в момент проверки, 2 — недостаточно
evidence или admission закрыт, 1 — ошибка IPC/конфигурации. Это наблюдение
не резервирует execution permission и не гарантирует следующее SQL.
Каждый запрос ограничен тремя секундами IPC. При занятом локальном worker
возвращается unknown. `systemctl active` означает состояние процесса.

Плановую остановку отдельного voter выполняйте с действующим agreed
drain/stop contract (см. следующий раздел), после `stop-execute` выполните
`sudo systemctl stop mmdb`. Для restart после согласованной остановки
используйте `sudo systemctl start mmdb` и согласованный `stop-cancel`.
`systemctl restart mmdb` выполняет process restart; применять его можно
лишь в допустимом административном окне. При физической аварии
процесс может потеряться без согласованного разрешения, immutable
obligations восстанавливаются существующим recovery contract.

Systemd посылает SIGTERM только основному runtime и ждёт graceful shutdown
до 90 секунд, после чего завершает оставшиеся процессы cgroup. При аварии
runtime или postmaster применяется Restart=on-failure, пауза 10 секунд,
не более четырёх запусков в пятиминутном окне. Ошибка preflight
installation/configuration возвращает 78 и требует вмешательства оператора.
Потеря quorum сама по себе не перезапускает процесс. После исправления
постоянной ошибки используйте `systemctl reset-failed mmdb` и
`systemctl start mmdb`. Не удаляйте PGDATA, GCS state или runtime.lock
для восстановления. Проверяйте journalctl, свободное место и inode,
installation binding, quorum и readiness. Сервис не выполняет bootstrap
вместо утраченного состояния. Exact restart-close остаётся отдельной
операцией recovery, timeout и исчезновение PID не доказывают closure.

## Конфигурация и управление

Обычная `distributed_transaction_processing` остаётся выключенной. Experimental flags задаются оператором серверного runtime. `MMDB_P123_PENDING=1` включает ограниченную очередь двух pending positions. `MMDB_P12_COMPLETION_REUSE=1`, `MMDB_P12_WITNESS_WAIT=1` и `MMDB_P12_RELEASE_COORDINATION=1` являются независимыми opt-in оптимизациями. Completion reuse является приоритетным кандидатом измерений; остальные требуют дополнительных оценок в выбранном окружении. Для последовательного профиля используются только atomic и release freshness flags.

`mmdbctl cluster status CONFIG` показывает согласованное состояние; `transaction CONFIG ID` выполняет authoritative lookup; `retention-status CONFIG` показывает ход retention. Доступны checkpoint, compaction, согласованный drain, stop-check/stop-execute/stop-cancel, replacement-allocate/replacement-start/replacement-status; точный интерфейс реализован в [CLI](src/cli/cluster.go). Для плановой остановки используйте согласованный stop contract с уникальным operation ID, последовательно выполняя на целевом voter:

```sh
ID=1
OP=maintenance-a-001
mmdbctl cluster drain "$CONFIG" "$ID" "$OP"
mmdbctl cluster maintenance "$CONFIG" "$ID"
mmdbctl cluster stop-check "$CONFIG" "$ID" "$OP"
mmdbctl cluster stop-execute "$CONFIG" "$ID" "$OP"
mmdbctl cluster stop "$CONFIG"
```

При отказе любого шага прекратите последовательность. После возврата runtime через `cluster run` выполните `mmdbctl cluster stop-cancel "$CONFIG" "$ID" "$OP"` и проверьте status. При аварийном завершении требуются existing recovery и exact restart-close evidence. EOF и timeout не доказывают освобождение locks.

## Тестирование

```sh
make go test race vet
go mod verify
make docs
make abi-smoke
```

PostgreSQL integration tests требуют непривилегированного пользователя и подходящих установленных ABI profiles. Например `make integration-cluster` собирает совместимый последовательный профиль для `make transparent-protocol-test MMDB_P91_PREFIX="$PWD/.build/p91-p10-local/install"`. Для recovery fixtures используются `make recovery-test` с `MMDB_P72_PREFIX` и `MMDB_P6_PREFIX`; соответствующие profiles и команды сборки определены в [Makefile](Makefile) и [CI](.github/workflows/build-and-test.yml).

После сборки RPM отдельный стенд проверяет установку, ABI, matching PGXS, сохранение данных и трёхузловой PostgreSQL workload:

```sh
sudo python3 packaging/rpm/test-package.py --runtime PATH_TO_RUNTIME_RPM \
  --devel PATH_TO_DEVEL_RPM --work "$PWD/.build/rpm-test" --cluster --lifecycle
```

Для проверки unit и lifecycle после подготовки отдельного стенда:

```sh
packaging/systemd/verify-unit.sh /opt/mmdb-p13/0.1.0-0.7.p13.el10 .build/unit-verify
sudo packaging/systemd/native-check.sh
```

Первая команда выполняет статическую проверку в отдельном root.
Вторая требует полноценного systemd manager и предварительно
инициализированного независимого voter. Полная native systemd
qualification выполняется отдельно от прямых process lifecycle tests.

На реальной OL10 build host используйте обычную проверку RPM и filesystem permissions. Тестовые credentials и runtime state остаются вне Git.

## Структура проекта

- `src/gcs` — Raft, transaction RSM, durable state, ordered apply, archive и recovery.
- `src/cli` — административный интерфейс mmdbctl.
- `src/postgres` — PostgreSQL hook patches и MMDB extension.
- `protocol` — pinned versions и protocol fixtures.
- `scripts/build.py` — сборка и проверка source pins.
- `packaging/rpm` — RPM specs и упаковка.
- `tests` — автоматические тесты и синтетические fixtures.

## Текущие ограничения

MMDB остаётся экспериментальным продуктом. Production WAN qualification, native performance, гарантии ограниченного дискового объёма, unattended эксплуатационный lifecycle и полная квалификация install/upgrade/rollback ещё открыты. Возможны temporary unavailability, certification refusals и UNKNOWN. Local QEMU throughput не определяет производительность независимых физических серверов. Успешный обычный COMMIT требует доступности большинства, applicable authority, исправного storage и завершения ordered obligations. Не выполняйте неподтверждённый повтор SQL. В случае расхождения данных или integrity failure остановите пользовательские записи и сохраните authoritative evidence.

## Лицензирование

Лицензии PostgreSQL и сторонних зависимостей приведены в [THIRD_PARTY_NOTICES.md](THIRD_PARTY_NOTICES.md) и каталоге [licenses](licenses). Собственная лицензия MMDB пока не определена владельцем проекта.


## Согласованная плановая остановка

Внешняя система управления контейнерами использует локальный административный интерфейс. `can-stop` показывает текущую возможность остановки и возвращает наблюдение. `prepare-stop` резервирует единственную согласованную операцию в кластере и закрывает новый допуск транзакций на целевом voter. Подготовка ожидает завершения действующих полномочий, immutable COMMIT, strict RELEASE и exact closure. `stop-status` читает согласованный lease. `cancel-stop` отменяет подготовку до начала исполнения.

```bash
# На участнике перед плановым остановом контейнера
set -e
prepared=$(mmdbctl prepare-stop --json)
operation=$(printf '%s' "$prepared" | python3 -c 'import json,sys; print(json.load(sys.stdin)["operation_id"])')
mmdbctl execute-stop --operation-id "$operation" --json
systemctl stop mmdb
```

`execute-stop` требует точный `operation_id`, повторно проверяет живые свидетельства двух оставшихся voters и согласовывает переход в `EXECUTING`. Runtime штатно останавливает локальный PostgreSQL. После положительного ответа внешняя система непосредственно выполняет остановку контейнера. Для отмены перед исполнением используйте `mmdbctl cancel-stop --operation-id "$operation" --json`. После согласованного исполнения отмена запрещена. Истечение времени не освобождает reservation. При restart MMDB завершает её после подтверждения нового runtime, нового postmaster, applicable READY и exact closure. Следующую остановку выполняйте после полного возвращения предыдущего участника.

JSON версии 1 содержит `allowed`, `operation_id`, `cluster_id`, `node` (member ID), `state`, `reason`, `membership_epoch`, `agreed_index` (при наличии lease), `available_voters`, `remaining_voters` и `required_voters`. Неизвестные counts возвращаются как null. Состояния `DRAINING`, `PREPARED`, `EXECUTING`, `CANCELLED`, `INACTIVE`, `NONE` и `UNKNOWN` описывают границы согласованной операции. Exit codes 0 — успешное действие или наблюдение; 1 — отказ; 2 — неверные аргументы; 3 — недоступен authoritative результат; 4 — неопределённый исход мутации. При коде 4 сохраняйте operation ID и сверяйте `stop-status --operation-id` перед повтором. `INACTIVE` означает, что идентификатор уже использован и lease завершён; повторное исполнение запрещено. Причины включают `STOP_ALREADY_RESERVED`, `SURVIVOR_NOT_READY`, `RECOVERY_IN_PROGRESS`, `CLOSURE_OR_TRANSACTION_PENDING`, `DRAIN_TIMEOUT`, `STALE_AUTHORITY`, `STOP_ALREADY_EXECUTING`, `INSUFFICIENT_QUORUM` и `OPERATION_UNKNOWN`.

Плановая остановка требует двух оставшихся участника с подтверждённым released prefix и доступным recovery material. Во время остановки здоровая пара может выполнять обычные транзакции. Retention ограничен активным maintenance lease; действующие лимиты истории остаются применимыми. Сервис systemd по-прежнему поддерживает аварийный shutdown в существующей fault model. Внешняя система обязана выполнять непосредственно проверенное разрешение и исключать произвольно отложенное использование старых результатов. SIGKILL, выключение хоста и игнорирование протокола внешней системой находятся вне согласования плановых остановок.

## Управляемое восстановление execution closure

После согласованного COMMIT пользователь может получить UNKNOWN, если
ответ потерян. Не повторяйте пользовательский SQL: authoritative outcome
и historical lookup сохраняют исходное решение. Completion workers
продолжают exact retry, ordered apply, receipts и strict RELEASE. Если
исходное post-lock evidence потеряно, открытый execution domain может
препятствовать retention и плановой остановке.

```sh
mmdbctl recovery status --json
mmdbctl recovery check --json
sudo mmdbctl recovery repair --json
sudo mmdbctl recovery repair --wait --timeout 120 --json
```

Status показывает локальные согласованные allocations, outcome, RELEASE,
действующий lease и readiness проверки. Check выполняет те же проверки
без запуска restart. Repair требует работающий systemd manager и явное
решение оператора, прерывает локальные соединения. Только при exact
RELEASED COMMIT для всех открытых domains локального voter, отсутствии
незавершённых immutable obligations, recovery pins и конкурирующего
maintenance, а также двух healthy survivor proof разрешается согласованная
остановка. Здоровая пара сохраняет возможность COMMIT. Runtime и
PostgreSQL запускаются в прежнем профиле с сохранённой PGDATA. Новый
runtime и postmaster, согласованный revoke и applicable READY необходимы
для exact restart-close. Если сервис уже аварийно остановлен, штатный
`systemctl start mmdb` продолжает recovery с существующим durable lease.

Потеря quorum или недостаточная authority означает безопасный отказ;
дождитесь восстановления quorum и повторите status/check. Repair
не выполняется автоматически по timeout, возрасту allocation или EOF.
Для потерянного evidence до Decide, незавершённых pending COMMIT,
другой generation, replacement или incompatible profile требуется
применимый штатный completion/recovery. Повторный запуск repair после
закрытия не инициирует лишний restart.

Для recovery требуется одинаковая версия MMDB всех voters.

При вызове repair без `--wait` exit 0 означает успешное принятие запроса
или отсутствие работы. `RETRY_PENDING`, `RECOVERING`, `RESTART_REQUESTED`
могут предшествовать фактическому завершению. `--wait` выполняет bounded
read-only authoritative polling после подачи запроса. Exit 0 со state
`COMPLETED` подтверждает applicable READY, отсутствие открытого closure
и соответствующего recovery lease; для согласованного restart проверяется
новая runtime/postmaster identity. `--timeout` задаёт секунды ожидания
после подачи запроса (по умолчанию 120). Exit 5 со state `WAIT_TIMEOUT`
и observed_state означает, что подтверждение не получено к сроку.
Операция сохраняется, дополнительный restart не инициируется. Состояние
можно уточнить через `recovery status --json`.
При потере ответа управляющей мутации или systemd restart применяется exit 4
со state `OPERATION_UNKNOWN` либо `RESTART_UNKNOWN`. При `--wait` выполняется
только чтение authoritative state до применимого подтверждения или timeout.

## Monitoring and Diagnostics

Включите встроенный экспортёр в `/etc/mmdb/mmdb.conf` и примените
конфигурацию штатным согласованным перезапуском участника.

```json
"metrics": {"enabled": true, "listen_address": "127.0.0.1", "port": 57433}
```

По умолчанию экспортёр выключен. При включении без явного адреса и порта
он слушает `127.0.0.1:57433` по TCP. Для удалённого сбора задайте адрес
закрытой сети мониторинга и разрешите вход только с адресов сборщиков
на firewall. Для защищённого HTTP-сбора используйте TLS-прокси на стороне
инфраструктуры. Экспортёр не аутентифицирует HTTP-клиентов. Management mTLS
остаётся на собственном порту. Сбой bind экспортёра записывается в журнал
сервиса, рабочий runtime продолжает запуск. Настройка порта метрик должна
отличаться от портов MMDB и PostgreSQL.

```sh
curl -fsS --max-time 4 http://127.0.0.1:57433/metrics
mmdbctl metrics
mmdbctl diagnostics --json
runuser -u mmdb-preview -- mmdbctl cluster readiness /var/lib/mmdb/initialization/config.json
```

`GET /metrics` возвращает Prometheus text 0.0.4 с HELP и TYPE.
`GET /diagnostics` возвращает JSON версии 1 с локальными gauges,
`authoritative: false`, возрастом и доступностью источников. В отчёте
отсутствуют SQL, строки пользователей, ключи и пароли. Используйте
`mmdbctl status` для авторитетной проверки состояния узлов и
`mmdbctl recovery status --json` для точного статуса recovery.
Одновременно обслуживаются до двух запросов из максимум восьми
соединений. Время записи ограничено тремя секундами.

| Метрики | Как читать |
|---|---|
| `mmdb_runtime_up`, `mmdb_postgres_up`, `mmdb_gcs_up` | Работа экспортёра, наблюдаемая доступность PostgreSQL и работа локального Raft loop. |
| `mmdb_cluster_quorum`, `mmdb_node_ready`, `mmdb_node_admission_available` | Результат недавней явной проверки readiness. Через пять секунд без новой проверки значение исчезает. Известный Raft leader сам по себе не подтверждает quorum. |
| `mmdb_raft_commit_index`, `mmdb_raft_applied_index`, `mmdb_raft_apply_lag_entries` | Позиции Raft. Отдельно следите за `mmdb_release_position`, `mmdb_agreed_frontier` и `mmdb_replication_lag_positions`, измеряемыми в позициях решений. |
| `mmdb_admission_refusals_total`, `mmdb_admission_waits_total` | Явные отказы и ожидания на split-floor IPC. Причины включают readiness, watermark, занятые domains, soft gate, hard hold и drain. PostgreSQL-отказы до adapter не входят в эти counters. |
| `mmdb_transaction_decisions_total`, `mmdb_release_total` | Локально применённые решения и позиции RELEASE. Для общего числа используйте один voter за интервал, поскольку остальные реплицируют те же события. Snapshot может перенести состояние без воспроизведения событий. |
| `mmdb_transaction_completion_total`, `mmdb_transaction_unknown_total` | Локальное подтверждение original ACK evidence, результат записи в Unix IPC и наблюдаемые сервером неопределённые исходы. Подтверждение клиента измеряется снаружи. |
| `mmdb_certification_attempts_total`, `mmdb_certification_aborts_total`, `mmdb_certification_dependencies_total` | Результат локальной проверки, первый доказанный класс конфликта и форма захваченной зависимости. Отрицательный lookup не выделяется отдельной формой evidence. |
| `mmdb_transaction_stage_duration_seconds` | Histogram локальных интервалов в секундах. Стадии измеряются независимо, в том числе при повторных попытках, и их нельзя складывать. `execution` — время между выдачей permission и запросом FINALIZE; `ack_evidence` включает существующие повторные проверки. |
| `mmdb_archive_bytes`, `mmdb_gcs_wal_bytes`, `mmdb_derived_index_bytes`, `mmdb_postgres_data_bytes`, `mmdb_postgres_wal_bytes` | Фоновый обход раз в минуту. Суффикс `_allocated_bytes` показывает реально выделенные блоки файлов. PostgreSQL data исключает `pg_wal`, архив и GCS могут включать staging и предыдущее поколение. Размеры могут отсутствовать, если обход превысил бюджет или путь недоступен. |
| `mmdb_recovery_pins`, `mmdb_stop_reservations`, `mmdb_managed_recovery_active`, `mmdb_revoked_unclosed_allocations` | Локально применённые recovery и maintenance состояния. Отозванное allocation само по себе не доказывает потерю closure evidence. |

Отсутствующее измерение не равно нулю. Проверяйте
`mmdb_local_observation_available` и `mmdb_storage_observation_available`,
возраст наблюдений и отдельные признаки доступности обхода. Счётчики относятся
к процессу и сбрасываются после его перезапуска. Для анализа используйте
`rate()` или `increase()` вместо абсолютного сравнения между процессами.

При UNKNOWN сопоставьте последние события origin из `journalctl -u mmdb`
по transaction ID, allocation или XID. Ошибка decision lookup и отсутствие
ACK evidence относятся к разным этапам. Для точного исхода используйте
`mmdb_client.transaction_status(key)` с исходным ключом, если он имеется.
Повтор пользовательского SQL создаёт новую попытку.

### Prometheus, Grafana и правила оповещений

В каталоге `packaging/monitoring` и в `share/monitoring` установленного
versioned prefix находятся `prometheus.yml`, `alerts.yml` и `grafana.json`.
Укажите реальные targets и импортируйте dashboard с источником Prometheus.
Пороги в примере настраиваются под нагрузку и размер хранилища.

| Alert | Пример условия | Действие |
|---|---|---|
| QuorumLost | Readiness сообщает отсутствие quorum 30 с при регулярных внешних проверках | Сверьте статус оставшихся voters и сетевую доступность. Пропущенная проверка оставляет значение неизвестным. |
| NodeUnavailable | Scrape недоступен 1 мин | Проверьте конфигурацию экспортёра, firewall и журнал сервиса. |
| NodeNotReady | Не READY или PostgreSQL недоступен 2 мин | Проверьте readiness и recovery. |
| ReplicationLag | Разница RELEASE и локального prefix выше 8 позиций 2 мин | Проверьте recovery и доступность донора. |
| FrequentLeaderChanges | Больше пяти смен за пять минут, условие держится 2 мин | Сверьте leader, term и транспорт у всех voters. |
| HighAdmissionRefusalRate | Более 10% наблюдаемых admission opens в течение 5 мин | Разложите отказы по reason, проверьте watermark, execution domains и retention gate. |
| HighUnknownRate | Больше пяти серверных UNKNOWN за пять минут, условие держится 2 мин | Сопоставьте stage с authoritative outcome. |
| HighCertificationAbortRate | Более одного конфликта в секунду 5 мин | Проверьте долю relation-wide зависимостей и конфликтующие операции. |
| HighCommitLatency | p95 проверки ACK evidence выше 2 с на протяжении 5 мин | Сопоставьте с latency Raft, receipt и RELEASE. Это часть пути COMMIT. |
| TransportQueueSaturation | Очередь больше 80% или были переполнения, условие держится 1 мин | Сверьте RPC errors и доступность peers. |
| RetentionBlocked | Hard hold без продвижения archive coverage 5 мин | Проверьте maintenance, active transactions и closure. |
| RegistrationCapacityLow | Занято больше 75% слотов 2 мин | Проверьте archive coverage и pressure. |
| RecoveryStalled | Recovery без видимого replay 10 мин | Сверьте фазу, donor и transfer, включая продолжительный S1. |
| UnresolvedClosure | Отозванное allocation остаётся открытым 3 мин | Получите authoritative `mmdbctl recovery status --json`. |
| DiskSpaceLow | Свободно менее 10 GiB 5 мин | Сверьте allocated bytes архива, WAL и временных поколений. |

### Диагностика попыток PostgreSQL

При включённом exporter в распределённом режиме backend публикует короткие
неблокирующие сообщения через локальный Unix datagram в закрытом каталоге IPC.
Для подробного разбора на время диагностики задайте процессу службы переменную
`MMDB_BACKEND_TRACE=1` при плановом запуске. Без неё runtime журналирует из
новых событий только ошибки. Ограничивайте срок хранения журнала и доступ к нему.
Идентификаторы событий не попадают в Prometheus. Для связи записей
`backend_boundary` используйте узел, Postmaster, BackendStart, PID и Attempt.
После выдачи разрешения добавляются Runtime, Allocation и Domain, затем XID,
Grant, Predecessor и Position. До получения доказательства эти поля могут быть
нулевыми. При UNKNOWN проверьте решение по идентификатору транзакции из журнала
runtime. Не отправляйте SQL повторно на основании ошибки соединения.

* `mmdb_backend_events_total` считает полученные границы. begin относится к
  frontend, включая команды одной транзакции. ack означает проверку ответа
  локального adapter. Получение COMMIT приложением проверяется на клиенте.
* `mmdb_backend_errors_total` группирует видимые log hook ошибки по SQLSTATE.
  `mmdb_backend_refusals_total` разбивает 57P03 по проверке. Для admission_ipc
  сопоставьте PID с execution_admission_refused, для finalization смотрите
  `mmdb_finalization_failures_total`. guard_missing означает отсутствие исходного
  guard, guard_lost — потерю при перепроверке, guard_ahead — продвижение за cut.
* `mmdb_transaction_stage_duration_seconds` содержит локальные интервалы.
  origin_wal_window от pre-WAL до COMMIT callback включает работу PostgreSQL
  вокруг записи и синхронизации WAL. Отдельная длительность fsync неизвестна.
  Интервалы adapter и backend пересекаются.
* `mmdbctl diagnostics --json` возвращает также локальные счётчики backend
  с суффиксами через точку. `mmdbctl metrics` выдаёт полную экспозицию.
  BackendTelemetryLoss сообщает о неполноте данных при росте счётчика потерь
  за 5 минут в течение минуты. Проверьте нагрузку runtime и очередь IPC.
  Счётчик является нижней границей, поскольку последнюю потерю backend может
  не успеть сообщить. Нулевое значение не гарантирует доставку всех событий.

На одном voter сравнивайте интервалы grant_to_slot_exit (до смены активного
слота), decision_to_first_receipt, decision_to_second_receipt и
second_receipt_to_release. Они измеряются при локальном применении для
основного профиля, включая replay. Первые две отметки receipt считают
заполненные записи, применимость для RELEASE проверяет сам протокол.
local_request и forwarded_request группируют ожидание результата по роли
при входе, включая ошибки. Фактические предложения считайте отдельно через
`mmdb_raft_proposals_total`. `mmdb_transaction_barriers_total` считает вызовы
транзакционного барьера, `mmdb_applied_readiness_transitions_total` — смену
соответствия локальной записи READY текущей позиции RELEASE.

### Локальная очередь допуска транзакций

В основном профиле с двумя доменами исполнения на узел запрос может
подождать свободный домен до получения первого управляемого снимка.
Бюджет допуска 2500 мс общий для очереди, проверок и получения права.
Порядок FIFO относится к попытке резервирования. Окончание SQL и выдача
слота завершения могут происходить в другом порядке. На каждом узле
остаётся два домена. Ожидающие без выделенного домена не занимают
согласованных разрешений и не переживают рестарт службы.

Параметры задаются в окружении службы. Пример для `systemctl edit mmdb`:

```ini
[Service]
Environment=MMDB_ADMISSION_MODE=event
Environment=MMDB_ADMISSION_QUEUE=16
```

Применяйте при плановом запуске по одному участнику с проверкой готовности
после каждого возврата. Значение `event` использует уведомления локальной
копии и резервную проверку через 100 мс. Для сравнения `poll` оставляет
ту же FIFO с проверкой через 25 мс. Режим `legacy` возвращает прежний
допуск с двумя местами ожидания. Экспериментальный профиль с двумя
незавершёнными решениями использует прежний допуск. Ёмкость FIFO от 1
до 64 включает голову очереди. По умолчанию 16 мест. Увеличение лимита
не увеличивает дедлайн. При переполнении или исчерпании бюджета до выдачи
права возможен 57P03. При неопределённом исходе не повторяйте SQL автоматически.

При включённом exporter проверяйте `mmdbctl diagnostics --json` и
`mmdbctl metrics`. События `mmdb_admission_queue_events_total` показывают
вход, выход, переполнение, истечение ожидания, отмену и повторные проверки.
`mmdb_admission_queue_depth` и `mmdb_admission_queue_capacity` включают голову.
Время до головы измеряет queue_wait, от головы до результата резервирования
— domain_wait. В гистограмме mmdb_transaction_stage_duration_seconds есть
также domain_hold, release_to_closure, domain_reuse и reserve_pending.
Измерение начинается только при наблюдении исходной границы. Счётчики
mmdb_reserve_domain_1_total и mmdb_reserve_domain_2_total отличают
занятость локальной операции, pending_unknown, занятость в применённом
состоянии и отказ согласованного reserve. Проверяйте READY, задержку
FINALIZE и отозванные разрешения при сигнале AdmissionQueuePressure.
Локальные метрики не подтверждают исход конкретной транзакции.

Для Simple Query таймер PostgreSQL `statement_timeout` охватывает ожидание
допуска. Уже запущенный таймер Bind сохраняется. При его срабатывании
во время ожидания возможен SQLSTATE `57014`. Если бюджет допуска закончился
раньше таймера запроса, возможен отказ допуска. После ошибки внутри
явной транзакции выполните ROLLBACK. Соединение можно использовать дальше,
если драйвер сообщает, что оно исправно.

### Бюджет допуска и диагностика отказов

В FIFO можно ограничить начало нового резервирования. Для эксперимента
добавьте в раздел [Service] локального systemd override и примените при
следующем согласованном перезапуске службы.

```ini
Environment=MMDB_ADMISSION_MIN_MS=400
```

По умолчанию 0 сохраняет ожидание до исходной границы. Допустимы 0–800 мс
и экспериментальный режим `auto`. При ненулевом пороге голова уступает
очередь, если для Reserve осталось меньше указанного времени. Перед Execute
проверяется половина порога. Общий срок 2500 мс не продлевается.
В режиме auto начальное значение 400 мс. После 8 выдач используется оценка
верхнего квантиля последних 32 успешных операций от выбора домена до
отправки разрешения, ограниченная 200–800 мс. При смене срока Raft
история очищается. Выборка успешных выдач может занижать время при перегрузке.
Для legacy эти настройки не применяются.

До отправки права исполнения FIFO отвечает явным отказом 57P03 при
нехватке бюджета, неизвестном ответе Reserve или Execute и недоступности
Execute. Внутренний запрос может остаться согласованным. Контроллер
продолжает разбирать точный исход и освобождать невыданное право.
Обрыв IPC до ответа по-прежнему может дать 08006. По одному коду 08006
нельзя установить результат транзакции. При 40003 проверяйте решение,
не повторяйте пользовательский SQL автоматически.

Ищите в `mmdbctl diagnostics --json` и `mmdbctl metrics` причины
`reserve_budget`, `execute_budget`, `reserve_unknown`, `execute_unknown`
и `execute_unavailable` в mmdb_admission_refusals_total. Сопоставьте
queue_wait, domain_wait, reserve и execute_permission. Для кратковременной
локальной трассировки задайте `MMDB_ADMISSION_TRACE=1`. В журнале
admission_boundary остаток remaining_us измеряется в микросекундах
контроллера. Отрицательные значения означают выход за границу времени.
Это локальная диагностика. Запись sent не доказывает получение ответа
клиентом. Отключайте подробную трассировку после измерения, она увеличивает
объём журнала.

### Автоматическое уплотнение WAL

Счётчик mmdb_gcs_wal_compaction_deferred_total отражает отложенные
локальные проверки. При занятом append и достаточном запасе сегментов
контроллер ждёт следующего тика. Начиная с четверти лимита это ограничение
снимается. В mmdb_gcs_wal_compaction_errors_total учитываются только
фактически вызванные операции, завершившиеся ошибкой. Проверьте динамику
числа сегментов и журнал automatic_wal_failure. При WALCompactionFailure
сразу проверьте свободное место и сообщения о целостности. При integrity
сохраните журналы и состояние для диагностики, не удаляйте CURRENT, WAL
или snapshots вручную.

### Распределение очереди завершения транзакций

В многопользовательском профиле с двумя доменами исполнения можно отдельно
выбрать экспериментальный режим ожидания перед выдачей GRANT. На каждом
участнике в локальном override службы mmdb установите одинаковое значение.

```ini
[Service]
Environment=MMDB_FINALIZE_MODE=fair
```

Применяйте при согласованном перезапуске каждого участника. Для возврата к
исходному поведению удалите переменную или укажите `legacy`.

| Режим | Поведение |
|---|---|
| `legacy` (по умолчанию) | Первый запрос сразу, после временной занятости повторная проверка с интервалом 25 мс |
| `event` | Сначала проверка локального состояния и подписка на изменение, резервная проверка каждые 25 мс |
| `fair` | Лидер выбирает следующий готовый origin с ожидающим запросом, внутри одного origin действует порядок поступления среди применимых |

Режим с двумя ожидающими решениями и predecessor witness сохраняет свои
правила. Выбор режима завершения независим от размера очереди допуска.
Во время ожидания завершения PostgreSQL уже может удерживать блокировки.
Первое решение всегда остаётся за согласованным GRANT. Срок ожидания
2500 мс не продлевается. Не повторяйте SQL автоматически при неизвестном
исходе.

В `fair` используется существующий адрес peer с взаимной проверкой TLS,
без дополнительного порта. На лидере одновременно ожидают до шести
запросов. Локальная подсказка действует только в рамках текущего обращения.
Для подавления конкурирующих подсказок предусмотрена пауза до 450 мс,
которая снимается при выдаче GRANT. Потеря подсказки или смена лидера
может привести к повторной проверке, переходу на событийное ожидание
или отказу. Очередь не восстанавливается из WAL. Гарантии максимального
времени до успешной выдачи нет.

Проверяйте `mmdbctl diagnostics --json` и `mmdbctl metrics`.

* `mmdb_finalize_events_total` показывает кандидатов, попытки, повторы,
  полученные GRANT и отклонения на origin. На лидере учитываются переходы
  к применимости, выбор и конкуренция. Сравнивайте узлы по instance.
* `mmdb_finalize_queue_depth` и `mmdb_finalize_oldest_eligible_seconds`
  описывают локальную очередь подсказок лидера. Время считается от начала
  последнего непрерывного интервала наблюдаемой применимости.
* `mmdb_finalize_gate_total` показывает смену причины ожидания на лидере.
  Локально применимый кандидат ещё может получить отказ при согласовании.
* В `mmdb_transaction_stage_duration_seconds` стадии `finalize_scheduler`,
  `finalize_hint` и `finalize_forwarded` измеряют ожидание выбранного
  кандидата у лидера, полный RPC за подсказкой и вызов FINALIZE с follower.
  Эти периоды могут перекрываться.

Тревога FinalizeProgressAbsent означает отсутствие выдач при запросах за
пять минут. Проверьте согласованную готовность, продвижение RELEASE и
состояние PostgreSQL. При FinalizeCoordinationFallback проверьте смену
лидера, доступность peer mTLS и единообразие настроек. Примерные задержки
оповещения составляют две и одну минуту соответственно.

### Точная проверка одиночного INSERT

По умолчанию вставка сохраняет зависимость от всей таблицы. Для экспериментальной проверки независимых ключей в основном режиме на каждом сервере выполните `systemctl edit mmdb` и добавьте настройку в секцию Service.

```ini
[Service]
Environment=MMDB_INSERT_CERTIFICATION=point
```

Примените изменение при согласованном поочерёдном перезапуске участников с проверкой READY и возврата предыдущего участника перед каждой следующей остановкой. Настройка действует с запуска PostgreSQL. Для возврата задайте `MMDB_INSERT_CERTIFICATION=relation` и повторите процедуру. Смена режима не преобразует данные. В режиме с несколькими pending decisions точечная оптимизация отключена.

Поддерживается одна строка VALUES в зарегистрированной public.accounts с явным bigint id, единственным немедленным btree PK и проверенной схемой. Пример для новой строки с ещё не использованным ключом:

```sql
INSERT INTO public.accounts (id, shard, amount) VALUES (1001, 1, 100);
```

Используйте обычный SQL или типизированные параметры Bind. В режиме point сервер проверяет план ModifyTable с простым Result, регистрирует отсутствие конкретного ключа и сверяет его с захваченной вставкой до согласования. Составной ключ accounts_aux, несколько строк VALUES или неподтверждённое выражение сохраняют прежнюю консервативную обработку либо прежний отказ. Подзапросы, ON CONFLICT, RETURNING, дополнительные UNIQUE и триггеры не входят в поддерживаемый профиль. Чтения предыдущих команд транзакции продолжают влиять на certification. Разные ключи не гарантируют COMMIT.

При включённом exporter используйте `mmdbctl diagnostics --json` и `mmdbctl metrics`.

* `mmdb_insert_certification_total` считает полученные события backend. Метки attempt, negative и accepted обозначают выбор точечного плана, подтверждение зависимости и совпадение захваченной операции. Это разные границы одной попытки. accepted не подтверждает решение или ответ клиенту. fallback означает переход к прежней проверке.
* Алерт InsertKeyMismatch срабатывает при любом новом mismatch за пять минут. Сохраните диагностику и проверьте соответствие версии расширения серверу. Несовпадение прерывает транзакцию до согласования. Отсутствие событий при потере диагностических пакетов нельзя считать доказательством успеха.
* `mmdb_certification_aborts_total` различает relation_read, exact_read и write_write. Для среднего числа проверяемых позиций разделите прирост `mmdb_certification_suffix_positions_total` на прирост числа проверок certification. Длительность доступна на стадии certification.
* Для оценки конверсии разделите прирост `mmdb_transaction_decisions_total` по исходам на прирост `mmdb_finalization_grants_total` одного и того же voter. Окно может пересекать границы операций. Не суммируйте одинаковые решения на разных репликах. При 40003 сначала выясните согласованный исход, исключите автоматический повтор SQL.

### Проверка стоимости согласования

В профиле с двумя доменами исполнения и одним финализатором переменная окружения процесса runtime `MMDB_CONSENSUS_MODE` принимает четыре значения. Для сравнения задайте одинаковое значение на всех узлах перед запуском. Пустое значение и `legacy` сохраняют обычную работу.

* `index` разрешает локальному лидеру вместо записи барьера получить подтверждённый большинством Raft ReadIndex для проверки снимка или чтения решения для применения и ACK. Узел ждёт применения до указанного индекса. При занятой позиции или на follower остаётся обычный барьер. Без доказательства кворума чтение завершается ошибкой.
* `closure` подавляет конкурентную отправку дубликата закрытия с тем же точным токеном после освобождения блокировок. Потеря ответа сохраняет обязанность повтора.
* `both` включает оба эксперимента. Режим с ожидающим предшественником не использует эти оптимизации.

В `mmdbctl diagnostics --json` и `mmdbctl metrics` при включённом мониторинге проверьте `mmdb_consensus_events_total`. Метки read_authority и apply_authority учитывают вызовы, index_success и index_unknown — исходы ReadIndex, duplicate_close — пропущенные дубли либо уже сменившийся токен. Длительность локального ожидания в секундах отражает stage=data_barrier. Суммируйте `mmdb_consensus_proposals_total` по отправителям. Для `mmdb_consensus_applied_total` выбирайте одну реплику, так как каждая применяет общий журнал, включая отклонённые команды. При росте index_unknown проверьте выборы, доступность большинства и отставание apply. Не повторяйте пользовательский SQL при неизвестном результате.

### Событийное пробуждение обработчика completion

В версии 0.21 настройка `MMDB_COMPLETION_WAKE=event` для Variant A
включает локальную подсказку обработчику при изменении согласованной
последовательности или границы RELEASE. Пустое значение и `off` оставляют
периодический режим. Настройка независима от `MMDB_COMPLETION_MODE`.
Пример отдельного дополнения systemd для уже обновлённого кластера

```ini
[Service]
Environment=MMDB_COMPLETION_WAKE=event
```

Применяйте дополнение при плановом поочерёдном перезапуске с возвратом
каждого участника в READY перед следующим. Для возврата к обычному режиму
уберите дополнение и повторите процедуру. Перед rollback уберите настройку.
Подсказки могут объединяться. Обработчик по-прежнему проверяет состояние
и использует таймер 75 мс. Число дополнительных проходов видно в
`mmdb_completion_events_total{event="wake"}`, интервалы в
`mmdb_transaction_stage_duration_seconds` с меткой `stage`. Пробуждение
не означает ни записи receipt, ни подтверждения клиенту. Ранний проход
может добавить работу при опоздании локальной фиксации.

### Управление завершением транзакций

Для экспериментального профиля с двумя доменами и одним финализатором задайте в окружении runtime на каждом узле переменную `MMDB_COMPLETION_MODE`. Пустое значение и `legacy` сохраняют обычную работу.

* `notify` откладывает первый опрос подтверждения исходного backend при известном ожидающем COMMIT до уведомления о смене состояния. Предельное ожидание 150 мс внутри прежнего бюджета. Затем обязательны авторитетная проверка RELEASE, исходного XID и WAL.
* `second` позволяет обработчику, получившему в ответ на публикацию два receipt, сразу предложить RELEASE. Для других обработчиков ожидание ограничено 150 мс до резервной попытки на очередном проходе. Эта настройка имеет приоритет над прежним выбором по номеру узла. Третий узел продолжает применение.
* `both` включает оба механизма. Повторное использование подтверждённого receipt остаётся отдельной настройкой `MMDB_P12_COMPLETION_REUSE=1`.

При включённом мониторинге проверьте `mmdbctl diagnostics --json`, `mmdbctl metrics` и панели завершения. Счётчик `mmdb_completion_events_total` различает вызовы publish, release_call, локальные повторы repeat_receipt и repeat_release, успешную сверку reuse, неудачную reuse_rejected, непригодную запись memo_invalid, отложенные попытки deferred и резервные fallback. Обработчики одного узла сериализованы. Число активных проходов показывает `mmdb_completion_workers_active`. Рост fallback более 0,1/с за пять минут в течение пяти минут служит примером порога. Проверьте применение на втором участнике и выборы лидера. Время release_to_ack_ipc заканчивается успешной записью ACK в локальный канал, ack_ipc_to_close заканчивается применением закрытия. Получение ответа приложением подтверждают только клиентские измерения. При неизвестном результате выполните точную сверку без повторного запуска SQL.

### Восстановление и проверка неоднозначного результата

При замене текущего лидера с согласованным разрешением лидер передаёт роль одному из двух проверенных выживших voters. Для продолжения операции необходим кворум. Новый лидер повторно проверяет применимость разрешения и состояние узлов. Во время поэтапного обновления старые версии могут отклонить передачу. Сверьте версии, состояние лидера и согласованный состав. Повторяйте исходную команду замены с теми же параметрами. Не снимайте разрешение вручную.

Если ответ `replacement-allocate` потерян или получен отказ, инструмент сверяет идентификатор операции с согласованной арендой. При отсутствии подтверждения он показывает код первой ошибки и результат сверки. `lease_absent` означает отсутствие аренды на момент чтения, `other_operation` указывает на другую операцию, `status_unavailable` означает, что прочитать состояние не удалось. Эти признаки сами по себе не доказывают окончательный отказ. Проверьте состояние участников и повторите ту же команду с прежней идентичностью операции.

Поле `replacement_progress` в `mmdbctl status --json` и поле `replacement` в `mmdbctl diagnostics --json` описывают локальное наблюдение лидера. В них видны идентификатор операции, фаза, индекс авторизации, эпоха, последняя подтверждённая фаза, следующий шаг, причина ожидания и время изменения. При смене лидера или перезапуске локальный отсчёт начинается заново. Поле может отсутствовать на других узлах. Согласованные данные доступны в membership_lease и membership_operation. Счётчик mmdb_replacement_checks_total учитывает проверки состояния. Повторные проверки одной операции учитываются раздельно.

Для команды с SQLSTATE 40003 найдите однозначно связанное событие adapter_outcome_uncertain. Сверьте узел, поколение, экземпляр runtime, номер выделения, индекс GRANT и идентичность backend. Локальный администратор может получить итог через защищённый сокет runtime от имени владельца сервиса.

```bash
mmdbctl cluster outcome "$CONFIG" "$TRANSACTION_ID" "$GRANT_INDEX" "$ALLOCATION"
```

CONFIG указывает на конфигурацию работающего кластера, как для cluster transaction. Значения из события — transaction, grant_index и allocation. Положительный ответ требует согласованного решения с совпадающими идентификаторами. COMMIT_CONFIRMED доказывает решение, Released показывает отдельную границу RELEASE. Получение клиентом ответа следует проверять на стороне приложения. ABORT_CONFIRMED с REVOKED и нулевой Sequence означает отзыв до нумерованного решения. Если нет точного соответствия, возвращён UNRESOLVED или команда завершилась ошибкой, сохраните исход как неизвестный. Поиск только по PID, времени или XID ненадёжен. Не запускайте SQL повторно автоматически.

Метрики mmdb_recovery_events_total и mmdb_immutable_pending доступны при включённом экспортёре. После отказа при старте проверяйте журнал archive_generation_validation_failed. Сохраните исходные файлы и журналы до перезапуска, проверки или перестроения. Не удаляйте CURRENT, сегменты и архив. При недоступности экспортёра до старта счётчики процесса могут быть недоступны.

### Локальный разбор критического пути

В сборке bench с командой trace можно сопоставить измеряемые попытки с
диагностикой backend. Для короткого диагностического окна на выделенном
стенде при плановом запуске задайте MMDB_BACKEND_TRACE=1 и
MMDB_ADMISSION_TRACE=1. Заранее ограничьте журнал средствами площадки.
Эти переменные увеличивают объём штатного журнала. Инструмент разбора
не ограничивает сам журнал. Для измерения скорости отключите детализацию.

К обычной команде run добавьте `--link-backend`. Локальное поле backend_pid
позволяет найти соединение в пределах данного сеанса. Для изолированного
фрагмента журнала одного узла в формате JSONL выполните

```bash
mmdb-bench trace --node 1 --run-id sample01 --inputs runtime.jsonl
```

Команда работает без сервера. Один вход до 64 МиБ, до 8192 событий,
до 4 МиБ в path.jsonl. В path-summary.json указаны число пропусков из-за
лимита dropped, признак неполного чтения truncated, число повреждённых
или слишком длинных строк invalid, число посторонних записей ignored
и локальная статистика StageUS по записям. Поле Lost поступает от backend.
PASS означает разбор хотя бы одной записи без обнаруженной обрезки.
Потери до записи журнала и полнота цепочки проверяются отдельно.
Не передавайте исходный журнал. Проекция с внутренними идентификаторами
хранится отдельно от collect, в закрытом каталоге. Удалите её по окончании анализа.

Сверяйте узел, Postmaster, BackendStart, PID, порядок команд, Attempt,
Allocation, Runtime, XID, Grant и Position. Один BEGIN, SQL и COMMIT
могут давать несколько frontend-событий. При неоднозначности оставьте
сопоставление открытым. Привязка по PID не подтверждает результат SQL.
События receipt и closure видны только при наличии соответствующих записей
во входе. Используйте дельты гистограмм для отсутствующих стадий.
Не вычитайте показания часов разных серверов.

### Повторный сбор сохранённых измерений

Обновлённый инструмент читает также прежние события проверки прав
ключа PKI. Повторите на каждом узле из исходного рабочего каталога
`mmdb-bench collect --run-id sustained10 --json`. События остаются на
месте, SQL не запускается. В `mmdb-bench guide` есть цикл повторной
упаковки всех серий. В локальном verify статус PASS-local и
CROSS_VOTER_PENDING совместимы с WARNING. Для проверки общей картины
передайте report три соответствующих архива. Не смешивайте повторные
выгрузки одного узла. При отказе экспорта сообщайте код причины, тип
события, номер строки и тип поля без передачи содержимого.

### Проверка контрольных точек и обслуживание

В экспериментальной версии 0.22 на x86_64 можно независимо задать переменные окружения службы. Включайте их только на изолированном стенде с согласованным управлением остановкой. Перед сменой параметров сохраните предыдущую конфигурацию и проверьте READY, отсутствие незавершённых операций и достаточный объём временного пространства PostgreSQL.

* `MMDB_CHECKPOINT_VALIDATION=row` оставляет построчное заполнение проверочных таблиц. Значение `batch` группирует до 64 строк одной таблицы и до 256 КиБ переменных полей. Большая строка обрабатывается отдельно. Оба пути выполняют проверку полного состояния включая двусторонний EXCEPT ALL. Время и временное место по-прежнему зависят от объёма данных.
* `MMDB_RETENTION_RECHECK=off` оставляет обычное расписание. Значение `event` разрешает одну немедленную повторную оценку после успешного согласования retirement или продвижения активного архива. Сохраняются периодическая проверка, интервал стабильности и все условия допуска.
* `MMDB_COMPLETION_WAKE=event` управляется независимо. Все три эксперимента по умолчанию выключены.

При включённом локальном экспортёре команда `mmdb-bench collect` включает ранее записанные снимки. В `mmdb_transaction_stage_duration_seconds` доступны этапы retention_soft_gate, retention_drain, checkpoint_capture, checkpoint_copy, checkpoint_validation, checkpoint_adopt, retirement, archive_build, archive_holder_ack, archive_activation, recovery_publish, retention_first_permission и retention_first_ack. Последние две метрики отсчитываются от локального открытия до первой отправки разрешения и успешной записи ответа ACK в IPC. Доставка клиенту измеряется самим генератором. Вложенные интервалы не суммируйте. Повторные закрытия и наблюдаемые условия на входе в восстановление доступны в `mmdb_maintenance_events_total`. Отсутствие наблюдений не означает нулевую задержку.

Для проверки совместимости пар 0.20↔0.22 и 0.21↔0.22 используйте управляющий компонент 0.22 в обе стороны по приведённой выше процедуре offline upgrade. Проверьте происхождение обоих RPM, резервные копии и точные версии до prepare. Не применяйте неподтверждённую пару на рабочем кластере. Запрещены подмена активного prefix вручную, повторный init и пропуск проверки старым reader.

Для сравнения времени обслуживания сначала сохраните результат `mmdb-bench inspect` и контрольное окно с настройками по умолчанию. При следующих повторах меняйте только один параметр, проверяйте окружение на каждом узле и используйте новый идентификатор. В протоколе сравнения укажите количество строк перед окном, начальный RELEASE, свободные регистрации и расположение лидера. В том же профиле нагрузки сравнивайте интервалы между ACK, долю отказов и число полных циклов публикации архива. Разрыв между ACK может включать несколько закрытий admission и работу после открытия. Для измерения самой остановки используйте наблюдения retention_soft_gate на каждом узле. Учитывайте начатые до окна или незавершённые циклы отдельно.
