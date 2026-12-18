.DEFAULT_GOAL := verify
PYTHON ?= python3
GO ?= go
export TMPDIR := $(CURDIR)/.build/tmp
export GOCACHE ?= $(CURDIR)/.build/go-cache
export GOMODCACHE ?= $(CURDIR)/.build/gomod

.PHONY: workspace-tmp
workspace-tmp:
	mkdir -p "$(TMPDIR)"
.PHONY: verify source postgres extension go go-toolchain gcs-test storage-test storage-measure collector-test remote-apply-test test race vet smoke clean clean-go docs
verify source postgres extension smoke clean docs: | workspace-tmp
	$(PYTHON) scripts/build.py $@
smoke: go
go-toolchain: verify
	$(PYTHON) scripts/build.py toolchain "$(GO)"
go: go-toolchain
	mkdir -p .build
	$(GO) build -trimpath -o .build/mmdbctl ./src/cli
test: go-toolchain
	$(GO) test ./...
race: go-toolchain
	$(GO) test -race ./...
vet: go-toolchain
	$(GO) vet ./...
clean-go: verify
	rm -f .build/mmdbctl
gcs-test: go-toolchain
	$(GO) build ./...
	$(GO) test -count=1 -v ./src/gcs
storage-test: go-toolchain
	$(GO) test -count=1 -timeout=90s -v ./src/gcs/storage
storage-measure: go-toolchain
	MMDB_P3_MEASURE=1 $(GO) test -count=1 -timeout=120s -v -run '^TestDurableStorage(StorageMeasurements|CompactionWorkload|BoltPinnedReader|BatchMeasurements)$$' ./src/gcs/storage

collector-test: go-toolchain
	test -x "$(MMDB_P6_PREFIX)/bin/postgres"
	test "$$(id -u)" -ne 0
	MMDB_P6_PREFIX="$(MMDB_P6_PREFIX)" $(GO) test -race -count=1 -v -run '^Test(CollectorCapture|CollectorEnvelope|CollectorOriginReplay|CollectorFixtureClock)$$' ./src/gcs/storage

remote-apply-test: go-toolchain
	test -x "$(MMDB_P6_PREFIX)/bin/postgres"
	test "$$(id -u)" -ne 0
	MMDB_P6_PREFIX="$(MMDB_P6_PREFIX)" $(GO) test -race -count=1 -v -run '^TestRemoteApply' ./src/gcs/storage

.PHONY: origin-trial-extension origin-commit-test
origin-trial-extension: | workspace-tmp
	MMDB_POSTGRES_VARIANT=p6 P1_PROFILE=origin-trial $(PYTHON) scripts/build.py origin-trial-extension
origin-commit-test: go-toolchain
	test -x "$(MMDB_P72_PREFIX)/bin/postgres"
	test -x "$(MMDB_P6_PREFIX)/bin/postgres"
	test "$(MMDB_P72_PREFIX)" != "$(MMDB_P6_PREFIX)"
	test "$$(id -u)" -ne 0
	MMDB_P72_PREFIX="$(MMDB_P72_PREFIX)" MMDB_P6_PREFIX="$(MMDB_P6_PREFIX)" $(GO) test -race -count=1 -v -run '^TestOriginCommit' ./src/gcs/storage

.PHONY: completion-test
completion-test: go-toolchain
	test "$$(id -u)" -ne 0
	test -x "$(MMDB_P72_PREFIX)/bin/postgres"
	test -x "$(MMDB_P6_PREFIX)/bin/postgres"
	test -x "$(MMDB_P73_WAL_PREFIX)/bin/postgres"
	MMDB_P72_PREFIX="$(MMDB_P72_PREFIX)" MMDB_P6_PREFIX="$(MMDB_P6_PREFIX)" MMDB_P73_WAL_PREFIX="$(MMDB_P73_WAL_PREFIX)" $(GO) test -race -count=1 -v -run '^TestDurableCompletion' ./src/gcs/storage

.PHONY: recovery-test
recovery-test: go-toolchain
	test "$$(id -u)" -ne 0
	test -x "$(MMDB_P72_PREFIX)/bin/postgres"
	test -x "$(MMDB_P6_PREFIX)/bin/postgres"
	MMDB_P72_PREFIX="$(MMDB_P72_PREFIX)" MMDB_P6_PREFIX="$(MMDB_P6_PREFIX)" $(GO) test -race -count=1 -v -run '^TestRecovery' ./src/gcs/storage

.PHONY: client-trial-extension client-protocol-test transparent-trial-extension transparent-protocol-test
client-trial-extension: | workspace-tmp
	MMDB_POSTGRES_VARIANT=p9 P1_PROFILE=client-trial $(PYTHON) scripts/build.py client-trial-extension
client-protocol-test: go-toolchain
	test "$$(id -u)" -ne 0
	test -x "$(MMDB_P9_PREFIX)/bin/postgres"
	MMDB_P9_PREFIX="$(MMDB_P9_PREFIX)" $(GO) test -race -count=1 -v -run '^TestClientProtocol$$' ./src/gcs/storage

transparent-trial-extension: | workspace-tmp
	MMDB_POSTGRES_VARIANT=p91 P1_PROFILE=client-trial $(PYTHON) scripts/build.py client-trial-extension
transparent-protocol-test: go-toolchain
	test "$$(id -u)" -ne 0
	test -x "$(MMDB_P91_PREFIX)/bin/postgres"
	MMDB_P91_PREFIX="$(MMDB_P91_PREFIX)" $(GO) test -race -count=1 -v -run '^TestTransparent' ./src/gcs/storage

.PHONY: integration-cluster
integration-cluster: go
	MMDB_POSTGRES_VARIANT=p91 P1_PROFILE=p10-local $(PYTHON) scripts/build.py client-trial-extension

.PHONY: concurrent-cluster abi-smoke
concurrent-cluster: go
	MMDB_POSTGRES_VARIANT=p122a P1_PROFILE=p13 $(PYTHON) scripts/build.py client-trial-extension
abi-smoke: concurrent-cluster
	$(PYTHON) tests/integration/abi_smoke.py .build/p122a-p13/install .build/p122a-p13
