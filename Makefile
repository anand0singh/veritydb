.PHONY: build fmt-check vet test test-repeat test-race fuzz verify-phase-01 verify-phase-02 verify-phase-03 verify-phase-04 verify-phase-05 verify-phase-06 verify-phase-07 verify-phase-08 verify-phase-09 verify-phase-10 verify-phase-11 verify-phase-12 verify-phase-12-container verify-phase-13 verify-phase-13-container verify-phase-14 verify-phase-14-model verify-phase-14-simulation verify-phase-14-faults verify-phase-14-acceptance verify-phase-14-stress verify-phase-14-fuzz verify-phase-14-bench verify-phase-14-container verify-phase-15 verify-phase-15-build verify-phase-15-demo verify-phase-15-evidence verify-phase-15-docs verify-phase-15-release verify-phase-15-container verify-transport-scenarios verify-transport-processes verify-raft-scenarios verify-raft-processes verify-rsm-processes verify-session-processes verify-read-processes verify-snapshot-processes verify-compaction-processes verify-launcher-processes verify-ops-processes

build:
	go build ./cmd/verityd ./cmd/verityctl ./cmd/veritycluster

fmt-check:
ifeq ($(OS),Windows_NT)
	@powershell -NoProfile -Command "$$out = gofmt -l .; if ($$out) { $$out; exit 1 }"
else
	@test -z "$$(gofmt -l .)" || (gofmt -l . && exit 1)
endif

vet:
	go vet ./...

test:
	go test -count=1 ./...

test-repeat:
	go test -count=3 ./internal/model ./internal/config ./internal/testkit

test-race:
	go test -race -count=1 ./...

fuzz:
	go test ./internal/model -run='^$$' -fuzz='^FuzzDecodeCommand$$' -fuzztime=10s

verify-phase-01:
	go run ./scripts/verify_phase_01.go

verify-phase-02:
	go run ./scripts/phase02

verify-phase-03:
	go run ./scripts/phase03

verify-phase-04:
	go run ./scripts/phase04

verify-transport-scenarios:
	go run ./scripts/phase05 --mode scenarios

verify-transport-processes:
	go run ./scripts/phase05 --mode processes

verify-phase-05:
	go run ./scripts/phase05 --mode all

verify-phase-06:
	go run ./scripts/phase06 --mode all

verify-raft-scenarios:
	go test -v -count=1 ./internal/testkit/raftsim

verify-raft-processes:
	go test -v -count=1 ./tests -run TestP06

verify-phase-07:
	go run ./scripts/phase07 --mode all

verify-rsm-processes:
	go test -v -count=1 ./tests -run TestP07

verify-phase-08:
	go run ./scripts/phase08 --mode all

verify-session-processes:
	go test -v -count=1 ./tests -run TestP08

verify-phase-09:
	go run ./scripts/phase09 --mode all

verify-read-processes:
	go test -v -count=1 ./tests -run TestP09

verify-phase-10:
	go run ./scripts/phase10 --mode all

verify-snapshot-processes:
	go test -v -count=1 ./tests -run TestP10INT

verify-phase-11:
	go run ./scripts/phase11 --mode all

verify-compaction-processes:
	go test -v -count=1 ./tests -run TestP11INT

verify-phase-12:
	go run ./scripts/phase12 --mode all

verify-phase-12-container:
	go run ./scripts/phase12 --mode container

verify-launcher-processes:
	go test -v -count=1 ./tests -run TestP12

verify-phase-13:
	go run ./scripts/phase13 --mode all

verify-phase-13-container:
	go run ./scripts/phase13 --mode container

verify-ops-processes:
	go test -v -count=1 ./tests -run TestP13

verify-phase-14:
	go run ./scripts/phase14 --mode all

verify-phase-14-model:
	go run ./scripts/phase14 --mode model

verify-phase-14-simulation:
	go run ./scripts/phase14 --mode simulation

verify-phase-14-faults:
	go run ./scripts/phase14 --mode faults

verify-phase-14-acceptance:
	go run ./scripts/phase14 --mode acceptance

verify-phase-14-stress:
	go run ./scripts/phase14 --mode stress

verify-phase-14-fuzz:
	go run ./scripts/phase14 --mode fuzz

verify-phase-14-bench:
	go run ./scripts/phase14 --mode bench

verify-phase-14-container:
	go run ./scripts/phase14 --mode container

verify-phase-15:
	go run ./scripts/phase15 --mode all

verify-phase-15-build:
	go run ./scripts/phase15 --mode build

verify-phase-15-demo:
	go run ./scripts/phase15 --mode demo

verify-phase-15-evidence:
	go run ./scripts/phase15 --mode evidence

verify-phase-15-docs:
	go run ./scripts/phase15 --mode docs

verify-phase-15-release:
	go run ./scripts/phase15 --mode release

verify-phase-15-container:
	go run ./scripts/phase15 --mode container
