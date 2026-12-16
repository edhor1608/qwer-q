# AGENTS.md

## Overview

QWER-Q is a single-binary Go message queue broker with embedded BadgerDB storage. No external databases or services are needed for development.

## Services

| Service | Port | Purpose |
| --- | --- | --- |
| Broker (TCP) | 9876 | Binary protobuf wire protocol for publish/consume |
| HTTP (metrics/API/dashboard) | 9877 | REST API, Prometheus metrics, embedded web dashboard |

## Key commands

Standard build, test, and lint commands live in `Makefile`:

- **Build**: `make build` (outputs `bin/qwer-q`)
- **Test**: `make test` or `go test -race ./...`
- **Bench module tests**: `make bench-test`
- **Lint**: `make lint` (uses `golangci-lint` v2; `.golangci.yml` uses `version: "2"`)
- **Run**: `./bin/qwer-q serve --data-dir ./data`

## Caveats

- **golangci-lint version**: `.golangci.yml` uses the `golangci-lint` v2 format. Install `v2.16.0` (or another v2 release matching Go 1.27): `go install github.com/golangci/golangci-lint/v2/cmd/golangci-lint@v2.16.0`.
- **No external dependencies**: The broker uses embedded BadgerDB for persistence. No Postgres, Redis, or Docker is needed to build, test, or run locally.
- **Protobuf codegen is pre-committed**: Generated Go code (`internal/protocol/messages.pb.go`) is checked in. You only need `protoc` when changing `proto/qwerq.proto`.
- **Data directory**: When running locally, pass `--data-dir ./data` to keep persistence data inside the workspace. Clean up with `rm -rf ./data`.
- **Docker/bench targets**: `make docker-up`, `make bench`, and `make bench-all` require Docker.
