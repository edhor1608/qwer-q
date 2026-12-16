# CI Toolchain Compatibility

## Problem

`main` CI failed because `go.mod` declared Go 1.26.3 while CI, Docker, and the
downloaded golangci-lint binary still targeted Go 1.24.

## What Worked

Keep the Go 1.26 module target and update the build surfaces to use the same
secure patch version:

- CI `actions/setup-go` uses Go 1.26.4.
- Docker uses `golang:1.26.4-alpine`.
- CI builds the pinned golangci-lint v1.64.8 from source under Go 1.26.4.

This keeps the repository on the newer standard library while preserving the
v1 golangci-lint config format.

## What Did Not Work

Only lowering the `go` directive and dependency tags made CI/Docker compatible,
but `govulncheck` then reported reachable standard-library vulnerabilities under
Go 1.24.13. That made the downgrade the wrong fix.

## Decision

Align CI and Docker with `go 1.26.4`. This is the smallest safe fix because it
addresses the broken CI boundary without moving dependencies backward or
converting the linter config to golangci-lint v2.

Keep `govulncheck` as an explicit CI gate, but pin its analyzer version so tool
changes are deliberate. The vulnerability database is still fetched live, so new
advisories can make unrelated PRs fail.

## Superseded (2026-12-16)

Go moved to `1.27.5` across root, `bench/go.mod`, CI, and Docker (`golang:1.27.5-alpine3.25` / `alpine:3.25`). `.golangci.yml` migrated to `golangci-lint` v2 (`v2.16.0` via `golangci-lint-action@v9`), retiring the v1.64.8 `goinstall` workaround. CI now also runs `bench` tests, TypeScript client checks, and the docs-site build.
