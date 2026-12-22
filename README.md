# helianthus-gateway

`helianthus-gateway` is the runtime composition and API edge for Helianthus.
It hosts enabled protocol-native drivers, composes their promoted semantic state,
and exposes declared GraphQL, MCP, Portal, Prometheus, subscription, and operator
surfaces. The repository keeps its historical name while its runtime scope spans
more than eBUS.

## Purpose and Scope

### What belongs in this repository

- Gateway runtime assembly (`gateway.go`, `cmd/gateway`).
- Existing typed driver lifecycle, configuration, admission, and generic
  contribution seams. The universal public lifecycle/configuration service is
  still in progress and is not exposed by the current binary.
- Native and semantic GraphQL query/mutation/subscription surfaces (`graphql/`,
  `m2mgraphql/`).
- Native and semantic MCP JSON-RPC tool surfaces (`mcp/`).
- Portal, Prometheus, optional UI mount, and mDNS advertisement (`portal/`,
  `semantic_prometheus.go`, `ui/`, `mdns/`).
- Hardware-backed smoke entrypoint and unknown-device dump plumbing (`cmd/smoke`, `smoke*.go`, `register_dump*.go`).

### Gateway command map

`cmd/gateway/main.go` keeps process entry and runtime composition. Its same-package
companions group the existing command declarations by responsibility:

- `gateway_cli.go` -- flags, CLI parsing, and command-line normalization.
- `gateway_admission.go` -- startup admission and observe-first helpers.
- `gateway_adapter_direct.go` -- adapter-direct wiring and proxy callbacks.
- `gateway_v8_admin_http.go` -- V8 diagnostic event surface.
- `gateway_run_lifecycle.go` -- `runGatewayLifecycle`, the process entry over
  the four composition owners below.
- `gateway_process_shell.go` -- process shell: resources and the named shutdown
  sequence.
- `gateway_api_composition.go` -- API composition: gateway, GraphQL builder,
  semantic runtime, late-bound writers, HTTP control plane and the consumer
  shutdown registration.
- `gateway_retained_consumers.go` -- retained eBUS consumers that live across
  eBUS generations.
- `gateway_ebus_generation_owners.go` -- eBUS generation owners: per-generation
  tasks, fencing and teardown.
- `gateway_consumer_shutdown.go` -- HTTP drain and retained-consumer teardown.
- `gateway_http_server.go` -- HTTP server lifecycle: validation, provider
  composition, core routes, Portal mount, listener, and mDNS.
- `gateway_http_mcp_surface.go` -- MCP surface: Vaillant B503 tools, responder
  capability, and schedule and configuration writers.
- `gateway_http_portal_surface.go` -- Portal surface options.
- `gateway_portal_projection.go` -- Portal semantic projection helpers.
- `gateway_responder_capability.go` -- responder capability projection.
- `gateway_static_seed.go` -- static registry seed bootstrap.
- `gateway_runtime_state.go` -- runtime-state bootstrap and readiness projection.

Each composition owner's contract and the complete shutdown sequence are stated
in [`docs/architecture/gateway-composition-owners.md`](https://github.com/Project-Helianthus/helianthus-gateway/blob/main/docs/architecture/gateway-composition-owners.md).

The defensive non-send Tesla Gen3 HSC completed-outcome owner is documented in
[`docs/tesla-gen3-hsc-retained-owner.md`](https://github.com/Project-Helianthus/helianthus-gateway/blob/main/docs/tesla-gen3-hsc-retained-owner.md).

### What does not belong in this repository

- Low-level transport framing and bus primitives (use `helianthus-ebusgo`).
- Reusable protocol-native registry definitions, profile qualification rules,
  decoders, evidence schemas, and transport primitives (use the owning native
  registry and transport repository, such as `helianthus-ebusreg`,
  `helianthus-eebusreg`, or `helianthus-modbusreg`). Gateway-owned drivers and
  adapters still compose those contracts and retain runtime-native evidence;
  they do not redefine the upstream protocol contract.
- Canonical protocol-neutral semantic types and publication contracts (use
  [`helianthus-semreg`](https://github.com/Project-Helianthus/helianthus-semreg)).
- Platform deployment bundles or auth/TLS edge policy management (handled by deployment infrastructure).

## Status and Maturity

- Active gateway service with repository CI and race-enabled tests.
- The exact SemReg dependency is owned by [go.mod](https://github.com/Project-Helianthus/helianthus-gateway/blob/main/go.mod).
- Current accepted SemReg composition covers PV, Storage, and EVSE domain paths;
  Thermal/HVAC ([issue #952](https://github.com/Project-Helianthus/helianthus-gateway/issues/952)),
  Infrastructure, complete EEBUS output, Matter output, packaging, and physical
  validation remain separate or in-progress 0.7 work.
- Smoke mode is intentionally opt-in and environment-backed (`EBUS_SMOKE=1` + local config file). Repository and offline tests do not establish physical qualification.

### Accepted public evidence

| Surface | Accepted revision and boundary |
|---|---|
| SemReg PV composition | [PR #956 / `2ad927b`](https://github.com/Project-Helianthus/helianthus-gateway/pull/956) makes one SemReg PV publication available to MCP, M2M GraphQL, and Portal. |
| SemReg Storage and EVSE | [PR #959 / `b2651d7`](https://github.com/Project-Helianthus/helianthus-gateway/pull/959) and [PR #962 / `1fbf5e1`](https://github.com/Project-Helianthus/helianthus-gateway/pull/962) add the accepted read-only domain paths. Producer availability and physical qualification remain separate. |
| Prometheus | [PR #964 / `c139d0e`](https://github.com/Project-Helianthus/helianthus-gateway/pull/964) exports bounded PV and Storage projections, [PR #967 / `2daae4c`](https://github.com/Project-Helianthus/helianthus-gateway/pull/967) adds EVSE, and [PR #978 / `143bf19`](https://github.com/Project-Helianthus/helianthus-gateway/pull/978) adds detached Modbus and EEBUS runtime status. |
| Generic Portal contributions | [PR #984 / `5eb5346`](https://github.com/Project-Helianthus/helianthus-gateway/pull/984) renders the admitted read-only contribution catalog with explicit absence, provenance, freshness, quality, lifecycle, and projection-loss states. Complete INT-10 remains open. |
| Home Assistant consumers | The separate integration consumes the public PV, Storage, and EVSE SemReg contracts in [PR #257](https://github.com/Project-Helianthus/helianthus-ha-integration/pull/257), [PR #261](https://github.com/Project-Helianthus/helianthus-ha-integration/pull/261), and [PR #263](https://github.com/Project-Helianthus/helianthus-ha-integration/pull/263). Those merges do not prove the packaged add-on contains the same revisions. |
| EEBUS and Matter | Both are public 0.7 software scope and do not depend on private hardware. EEBUS-native runtime/read surfaces are present, while the protocol-neutral EEBUS output remains in progress. The accepted baseline has [no composed Matter output binding](https://github.com/Project-Helianthus/helianthus-ebusgateway/blob/5eb53465e88d254455251203e2dc30f813541bba/docs/architecture/runtime-driver-provider-contract-v1.md#current-operation-inventory-at-the-pinned-baseline); it makes no Matter conformance claim. |
| SunSpec to SemReg example | The [positive and field-isolated negative example](https://github.com/Project-Helianthus/helianthus-gateway/blob/main/docs/examples/sunspec-semreg-pv.md) traces the existing read-only native observation through SemReg and the current MCP, M2M GraphQL, and Portal consumers. |

These links establish merged software and offline validation only. They do not
establish packaging parity, installation success, certification, device support,
or physical validation.

## Stable Instance Identity

- The gateway can expose an installation-scoped stable GUID with `-instance-guid <uuid>`.
- When configured, the same GUID is published through GraphQL at `gatewayIdentity.instanceGuid`.
- Zeroconf advertisement keeps `_helianthus-graphql._tcp` and adds TXT `instance_guid=<uuid>`.
- Home Assistant should treat this GUID as canonical identity and treat `host`, `port`, `path`, and `transport`
  as rediscoverable transport coordinates.

## Helianthus Dependency Chain

```text
protocol-native transports and registries ----+
                                               +-> helianthus-gateway -> consumers
helianthus-semreg (canonical state) -----------+      (composition/APIs)
```

Native contracts and SemReg are parallel Gateway inputs. Native evidence remains
available beside the promoted path; a promoted capability publishes through
SemReg without routing unrelated native surfaces through it. SemReg does not
replace protocol owners, and the Gateway does not redefine their evidence.

## Quickstart (copy/paste)

Prerequisites: Git, Go 1.27.4 or newer, Python 3.11 or newer with the Ruff
version pinned in `requirements-lint.txt` installed for that interpreter, and
Node.js 20 or newer. The public module graph resolves over HTTPS without a
GitHub token, `GOPRIVATE`, a `.netrc` file, or sibling checkouts.

### 1) Clone and validate the public source

```bash
git clone https://github.com/Project-Helianthus/helianthus-gateway.git
cd helianthus-gateway
git rev-parse HEAD
GOWORK=off go mod download
./scripts/ci_local.sh
go run ./cmd/gateway -h
```

The organization keeps a reproducible anonymous-run record, including the exact
revision and the boundaries of the evidence, in
[`profile/reproducibility.md`](https://github.com/Project-Helianthus/.github/blob/main/profile/reproducibility.md).
Repository validation proves public build and offline test readiness. It does
not prove packaging parity, installation, certification, or physical device
qualification.

### 2) Run gateway against a local ENH endpoint

```bash
go run ./cmd/gateway \
  -transport enh \
  -network unix \
  -address /var/run/ebusd/ebusd.socket \
  -http-addr :8080
```

### 3) Probe GraphQL and MCP surfaces

```bash
curl -fsS http://127.0.0.1:8080/graphql \
  -H 'content-type: application/json' \
  --data '{"query":"{ __typename }"}'

curl -fsS http://127.0.0.1:8080/graphql \
  -H 'content-type: application/json' \
  --data '{"query":"{ gatewayIdentity { instanceGuid } }"}'

curl -fsS http://127.0.0.1:8080/mcp \
  -H 'content-type: application/json' \
  --data '{"jsonrpc":"2.0","id":"ready","method":"ping","params":{}}'
```

Portal API probes and operational notes live in docs:
https://github.com/Project-Helianthus/helianthus-docs/blob/main/api/portal.md

## Local Smoke-Test Configuration Example

Smoke mode reads YAML blocks from repo-root `AGENT-local.md`. Minimal example:

```yaml
enh:
  type: unix
  path: /var/run/ebusd/ebusd.socket
  timeout_sec: 10

expected_devices:
  - address: 0x08
    description: "boiler"
    manufacturer: "Vaillant"
    device_id: "BAI00"
    sw_version: ""
    hw_version: ""

smoke:
  profile: enh
  source_address: 0x10
  scan_timeout_sec: 5
  method_timeout_sec: 10
  report_json_output: artifacts/smoke-report.json
```

Run smoke:

```bash
EBUS_SMOKE=1 go run ./cmd/smoke
```

Notes:
- `cmd/smoke` fails fast when `AGENT-local.md` is missing or invalid.
- Smoke checks are read-only and write a JSON report (`artifacts/smoke-report.json` by default).

## Transport Endpoint Examples

Protocol can be inferred from endpoint URI in `-address`:

```bash
go run ./cmd/gateway -address enh://127.0.0.1:19001 -http-addr :8080
go run ./cmd/gateway -address ens://127.0.0.1:19002 -http-addr :8080
go run ./cmd/gateway -address ebusd-tcp://127.0.0.1:9999 -http-addr :8080
go run ./cmd/gateway -address udp-plain://203.0.113.10:9999 -http-addr :8080
go run ./cmd/gateway -address tcp-plain://203.0.113.10:9999 -http-addr :8080
go run ./cmd/gateway -address ens:/dev/ttyUSB0 -http-addr :8080
go run ./cmd/gateway -address enh:/dev/ttyUSB0 -http-addr :8080
```

### Serial adapter devices

An absolute device path selects the adapter-direct path: the embedded adapter
mux opens the device instead of dialing, and external ENH clients keep connecting
to the mux as with a network adapter. The scheme selects the speed, because on
serial `ens` and `enh` differ by speed only; on TCP and UDP they are equivalent.

| Endpoint | Protocol | Speed |
|---|---|---|
| `ens:/dev/ttyUSB0`, `ens:///dev/ttyUSB0`, `adapter-direct-ens:///dev/ttyUSB0` | ENS | 115200 Baud |
| `enh:/dev/ttyUSB0`, `enh:///dev/ttyUSB0`, `adapter-direct:///dev/ttyUSB0` | ENH | 9600 Baud |

Prefer the stable link of a USB serial adapter, which survives a replug and a
change of the enumeration order:

```bash
go run ./cmd/gateway -address ens:/dev/serial/by-id/<device-id> -http-addr :8080
```

The port is configured as raw 8N1 without flow control and opened with exclusive
access, so a second program cannot share it. An unplugged device is an ordinary
disconnect: the mux reopens the same path with its reconnect backoff.

A path counts as a serial device when it lies under `/dev/` or, elsewhere, when
it resolves to a character device. Any other path stays a Unix socket. The bare
form `-transport ens -address /dev/ttyUSB0` is equivalent to the URI form, and
`-network serial` forces the classification for a path outside `/dev/` that does
not exist yet. Serial devices are supported on Linux and macOS.

## Gateway Flag Cheat Sheet

| Flag | Default | Notes |
|---|---|---|
| `-transport` | `enh` | `enh`, `ens`, `ebusd-tcp`, `udp-plain`, `tcp-plain` |
| `-network` | `unix` | `unix`, `tcp`, `udp`, or `serial` |
| `-address` | `/var/run/ebusd/ebusd.socket` | socket path, serial device path, `host:port`, or endpoint URI |
| `-http-addr` | `:8080` | empty disables HTTP server |
| `-graphql-path` | `/graphql` | query/mutation endpoint |
| `-subscription-path` | `/graphql/subscriptions` | WebSocket/SSE subscriptions |
| `-snapshot-path` | `/snapshot` | projection snapshot endpoint |
| `-mcp-path` | `/mcp` | MCP JSON-RPC endpoint |
| `-ui-path` | `/ui` | set empty to disable UI |
| `-portal-path` | `/portal` | set empty to disable dynamic portal surface; behind Home Assistant Ingress the Portal builds its URLs under the `X-Ingress-Path` prefix ([details](docs/architecture/portal-contributions.md#exact-external-url-construction)) |
| `-instance-guid` | _empty_ | lowercase UUIDv4 published via GraphQL and Zeroconf |
| `-mdns` | `true` | set `false` outside trusted LAN |
| `-dump-upload-path` | _disabled_ | unknown-device dump upload endpoint path |

## Validation Commands

| Area | Command |
|---|---|
| terminology gate (CI parity) | `if git grep -nIwiE 'm[a]ster|s[l]ave'; then echo "Found legacy terminology."; exit 1; fi` |
| compile | `go build ./...` |
| vet | `go vet ./...` |
| tests (CI parity) | `go test -race -count=1 ./...` |
| smoke tests (unit/integration) | `go test ./... -run Smoke -count=1` |
| gateway flags smoke-check | `go run ./cmd/gateway -h` |
| smoke entrypoint smoke-check | `EBUS_SMOKE=0 go run ./cmd/smoke` |
| ebusd helper smoke-check | `go run ./cmd/ebusdscan -h` |
| Python lint baseline (CI parity) | `python3 scripts/check_python_lint.py` |

### Python lint baseline

Install the pinned tool from `requirements-lint.txt`, then run
`python3 scripts/check_python_lint.py`. All repository Python sources and tests
are checked with Ruff naming (`N`), complexity (`C90`, maximum 10), and statement
count (`PLR0915`, maximum 50) rules. Local caches, virtual environments, vendored
dependencies and the local agent directory (`.claude`) are excluded; source
ignores and noqa do not hide debt. The offline checker requires Ruff 0.15.10 and
rejects source symlinks.

The generated [baseline](scripts/python-lint-baseline.json) records path, rule,
qualified symbol, diagnostic detail and measured values. New violations,
measured growth, duplicate occurrences and stale entries fail, including in
files with existing debt. After removing or reducing debt, regenerate with
`python3 scripts/check_python_lint.py --generate` and review the exact changes;
regeneration must never approve new or growing debt. Run the synthetic guard
tests with `python3 -m unittest discover -s tests -p test_python_lint.py`.

## Link Map

### Repositories and docs

- `helianthus-ebusgo`: https://github.com/Project-Helianthus/helianthus-ebusgo
- `helianthus-ebusreg`: https://github.com/Project-Helianthus/helianthus-ebusreg
- eBUS docs hub: https://github.com/Project-Helianthus/helianthus-docs-ebus
- Portal API and operations: https://github.com/Project-Helianthus/helianthus-docs/blob/main/api/portal.md
- Smoke-test documentation: https://github.com/Project-Helianthus/helianthus-docs-ebus/blob/main/development/smoke-test.md
- Issue tracker: https://github.com/Project-Helianthus/helianthus-gateway/issues

### Issue workflow conventions

- Use one issue-focused branch (example: `issue-93-readme-refresh`).
- Keep PR scope aligned to issue acceptance criteria.
- Include closing keyword in PR body (example: `Fixes #93`).
- Request agent review comment after opening the PR (`@codex review`).

Public naming adoption and remaining provisional vocabulary are described in [the changelog](CHANGELOG.md) and [the bounded inventory](docs/architecture/naming-inventory.json). GraphQL uses snake_case; registered MCP tools join their namespace tokens with underscores.
