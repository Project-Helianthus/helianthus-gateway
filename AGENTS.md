# AGENTS

## Repository scope

`helianthus-gateway` is the current Helianthus gateway runtime. It owns
runtime composition, driver lifecycle, protocol-native integration, MCP and
GraphQL surfaces, Portal behavior, and the HTTP/operator edge.

The repository keeps this name until a separately approved gateway rewrite.
Do not rename it as part of unrelated work.

This repository is not the universal semantic owner. The separate public
[`helianthus-semreg`](https://github.com/Project-Helianthus/helianthus-semreg)
repository is the current canonical owner of promoted protocol-neutral types,
publication, evaluation, projection, and capability-pack contracts. Keep
protocol-specific identity, qualification, decoding, behavior, and raw evidence
inside their driver, adapter, or native registry boundaries; the Gateway composes
accepted native and SemReg surfaces without redefining either owner.

The current binary has scoped runtime and contribution seams. Its universal
public lifecycle/configuration service remains in progress; do not document or
consume it as an available public API before that contract is implemented and
accepted.

## Workflow

1. Create one scoped English GitHub issue.
2. Create `issue/<number>-<slug>` from the repository's current `main`.
3. Keep the change within the issue acceptance criteria and add focused tests.
4. Run `./scripts/ci_local.sh` before push. Install golangci-lint v2.15.0, the
   version pinned in `.github/workflows/ci.yml` and expected by the script
   (it warns when the installed major version differs).
5. Open one linked PR containing commands, results, applicable gates, and
   residual risk.
6. Resolve every valid P0-P2 finding and rerun validation after fixes.
7. Obtain a fresh exact-HEAD `NO_BLOCKING_FINDINGS` review with all applicable
   checks green.
8. Squash merge, verify remote `main`, and stop at the requested boundary.

Use public GitHub URLs in tracked documentation. These instructions must work in
a standalone clone and must not require a parent workspace, sibling checkout,
private network, Home Assistant instance, or physical bus.

## Changelog

- Every pull request adds its entry as a new file
  `changelog.d/<issue-number>-<slug>.md`: a `## ` title line, one blank line, then the entry text, written like the
  sections of `CHANGELOG.md`. Two pull requests for one issue use different
  slugs.
- A pull request does not edit `CHANGELOG.md` and does not remove a fragment.
  Only the release pull request does both, with
  `python3 scripts/changelog_fragments.py assemble --write`.
- `python3 scripts/changelog_fragments.py check --require-new` enforces both
  rules in `./scripts/ci_local.sh` and in the pull request workflow;
  `python3 scripts/changelog_fragments.py assemble` prints the complete
  changelog.

## Architecture boundaries

- Drivers own protocol-native connection, discovery, qualification, decoding,
  and raw evidence.
- Shared runtime code must not import vendor-specific or protocol-specific
  implementation details merely for convenience.
- Preserve native evidence such as frames, registers, SPINE data, Modbus
  observations, or CAN messages alongside promoted views.
- Keep candidate, qualified, promoted, unsupported, and unknown states distinct.
- Partial failures must not wholesale replace valid last-known fields.
- Consumers use stable public contracts; Portal and Home Assistant do not define
  upstream protocol or semantic meaning.
### Driver MCP and manual invoke safety

Before 1.0, MCP tool names and schemas are pre-stable. Preserve deterministic
ordering and snapshot hashes for identical inputs and state. Update the tool
inventory, affected goldens and the public documentation companion for an
intentional schema or behavior change.

MCP discovers native eBUS members through the driver namespace and calls its
manual `invoke` member through `driver_method_call`. The driver enforces the
manual call contract:

- Calls require explicit `intent` (`READ_ONLY` or `MUTATE`) and an explicit
  boolean `allow_dangerous`.
- `READ_ONLY` permits only a known method classified as read-only.
- `MUTATE` requires `allow_dangerous=true` and a non-empty `idempotency_key`.
  Preserve replay behavior, including refusal to reuse a key for a different
  mutation.
- Missing or invalid safety fields fail closed.

Preserve parity for native reads and operations shared by MCP and GraphQL.
Exercise the existing typed operation through its registered binding when
changing a driver or host contract used by GraphQL and Home Assistant.

### eBUS heat-source modeling boundary

- Treat `scan` as cross-device discovery, not as a class-specific heat-source
  plane.
- Keep `HEAT_SOURCE` and `REGULATOR` semantic domains isolated. Cross-domain
  register access must be denied explicitly.
- Mirror heat-source architecture changes in `helianthus-docs-ebus` and keep the
  design reusable for equivalent VWZ-class implementations.

Public eBUS and B524 contracts are documented at:

- https://github.com/Project-Helianthus/helianthus-docs-ebus/blob/main/protocols/vaillant/ebus-vaillant-b524.md
- https://github.com/Project-Helianthus/helianthus-docs-ebus/blob/main/protocols/vaillant/ebus-vaillant-b524-register-map.md
- https://github.com/Project-Helianthus/helianthus-docs-ebus/blob/main/architecture/b524-namespace-invariants.md

## Gates and validation

- Architecture, public API, protocol, semantic behavior, state-machine, or
  reverse-engineering changes require the corresponding public docs gate.
- eBUS transport, topology, and protocol code lives in `helianthus-ebusgo` and
  follows the transport gate of that repository. Modbus RTU
  production-composition changes require the declared offline Modbus RTU
  transport gate: gateway composition fixtures
  plus the pinned `helianthus-modbus` `RTUProductionEndpoint` conformance
  tests. The gate fails closed on an unexpected test failure and has no
  override.
- Prefer deterministic fixtures, replay, mocks, and local integration tests.
- A real Home Assistant or live-device smoke is supplemental unless the issue
  explicitly requires it; it is not a prerequisite for ordinary contribution.
- Obtain explicit operator confirmation immediately before credentials,
  installation writes, live-device mutation, destructive actions, or
  safety-relevant control.
- Never commit private addresses, serial numbers, credentials, device
  fingerprints, account data, or private captures.
