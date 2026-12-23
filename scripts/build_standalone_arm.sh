#!/usr/bin/env bash
# Builds the default gateway for linux/arm64 and linux/arm (GOARM=7) twice from
# clean build caches, compares the digests and writes one record per binary.
#
#   scripts/build_standalone_arm.sh [OUTPUT_DIR]          build and check
#   scripts/build_standalone_arm.sh --check OUTPUT_DIR    check existing output
#
# Go and the module cache must be provisioned: nothing is downloaded.
set -euo pipefail

repo_root="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"

check_only=false
if [ "${1:-}" = "--check" ]; then
  check_only=true
  shift
  : "${1:?--check needs the output directory}"
fi
out="${1:-$repo_root/.tmp/standalone-arm}"
mkdir -p "$out"
out="$(cd "$out" && pwd)"
cd "$repo_root"

export GOTOOLCHAIN=local GOPROXY=off GOSUMDB=off GOWORK=off GOFLAGS=-mod=readonly
export CGO_ENABLED=0 PYTHONDONTWRITEBYTECODE=1

# record write|check NAME [FIRST SECOND]
record() {
  python3 - "$out" "$@" <<'PY'
import hashlib
import json
from pathlib import Path
import subprocess
import sys
from urllib.parse import quote

MODULES = ("github.com/Project-Helianthus/helianthus-matterreg", "thingfabric.dev/go-fabric")
TARGETS = {
    "helianthus-gateway-linux-arm64": {"GOOS": "linux", "GOARCH": "arm64"},
    "helianthus-gateway-linux-armv7": {"GOOS": "linux", "GOARCH": "arm", "GOARM": "7"},
}


def go(*args):
    return subprocess.run(["go", *args], check=True, text=True, stdout=subprocess.PIPE).stdout


def digest(path):
    return hashlib.sha256(Path(path).read_bytes()).hexdigest()


def modules():
    decoder, text, found = json.JSONDecoder(), go("list", "-m", "-json", "all").strip(), []
    while text:
        module, end = decoder.raw_decode(text)
        found.append(module)
        text = text[end:].lstrip()
    return found


def built_target(binary):
    settings = {}
    for line in go("version", "-m", str(binary)).splitlines():
        fields = line.split("\t")
        if len(fields) == 3 and fields[1] == "build":
            key, _, value = fields[2].partition("=")
            settings[key] = value
    return {key: settings[key] for key in ("GOOS", "GOARCH", "GOARM") if key in settings}


def sbom(found):
    components = []
    for module in found:
        if module.get("Main"):
            continue
        path, version = module["Path"], module["Version"]
        component = {
            "type": "library", "name": path, "version": version,
            "purl": f"pkg:golang/{quote(path)}@{quote(version, safe='')}",
        }
        if module.get("Sum"):
            component["properties"] = [{"name": "go.sum", "value": module["Sum"]}]
        components.append(component)
    main = [module["Path"] for module in found if module.get("Main")]
    return {
        "bomFormat": "CycloneDX", "specVersion": "1.5", "version": 1,
        "metadata": {"component": {"type": "application", "name": main[0] if main else ""}},
        "components": components,
    }


def checksums(found):
    versions = {module["Path"]: module.get("Version") for module in found}
    lines = Path("go.sum").read_text(encoding="utf-8").splitlines()
    return {
        path: line for path in MODULES for line in lines
        if line.startswith(f"{path} {versions.get(path)} ")
    }


def problems(name, binary, record):
    target = TARGETS[name]
    if not str(record.get("go_version", "")).startswith("go version go"):
        yield "no go version line"
    if record.get("target") != target:
        yield f"target is {record.get('target')}, want {target}"
    if built_target(binary) != target:
        yield f"binary was built for {built_target(binary)}, want {target}"
    for path in MODULES:
        fields = str((record.get("go_sum") or {}).get(path, "")).split()
        if len(fields) != 3 or fields[0] != path or not fields[2].startswith("h1:"):
            yield f"no go.sum checksum of {path}"
    bom = record.get("sbom") or {}
    if bom.get("bomFormat") != "CycloneDX" or bom.get("specVersion") != "1.5":
        yield "no CycloneDX 1.5 SBOM"
    listed = {component.get("name") for component in bom.get("components") or []}
    for path in MODULES:
        if path not in listed:
            yield f"SBOM does not list {path}"
    rebuilds = record.get("rebuild_sha256") or []
    if len(rebuilds) != 2 or len(set(rebuilds)) != 1:
        yield f"rebuild digests differ or are missing: {rebuilds}"
    elif digest(binary) != rebuilds[0]:
        yield "binary does not have the rebuild digest"


def main():
    out, action, name, *builds = sys.argv[1:]
    binary, path = Path(out, name), Path(out, name + ".record.json")
    if action == "write":
        found = modules()
        path.write_text(json.dumps({
            "go_version": go("version").strip(),
            "target": built_target(binary),
            "go_sum": checksums(found),
            "rebuild_sha256": [digest(build) for build in builds],
            "sbom": sbom(found),
        }, indent=2) + "\n", encoding="utf-8")
    missing = [str(item) for item in (binary, path) if not item.is_file()]
    if missing:
        sys.exit(f"{name}: missing {', '.join(missing)}")
    found = list(problems(name, binary, json.loads(path.read_text(encoding="utf-8"))))
    if found:
        sys.exit("\n".join(f"{name}: {problem}" for problem in found))
    print(f"{name}: {digest(binary)}")


main()
PY
}

# build NAME GOARCH GOARM
build() {
  local name="$1" run status=0 pids=()
  for run in 1 2; do
    mkdir -p "$work/$name/cache$run"
    env GOOS=linux GOARCH="$2" GOARM="$3" GOCACHE="$work/$name/cache$run" \
      go build -trimpath -buildvcs=false -ldflags=-buildid= \
      -o "$work/$name/build$run" ./cmd/gateway &
    pids+=("$!")
  done
  for run in "${pids[@]}"; do
    wait "$run" || status=$?
  done
  if [ "$status" -ne 0 ]; then
    echo "$name: build failed" >&2
    exit "$status"
  fi
  cp "$work/$name/build1" "$out/$name"
  record write "$name" "$work/$name/build1" "$work/$name/build2"
}

if [ "$check_only" = false ]; then
  work="$(mktemp -d "$out/.work.XXXXXX")"
  trap 'rm -rf "$work"' EXIT
  build helianthus-gateway-linux-arm64 arm64 ""
  build helianthus-gateway-linux-armv7 arm 7
else
  record check helianthus-gateway-linux-arm64
  record check helianthus-gateway-linux-armv7
fi
