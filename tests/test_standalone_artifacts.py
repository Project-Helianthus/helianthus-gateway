"""Tests of scripts/build_standalone_arm.sh with a stand-in for the go command."""

import hashlib
import json
import os
from pathlib import Path
import shutil
import subprocess
import sys

import pytest

SCRIPT = Path(__file__).resolve().parent.parent / "scripts" / "build_standalone_arm.sh"
BRIDGE = "github.com/Project-Helianthus/helianthus-matterreg"
STACK = "thingfabric.dev/go-fabric"
ARM64 = "helianthus-gateway-linux-arm64"
ARMV7 = "helianthus-gateway-linux-armv7"
TARGETS = {
    ARM64: {"GOOS": "linux", "GOARCH": "arm64"},
    ARMV7: {"GOOS": "linux", "GOARCH": "arm", "GOARM": "7"},
}
GO_SUM = {
    BRIDGE: f"{BRIDGE} v0.1.0 h1:bridge=",
    STACK: f"{STACK} v0.2.0 h1:stack=",
}

FAKE_GO = '''#!@PYTHON@
import json, os, sys
args, env = sys.argv[1:], os.environ
if args[0] == "build":
    entry = {"args": args, "cache": env["GOCACHE"], "cache_content": os.listdir(env["GOCACHE"])}
    for key in ("GOOS", "GOARCH", "GOARM", "GOTOOLCHAIN", "GOPROXY", "GOSUMDB", "GOWORK", "GOFLAGS"):
        entry[key] = env.get(key, "")
    with open(env["FAKE_LOG"], "a") as log:
        log.write(json.dumps(entry) + "\\n")
    target = {"GOOS": env["GOOS"], "GOARCH": env["GOARCH"]}
    if env["GOARCH"] == "arm" and env.get("GOARM") and not env.get("FAKE_NO_GOARM"):
        target["GOARM"] = env["GOARM"]
    if env.get("FAKE_DIFFER") == env["GOARCH"]:
        target["cache"] = env["GOCACHE"]
    if env.get("FAKE_FAIL") == env["GOARCH"]:
        sys.exit("build failed")
    with open(args[args.index("-o") + 1], "w") as binary:
        json.dump(target, binary)
elif args[:2] == ["version", "-m"]:
    print(args[2] + ": go1.27.4")
    for key, value in json.load(open(args[2])).items():
        print(f"\\tbuild\\t{key}={value}")
elif args == ["version"]:
    print("go version go1.27.4 linux/amd64")
elif args == ["list", "-m", "-json", "all"]:
    print(env["FAKE_MODULES"])
else:
    sys.exit(f"unexpected go command: {args}")
'''

MODULES = [
    {"Path": "example.test/gateway", "Main": True},
    {"Path": BRIDGE, "Version": "v0.1.0", "Sum": "h1:bridge="},
    {"Path": STACK, "Version": "v0.2.0", "Sum": "h1:stack="},
    {"Path": "example.test/graph-only", "Version": "v1.0.0+incompatible"},
]


class Workspace:
    def __init__(self, root):
        self.root, self.out, self.log = root / "repo", root / "out", root / "go.log"
        (self.root / "scripts").mkdir(parents=True)
        shutil.copy(SCRIPT, self.root / "scripts")
        self.write_sum(GO_SUM.values())
        tools = root / "bin"
        tools.mkdir()
        (tools / "go").write_text(FAKE_GO.replace("@PYTHON@", sys.executable), encoding="utf-8")
        (tools / "go").chmod(0o755)
        self.env = {
            **os.environ, "PATH": f"{tools}{os.pathsep}{os.environ['PATH']}",
            "FAKE_LOG": str(self.log), "FAKE_MODULES": "\n".join(json.dumps(m) for m in MODULES),
        }

    def write_sum(self, lines):
        noise = [f"{BRIDGE} v0.1.0/go.mod h1:mod=", f"{STACK} v0.1.9 h1:older="]
        (self.root / "go.sum").write_text("\n".join([*noise, *lines]) + "\n", encoding="utf-8")

    def run(self, *args, **env):
        return subprocess.run(
            [str(self.root / "scripts" / SCRIPT.name), *(args or [str(self.out)])],
            env={**self.env, **env}, text=True, stdout=subprocess.PIPE, stderr=subprocess.PIPE,
        )

    def record_path(self, name):
        return self.out / f"{name}.record.json"

    def record(self, name):
        return json.loads(self.record_path(name).read_text(encoding="utf-8"))


@pytest.fixture
def workspace(tmp_path):
    return Workspace(tmp_path)


def test_complete_run_writes_both_records_with_every_field(workspace):
    result = workspace.run()
    assert result.returncode == 0, result.stderr
    names = sorted(path.name for path in workspace.out.iterdir())
    assert names == sorted([ARM64, ARMV7, f"{ARM64}.record.json", f"{ARMV7}.record.json"])
    for name, target in TARGETS.items():
        record = workspace.record(name)
        digest = hashlib.sha256((workspace.out / name).read_bytes()).hexdigest()
        assert set(record) == {"go_version", "target", "go_sum", "rebuild_sha256", "sbom"}
        assert record["go_version"] == "go version go1.27.4 linux/amd64"
        assert record["target"] == target
        assert record["go_sum"] == GO_SUM
        assert record["rebuild_sha256"] == [digest, digest]
        sbom = record["sbom"]
        assert (sbom["bomFormat"], sbom["specVersion"]) == ("CycloneDX", "1.5")
        assert sbom["metadata"]["component"]["name"] == "example.test/gateway"
        sums = {
            (c["name"], c["version"]): [p["value"] for p in c.get("properties", [])]
            for c in sbom["components"]
        }
        assert sums == {
            (BRIDGE, "v0.1.0"): ["h1:bridge="], (STACK, "v0.2.0"): ["h1:stack="],
            ("example.test/graph-only", "v1.0.0+incompatible"): [],
        }


def test_each_target_is_built_twice_offline_from_clean_caches(workspace):
    assert workspace.run().returncode == 0
    builds = [json.loads(line) for line in workspace.log.read_text(encoding="utf-8").splitlines()]
    targets = [(b["GOOS"], b["GOARCH"], b["GOARM"]) for b in builds]
    assert sorted(targets) == [("linux", "arm", "7")] * 2 + [("linux", "arm64", "")] * 2
    assert len({b["cache"] for b in builds}) == 4
    for build in builds:
        assert build["cache_content"] == []
        offline = [build[key] for key in ("GOTOOLCHAIN", "GOPROXY", "GOSUMDB", "GOWORK", "GOFLAGS")]
        assert offline == ["local", "off", "off", "off", "-mod=readonly"]
        flags = build["args"][1:build["args"].index("-o")]
        assert flags == ["-trimpath", "-buildvcs=false", "-ldflags=-buildid="]
        assert build["args"][-1] == "./cmd/gateway"


@pytest.mark.parametrize("arch,name", [("arm64", ARM64), ("arm", ARMV7)])
def test_differing_builds_fail(workspace, arch, name):
    result = workspace.run(FAKE_DIFFER=arch)
    assert result.returncode != 0
    assert f"{name}: rebuild digests differ" in result.stderr


@pytest.mark.parametrize("arch,name", [("arm64", ARM64), ("arm", ARMV7)])
def test_failed_build_fails(workspace, arch, name):
    result = workspace.run(FAKE_FAIL=arch)
    assert result.returncode != 0
    assert f"{name}: build failed" in result.stderr
    assert not workspace.record_path(name).exists()


def test_binary_without_goarm_7_fails(workspace):
    result = workspace.run(FAKE_NO_GOARM="1")
    assert result.returncode != 0
    assert f"{ARMV7}: target is" in result.stderr


@pytest.mark.parametrize("missing", [BRIDGE, STACK])
def test_missing_go_sum_line_fails(workspace, missing):
    workspace.write_sum(line for path, line in GO_SUM.items() if path != missing)
    result = workspace.run()
    assert result.returncode != 0
    assert f"no go.sum checksum of {missing}" in result.stderr


def drop(*keys):
    def change(record):
        for key in keys[:-1]:
            record = record[key]
        del record[keys[-1]]
    return change


def other_digest(record):
    record["rebuild_sha256"] = ["0", "0"]


@pytest.mark.parametrize("name", [ARM64, ARMV7])
@pytest.mark.parametrize("change,problem", [
    (drop("go_version"), "no go version line"),
    (drop("target"), "target is None"),
    (drop("go_sum", BRIDGE), f"no go.sum checksum of {BRIDGE}"),
    (drop("go_sum", STACK), f"no go.sum checksum of {STACK}"),
    (drop("sbom"), "no CycloneDX 1.5 SBOM"),
    (drop("sbom", "components"), f"SBOM does not list {BRIDGE}"),
    (drop("rebuild_sha256"), "rebuild digests differ or are missing"),
    (other_digest, "binary does not have the rebuild digest"),
])
def test_check_refuses_an_incomplete_record(workspace, name, change, problem):
    assert workspace.run().returncode == 0
    assert workspace.run("--check", str(workspace.out)).returncode == 0
    record = workspace.record(name)
    change(record)
    workspace.record_path(name).write_text(json.dumps(record), encoding="utf-8")
    result = workspace.run("--check", str(workspace.out))
    assert result.returncode != 0
    assert f"{name}: {problem}" in result.stderr


def test_check_refuses_a_record_without_goarm(workspace):
    assert workspace.run().returncode == 0
    record = workspace.record(ARMV7)
    drop("target", "GOARM")(record)
    workspace.record_path(ARMV7).write_text(json.dumps(record), encoding="utf-8")
    result = workspace.run("--check", str(workspace.out))
    assert result.returncode != 0
    assert f"{ARMV7}: target is" in result.stderr


@pytest.mark.parametrize("name", [ARM64, ARMV7])
@pytest.mark.parametrize("suffix", ["", ".record.json"])
def test_check_refuses_missing_output(workspace, name, suffix):
    assert workspace.run().returncode == 0
    (workspace.out / f"{name}{suffix}").unlink()
    result = workspace.run("--check", str(workspace.out))
    assert result.returncode != 0
    assert f"{name}: missing" in result.stderr
