#!/usr/bin/env python3
"""Offline execution coverage for the standalone PV mapping gate.

The doubles supply selected modules, immutable references and exit statuses.
The gate's identity and string declaration checks run with the real interpreter.
"""

import json
import os
from pathlib import Path
import re
import subprocess
import sys
import tempfile
import unittest


ROOT = Path(__file__).resolve().parent.parent
GATE = ROOT / "scripts" / "huawei_pv_semreg_gate.sh"
MODULE = "github.com/Project-Helianthus/helianthus-semreg"
DRIVER_MODULE = "github.com/Project-Helianthus/helianthus-modbusreg"
STRING_GO_TEST = ["go", "test", "-race", "-v", DRIVER_MODULE + "/driver", "-run",
                  "^TestTheStringsOfAHuaweiInverterReachTheHost$", "-count=1", "-timeout=10m"]
NATIVE_GO_TEST = ["go", "test", "-race", "-v", DRIVER_MODULE + "/driver", "-run",
                  "^(TestReadInstanceStatus|TestReadRegisters)", "-count=1", "-timeout=10m"]
MAPPING = "driverdata/families/mapping-gates/huawei-sun2000-pv-v1.json"
VALIDATOR = "scripts/mapping/validate_huawei_sun2000_pv_mapping.py"
GRAPH_RULES = "scripts/mapping/mapping_gate_graph_rules.py"
REFERENCES = {
    "docs-semantic": ("1" * 40, ["api/v1/element-catalog-v1.json", "api/v1/packs/pv-inverter-acceptance-vectors.json"]),
    "docs-native": ("2" * 40, ["protocols/huawei/sun2000-semreg-relations-v1.md"]),
}
ALLOCATED = "gateway_allocated_resource_id"
STRING_KIND = "resource.pv_string"
STRING_DIMENSION = "pv.dimension.string"
STRING_RELATION = "pv.relation.inverter_string"
FINALIZED_CONTRACT = {
    "identity": {
        "asset_id": {"source": "gateway_allocated_asset_id"},
        "source_id": {"source": "gateway_managed_instance_source_id"},
        "binding_id": {"stable_inputs": ["asset_id", "source_id", "profile_id"]},
        "resources": {
            "system": {"dimension": "pv.dimension.system", "source": ALLOCATED},
            "inverter": {"dimension": "pv.dimension.inverter", "source": ALLOCATED},
            "inputs": {"dimension": "pv.dimension.input", "source": ALLOCATED},
            "phases": {"dimension": "pv.dimension.phase", "source": "not_allocated_synthetic"},
            "strings": {"dimension": STRING_DIMENSION, "source": ALLOCATED, "required": True, "slots": 8},
        },
    },
    "graph": {
        "resources": [
            {"kind": "resource.pv_system", "anchor_class": "function", "anchor_basis": "operator_slot",
             "anchor_source": "operator_label", "parent_kind": None},
            {"kind": "resource.inverter", "anchor_class": "equipment", "anchor_basis": "operator_slot",
             "anchor_source": "operator_label", "parent_kind": None},
            {"kind": "resource.dc_input", "anchor_class": "component", "anchor_basis": "native_slot",
             "anchor_source": "native_position", "parent_kind": "resource.inverter"},
            {"kind": STRING_KIND, "anchor_class": "component", "anchor_basis": "native_slot",
             "anchor_source": "native_position", "parent_kind": "resource.inverter"},
        ],
        "relations": [
            {"definition": "pv.relation.system_inverter", "basis_class": "gate_rule",
             "from_kind": "resource.pv_system", "to_kind": "resource.inverter"},
            {"definition": "pv.relation.inverter_input", "basis_class": "gate_rule",
             "from_kind": "resource.inverter", "to_kind": "resource.dc_input"},
            {"definition": STRING_RELATION, "basis_class": "gate_rule",
             "from_kind": "resource.inverter", "to_kind": STRING_KIND},
        ],
    },
    "strings": {
        "resource": {
            "kind": STRING_KIND, "dimension": STRING_DIMENSION, "positions": "native_string_index_1_to_8",
            "parent_kind": "resource.inverter", "parent_relation": STRING_RELATION,
            "present_when": "voltage_and_current_words_with_at_least_one_nonzero",
        },
        "quantities": [
            {"quantity": "string_voltage", "native_id": "pv_string_voltage", "subject_kind": STRING_KIND,
             "dimension": STRING_DIMENSION, "unit": "unit.volt", "element": "pv.string.voltage"},
            {"quantity": "string_current", "native_id": "pv_string_current", "subject_kind": STRING_KIND,
             "dimension": STRING_DIMENSION, "unit": "unit.ampere", "element": "pv.string.current"},
            {"quantity": "string_power", "native_id": "none", "subject_kind": STRING_KIND,
             "dimension": STRING_DIMENSION, "unit": "unit.watt", "element": "pv.string.power",
             "grade_ceiling": "hypothesis", "transform": {"operation": "product",
                                                         "operands": ["pv_string_voltage", "pv_string_current"],
                                                         "scope": "same_read_and_index"},
             "disposition": {"outcome": "transformed"}},
        ],
    },
}

# The Python double runs the inline check and verifies that the owner validator
# receives the staged assets. Its exit status stands in for the executable vectors.
DOUBLE = r'''
import json
import os
from pathlib import Path
import sys

name = Path(sys.argv[0]).name
args = sys.argv[1:]
with open(os.environ["GATE_TEST_LOG"], "a") as log:
    log.write(json.dumps([name, *args]) + "\n")
if name == "curl":
    if len(args) != 6 or args[:3] != ["--fail", "--silent", "--show-error"] or args[-2] != "--output":
        sys.exit(90)
    if args[3] not in json.loads(os.environ["GATE_TEST_URLS"]):
        sys.exit(90)
    status = int(os.environ.get("GATE_TEST_FETCH_STATUS", "0"))
    if status == 0:
        Path(args[-1]).write_text(args[3])
    sys.exit(status)
elif name == "python3":
    if args[:1] == ["-"]:
        sys.argv = ["-", *args[1:]]
        exec(compile(sys.stdin.read(), "<gate>", "exec"), {"__name__": "__main__"})
        sys.exit(0)
    validator = Path(args[0])
    if len(args) != 1 or not validator.as_posix().endswith("/" + os.environ["GATE_TEST_VALIDATOR"]):
        sys.exit(90)
    module = Path(os.environ["GATE_TEST_DRIVER_DIR"])
    staged = validator.parents[2]
    for path in json.loads(os.environ["GATE_TEST_ASSETS"]):
        if (staged / path).read_bytes() != (module / path).read_bytes():
            sys.exit(90)
    for url, path in json.loads(os.environ["GATE_TEST_URLS"]).items():
        if (staged / path).read_text() != url:
            sys.exit(90)
    sys.exit(int(os.environ.get("GATE_TEST_VECTOR_STATUS", "0")))
elif name == "go":
    if os.environ.get("GOWORK") != "off":
        sys.exit(90)
    versions = json.loads(os.environ["GATE_TEST_VERSIONS"])
    driver = os.environ["GATE_TEST_DRIVER_MODULE"]
    if len(args) == 5 and args[:4] == ["list", "-m", "-f", "{{if .Replace}}replaced{{else}}{{.Version}}{{end}}"]:
        module = args[-1]
        role = "DRIVER" if module == driver else "SEMREG"
        print(os.environ.get("GATE_TEST_" + role + "_VERSION", versions[module]))
        sys.exit(int(os.environ.get("GATE_TEST_" + role + "_LIST_STATUS", "0")))
    elif args == ["mod", "download", "-json", driver + "@" + versions[driver]]:
        print(json.dumps({"Dir": os.environ["GATE_TEST_DRIVER_DIR"]}))
        sys.exit(int(os.environ.get("GATE_TEST_DOWNLOAD_STATUS", "0")))
    elif args[:1] == ["test"]:
        for group, command in json.loads(os.environ["GATE_TEST_GO_TESTS"]).items():
            if [name, *args] == command:
                sys.exit(int(os.environ.get(f"GATE_TEST_GO_{group}_STATUS", "0")))
        sys.exit(90)
    else:
        sys.exit(90)
else:
    sys.exit(90)
'''


class HuaweiPVSemregGateTests(unittest.TestCase):
    def run_gate(self, *arguments, contract=FINALIZED_CONTRACT, references=REFERENCES, **overrides):
        go_mod = (ROOT / "go.mod").read_text()
        versions = {
            module: re.search(rf"^\s*{re.escape(module)}\s+(\S+)", go_mod, re.MULTILINE).group(1)
            for module in (MODULE, DRIVER_MODULE)
        }
        with tempfile.TemporaryDirectory(prefix="huawei-gate-test-") as directory:
            work = Path(directory)
            log = work / "commands.jsonl"
            log.touch()
            for command in ("curl", "go", "python3"):
                executable = work / command
                executable.write_text(f"#!{sys.executable}\n" + DOUBLE)
                executable.chmod(0o755)
            driver = work / "selected driver"
            assets = {
                MAPPING: json.dumps(contract),
                str(Path(MAPPING).with_suffix(".md")): "mapping documentation",
                VALIDATOR: "owner validator",
                GRAPH_RULES: "owner graph rules",
            }
            for path, content in assets.items():
                target = driver / path
                target.parent.mkdir(parents=True, exist_ok=True)
                target.write_text(content)
            workflow = driver / ".github/workflows/ci.yml"
            workflow.parent.mkdir(parents=True)
            workflow.write_text("".join(
                f"        with:\n          repository: Project-Helianthus/helianthus-{name}\n"
                f"          ref: {ref}\n          path: .tmp/references/{name}\n"
                for name, (ref, _) in references.items()
            ))
            urls = {
                f"https://raw.githubusercontent.com/Project-Helianthus/helianthus-{name}/{ref}/{path}":
                    f".tmp/references/{name}/{path}"
                for name, (ref, paths) in REFERENCES.items() for path in paths
            }
            env = dict(os.environ)
            env.update(
                PATH=str(work) + os.pathsep + env["PATH"],
                TMPDIR=str(work),
                GATE_TEST_LOG=str(log),
                GATE_TEST_VERSIONS=json.dumps(versions),
                GATE_TEST_DRIVER_MODULE=DRIVER_MODULE,
                GATE_TEST_DRIVER_DIR=str(driver),
                GATE_TEST_VALIDATOR=VALIDATOR,
                GATE_TEST_ASSETS=json.dumps(list(assets)),
                GATE_TEST_URLS=json.dumps(urls),
                GATE_TEST_GO_TESTS=json.dumps({"STRING": STRING_GO_TEST, "NATIVE": NATIVE_GO_TEST}),
            )
            env.update(overrides)
            result = subprocess.run(
                ["bash", str(GATE), *arguments], cwd=ROOT,
                env=env, capture_output=True, text=True, timeout=30,
            )
            calls = [json.loads(line) for line in log.read_text().splitlines()]
        return result, calls

    def test_selected_driver_mapping_and_pinned_references_run_before_focused_go(self):
        result, calls = self.run_gate()
        self.assertEqual(result.returncode, 0, result.stderr)
        self.assertEqual([call[0] for call in calls],
                         ["go", "go", "go", "python3", "curl", "curl", "curl", "python3", "go", "go"])
        self.assertEqual(calls[0][-1], MODULE)
        self.assertEqual(calls[1][-1], DRIVER_MODULE)
        self.assertEqual(calls[2][1:4], ["mod", "download", "-json"])
        self.assertEqual(calls[3][1], "-")
        self.assertTrue(calls[-3][1].endswith("/" + VALIDATOR))
        self.assertEqual(calls[-2:], [STRING_GO_TEST, NATIVE_GO_TEST])
        self.assertIn("PV string publication at the host", result.stdout)
        self.assertIn("PV native register reads and instance status", result.stdout)

    def test_arguments_are_refused_before_any_command(self):
        result, calls = self.run_gate("some/docs/root")
        self.assertEqual(result.returncode, 2)
        self.assertIn("no arguments", result.stderr)
        self.assertEqual(calls, [])

    def refused(self, mutate, message):
        contract = json.loads(json.dumps(FINALIZED_CONTRACT))
        mutate(contract)
        result, calls = self.run_gate(contract=contract)
        self.assertNotEqual(result.returncode, 0)
        self.assertIn(message, result.stderr)
        self.assertEqual([call[0] for call in calls], ["go", "go", "go", "python3"])

    def test_older_identity_forms_refused_before_vectors_and_go(self):
        # The derived-asset form this gate pinned before and any other source
        # of the asset or the source identifier are refused.
        for field, value in (("asset_id", "gateway_derived_semantic_asset_id"),
                             ("asset_id", "old_identity"),
                             ("source_id", "configured_source_id")):
            with self.subTest(field=field, value=value):
                self.refused(lambda c: c["identity"][field].update(source=value),
                             "Huawei resource identity companion required")

    def test_binding_input_drift_refused_before_vectors_and_go(self):
        self.refused(lambda c: c["identity"]["binding_id"].update(stable_inputs=["asset_id", "source_id"]),
                     "Huawei binding inputs differ")

    def test_resource_identity_drift_refused_before_vectors_and_go(self):
        # Every role the gateway keys facts by, its dimension and its
        # allocation are checked; a phase is never allocated.
        mutations = []
        for role in ("system", "inverter", "inputs", "strings"):
            mutations.append((role, "dimension", "pv.dimension.array"))
            mutations.append((role, "source", "asset_text"))
        mutations.append(("phases", "source", ALLOCATED))
        for role, field, value in mutations:
            with self.subTest(role=role, field=field):
                self.refused(lambda c: c["identity"]["resources"][role].update({field: value}),
                             "Huawei resource identity companion required")

    def test_anchor_drift_refused_before_vectors_and_go(self):
        # Each member of each anchor the gateway publishes is varied.
        for index in range(4):
            for field, value in (("kind", "resource.equipment"), ("anchor_class", "episode"),
                                 ("anchor_basis", "native_identity"), ("anchor_source", "routed_unit"),
                                 ("parent_kind", "resource.pv_system")):
                with self.subTest(index=index, field=field):
                    self.refused(lambda c: c["graph"]["resources"][index].update({field: value}),
                                 "Huawei resource anchors differ")

    def test_relation_drift_refused_before_vectors_and_go(self):
        # Each member of each relation the gateway publishes is varied.
        for index in range(3):
            for field, value in (("definition", "relation.relays"), ("basis_class", "configuration"),
                                 ("from_kind", "resource.equipment"), ("to_kind", "resource.phase")):
                with self.subTest(index=index, field=field):
                    self.refused(lambda c: c["graph"]["relations"][index].update({field: value}),
                                 "Huawei resource relations differ")

    def test_input_only_mapping_is_refused(self):
        def remove_strings(contract):
            del contract["identity"]["resources"]["strings"]
            contract["graph"]["resources"].pop()
            contract["graph"]["relations"].pop()
            del contract["strings"]

        self.refused(remove_strings, "resource identity companion required")

    def test_string_resource_and_relation_are_required(self):
        for member, message in (("resources", "resource anchors differ"), ("relations", "resource relations differ")):
            with self.subTest(member=member):
                self.refused(lambda c: c["graph"][member].pop(), message)
        for field in ("required", "slots"):
            with self.subTest(field=field):
                self.refused(lambda c: c["identity"]["resources"]["strings"].pop(field),
                             "resource identity companion required")

    def test_string_subject_declaration_drift_is_refused(self):
        for field in FINALIZED_CONTRACT["strings"]["resource"]:
            with self.subTest(field=field):
                self.refused(lambda c: c["strings"]["resource"].update({field: "other"}),
                             "string resource declaration differs")

    def test_string_facts_are_required_on_the_string_subject(self):
        for index, quantity in enumerate(FINALIZED_CONTRACT["strings"]["quantities"]):
            with self.subTest(quantity=quantity["quantity"]):
                self.refused(lambda c: c["strings"]["quantities"].pop(index), "string fact declarations differ")
            for field in ("quantity", "native_id", "subject_kind", "dimension", "unit", "element"):
                with self.subTest(quantity=quantity["quantity"], field=field):
                    self.refused(lambda c: c["strings"]["quantities"][index].update({field: "other"}),
                                 "string fact declarations differ")

    def test_string_power_declaration_drift_is_refused(self):
        def power(contract):
            return contract["strings"]["quantities"][2]

        for field, value in (("operation", "sum"), ("operands", ["pv_string_voltage"])):
            with self.subTest(field=field):
                self.refused(lambda c: power(c)["transform"].update({field: value}), "string power declaration differs")
        self.refused(lambda c: power(c)["transform"].update(scope="cross_read_or_index"),
                     "string power declaration differs")
        self.refused(lambda c: power(c).update(grade_ceiling="proven"), "string power declaration differs")
        self.refused(lambda c: power(c)["disposition"].update(outcome="exact"), "string power declaration differs")

    def test_vector_failure_stops_before_focused_go_tests(self):
        result, calls = self.run_gate(GATE_TEST_VECTOR_STATUS="17")
        self.assertEqual(result.returncode, 17, result.stderr)
        self.assertFalse(any(call[:2] == ["go", "test"] for call in calls))

    def test_reference_fetch_failure_stops_before_vectors_and_focused_go_tests(self):
        result, calls = self.run_gate(GATE_TEST_FETCH_STATUS="22")
        self.assertNotEqual(result.returncode, 0)
        self.assertEqual([call[0] for call in calls], ["go", "go", "go", "python3", "curl"])

    def test_floating_reference_is_refused(self):
        for name, (_, paths) in REFERENCES.items():
            with self.subTest(reference=name):
                result, calls = self.run_gate(references={**REFERENCES, name: ("main", paths)})
                self.assertNotEqual(result.returncode, 0)
                self.assertIn("pinned semantic and native references required", result.stderr)
                self.assertEqual([call[0] for call in calls], ["go", "go", "go", "python3"])

    def test_module_resolution_failure_stops_before_download(self):
        result, calls = self.run_gate(GATE_TEST_DRIVER_LIST_STATUS="19")
        self.assertEqual(result.returncode, 19, result.stderr)
        self.assertEqual([call[:2] for call in calls], [["go", "list"], ["go", "list"]])

    def test_wrong_module_fails_before_focused_go_test(self):
        for role in ("SEMREG", "DRIVER"):
            with self.subTest(role=role):
                result, calls = self.run_gate(**{f"GATE_TEST_{role}_VERSION": "v0.0.0-unselected"})
                self.assertNotEqual(result.returncode, 0)
                self.assertIn("is not selected", result.stderr)
                self.assertTrue(all(call[:2] == ["go", "list"] for call in calls))

    def test_replacement_fails_even_with_selected_version(self):
        for role in ("SEMREG", "DRIVER"):
            with self.subTest(role=role):
                result, calls = self.run_gate(**{f"GATE_TEST_{role}_VERSION": "replaced"})
                self.assertNotEqual(result.returncode, 0)
                self.assertIn("must not be replaced", result.stderr)
                self.assertTrue(all(call[:2] == ["go", "list"] for call in calls))

    def test_focused_go_failure_is_preserved(self):
        for group, status, expected in (("STRING", 23, [STRING_GO_TEST]),
                                        ("NATIVE", 24, [STRING_GO_TEST, NATIVE_GO_TEST])):
            with self.subTest(group=group):
                result, calls = self.run_gate(**{f"GATE_TEST_GO_{group}_STATUS": str(status)})
                self.assertEqual([call for call in calls if call[:2] == ["go", "test"]], expected)
                self.assertEqual(result.returncode, status, result.stderr)


if __name__ == "__main__":
    unittest.main()
