#!/usr/bin/env python3
import json
import os
import pathlib
import re
import shutil
import subprocess
import tempfile
import unittest


SCRIPT_DIR = pathlib.Path(__file__).resolve().parent
REPO_ROOT = SCRIPT_DIR.parent
PASSIVE_SMOKE_GATE_SCRIPT = REPO_ROOT / "scripts" / "passive_smoke_gate.sh"
PASSIVE_HARNESS_SCRIPT = REPO_ROOT / "scripts" / "passive_matrix_case_ha.sh"
CONFIG_CLASSIFIER = REPO_ROOT / "scripts" / "semreg_public_config_classifier.py"


class PassiveSmokeGateTests(unittest.TestCase):

    storage_config_only = '''// PortalStorageConfig is an independently disabled, read-only BFF for the
// versioned SemReg storage projection. It deliberately does not expose any
// operation or native fallback fields.
type PortalStorageConfig = PortalPVConfig

func (cfg Config) ValidatePortalStorage() error {
	if cfg.PortalStorage.RawReadEnabled {
		return errors.New("portal storage configuration does not permit raw reads")
	}
	copy := cfg
	copy.PortalPV = cfg.PortalStorage
	if err := copy.ValidatePortalPV(); err != nil {
		return err
	}
	producer := cfg.ModbusTCPConfig.GrowattBMSRS485
	if producer.Enabled && !cfg.M2MGraphQL.Disabled() {
		if !growattStorageOperationFitsDeadline(producer.MaxQuiescence, producer.ResponseTimeout, 10*time.Second, 750*time.Millisecond) {
			return errors.New("growatt storage GraphQL requires MaxQuiescence plus four reads plus 250ms processing and 500ms response headroom below the M2M server deadline")
		}
	}
	if !cfg.PortalStorage.SemanticEnabled {
		return nil
	}
	if !producer.Enabled || producer.AssetID != cfg.PortalStorage.AssetRef {
		return errors.New("portal storage semantic BFF requires the enabled matching Growatt BMS RS-485 producer")
	}
	if !growattStorageOperationFitsDeadline(producer.MaxQuiescence, producer.ResponseTimeout, 5*time.Second, 500*time.Millisecond) {
		return errors.New("portal storage semantic BFF requires MaxQuiescence plus four Growatt reads plus 500ms headroom below the M2M deadline")
	}
	return nil
}

// growattStorageOperationFitsDeadline checks the entire public RTU operation:
// recovery can consume one MaxQuiescence interval before its four serial reads.
// The subtraction/division formulation avoids overflowing time.Duration while
// preserving the strict response-deadline boundary.
func growattStorageOperationFitsDeadline(maxQuiescence, responseTimeout, deadline, headroom time.Duration) bool {
	if maxQuiescence < 0 || responseTimeout <= 0 || deadline <= headroom {
		return false
	}
	budget := deadline - headroom
	if maxQuiescence >= budget {
		return false
	}
	return responseTimeout <= (budget-maxQuiescence-time.Nanosecond)/4
}

type Config struct {
	PortalStorage            PortalStorageConfig
}
'''
    def _script_env(self, **extra: str) -> dict[str, str]:
        env = dict(os.environ)
        for key in (
            "PASSIVE_SMOKE_GATE_OWNER_OVERRIDE",
            "PASSIVE_SMOKE_GATE_OWNER_REASON",
            "PASSIVE_SMOKE_REPORT",
            "TRANSPORT_MATRIX_REPORT",
        ):
            env.pop(key, None)
        env.update(extra)
        return env

    def test_storage_config_allowlist_is_exact(self) -> None:
        repo_path, _ = self._create_temp_repo("config.go", base_text="type Config struct {\n}\n", modified_text=self.storage_config_only)
        allowed = subprocess.run(["bash", "scripts/passive_smoke_gate.sh"], cwd=repo_path, env=self._script_env(PASSIVE_SMOKE_GATE_BASE_REF="HEAD"), text=True, capture_output=True, check=False)
        self.assertEqual(allowed.returncode, 0, msg=allowed.stdout + allowed.stderr)
        self.assertIn("not triggered", allowed.stdout)

        (repo_path / "config.go").write_text(self.storage_config_only + "HTTPAddr string\n", encoding="utf-8")
        hostile = subprocess.run(["bash", "scripts/passive_smoke_gate.sh"], cwd=repo_path, env=self._script_env(PASSIVE_SMOKE_GATE_BASE_REF="HEAD"), text=True, capture_output=True, check=False)
        self.assertNotEqual(hostile.returncode, 0)
        self.assertIn("PASSIVE_SMOKE_REPORT is required", hostile.stdout)

        for line in ("return err\n", "return nil\n", "}\n"):
            (repo_path / "config.go").write_text(self.storage_config_only + line, encoding="utf-8")
            hostile = subprocess.run(["bash", "scripts/passive_smoke_gate.sh"], cwd=repo_path, env=self._script_env(PASSIVE_SMOKE_GATE_BASE_REF="HEAD"), text=True, capture_output=True, check=False)
            self.assertNotEqual(hostile.returncode, 0, line)

        hostile_validators = (
            self.storage_config_only.replace(
                "if !producer.Enabled || producer.AssetID != cfg.PortalStorage.AssetRef {\n",
                "if producer.AssetID != cfg.PortalStorage.AssetRef {\n",
            ),
            self.storage_config_only.replace(
			"growattStorageOperationFitsDeadline(producer.MaxQuiescence, producer.ResponseTimeout, 5*time.Second, 500*time.Millisecond)",
			"growattStorageOperationFitsDeadline(0, producer.ResponseTimeout, 5*time.Second, 500*time.Millisecond)",
            ),
			self.storage_config_only.replace("maxQuiescence >= budget", "maxQuiescence > budget"),
        )
        for modified in hostile_validators:
            (repo_path / "config.go").write_text(modified, encoding="utf-8")
            hostile = subprocess.run(
                ["bash", "scripts/passive_smoke_gate.sh"], cwd=repo_path,
                env=self._script_env(PASSIVE_SMOKE_GATE_BASE_REF="HEAD"),
                text=True, capture_output=True, check=False,
            )
            self.assertNotEqual(hostile.returncode, 0)
            self.assertIn("PASSIVE_SMOKE_REPORT is required", hostile.stdout)

    def test_config_comment_only_change_does_not_require_passive_report(self) -> None:
        base = "// M2MGraphQLConfig configures the dedicated public SemReg PV listener.\ntype Config struct{}\n"
        comments_only = "// M2MGraphQLConfig configures the dedicated public M2M API listener.\n// It also hosts other versioned contracts.\ntype Config struct{}\n"
        repo_path, _ = self._create_temp_repo("config.go", base, comments_only)
        allowed = subprocess.run(
            ["bash", "scripts/passive_smoke_gate.sh"], cwd=repo_path,
            env=self._script_env(PASSIVE_SMOKE_GATE_BASE_REF="HEAD"),
            text=True, capture_output=True, check=False,
        )
        self.assertEqual(allowed.returncode, 0, msg=allowed.stdout + allowed.stderr)
        self.assertIn("not triggered", allowed.stdout)

        (repo_path / "config.go").write_text(comments_only + "PassiveMode bool\n", encoding="utf-8")
        hostile = subprocess.run(
            ["bash", "scripts/passive_smoke_gate.sh"], cwd=repo_path,
            env=self._script_env(PASSIVE_SMOKE_GATE_BASE_REF="HEAD"),
            text=True, capture_output=True, check=False,
        )
        self.assertNotEqual(hostile.returncode, 0)
        self.assertIn("PASSIVE_SMOKE_REPORT is required", hostile.stdout)

    def test_evse_prometheus_config_exemption_is_exact(self) -> None:
        base = "type Config struct {\n}\n"
        exact = base + "// PrometheusEVSEEnabled enables only the detached EVSE SemReg observation\n// section. It neither configures acquisition nor grants a native runtime.\nPrometheusEVSEEnabled bool\n"
        for name, modified, expected in (
            ("exact", exact, True),
            ("extra-passive-state", exact + "PassiveStateDirectApply bool\n", False),
            ("nearby-runtime", exact.replace("PrometheusEVSEEnabled bool", "PrometheusEVSEEnabled func()"), False),
        ):
            with self.subTest(name=name):
                repo_path, _ = self._create_temp_repo("config.go", base, modified)
                result = subprocess.run(
                    ["bash", "scripts/passive_smoke_gate.sh"], cwd=repo_path,
                    env=self._script_env(PASSIVE_SMOKE_GATE_BASE_REF="HEAD"),
                    text=True, capture_output=True, check=False,
                )
                self.assertEqual(result.returncode == 0, expected, msg=result.stdout + result.stderr)

        base_other = "type Config struct {\n}\n\nfunc validateOther() error {\n\tif changed {\n\t\treturn err\n\t}\n\treturn nil\n}\n"
        hostile_others = (
            "func validateOther() error {\n\tif changed {\n\t\treturn nil\n\t}\n\treturn err\n}\n",
            "func validateOther() error {\n\treturn err\n}\n",
            "func validateOther() error {\n\tif changed {\n\t}\n\treturn nil\n}\n",
        )
        for modified_other in hostile_others:
            wrong_hunk_repo, _ = self._create_temp_repo(
                "config.go",
                base_text=base_other,
                modified_text=self.storage_config_only + "\n" + modified_other,
            )
            hostile = subprocess.run(
                ["bash", "scripts/passive_smoke_gate.sh"],
                cwd=wrong_hunk_repo,
                env=self._script_env(PASSIVE_SMOKE_GATE_BASE_REF="HEAD"),
                text=True,
                capture_output=True,
                check=False,
            )
            self.assertNotEqual(hostile.returncode, 0, modified_other)
            self.assertIn("PASSIVE_SMOKE_REPORT is required", hostile.stdout)

    def _pre_candidate_bus_observability_base(self) -> str:
        # Immutable issue fixture pinned to the pre-candidate source; never
        # derive this classifier baseline from moving branch history.
        fixture = SCRIPT_DIR / "testdata" / "passive_smoke_bus_observability_store_base.go"
        try:
            return fixture.read_text(encoding="utf-8")
        except OSError as exc:
            self.fail(f"cannot read immutable pre-candidate fixture: {exc}")

    def _transport_snapshot_candidate(self) -> str:
        # Freeze both sides of the transport-only exception. Reading the live
        # store here would fold unrelated future edits into the allowed case.
        candidate = self._pre_candidate_bus_observability_base()
        fixture = SCRIPT_DIR / "testdata" / "passive_smoke_transport_snapshot_edits.json"
        for edit in json.loads(fixture.read_text(encoding="utf-8")):
            self.assertEqual(candidate.count(edit["before"]), 1,
                             "transport fixture edit must match exactly once")
            candidate = candidate.replace(edit["before"], edit["after"], 1)
        return candidate

    def _create_temp_repo(
        self,
        changed_file: str,
        base_text: str = "// base\n",
        modified_text: str = "// modified\n",
    ) -> tuple[pathlib.Path, pathlib.Path]:
        temp_dir = tempfile.TemporaryDirectory()
        self.addCleanup(temp_dir.cleanup)
        repo_path = pathlib.Path(temp_dir.name)

        subprocess.run(["git", "init", "-b", "main"], cwd=repo_path, check=True, capture_output=True, text=True)
        subprocess.run(["git", "config", "user.name", "Codex"], cwd=repo_path, check=True, capture_output=True, text=True)
        subprocess.run(
            ["git", "config", "user.email", "codex@example.com"],
            cwd=repo_path,
            check=True,
            capture_output=True,
            text=True,
        )

        (repo_path / "scripts").mkdir(parents=True, exist_ok=True)
        shutil.copy2(PASSIVE_SMOKE_GATE_SCRIPT, repo_path / "scripts" / "passive_smoke_gate.sh")
        shutil.copy2(CONFIG_CLASSIFIER, repo_path / "scripts" / "semreg_public_config_classifier.py")

        tracked_file = repo_path / changed_file
        tracked_file.parent.mkdir(parents=True, exist_ok=True)
        tracked_file.write_text(base_text, encoding="utf-8")

        subprocess.run(["git", "add", "."], cwd=repo_path, check=True, capture_output=True, text=True)
        subprocess.run(["git", "commit", "-m", "base"], cwd=repo_path, check=True, capture_output=True, text=True)

        tracked_file.write_text(modified_text, encoding="utf-8")

        report_path = repo_path / "passive.json"
        report_path.write_text(
            json.dumps({"suite": "passive", "cases": self._passive_cases()}),
            encoding="utf-8",
        )
        return repo_path, report_path

    def _passive_cases(self) -> list[dict[str, str]]:
        return [
            {"case_id": "P01", "passive_mode": "unsupported_or_misconfigured", "outcome": "pass"},
            {"case_id": "P02", "passive_mode": "unsupported_or_misconfigured", "outcome": "pass"},
            {"case_id": "P06", "passive_mode": "unsupported_or_misconfigured", "outcome": "pass"},
        ]

    def _run_triggered_gate(self, cases: list[dict[str, str]]) -> subprocess.CompletedProcess[str]:
        repo_path, report_path = self._create_temp_repo(
            "cmd/gateway/main.go",
            base_text="package main\n\nfunc main() {\n\tpassiveMode := \"required\"\n\t_ = passiveMode\n}\n",
            modified_text="package main\n\nfunc main() {\n\tpassiveMode := \"unsupported_or_misconfigured\"\n\t_ = passiveMode\n}\n",
        )
        report_path.write_text(
            json.dumps({"suite": "passive", "cases": cases}),
            encoding="utf-8",
        )
        return subprocess.run(
            ["bash", "scripts/passive_smoke_gate.sh"],
            cwd=repo_path,
            env=self._script_env(PASSIVE_SMOKE_GATE_BASE_REF="HEAD", PASSIVE_SMOKE_REPORT=str(report_path)),
            text=True,
            capture_output=True,
            check=False,
        )

    def test_passive_smoke_gate_triggers_for_real_main_diff(self) -> None:
        repo_path, report_path = self._create_temp_repo(
            "cmd/gateway/main.go",
            base_text="package main\n\nfunc main() {\n\tpassiveMode := \"required\"\n\t_ = passiveMode\n}\n",
            modified_text="package main\n\nfunc main() {\n\tpassiveMode := \"unsupported_or_misconfigured\"\n\t_ = passiveMode\n}\n",
        )
        result = subprocess.run(
            ["bash", "scripts/passive_smoke_gate.sh"],
            cwd=repo_path,
            env=self._script_env(PASSIVE_SMOKE_GATE_BASE_REF="HEAD", PASSIVE_SMOKE_REPORT=str(report_path)),
            text=True,
            capture_output=True,
            check=False,
        )
        self.assertEqual(result.returncode, 0, msg=result.stderr)
        self.assertIn("passive smoke gate: PASS", result.stdout)
        self.assertIn("P01, P02 and P06", result.stdout)

    def test_retired_six_case_form_names_the_new_form(self) -> None:
        cases = [
            {"case_id": "P01", "passive_mode": "unsupported_or_misconfigured", "outcome": "pass"},
            {"case_id": "P02", "passive_mode": "unsupported_or_misconfigured", "outcome": "pass"},
            {"case_id": "P03", "passive_mode": "required", "outcome": "pass"},
            {"case_id": "P04", "passive_mode": "required", "outcome": "pass"},
            {"case_id": "P05", "passive_mode": "required", "outcome": "pass"},
            {"case_id": "P06", "passive_mode": "unsupported_or_misconfigured", "outcome": "pass"},
        ]
        result = self._run_triggered_gate(cases)
        self.assertNotEqual(result.returncode, 0, msg=result.stdout)
        self.assertIn("retired six-case form", result.stdout)
        self.assertIn("P01, P02 and P06", result.stdout)

    def test_each_remaining_case_field_is_required(self) -> None:
        # case_id: dropping one required id must name that id.
        # passive_mode: a different mode on that id must name the id and the mode.
        # outcome: a non-pass outcome on that id must name the id and the outcome.
        for case_id, passive_mode in (
            ("P01", "unsupported_or_misconfigured"),
            ("P02", "unsupported_or_misconfigured"),
            ("P06", "unsupported_or_misconfigured"),
        ):
            missing = [dict(case) for case in self._passive_cases() if case["case_id"] != case_id]
            missing_result = self._run_triggered_gate(missing)
            self.assertNotEqual(missing_result.returncode, 0, msg=missing_result.stdout)
            self.assertIn(f"missing required cases: {case_id}", missing_result.stdout)

            mutated_mode = "required" if passive_mode != "required" else "unsupported_or_misconfigured"
            wrong_mode = [dict(case) for case in self._passive_cases()]
            for case in wrong_mode:
                if case["case_id"] == case_id:
                    case["passive_mode"] = mutated_mode
            mode_result = self._run_triggered_gate(wrong_mode)
            self.assertNotEqual(mode_result.returncode, 0, msg=mode_result.stdout)
            self.assertIn(f"{case_id} passive_mode='{mutated_mode}'", mode_result.stdout)

            failing = [dict(case) for case in self._passive_cases()]
            for case in failing:
                if case["case_id"] == case_id:
                    case["outcome"] = "fail"
            fail_result = self._run_triggered_gate(failing)
            self.assertNotEqual(fail_result.returncode, 0, msg=fail_result.stdout)
            self.assertIn(f"{case_id} outcome='fail'", fail_result.stdout)

    def test_passive_smoke_gate_fails_without_report(self) -> None:
        repo_path, _ = self._create_temp_repo(
            "cmd/gateway/main.go",
            base_text="package main\n\nfunc main() {\n\tpassiveMode := \"required\"\n\t_ = passiveMode\n}\n",
            modified_text="package main\n\nfunc main() {\n\tpassiveMode := \"unsupported_or_misconfigured\"\n\t_ = passiveMode\n}\n",
        )
        result = subprocess.run(
            ["bash", "scripts/passive_smoke_gate.sh"],
            cwd=repo_path,
            env=self._script_env(PASSIVE_SMOKE_GATE_BASE_REF="HEAD"),
            text=True,
            capture_output=True,
            check=False,
        )
        self.assertNotEqual(result.returncode, 0)
        self.assertIn("PASSIVE_SMOKE_REPORT is required", result.stdout)

    def test_bus_observability_semreg_append_is_only_exception(self) -> None:
        base = '''type BusObservabilityStore struct {
    existing int
}
func (store *BusObservabilityStore) RenderPrometheus() {
    writer := newPrometheusWriter(buffer)
}
'''
        allowed = '''type BusObservabilityStore struct {
    // semanticMetricsProvider returns detached, already-evaluated SemReg views.
    // It is invoked after the store snapshot is released: a /metrics request must
    // never take the store lock across a driver or publication lock.
    semanticMetricsProvider func(time.Time) []SemanticMetricsDomain
    existing int
}
// SetSemanticMetricsProvider installs the read-only PV/Storage SemReg view
// supplier used by the existing /metrics renderer. The supplier must neither
// acquire native data nor publish; nil removes the optional semantic section.
func (store *BusObservabilityStore) SetSemanticMetricsProvider(provider func(time.Time) []SemanticMetricsDomain) {
    if store == nil {
        return
    }
    store.mu.Lock()
    store.semanticMetricsProvider = provider
    store.mu.Unlock()
}
func (store *BusObservabilityStore) RenderPrometheus() {
    writer := newPrometheusWriter(buffer)
    semanticMetricsProvider := store.semanticMetricsProvider
    var semanticDomains []SemanticMetricsDomain
    haveSemanticMetricsProvider := semanticMetricsProvider != nil
    if semanticMetricsProvider != nil {
        semanticDomains = semanticMetricsProvider(now)
    }
    if haveSemanticMetricsProvider {
        writeSemanticMetrics(writer, semanticDomains, now)
    }
}
'''
        repo_path, _ = self._create_temp_repo("bus_observability_store.go", base_text=base, modified_text=allowed)
        result = subprocess.run(["bash", "scripts/passive_smoke_gate.sh"], cwd=repo_path, env=self._script_env(PASSIVE_SMOKE_GATE_BASE_REF="HEAD"), text=True, capture_output=True, check=False)
        self.assertEqual(result.returncode, 0, msg=result.stdout + result.stderr)
        (repo_path / "bus_observability_store.go").write_text(allowed + "func (store *BusObservabilityStore) MutatePassive() { store.passive.state = \"unsafe\" }\n", encoding="utf-8")
        result = subprocess.run(["bash", "scripts/passive_smoke_gate.sh"], cwd=repo_path, env=self._script_env(PASSIVE_SMOKE_GATE_BASE_REF="HEAD"), text=True, capture_output=True, check=False)
        self.assertNotEqual(result.returncode, 0)
        self.assertIn("PASSIVE_SMOKE_REPORT is required", result.stdout)

        for hostile in (
            'writer.writeGaugeSample("ebus_unreviewed", 1, nil)\n',
            'store.mu.RLock()\n',
            'store.passive.state = "unsafe"\n',
            'semanticMetricsProvider = func(time.Time) []SemanticMetricsDomain { return nil }\n',
        ):
            (repo_path / "bus_observability_store.go").write_text(allowed + hostile, encoding="utf-8")
            result = subprocess.run(["bash", "scripts/passive_smoke_gate.sh"], cwd=repo_path, env=self._script_env(PASSIVE_SMOKE_GATE_BASE_REF="HEAD"), text=True, capture_output=True, check=False)
            self.assertNotEqual(result.returncode, 0, hostile)

        omitted_unlock = allowed.replace("    store.mu.Unlock()\n}\nfunc (store *BusObservabilityStore) RenderPrometheus()", "}\nfunc (store *BusObservabilityStore) RenderPrometheus()", 1)
        exchanged_unlock = omitted_unlock + "\nfunc unrelatedLockChange(store *BusObservabilityStore) { store.mu.Unlock() }\n"
        for hostile in (omitted_unlock, exchanged_unlock):
            (repo_path / "bus_observability_store.go").write_text(hostile, encoding="utf-8")
            result = subprocess.run(["bash", "scripts/passive_smoke_gate.sh"], cwd=repo_path, env=self._script_env(PASSIVE_SMOKE_GATE_BASE_REF="HEAD"), text=True, capture_output=True, check=False)
            self.assertNotEqual(result.returncode, 0, "classifier accepted changed lock structure")
            self.assertIn("PASSIVE_SMOKE_REPORT is required", result.stdout)

    def test_bus_observability_transport_snapshot_is_only_exception(self) -> None:
        base = self._pre_candidate_bus_observability_base()
        allowed = self._transport_snapshot_candidate()
        repo_path, _ = self._create_temp_repo(
            "bus_observability_store.go", base_text=base, modified_text=allowed
        )
        result = subprocess.run(
            ["bash", "scripts/passive_smoke_gate.sh"], cwd=repo_path,
            env=self._script_env(PASSIVE_SMOKE_GATE_BASE_REF="HEAD"),
            text=True, capture_output=True, check=False,
        )
        self.assertEqual(result.returncode, 0, msg=result.stdout + result.stderr)
        self.assertIn("not triggered", result.stdout)

        specimen_change = allowed.replace(
            "specimens map[string]*specimenFamilyBucket // keyed by family",
            "specimens specimens.Store",
        )
        self.assertNotEqual(specimen_change, allowed)
        (repo_path / "bus_observability_store.go").write_text(specimen_change, encoding="utf-8")
        result = subprocess.run(
            ["bash", "scripts/passive_smoke_gate.sh"], cwd=repo_path,
            env=self._script_env(PASSIVE_SMOKE_GATE_BASE_REF="HEAD"),
            text=True, capture_output=True, check=False,
        )
        self.assertNotEqual(result.returncode, 0)
        self.assertIn("PASSIVE_SMOKE_REPORT is required", result.stdout)

        for hostile in (
            '\nfunc transportSnapshotPassiveMutation(store *BusObservabilityStore) { store.passive.state = "unsafe" }\n',
            '\nfunc transportSnapshotLockMutation(store *BusObservabilityStore) { store.mu.RLock() }\n',
            '\nfunc transportSnapshotCounterMutation(writer *prometheusWriter) { writer.writeGaugeSample("ebus_unreviewed", 1, nil) }\n',
            '\nfunc transportSnapshotRenderMutation(store *BusObservabilityStore) { _ = store.RenderPrometheus() }\n',
        ):
            (repo_path / "bus_observability_store.go").write_text(allowed + hostile, encoding="utf-8")
            result = subprocess.run(
                ["bash", "scripts/passive_smoke_gate.sh"], cwd=repo_path,
                env=self._script_env(PASSIVE_SMOKE_GATE_BASE_REF="HEAD"),
                text=True, capture_output=True, check=False,
            )
            self.assertNotEqual(result.returncode, 0, hostile)
            self.assertIn("PASSIVE_SMOKE_REPORT is required", result.stdout)

    def test_baud_presence_is_only_metrics_exception(self) -> None:
        # Freeze the historical diff, including the constructor layout and
        # pre-default capture that the classifier matches.
        constructor_header = "func NewBusObservabilityStore(cfg Config) *BusObservabilityStore {\n"
        constructor = constructor_header + '''\
\tcfg = applyDefaults(cfg)
\tstore := &BusObservabilityStore{
\t\tcfg: cfg,
\t\tnow: time.Now,
\t}
\treturn store
}
'''
        base = '''\
package gateway

import "time"

type BusObservabilityStore struct {
\tcfg Config

\tnow func() time.Time
}

''' + constructor + '''
func (store *BusObservabilityStore) RenderPrometheus() string {
\twriter := newPrometheusWriter(buffer)
\twriteTransportRuntimeMetrics(writer, transportRuntimeStatus)
\treturn buffer.String()
}
'''
        preserve_presence = '''\
// PreserveEBusConfigurationPresence captures operator configuration before runtime
// wrappers or defaults are injected. Repeated calls retain the original fact.
func (cfg *Config) PreserveEBusConfigurationPresence() {
\tif cfg.ebusConfigurationPresence == nil {
\t\tpresent := cfg.ebusConfigured()
\t\tcfg.ebusConfigurationPresence = &present
\t}
}

func (cfg Config) ebusConfigured() bool {
\tif cfg.ebusConfigurationPresence != nil {
\t\treturn *cfg.ebusConfigurationPresence
\t}
\treturn cfg.Transport != nil || cfg.PassiveTransport != nil ||
\t\tcfg.TransportConfig.Protocol != "" || cfg.TransportConfig.Address != ""
}

'''
        configured_constructor = constructor.replace(
            constructor_header, constructor_header + "\tebusConfigured := cfg.ebusConfigured()\n"
        ).replace(
            "\t\tcfg: cfg,\n\t\tnow: time.Now,\n",
            "\t\tcfg:            cfg,\n\t\tnow:            time.Now,\n\t\tebusConfigured: ebusConfigured,\n",
        )
        allowed = base
        for previous, addition in (
            ("\tnow func() time.Time\n", "\t// Captured before defaults; independent of readiness and transport counters.\n\tebusConfigured bool\n\n\tnow func() time.Time\n"),
            (constructor, preserve_presence + configured_constructor),
            ("writeTransportRuntimeMetrics(writer, transportRuntimeStatus)", "writeTransportRuntimeMetrics(writer, transportRuntimeStatus, store.ebusConfigured)"),
        ):
            self.assertEqual(allowed.count(previous), 1)
            allowed = allowed.replace(previous, addition)

        shared_constructor = (
            constructor_header + "\treturn newBusObservabilityHost(cfg)\n}\n\n"
            + configured_constructor.replace("NewBusObservabilityStore", "newBusObservabilityHost", 1)
        )
        repo_path, _ = self._create_temp_repo(
            "bus_observability_store.go", base_text=base, modified_text=allowed
        )
        tracked = repo_path / "bus_observability_store.go"

        for staged in (False, True):
            with self.subTest(staged=staged):
                tracked.write_text(allowed, encoding="utf-8")
                if staged:
                    subprocess.run(["git", "add", "bus_observability_store.go"], cwd=repo_path, check=True, capture_output=True, text=True)
                result = subprocess.run(
                    ["bash", "scripts/passive_smoke_gate.sh"], cwd=repo_path,
                    env=self._script_env(PASSIVE_SMOKE_GATE_BASE_REF="HEAD"),
                    text=True, capture_output=True, check=False,
                )
                self.assertEqual(result.returncode, 0, msg=result.stdout + result.stderr)
                self.assertIn("not triggered", result.stdout)
                for hostile in (
                    allowed.replace('cfg.TransportConfig.Address != ""', 'cfg.TransportConfig.Address == ""'),
                    allowed.replace("return *cfg.ebusConfigurationPresence", "return true"),
                    allowed.replace("\tif cfg.ebusConfigurationPresence == nil {", "\tstorePassiveMutation()\n\tif cfg.ebusConfigurationPresence == nil {"),
                    allowed.replace("\tcfg = applyDefaults(cfg)", "\tstorePassiveMutation()\n\tcfg = applyDefaults(cfg)"),
                    allowed.replace("\tebusConfigured :=", "\tstore.mu.Lock()\n\tebusConfigured :="),
                    allowed.replace("store.ebusConfigured)", "true)"),
                    allowed.replace(configured_constructor, shared_constructor),
                ):
                    self.assertNotEqual(hostile, allowed)
                    tracked.write_text(hostile, encoding="utf-8")
                    result = subprocess.run(
                        ["bash", "scripts/passive_smoke_gate.sh"], cwd=repo_path,
                        env=self._script_env(PASSIVE_SMOKE_GATE_BASE_REF="HEAD"),
                        text=True, capture_output=True, check=False,
                    )
                    self.assertNotEqual(result.returncode, 0, msg=hostile)
                    self.assertIn("PASSIVE_SMOKE_REPORT is required", result.stdout)

    def test_config_ebus_presence_field_exemption_is_exact(self) -> None:
        base = "type Config struct {\n\tTransport int\n}\n"
        allowed = "type Config struct {\n\tebusConfigurationPresence *bool\n\n\tTransport int\n}\n"
        repo_path, _ = self._create_temp_repo("config.go", base_text=base, modified_text=allowed)
        env = self._script_env(PASSIVE_SMOKE_GATE_BASE_REF="HEAD")
        result = subprocess.run(["bash", "scripts/passive_smoke_gate.sh"], cwd=repo_path, env=env, text=True, capture_output=True, check=False)
        self.assertEqual(result.returncode, 0, msg=result.stdout + result.stderr)
        for hostile in (
            allowed.replace("*bool", "*bool\n\tPassiveForce bool"),
            allowed.replace("ebusConfigurationPresence *bool", "ebusConfigurationPresence bool"),
        ):
            (repo_path / "config.go").write_text(hostile, encoding="utf-8")
            result = subprocess.run(["bash", "scripts/passive_smoke_gate.sh"], cwd=repo_path, env=env, text=True, capture_output=True, check=False)
            self.assertNotEqual(result.returncode, 0)
            self.assertIn("PASSIVE_SMOKE_REPORT is required", result.stdout)

    def test_transport_snapshot_fixture_falls_back_without_local_history(self) -> None:
        temp_dir = tempfile.TemporaryDirectory()
        self.addCleanup(temp_dir.cleanup)
        repo_path = pathlib.Path(temp_dir.name)
        subprocess.run(["git", "init", "-b", "main"], cwd=repo_path, check=True, capture_output=True, text=True)
        subprocess.run(["git", "config", "user.name", "Codex"], cwd=repo_path, check=True, capture_output=True, text=True)
        subprocess.run(["git", "config", "user.email", "codex@example.com"], cwd=repo_path, check=True, capture_output=True, text=True)
        (repo_path / "bus_observability_store.go").write_text(self._transport_snapshot_candidate(), encoding="utf-8")
        subprocess.run(["git", "add", "."], cwd=repo_path, check=True, capture_output=True, text=True)
        subprocess.run(["git", "commit", "-m", "depth-one candidate"], cwd=repo_path, check=True, capture_output=True, text=True)
        subprocess.run(["git", "checkout", "--detach", "HEAD"], cwd=repo_path, check=True, capture_output=True, text=True)
        subprocess.run(["git", "update-ref", "-d", "refs/heads/main"], cwd=repo_path, check=True, capture_output=True, text=True)
        self.assertNotEqual(subprocess.run(["git", "rev-parse", "--verify", "HEAD^"], cwd=repo_path, capture_output=True, text=True, check=False).returncode, 0)
        self.assertNotEqual(subprocess.run(["git", "rev-parse", "--verify", "main"], cwd=repo_path, capture_output=True, text=True, check=False).returncode, 0)
        self.assertEqual(self._pre_candidate_bus_observability_base(), (SCRIPT_DIR / "testdata" / "passive_smoke_bus_observability_store_base.go").read_text(encoding="utf-8"))

    def test_transport_snapshot_fixture_survives_empty_successor_commit(self) -> None:
        base = self._pre_candidate_bus_observability_base()
        allowed = self._transport_snapshot_candidate()
        repo_path, _ = self._create_temp_repo("bus_observability_store.go", base_text=base, modified_text=base)
        tracked = repo_path / "bus_observability_store.go"
        tracked.write_text(allowed, encoding="utf-8")
        subprocess.run(["git", "add", "bus_observability_store.go"], cwd=repo_path, check=True, capture_output=True, text=True)
        subprocess.run(["git", "commit", "-m", "candidate"], cwd=repo_path, check=True, capture_output=True, text=True)
        subprocess.run(["git", "commit", "--allow-empty", "-m", "successor"], cwd=repo_path, check=True, capture_output=True, text=True)
        self.assertEqual(self._pre_candidate_bus_observability_base(), base)
        allowed_result = subprocess.run(["bash", "scripts/passive_smoke_gate.sh"], cwd=repo_path, env=self._script_env(PASSIVE_SMOKE_GATE_BASE_REF="HEAD^^"), text=True, capture_output=True, check=False)
        self.assertEqual(allowed_result.returncode, 0, msg=allowed_result.stdout + allowed_result.stderr)
        tracked.write_text(allowed + '\nfunc successorHostile(store *BusObservabilityStore) { store.passive.state = "unsafe" }\n', encoding="utf-8")
        hostile = subprocess.run(["bash", "scripts/passive_smoke_gate.sh"], cwd=repo_path, env=self._script_env(PASSIVE_SMOKE_GATE_BASE_REF="HEAD^^"), text=True, capture_output=True, check=False)
        self.assertNotEqual(hostile.returncode, 0)
        self.assertIn("PASSIVE_SMOKE_REPORT is required", hostile.stdout)

    def test_passive_smoke_gate_fails_for_runtime_control_flow_main_diff(self) -> None:
        repo_path, _ = self._create_temp_repo(
            "cmd/gateway/main.go",
            base_text=(
                "package main\n\nfunc main() {\n"
                "\trunAdvisorySourceSelector := admissionPath == TransportAdmissionSourceSelectionCapable && shouldStartPassiveObserveFirst(cfg)\n"
                "\t_ = runAdvisorySourceSelector\n}\n"
            ),
            modified_text=(
                "package main\n\nfunc main() {\n"
                "\trunAdvisorySourceSelector := false\n"
                "\t_ = runAdvisorySourceSelector\n}\n"
            ),
        )
        result = subprocess.run(
            ["bash", "scripts/passive_smoke_gate.sh"],
            cwd=repo_path,
            env=self._script_env(PASSIVE_SMOKE_GATE_BASE_REF="HEAD"),
            text=True,
            capture_output=True,
            check=False,
        )
        self.assertNotEqual(result.returncode, 0)
        self.assertIn("PASSIVE_SMOKE_REPORT is required", result.stdout)

    def test_passive_smoke_gate_fails_for_runtime_call_reorder_main_diff(self) -> None:
        repo_path, _ = self._create_temp_repo(
            "cmd/gateway/main.go",
            base_text=(
                "package main\n\nfunc main() {\n"
                "\tstartPassiveTransactionReconstructor()\n"
                "\trunBackgroundFullScan()\n"
                "}\n\n"
                "func startPassiveTransactionReconstructor() {}\n"
                "func runBackgroundFullScan() {}\n"
            ),
            modified_text=(
                "package main\n\nfunc main() {\n"
                "\trunBackgroundFullScan()\n"
                "\tstartPassiveTransactionReconstructor()\n"
                "}\n\n"
                "func startPassiveTransactionReconstructor() {}\n"
                "func runBackgroundFullScan() {}\n"
            ),
        )
        result = subprocess.run(
            ["bash", "scripts/passive_smoke_gate.sh"],
            cwd=repo_path,
            env=self._script_env(PASSIVE_SMOKE_GATE_BASE_REF="HEAD"),
            text=True,
            capture_output=True,
            check=False,
        )
        self.assertNotEqual(result.returncode, 0)
        self.assertIn("PASSIVE_SMOKE_REPORT is required", result.stdout)

    def test_passive_smoke_gate_skips_sas05_public_api_main_diff(self) -> None:
        repo_path, _ = self._create_temp_repo(
            "cmd/gateway/main.go",
            base_text=(
                "package main\n\nfunc main() {\n"
                "\tlogLine := \"startup admission artifact emit\"\n"
                "\tmode := \"override\"\n"
                "\tpath := \"/tmp/helianthus-admission-artifact.json\"\n"
                "\t_ = logLine\n\t_ = mode\n\t_ = path\n}\n"
            ),
            modified_text=(
                "package main\n\nfunc main() {\n"
                "\tlogLine := \"startup source selection artifact emit\"\n"
                "\tmode := \"explicit_validate_only\"\n"
                "\tpath := \"/tmp/helianthus-source-selection-artifact.json\"\n"
                "\t_ = logLine\n\t_ = mode\n\t_ = path\n}\n"
            ),
        )
        result = subprocess.run(
            ["bash", "scripts/passive_smoke_gate.sh"],
            cwd=repo_path,
            env=self._script_env(PASSIVE_SMOKE_GATE_BASE_REF="HEAD"),
            text=True,
            capture_output=True,
            check=False,
        )
        self.assertEqual(result.returncode, 0, msg=result.stderr)
        self.assertIn("passive smoke gate: not triggered.", result.stdout)

    def test_passive_smoke_gate_skips_exact_m9_graphql_wiring_call(self) -> None:
        repo_path, _ = self._create_temp_repo(
            "cmd/gateway/main.go",
            base_text="package main\n\nfunc main() {\n\tsemanticRuntime.Start(ctx)\n}\n",
            modified_text=(
                "package main\n\nfunc main() {\n"
                "\tportalSemanticProvider := wireEEBusPromotedSemanticGraphQL(ctx, builder, semanticRuntime.Provider(), eebusAdapter)\n"
                "\tOperationModeChangeable:    cloneBoolPtr(zone.Config.OperationModeChangeable),\n"
                "\tportalSemanticProvider,\n"
                "\tsemanticRuntime.Start(ctx)\n}\n"
            ),
        )
        result = subprocess.run(
            ["bash", "scripts/passive_smoke_gate.sh"],
            cwd=repo_path,
            env=self._script_env(PASSIVE_SMOKE_GATE_BASE_REF="HEAD"),
            text=True,
            capture_output=True,
            check=False,
        )
        self.assertEqual(result.returncode, 0, msg=result.stderr)
        self.assertIn("passive smoke gate: not triggered.", result.stdout)

    def test_passive_smoke_gate_rejects_nearby_m9_runtime_call(self) -> None:
        repo_path, _ = self._create_temp_repo(
            "cmd/gateway/main.go",
            base_text="package main\n\nfunc main() {\n\tsemanticRuntime.Start(ctx)\n}\n",
            modified_text=(
                "package main\n\nfunc main() {\n"
                "\tportalSemanticProvider := wireEEBusPromotedSemanticGraphQL(ctx, builder, semanticRuntime.Provider(), transport)\n"
                "\tsemanticRuntime.Start(ctx)\n}\n"
            ),
        )
        result = subprocess.run(
            ["bash", "scripts/passive_smoke_gate.sh"],
            cwd=repo_path,
            env=self._script_env(PASSIVE_SMOKE_GATE_BASE_REF="HEAD"),
            text=True,
            capture_output=True,
            check=False,
        )
        self.assertNotEqual(result.returncode, 0)
        self.assertIn("PASSIVE_SMOKE_REPORT is required", result.stdout)

    def test_config_only_exemption_rejects_nonstructural_brace_line(self) -> None:
        repo_path, _ = self._create_temp_repo(
            "config.go",
            base_text="package gateway\n",
            modified_text="package gateway\nfunc openM2MGraphQLTransport() { openSerial() }\n",
        )
        result = subprocess.run(
            ["bash", "scripts/passive_smoke_gate.sh"],
            cwd=repo_path,
            env=self._script_env(PASSIVE_SMOKE_GATE_BASE_REF="HEAD"),
            text=True,
            capture_output=True,
            check=False,
        )
        self.assertNotEqual(result.returncode, 0)
        self.assertIn("PASSIVE_SMOKE_REPORT is required", result.stdout)

    def test_gate_reads_only_the_kept_passive_variables(self) -> None:
        # The three-case form adds no input: the gate's variables stay the kept
        # path, report and override names, and a three-case report alone passes.
        text = PASSIVE_SMOKE_GATE_SCRIPT.read_text(encoding="utf-8")
        self.assertEqual(
            set(re.findall(r"PASSIVE_[A-Z_]+", text)),
            {
                "PASSIVE_SMOKE_GATE_BASE_REF",
                "PASSIVE_SMOKE_GATE_BY_OWNER",
                "PASSIVE_SMOKE_GATE_OWNER_OVERRIDE",
                "PASSIVE_SMOKE_GATE_OWNER_REASON",
                "PASSIVE_SMOKE_REPORT",
            },
        )
        self.assertNotIn("os.environ", text)
        self.assertNotIn("smoke_evidence.json", text)
        result = self._run_triggered_gate(self._passive_cases())
        self.assertEqual(result.returncode, 0, msg=result.stdout + result.stderr)
        self.assertIn("passive smoke gate: PASS (P01, P02 and P06, all pass).", result.stdout)


class PassiveHarnessDriverAdmissionTests(unittest.TestCase):
    """The harness fails a case when the gateway log shows the eBUS driver withheld."""

    def _function_source(self, name: str) -> str:
        text = PASSIVE_HARNESS_SCRIPT.read_text(encoding="utf-8")
        match = re.search(rf"^{name}\(\) \{{\n.*?^\}}\n", text, re.MULTILINE | re.DOTALL)
        self.assertIsNotNone(match, msg=f"{name} not found in the passive harness")
        return match.group(0)

    def _admitted(self, log_text: str | None) -> subprocess.CompletedProcess[str]:
        with tempfile.TemporaryDirectory() as tmp:
            log_path = pathlib.Path(tmp) / "gateway.log"
            if log_text is not None:
                log_path.write_text(log_text, encoding="utf-8")
            program = "\n".join(
                [
                    "set -euo pipefail",
                    "canonical_case_id=P01",
                    # The harness reads the remote log through remote_exec; the
                    # stub runs the same command locally.
                    'remote_exec() { bash -c "$1"; }',
                    "sleep() { :; }",
                    self._function_source("ebus_driver_admitted"),
                    'ebus_driver_admitted "$1"',
                ]
            )
            return subprocess.run(
                ["bash", "-c", program, "harness", str(log_path)],
                text=True,
                capture_output=True,
                check=False,
            )

    def test_admitted_driver_passes(self) -> None:
        result = self._admitted("gateway: listening\nebus.primary running\n")
        self.assertEqual(result.returncode, 0, msg=result.stderr)
        self.assertNotIn("withheld", result.stderr)

    def test_withheld_driver_fails_the_case(self) -> None:
        for line in (
            "gateway: ebus.primary withheld: instance identity unavailable\n",
            "portal configuration: record did not load (config_invalid); ebus.primary withheld until local repair\n",
        ):
            with self.subTest(line=line):
                result = self._admitted("gateway: listening\n" + line)
                self.assertNotEqual(result.returncode, 0)
                self.assertIn("passive case P01: eBUS driver withheld", result.stderr)

    def test_missing_or_empty_log_fails_closed(self) -> None:
        for log_text in (None, ""):
            with self.subTest(log_text=log_text):
                result = self._admitted(log_text)
                self.assertNotEqual(result.returncode, 0)
                self.assertIn("passive case P01: eBUS driver withheld", result.stderr)

    def test_matched_text_is_what_the_gateway_logs(self) -> None:
        self.assertIn("'ebus.primary withheld'", self._function_source("ebus_driver_admitted"))
        gateway = REPO_ROOT / "cmd" / "gateway"
        driver = (gateway / "ebus_driver_runtime.go").read_text(encoding="utf-8")
        self.assertRegex(driver, r"(?m)^const primaryEBusDriverID\s*=\s*primaryHeatingDriverID$")

        composition = (gateway / "managed_sidecar_composition.go").read_text(encoding="utf-8")
        self.assertRegex(composition, r'(?m)^\s*primaryHeatingDriverID\s*=\s*"ebus\.primary"$')
        self.assertIn("portalConfig.configure(primaryHeatingDriverID, true)", composition)

        setup = (gateway / "gateway_run_setup.go").read_text(encoding="utf-8")
        self.assertIn("id := runtimecontrol.DriverID(primaryEBusDriverID)", setup)
        self.assertIn("opts.PortalConfig.configure(id, !opts.Disabled)", setup)
        self.assertIn('report(fmt.Errorf("ebus.primary withheld: %w", control.withheld))', setup)

        portal = (gateway / "portal_config_runtime.go").read_text(encoding="utf-8")
        self.assertIn(
            'log.Printf("portal configuration: record did not load (%s); '
            '%s withheld until local repair", r.errorCode(), id)',
            portal,
        )

    def test_every_gateway_start_and_smoke_checks_admission(self) -> None:
        restart = self._function_source("restart_gateway_with_passive_mode")
        self.assertIn("--instance-guid '${instance_guid}'", restart)
        self.assertIn("--instance-guid-source '${instance_source}'", restart)
        self.assertIn('ebus_driver_admitted "${gateway_log_path}"', restart)
        rollback = self._function_source("run_rollback_execute")
        self.assertIn('ebus_driver_admitted "${rollback_gateway_log_path}"', rollback)
        self.assertIn('reason="ebus_driver_withheld"', rollback)
        text = PASSIVE_HARNESS_SCRIPT.read_text(encoding="utf-8")
        smoke = re.search(r"^  smoke\)\n(.*?)^    ;;\n", text, re.MULTILINE | re.DOTALL)
        self.assertIsNotNone(smoke)
        self.assertIn("ebus_driver_admitted", smoke.group(1))

    def _gateway_start_command(self, case_dir: pathlib.Path, record: pathlib.Path) -> str:
        program = "\n".join(
            [
                "set -euo pipefail",
                'canonical_case_id="P01"',
                'remote_case_dir="$1"',
                'remote_bin="/opt/matrix/bin"',
                'gateway_http_port="18101"',
                'record="$2"',
                "unset MATRIX_INSTANCE_GUID MATRIX_INSTANCE_GUID_SOURCE MATRIX_GATEWAY_LOG_PATH",
                # The stub records every remote command, runs the file-state ones
                # locally and never starts a process or touches a listener.
                'remote_exec() { printf "%s\\n--\\n" "$1" >> "${record}"; case "$1" in nohup*|pids=*|for\\ i*) return 0 ;; esac; bash -c "$1"; }',
                "enforce_gw15_proof_flag_state() { :; }",
                "gateway_connection() { printf 'enh;tcp;adapter.invalid:9999\\n'; }",
                "build_observe_first_cli_flags() { printf '\\n'; }",
                "build_startup_probe_cli_flags() { printf '\\n'; }",
                "ebus_driver_admitted() { :; }",
                self._function_source("valid_instance_guid"),
                self._function_source("accepted_instance_source"),
                self._function_source("persist_instance_identity"),
                self._function_source("resolve_instance_identity"),
                self._function_source("restart_gateway_with_passive_mode"),
                "restart_gateway_with_passive_mode",
            ]
        )
        result = subprocess.run(
            ["bash", "-c", program, "harness", str(case_dir), str(record)],
            text=True,
            capture_output=True,
            check=False,
        )
        self.assertEqual(result.returncode, 0, msg=result.stderr)
        commands = [c for c in record.read_text(encoding="utf-8").split("\n--\n") if c.startswith("nohup")]
        self.assertEqual(len(commands), 1, msg=record.read_text(encoding="utf-8"))
        return commands[0]

    def test_gateway_start_keeps_runtime_state_inside_the_case(self) -> None:
        # A generated instance identifier must never reach the add-on's live
        # runtime state: every case start names a case-local runtime-state file.
        with tempfile.TemporaryDirectory() as tmp:
            starts = []
            for case in ("T101", "T102"):
                case_dir = pathlib.Path(tmp) / "runs" / case
                record = pathlib.Path(tmp) / f"{case}.commands"
                command = self._gateway_start_command(case_dir, record)
                guid = (case_dir / "state" / "instance-guid").read_text(encoding="utf-8").strip()
                self.assertEqual((case_dir / "state" / "instance-guid-source").read_text(encoding="utf-8").strip(), "generated")
                self.assertIn(f"--instance-guid '{guid}'", command)
                expected = f"--runtime-state-path '{case_dir}/state/runtime_state.json'"
                self.assertIn(expected, command)
                self.assertNotIn("/data/", command)
                starts.append(expected)
            self.assertNotEqual(starts[0], starts[1])


if __name__ == "__main__":
    unittest.main()
