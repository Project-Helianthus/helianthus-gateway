#!/usr/bin/env python3
import importlib.util
import os
import pathlib
import shutil
import subprocess
import tempfile
import unittest
from unittest import mock


SCRIPT_DIR = pathlib.Path(__file__).resolve().parent
REPO_ROOT = SCRIPT_DIR.parent
TRANSPORT_GATE_SCRIPT = REPO_ROOT / "scripts" / "transport_gate.sh"
CONFIG_CLASSIFIER = REPO_ROOT / "scripts" / "semreg_public_config_classifier.py"
PROMETHEUS_LIFECYCLE_CLASSIFIER = REPO_ROOT / "scripts" / "semreg_prometheus_transport_classifier.py"
MATTER_FEED_CLASSIFIER = REPO_ROOT / "scripts" / "matter_feed_transport_classifier.py"
MATTER_FEED_API_PATCH = SCRIPT_DIR / "testdata" / "matter_feed_api_composition.patch"
FEED_FIXTURE_ROOT = SCRIPT_DIR / "fixtures" / "transport-gate" / "matter-feed-gateway-sources"


class NoMatterProfileCacheTests(unittest.TestCase):
    def test_configured_cache_does_not_require_export(self) -> None:
        spec = importlib.util.spec_from_file_location(
            "check_no_matter_profile", SCRIPT_DIR / "check_no_matter_profile.py"
        )
        checker = importlib.util.module_from_spec(spec)
        spec.loader.exec_module(checker)
        packages = "\n".join(checker.MODULE + suffix for suffix in (
            "/cmd/gateway", "/matter", "/matter/feedv1", "/matter/libraryhost"
        ))
        for exported in (False, True):
            with self.subTest(exported=exported):
                env = {"GOMODCACHE": "/configured/cache"} if exported else {}
                results = [
                    subprocess.CompletedProcess([], 0, packages, ""),
                    subprocess.CompletedProcess([], 0, packages, ""),
                    subprocess.CompletedProcess([], 0, checker.MODULE + "/cmd/gateway", ""),
                ]
                with mock.patch.dict(os.environ, env, clear=True), mock.patch.object(
                    checker.subprocess, "run", side_effect=results
                ) as run:
                    self.assertEqual(checker.check(REPO_ROOT), {
                        "default_matter_packages": 3, "nomatter_matter_packages": 0
                    })
                self.assertEqual(run.call_count, 3)
                self.assertNotIn("-test", run.call_args_list[0].args[0])
                self.assertIn("-test", run.call_args_list[1].args[0])
                self.assertIn("-test", run.call_args_list[2].args[0])
                self.assertIn("nomatter", run.call_args_list[2].args[0])
                for call in run.call_args_list:
                    actual = call.kwargs["env"]
                    self.assertEqual(actual.get("GOMODCACHE"), env.get("GOMODCACHE"))
                    for key, value in {"GOWORK": "off", "GOPROXY": "off",
                                       "GOSUMDB": "off", "GOTOOLCHAIN": "local"}.items():
                        self.assertEqual(actual[key], value)
                    self.assertIn("-mod=readonly", call.args[0])

    def test_default_matter_required_in_production_even_when_tests_import_it(self) -> None:
        spec = importlib.util.spec_from_file_location(
            "check_no_matter_profile", SCRIPT_DIR / "check_no_matter_profile.py"
        )
        checker = importlib.util.module_from_spec(spec)
        spec.loader.exec_module(checker)
        required = [checker.MODULE + suffix for suffix in (
            "/matter", "/matter/feedv1", "/matter/libraryhost"
        )]
        gateway = checker.MODULE + "/cmd/gateway"
        for missing in required:
            with self.subTest(missing=missing):
                production = "\n".join([gateway] + [p for p in required if p != missing])
                tests = "\n".join([gateway] + required)
                def listing(command, **kwargs):
                    packages = gateway if "nomatter" in command else tests if "-test" in command else production
                    return subprocess.CompletedProcess(command, 0, packages, "")

                with mock.patch.object(checker.subprocess, "run", side_effect=listing):
                    with self.assertRaisesRegex(RuntimeError, "default profile lost its Matter dependency closure"):
                        checker.check(REPO_ROOT)


class TransportGateTests(unittest.TestCase):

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
        env.update(extra)
        return env

    def test_storage_config_allowlist_is_exact(self) -> None:
        repo_path = self._create_temp_repo("config.go", base_text="type Config struct {\n}\n", modified_text=self.storage_config_only)
        allowed = subprocess.run(["bash", "scripts/transport_gate.sh"], cwd=repo_path, env=self._script_env(TRANSPORT_GATE_BASE_REF="HEAD"), text=True, capture_output=True, check=False)
        self.assertEqual(allowed.returncode, 0, msg=allowed.stdout + allowed.stderr)
        self.assertIn("not triggered", allowed.stdout)

        (repo_path / "config.go").write_text(self.storage_config_only + "HTTPAddr string\n", encoding="utf-8")
        hostile = subprocess.run(["bash", "scripts/transport_gate.sh"], cwd=repo_path, env=self._script_env(TRANSPORT_GATE_BASE_REF="HEAD"), text=True, capture_output=True, check=False)
        self.assertNotEqual(hostile.returncode, 0)
        self.assertIn("Modbus RTU production conformance", hostile.stdout)

        for line in ("return err\n", "return nil\n", "}\n"):
            (repo_path / "config.go").write_text(self.storage_config_only + line, encoding="utf-8")
            hostile = subprocess.run(["bash", "scripts/transport_gate.sh"], cwd=repo_path, env=self._script_env(TRANSPORT_GATE_BASE_REF="HEAD"), text=True, capture_output=True, check=False)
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
                ["bash", "scripts/transport_gate.sh"], cwd=repo_path,
                env=self._script_env(TRANSPORT_GATE_BASE_REF="HEAD"),
                text=True, capture_output=True, check=False,
            )
            self.assertNotEqual(hostile.returncode, 0)
            self.assertIn("Modbus RTU production conformance", hostile.stdout)

        base_other = "type Config struct {\n}\n\nfunc validateOther() error {\n\tif changed {\n\t\treturn err\n\t}\n\treturn nil\n}\n"
        hostile_others = (
            "func validateOther() error {\n\tif changed {\n\t\treturn nil\n\t}\n\treturn err\n}\n",
            "func validateOther() error {\n\treturn err\n}\n",
            "func validateOther() error {\n\tif changed {\n\t}\n\treturn nil\n}\n",
        )
        for modified_other in hostile_others:
            wrong_hunk_repo = self._create_temp_repo(
                "config.go",
                base_text=base_other,
                modified_text=self.storage_config_only + "\n" + modified_other,
            )
            hostile = subprocess.run(
                ["bash", "scripts/transport_gate.sh"],
                cwd=wrong_hunk_repo,
                env=self._script_env(TRANSPORT_GATE_BASE_REF="HEAD"),
                text=True,
                capture_output=True,
                check=False,
            )
            self.assertNotEqual(hostile.returncode, 0, modified_other)
            self.assertIn("Modbus RTU production conformance", hostile.stdout)

    def _create_temp_repo(
        self,
        changed_file: str,
        base_text: str = "// base\n",
        modified_text: str = "// modified\n",
    ) -> pathlib.Path:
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
        shutil.copy2(TRANSPORT_GATE_SCRIPT, repo_path / "scripts" / "transport_gate.sh")
        shutil.copy2(CONFIG_CLASSIFIER, repo_path / "scripts" / "semreg_public_config_classifier.py")
        shutil.copy2(PROMETHEUS_LIFECYCLE_CLASSIFIER, repo_path / "scripts" / "semreg_prometheus_transport_classifier.py")
        shutil.copy2(MATTER_FEED_CLASSIFIER, repo_path / "scripts" / "matter_feed_transport_classifier.py")

        tracked_file = repo_path / changed_file
        tracked_file.parent.mkdir(parents=True, exist_ok=True)
        tracked_file.write_text(base_text, encoding="utf-8")

        subprocess.run(["git", "add", "."], cwd=repo_path, check=True, capture_output=True, text=True)
        subprocess.run(
            ["git", "commit", "-m", "base"],
            cwd=repo_path,
            check=True,
            capture_output=True,
            text=True,
        )

        tracked_file.write_text(modified_text, encoding="utf-8")

        return repo_path

    def _matter_feed_fixture_sources(self, fixture_root: pathlib.Path) -> dict[str, str]:
        # Match the patch's module path and undo the Matter profile extraction in memory.
        # The patch must still reverse-apply to the frozen sources, including moved bodies.
        paths = (
            "cmd/gateway/gateway_run_lifecycle.go",
            "cmd/gateway/m2m_graphql_config.go",
            "cmd/gateway/m2m_graphql_runtime.go",
            "config.go",
            "cmd/gateway/matter_profile_enabled.go",
        )
        sources = {
            path: (fixture_root / f"{path}.txt").read_text(encoding="utf-8").replace(
                "github.com/Project-Helianthus/helianthus-ebusgateway",
                "github.com/Project-Helianthus/helianthus-gateway",
            )
            for path in paths
        }
        profile = sources.pop(paths[4])

        def replace_once(text: str, old: str, new: str) -> str:
            self.assertEqual(text.count(old), 1, msg=f"historical profile anchor changed: {old}")
            return text.replace(old, new, 1)

        def function_body(name: str) -> str:
            start = profile.index(f"func {name}(")
            start = profile.index(" {\n", start) + 3
            end = profile.index("\n}\n", start)
            return profile[start:end]

        lifecycle = sources[paths[0]]
        body = function_body("newProfileM2MRuntime")
        body = replace_once(body, "source, cfg.M2MGraphQL.AllowedAssets", "portalCatalogSource, cfg.M2MGraphQL.AllowedAssets")
        body = replace_once(body, "provider, err :=", "matterFeedProvider, err :=")
        body = replace_once(body, ", provider, bindings)", ", matterFeedProvider, bindings)")
        body = replace_once(body, "nil, nil, tesla,", "nil, nil, teslaHSCRetained,")
        body = replace_once(body, "return nil, fmt.Errorf", "return fmt.Errorf")
        body = replace_once(body, "return newM2MGraphQLRuntimeWithMatter", "m2mRuntime, err := newM2MGraphQLRuntimeWithMatter")
        sources[paths[0]] = replace_once(lifecycle,
            "\tm2mRuntime, err := newProfileM2MRuntime(cfg, teslaHSCRetained, portalCatalogSource, bindings)", body)

        runtime = sources[paths[2]]
        for anchor, addition in (
            ('\t"context"\n', '\t"crypto/rand"\n'),
            ('\t"crypto/x509"\n', '\t"encoding/hex"\n'),
            ('\t"github.com/Project-Helianthus/helianthus-gateway/m2mgraphql"\n',
             '\t"github.com/Project-Helianthus/helianthus-gateway/matter/feedv1"\n'),
        ):
            self.assertIn(addition.strip(), profile)
            runtime = replace_once(runtime, anchor, anchor + addition)
        runtime = runtime.replace("newM2MGraphQLRuntimeWithRoutes", "newM2MGraphQLRuntimeWithMatter")
        runtime = replace_once(runtime, "routes func(http.Handler) (http.Handler, error)", "matterProvider feedv1.Provider")
        routes = function_body("matterProfileRoutes")
        routes = replace_once(routes, "\treturn mux, nil", "\thandler = mux")
        routes = "\n".join("\t" + line for line in routes.splitlines())
        runtime = replace_once(runtime,
            "\tif routes != nil {\n\t\thandler, err = routes(graphqlHandler)\n\t\tif err != nil {\n\t\t\treturn nil, err\n\t\t}\n\t}",
            "\tif matterProvider != nil {\n" + routes + "\n\t}")
        instance = "func newMatterBindingFeedInstanceID() (string, error) {\n" + function_body("newMatterBindingFeedInstanceID") + "\n}\n\n"
        runtime = replace_once(runtime, "func currentTeslaEVSEPublic(", instance + "func currentTeslaEVSEPublic(")
        sources[paths[2]] = runtime
        return sources

    def _create_matter_feed_api_repo(self, fixture_root: pathlib.Path = FEED_FIXTURE_ROOT) -> pathlib.Path:
        sources = self._matter_feed_fixture_sources(fixture_root)
        temp_dir = tempfile.TemporaryDirectory()
        self.addCleanup(temp_dir.cleanup)
        repo_path = pathlib.Path(temp_dir.name)
        subprocess.run(["git", "init", "-b", "main"], cwd=repo_path, check=True, capture_output=True, text=True)
        subprocess.run(["git", "config", "user.name", "Codex"], cwd=repo_path, check=True, capture_output=True, text=True)
        subprocess.run(["git", "config", "user.email", "codex@example.com"], cwd=repo_path, check=True, capture_output=True, text=True)
        (repo_path / "scripts").mkdir(parents=True)
        for source in (TRANSPORT_GATE_SCRIPT, CONFIG_CLASSIFIER, PROMETHEUS_LIFECYCLE_CLASSIFIER, MATTER_FEED_CLASSIFIER):
            shutil.copy2(source, repo_path / "scripts" / source.name)
        for path, text in sources.items():
            target = repo_path / path
            target.parent.mkdir(parents=True, exist_ok=True)
            target.write_text(text, encoding="utf-8")
        reverse_check = subprocess.run(
            ["git", "apply", "--unidiff-zero", "-R", "--check", str(MATTER_FEED_API_PATCH)],
            cwd=repo_path, text=True, capture_output=True, check=False,
        )
        self.assertEqual(reverse_check.returncode, 0, msg=reverse_check.stdout + reverse_check.stderr)
        subprocess.run(["git", "apply", "--unidiff-zero", "-R", str(MATTER_FEED_API_PATCH)], cwd=repo_path, check=True, capture_output=True, text=True)
        subprocess.run(["git", "add", "."], cwd=repo_path, check=True, capture_output=True, text=True)
        subprocess.run(["git", "commit", "-m", "base"], cwd=repo_path, check=True, capture_output=True, text=True)
        for path, text in sources.items():
            (repo_path / path).write_text(text, encoding="utf-8")
        self.assertEqual(subprocess.run(["git", "remote"], cwd=repo_path, check=True, capture_output=True, text=True).stdout, "")
        self.assertEqual(subprocess.run(["git", "rev-list", "--count", "HEAD"], cwd=repo_path, check=True, capture_output=True, text=True).stdout.strip(), "1")
        return repo_path

    def test_matter_feed_fixture_rejects_drift_in_historical_composition(self) -> None:
        mutations = (
            ("cmd/gateway/matter_profile_enabled.go", "ReplayLimit: 64", "ReplayLimit: 65"),
            ("cmd/gateway/gateway_run_lifecycle.go", "teslaHSCRetained, portalCatalogSource, bindings)", "nil, portalCatalogSource, bindings)"),
            ("cmd/gateway/m2m_graphql_runtime.go", "handler := graphqlHandler", "handler := http.NotFoundHandler()"),
        )
        for path, old, new in mutations:
            with self.subTest(path=path), tempfile.TemporaryDirectory() as directory:
                root = pathlib.Path(directory) / "sources"
                shutil.copytree(FEED_FIXTURE_ROOT, root)
                target = root / f"{path}.txt"
                text = target.read_text(encoding="utf-8")
                self.assertEqual(text.count(old), 1)
                target.write_text(text.replace(old, new), encoding="utf-8")
                with self.assertRaises(AssertionError):
                    self._create_matter_feed_api_repo(root)

    def test_matter_feed_api_composition_exemption_is_exact(self) -> None:
        repo_path = self._create_matter_feed_api_repo()
        allowed = subprocess.run(
            ["bash", "scripts/transport_gate.sh"], cwd=repo_path,
            env=self._script_env(TRANSPORT_GATE_BASE_REF="HEAD"),
            text=True, capture_output=True, check=False,
        )
        self.assertEqual(allowed.returncode, 0, msg=allowed.stdout + allowed.stderr)
        self.assertIn("transport gate: not triggered.", allowed.stdout)

        runtime = repo_path / "cmd/gateway/m2m_graphql_runtime.go"
        runtime.write_text(runtime.read_text(encoding="utf-8") + "\nfunc openNativeTransport() {}\n", encoding="utf-8")
        hostile = subprocess.run(
            ["bash", "scripts/transport_gate.sh"], cwd=repo_path,
            env=self._script_env(TRANSPORT_GATE_BASE_REF="HEAD"),
            text=True, capture_output=True, check=False,
        )
        self.assertNotEqual(hostile.returncode, 0)
        self.assertIn("Modbus RTU production conformance", hostile.stdout)

    def test_matter_feed_api_composition_does_not_exempt_added_native_source(self) -> None:
        repo_path = self._create_matter_feed_api_repo()
        native = repo_path / "cmd/gateway/growatt_bms_rs485_runtime.go"
        native.write_text("package main\nfunc openNativeTransport() {}\n", encoding="utf-8")
        subprocess.run(["git", "add", str(native.relative_to(repo_path))], cwd=repo_path, check=True, capture_output=True, text=True)
        hostile = subprocess.run(
            ["bash", "scripts/transport_gate.sh"], cwd=repo_path,
            env=self._script_env(TRANSPORT_GATE_BASE_REF="HEAD"),
            text=True, capture_output=True, check=False,
        )
        self.assertNotEqual(hostile.returncode, 0)
        self.assertIn("Modbus RTU production conformance", hostile.stdout)

    def test_config_comment_only_exemption_rejects_production_code(self) -> None:
        repo_path = self._create_temp_repo(
            "config.go",
            base_text="// previous configuration comment\n",
            modified_text="// revised configuration comment\n",
        )
        allowed = subprocess.run(
            ["bash", "scripts/transport_gate.sh"], cwd=repo_path,
            env=self._script_env(TRANSPORT_GATE_BASE_REF="HEAD"),
            text=True, capture_output=True, check=False,
        )
        self.assertEqual(allowed.returncode, 0, msg=allowed.stdout + allowed.stderr)
        self.assertIn("transport gate: not triggered.", allowed.stdout)

        (repo_path / "config.go").write_text(
            "// revised configuration comment\nfunc openNativeTransport() {}\n",
            encoding="utf-8",
        )
        hostile = subprocess.run(
            ["bash", "scripts/transport_gate.sh"], cwd=repo_path,
            env=self._script_env(TRANSPORT_GATE_BASE_REF="HEAD"),
            text=True, capture_output=True, check=False,
        )
        self.assertNotEqual(hostile.returncode, 0)
        self.assertIn("Modbus RTU production conformance", hostile.stdout)

    def _fake_go_env(self, repo_path: pathlib.Path, exit_code: int, missing_test: str = "") -> dict[str, str]:
        bin_dir = repo_path / "fake-bin"
        bin_dir.mkdir()
        fake_go = bin_dir / "go"
        fake_go.write_text(
            "#!/usr/bin/env bash\n"
            "if [[ \"$1\" == \"list\" ]]; then\n"
            "  echo /pinned/helianthus-modbus\n"
            "elif [[ \"$1\" == \"test\" && \" $* \" == *\" -list \"* ]]; then\n"
            "  while IFS= read -r test_name; do\n"
            f"    [[ \"$test_name\" == \"{missing_test}\" ]] || echo \"$test_name\"\n"
            "  done <<'TESTS'\n"
            "TestRTUProductionReadRetainsImmutableCorrelatedEvidence\n"
            "TestRTUProductionExceptionDoesNotFenceButShortWriteDoes\n"
            "TestRTUProductionRejectsUnadmittedReadBeforeWrite\n"
            "TestRTUProductionRecoveryWaitsForRetiringReadOwnership\n"
            "TestRTUProductionFourSequentialReadsRemainBounded\n"
            "TestRTUProductionCancellationFencesAndPartialFramesRetainEvidence\n"
            "TestRTUProductionMalformedAndCRCFramesRemainTerminalEvidence\n"
            "TestRTUProductionRejectsTimingAndRecoveryBoundMismatch\n"
            "TestRTUProductionRecoveryDiscardsDelayedOldGenerationFrame\n"
            "TestRTUProductionRejectsRecoveryBoundsAndNoByteTimeout\n"
            "TESTS\n"
            "fi\n"
            'if [[ "$1" == "test" && "$2" == "./cmd/gateway" && "$*" != *"M04"* ]]; then exit 1; fi\n'
            f"exit {exit_code}\n",
            encoding="utf-8",
        )
        fake_go.chmod(0o755)
        return self._script_env(
            TRANSPORT_GATE_BASE_REF="HEAD",
            PATH=f"{bin_dir}:{os.environ['PATH']}",
        )

    def test_transport_gate_triggers_for_cmd_gateway_main(self) -> None:
        repo_path = self._create_temp_repo(
            "cmd/gateway/main.go",
            base_text="package main\n\nfunc main() {\n\ttransportProtocol := \"ens\"\n\t_ = transportProtocol\n}\n",
            modified_text="package main\n\nfunc main() {\n\ttransportProtocol := \"udp-plain\"\n\t_ = transportProtocol\n}\n",
        )
        env = self._fake_go_env(repo_path, 0)
        result = subprocess.run(
            ["bash", "scripts/transport_gate.sh"],
            cwd=repo_path,
            env=env,
            text=True,
            capture_output=True,
            check=False,
        )
        self.assertEqual(result.returncode, 0, msg=result.stderr)
        self.assertIn("transport gate: PASS", result.stdout)
        self.assertIn("Modbus RTU production conformance", result.stdout)

    def test_transport_gate_main_fails_closed_for_rtu_conformance(self) -> None:
        repo_path = self._create_temp_repo(
            "cmd/gateway/main.go",
            base_text="package main\n\nfunc main() {\n\ttransportProtocol := \"ens\"\n\t_ = transportProtocol\n}\n",
            modified_text="package main\n\nfunc main() {\n\ttransportProtocol := \"udp-plain\"\n\t_ = transportProtocol\n}\n",
        )
        env = self._fake_go_env(repo_path, 1)
        result = subprocess.run(
            ["bash", "scripts/transport_gate.sh"], cwd=repo_path, env=env,
            text=True, capture_output=True, check=False,
        )
        self.assertNotEqual(result.returncode, 0)
        self.assertIn("Modbus RTU gateway composition evidence failed", result.stdout)

    def test_config_change_triggers_modbus_rtu_gate(self) -> None:
        repo_path = self._create_temp_repo(
            "config.go", "package gateway\n", "package gateway\nvar growattRTUEnabled = true\n"
        )
        env = self._fake_go_env(repo_path, 0)
        result = subprocess.run(
            ["bash", "scripts/transport_gate.sh"], cwd=repo_path, env=env,
            text=True, capture_output=True, check=False,
        )
        self.assertEqual(result.returncode, 0, msg=result.stderr)
        self.assertIn("Modbus RTU production conformance", result.stdout)

    def test_config_change_fails_closed_when_modbus_rtu_conformance_fails(self) -> None:
        repo_path = self._create_temp_repo(
            "config.go", "package gateway\n", "package gateway\nvar growattRTUEnabled = true\n"
        )
        env = self._fake_go_env(repo_path, 1)
        result = subprocess.run(
            ["bash", "scripts/transport_gate.sh"], cwd=repo_path, env=env,
            text=True, capture_output=True, check=False,
        )
        self.assertNotEqual(result.returncode, 0)
        self.assertIn("Modbus RTU gateway composition evidence failed", result.stdout)

    def test_modbus_rtu_gate_triggers_for_composition_inputs(self) -> None:
        go_mod_base = (
            "module test\n\n"
            "go 1.22\n\n"
            "require (\n"
            "  github.com/Project-Helianthus/helianthus-modbus v0.3.0\n"
            "  github.com/Project-Helianthus/helianthus-modbusreg v0.6.7\n"
            ")\n"
        )
        cases = (
            ("modbus_config.go", "// base\n", "// modified\n"),
            ("cmd/gateway/gateway_cli.go", "// base\n", "// modified\n"),
            ("cmd/gateway/gateway_http_server.go", "// base\n", "// modified\n"),
            ("cmd/gateway/gateway_http_portal_surface.go", "// base\n", "// modified\n"),
            ("cmd/gateway/gateway_http_mcp_surface.go", "// base\n", "// modified\n"),
			("cmd/gateway/gateway_run_setup.go", "// base\n", "// modified\n"),
            ("cmd/gateway/growatt_bms_rs485_runtime.go", "// base\n", "// modified\n"),
            ("cmd/gateway/growatt_managed_driver.go", "// base\n", "// modified\n"),
			("cmd/gateway/growatt_storage_semreg.go", "// base\n", "// modified\n"),
            ("cmd/gateway/m2m_graphql_runtime.go", "// base\n", "// modified\n"),
			("cmd/gateway/m2m_graphql_config.go", "// base\n", "// modified\n"),
			("cmd/gateway/portal_pv_client.go", "// base\n", "// modified\n"),
			("m2mgraphql/handler.go", "// base\n", "// modified\n"),
			("m2mgraphql/client.go", "// base\n", "// modified\n"),
			("portal/handler.go", "// base\n", "// modified\n"),
			("mcp/growatt_storage_semantic.go", "// base\n", "// modified\n"),
            ("cmd/gateway/gateway_run_lifecycle.go", "// base\n", "// modified\n"),
            ("cmd/gateway/gateway_process_shell.go", "// base\n", "// modified\n"),
            ("cmd/gateway/gateway_api_composition.go", "// base\n", "// modified\n"),
            ("cmd/gateway/gateway_lifecycle_observability.go", "// base\n", "// modified\n"),
            ("cmd/gateway/gateway_retained_consumers.go", "// base\n", "// modified\n"),
            ("cmd/gateway/gateway_ebus_generation_owners.go", "// base\n", "// modified\n"),
            ("cmd/gateway/modbus_endpoint_file.go", "// base\n", "// modified\n"),
            ("cmd/gateway/modbus_mcp_provider.go", "// base\n", "// modified\n"),
            ("mcp/growatt_bms_rs485_v202.go", "// base\n", "// modified\n"),
            ("mcp/growatt_bms_rs485_v202_runtime.go", "// base\n", "// modified\n"),
            ("mcp/modbus_v1.go", "// base\n", "// modified\n"),
            ("go.mod", go_mod_base, go_mod_base.replace("v0.3.0", "v0.3.1")),
            ("go.mod", go_mod_base, go_mod_base.replace("v0.6.7", "v0.6.8")),
        )
        for changed_file, base_text, modified_text in cases:
            with self.subTest(changed_file=changed_file):
                repo_path = self._create_temp_repo(changed_file, base_text, modified_text)
                result = subprocess.run(
                    ["bash", "scripts/transport_gate.sh"],
                    cwd=repo_path,
                    env=self._fake_go_env(repo_path, 0),
                    text=True,
                    capture_output=True,
                    check=False,
                )
                self.assertEqual(result.returncode, 0, msg=result.stderr)
                self.assertIn("Modbus RTU production conformance", result.stdout)
                self.assertIn("Modbus RTU production composition and pinned endpoint conformance", result.stdout)

    def test_modbus_rtu_gate_fails_closed_for_lifecycle_and_dependency_changes(self) -> None:
        go_mod_base = (
            "module test\n\n"
            "go 1.22\n\n"
            "require (\n"
            "  github.com/Project-Helianthus/helianthus-modbus v0.3.0\n"
            "  github.com/Project-Helianthus/helianthus-modbusreg v0.6.7\n"
            ")\n"
        )
        cases = (
            ("modbus_config.go", "// base\n", "// modified\n"),
            ("cmd/gateway/gateway_cli.go", "// base\n", "// modified\n"),
            ("cmd/gateway/gateway_http_server.go", "// base\n", "// modified\n"),
            ("cmd/gateway/gateway_http_portal_surface.go", "// base\n", "// modified\n"),
            ("cmd/gateway/gateway_http_mcp_surface.go", "// base\n", "// modified\n"),
			("cmd/gateway/gateway_run_setup.go", "// base\n", "// modified\n"),
            ("cmd/gateway/growatt_bms_rs485_runtime.go", "// base\n", "// modified\n"),
            ("cmd/gateway/growatt_managed_driver.go", "// base\n", "// modified\n"),
			("cmd/gateway/growatt_storage_semreg.go", "// base\n", "// modified\n"),
            ("cmd/gateway/m2m_graphql_runtime.go", "// base\n", "// modified\n"),
			("cmd/gateway/m2m_graphql_config.go", "// base\n", "// modified\n"),
			("cmd/gateway/portal_pv_client.go", "// base\n", "// modified\n"),
			("m2mgraphql/handler.go", "// base\n", "// modified\n"),
			("m2mgraphql/client.go", "// base\n", "// modified\n"),
			("portal/handler.go", "// base\n", "// modified\n"),
			("mcp/growatt_storage_semantic.go", "// base\n", "// modified\n"),
            ("cmd/gateway/gateway_run_lifecycle.go", "// base\n", "// modified\n"),
            ("cmd/gateway/gateway_process_shell.go", "// base\n", "// modified\n"),
            ("cmd/gateway/gateway_api_composition.go", "// base\n", "// modified\n"),
            ("cmd/gateway/gateway_lifecycle_observability.go", "// base\n", "// modified\n"),
            ("cmd/gateway/gateway_retained_consumers.go", "// base\n", "// modified\n"),
            ("cmd/gateway/gateway_ebus_generation_owners.go", "// base\n", "// modified\n"),
            ("cmd/gateway/modbus_endpoint_file.go", "// base\n", "// modified\n"),
            ("cmd/gateway/modbus_mcp_provider.go", "// base\n", "// modified\n"),
            ("mcp/growatt_bms_rs485_v202.go", "// base\n", "// modified\n"),
            ("mcp/growatt_bms_rs485_v202_runtime.go", "// base\n", "// modified\n"),
            ("mcp/modbus_v1.go", "// base\n", "// modified\n"),
            ("go.mod", go_mod_base, go_mod_base.replace("v0.3.0", "v0.3.1")),
            ("go.mod", go_mod_base, go_mod_base.replace("v0.6.7", "v0.6.8")),
        )
        for changed_file, base_text, modified_text in cases:
            with self.subTest(changed_file=changed_file):
                repo_path = self._create_temp_repo(changed_file, base_text, modified_text)
                result = subprocess.run(
                    ["bash", "scripts/transport_gate.sh"],
                    cwd=repo_path,
                    env=self._fake_go_env(repo_path, 1),
                    text=True,
                    capture_output=True,
                    check=False,
                )
                self.assertNotEqual(result.returncode, 0)
                self.assertIn("Modbus RTU gateway composition evidence failed", result.stdout)

    def test_modbus_rtu_gate_skips_handler_test_only_change(self) -> None:
        for changed_file in ("m2mgraphql/handler_test.go", "m2mgraphql/client_test.go", "portal/handler_test.go", "cmd/gateway/portal_pv_client_test.go", "cmd/gateway/m2m_graphql_config_test.go", "cmd/gateway/gateway_run_setup_test.go"):
            with self.subTest(changed_file=changed_file):
                repo_path = self._create_temp_repo(
                    changed_file, "package test\n", "package test\n// changed\n"
                )
                result = subprocess.run(
                    ["bash", "scripts/transport_gate.sh"], cwd=repo_path,
                    env=self._script_env(TRANSPORT_GATE_BASE_REF="HEAD"),
                    text=True, capture_output=True, check=False,
                )
                self.assertEqual(result.returncode, 0, msg=result.stderr)
                self.assertIn("transport gate: not triggered.", result.stdout)

    def test_modbus_rtu_gate_fails_closed_for_missing_pinned_endpoint_test(self) -> None:
        repo_path = self._create_temp_repo("cmd/gateway/growatt_bms_rs485_runtime.go")
        result = subprocess.run(
            ["bash", "scripts/transport_gate.sh"],
            cwd=repo_path,
            env=self._fake_go_env(repo_path, 0, "TestRTUProductionFourSequentialReadsRemainBounded"),
            text=True,
            capture_output=True,
            check=False,
        )
        self.assertNotEqual(result.returncode, 0)
        self.assertIn("pinned Modbus RTU endpoint inventory missing or duplicates", result.stdout)

    def test_modbus_rtu_gate_skips_unrelated_go_mod_change(self) -> None:
        base_text = "module test\n\ngo 1.22\n\nrequire example.com/other v1.0.0\n"
        repo_path = self._create_temp_repo("go.mod", base_text, base_text.replace("v1.0.0", "v1.0.1"))
        result = subprocess.run(
            ["bash", "scripts/transport_gate.sh"],
            cwd=repo_path,
            env=self._script_env(TRANSPORT_GATE_BASE_REF="HEAD"),
            text=True,
            capture_output=True,
            check=False,
        )
        self.assertEqual(result.returncode, 0, msg=result.stderr)
        self.assertIn("transport gate: not triggered.", result.stdout)

    def test_transport_gate_fails_for_runtime_control_flow_main_diff(self) -> None:
        repo_path = self._create_temp_repo(
            "cmd/gateway/main.go",
            base_text=(
                "package main\n\nfunc main() {\n"
                "\toverrideSet := admissionPath == TransportAdmissionSourceSelectionCapable && cfg.StartupSource.Source != nil\n"
                "\t_ = overrideSet\n}\n"
            ),
            modified_text="package main\n\nfunc main() {\n\toverrideSet := false\n\t_ = overrideSet\n}\n",
        )
        result = subprocess.run(
            ["bash", "scripts/transport_gate.sh"],
            cwd=repo_path,
            env=self._script_env(TRANSPORT_GATE_BASE_REF="HEAD"),
            text=True,
            capture_output=True,
            check=False,
        )
        self.assertNotEqual(result.returncode, 0)
        self.assertIn("Modbus RTU production conformance", result.stdout)

    def test_generation_owners_trigger_modbus_rtu_gate(self) -> None:
        for rtu_status in (0, 1):
            with self.subTest(rtu_status=rtu_status):
                repo_path = self._create_temp_repo("cmd/gateway/gateway_ebus_generation_owners.go")
                env = self._fake_go_env(repo_path, rtu_status)
                result = subprocess.run(
                    ["bash", "scripts/transport_gate.sh"], cwd=repo_path, env=env,
                    text=True, capture_output=True, check=False,
                )
                if rtu_status == 0:
                    self.assertEqual(result.returncode, 0, msg=result.stderr)
                    self.assertIn("Modbus RTU production conformance", result.stdout)
                else:
                    self.assertNotEqual(result.returncode, 0)
                    self.assertIn("Modbus RTU gateway composition evidence failed", result.stdout)

    def test_transport_gate_fails_for_runtime_call_reorder_main_diff(self) -> None:
        repo_path = self._create_temp_repo(
            "cmd/gateway/main.go",
            base_text=(
                "package main\n\nfunc main() {\n"
                "\tstartHTTPServer()\n"
                "\trunBackgroundFullScan()\n"
                "}\n\n"
                "func startHTTPServer() {}\n"
                "func runBackgroundFullScan() {}\n"
            ),
            modified_text=(
                "package main\n\nfunc main() {\n"
                "\trunBackgroundFullScan()\n"
                "\tstartHTTPServer()\n"
                "}\n\n"
                "func startHTTPServer() {}\n"
                "func runBackgroundFullScan() {}\n"
            ),
        )
        result = subprocess.run(
            ["bash", "scripts/transport_gate.sh"],
            cwd=repo_path,
            env=self._script_env(TRANSPORT_GATE_BASE_REF="HEAD"),
            text=True,
            capture_output=True,
            check=False,
        )
        self.assertNotEqual(result.returncode, 0)
        self.assertIn("Modbus RTU production conformance", result.stdout)

    def test_transport_gate_skips_sas05_public_api_main_diff(self) -> None:
        repo_path = self._create_temp_repo(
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
            ["bash", "scripts/transport_gate.sh"],
            cwd=repo_path,
            env=self._script_env(TRANSPORT_GATE_BASE_REF="HEAD"),
            text=True,
            capture_output=True,
            check=False,
        )
        self.assertEqual(result.returncode, 0, msg=result.stderr)
        self.assertIn("transport gate: not triggered.", result.stdout)

    def test_transport_gate_skips_exact_m9_graphql_wiring_call(self) -> None:
        repo_path = self._create_temp_repo(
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
            ["bash", "scripts/transport_gate.sh"],
            cwd=repo_path,
            env=self._script_env(TRANSPORT_GATE_BASE_REF="HEAD"),
            text=True,
            capture_output=True,
            check=False,
        )
        self.assertEqual(result.returncode, 0, msg=result.stderr)
        self.assertIn("transport gate: not triggered.", result.stdout)

    def test_transport_gate_rejects_nearby_m9_runtime_call(self) -> None:
        repo_path = self._create_temp_repo(
            "cmd/gateway/main.go",
            base_text="package main\n\nfunc main() {\n\tsemanticRuntime.Start(ctx)\n}\n",
            modified_text=(
                "package main\n\nfunc main() {\n"
                "\tportalSemanticProvider := wireEEBusPromotedSemanticGraphQL(ctx, builder, semanticRuntime.Provider(), transport)\n"
                "\tsemanticRuntime.Start(ctx)\n}\n"
            ),
        )
        result = subprocess.run(
            ["bash", "scripts/transport_gate.sh"],
            cwd=repo_path,
            env=self._script_env(TRANSPORT_GATE_BASE_REF="HEAD"),
            text=True,
            capture_output=True,
            check=False,
        )
        self.assertNotEqual(result.returncode, 0)
        self.assertIn("Modbus RTU production conformance", result.stdout)

    def test_transport_gate_skips_non_transport_gateway_observability_file(self) -> None:
        repo_path = self._create_temp_repo("cmd/gateway/bus_observability_provider.go")
        result = subprocess.run(
            ["bash", "scripts/transport_gate.sh"],
            cwd=repo_path,
            env=self._script_env(TRANSPORT_GATE_BASE_REF="HEAD"),
            text=True,
            capture_output=True,
            check=False,
        )
        self.assertEqual(result.returncode, 0, msg=result.stderr)
        self.assertIn("transport gate: not triggered.", result.stdout)

    def test_semreg_prometheus_lifecycle_exemption_requires_the_complete_hunk(self) -> None:
        base = (
            "package main\nfunc runGatewayLifecycle() {\n"
            "\tif busObservability != nil && (cfg.ModbusTCPConfig.Enabled || cfg.ModbusTCPConfig.GrowattBMSRS485.Enabled) {\n"
            "\t\t\treturn semanticPrometheusDomains(modbusAdapter, growattBMSRuntime, cfg.ModbusTCPConfig.Enabled, cfg.ModbusTCPConfig.GrowattBMSRS485.Enabled, cfg.ModbusTCPConfig.GrowattBMSRS485.AssetID, at)\n\t}\n}\n"
        )
        exact = base.replace(
            "\tif busObservability != nil && (cfg.ModbusTCPConfig.Enabled || cfg.ModbusTCPConfig.GrowattBMSRS485.Enabled) {\n\t\t\treturn semanticPrometheusDomains(modbusAdapter, growattBMSRuntime, cfg.ModbusTCPConfig.Enabled, cfg.ModbusTCPConfig.GrowattBMSRS485.Enabled, cfg.ModbusTCPConfig.GrowattBMSRS485.AssetID, at)",
            "\tif busObservability != nil && (cfg.ModbusTCPConfig.Enabled || cfg.ModbusTCPConfig.GrowattBMSRS485.Enabled || cfg.PrometheusEVSEEnabled) {\n\t\t\t// EVSE acquisition remains outside this issue. A future accepted owner\n\t\t\t// may supply the detached generic read seam; nil truthfully reports the\n\t\t\t// configured runtime as unavailable without creating Tesla composition.\n\t\t\treturn semanticPrometheusDomains(modbusAdapter, growattBMSRuntime, nil, cfg.ModbusTCPConfig.Enabled, cfg.ModbusTCPConfig.GrowattBMSRS485.Enabled, cfg.PrometheusEVSEEnabled, cfg.ModbusTCPConfig.GrowattBMSRS485.AssetID, at)",
        )
        for name, modified, expected in (
            ("exact", exact, True),
            ("extra-lock", exact.replace("\t}\n}", "\t\tstore.mu.Lock()\n\t}\n}"), False),
            ("missing-unavailable", exact.replace(" || cfg.PrometheusEVSEEnabled", ""), False),
        ):
            with self.subTest(name=name):
                repo_path = self._create_temp_repo("cmd/gateway/gateway_run_lifecycle.go", base, modified)
                result = subprocess.run(
                    ["bash", "scripts/transport_gate.sh"], cwd=repo_path,
                    env=self._script_env(TRANSPORT_GATE_BASE_REF="HEAD"),
                    text=True, capture_output=True, check=False,
                )
                self.assertEqual(result.returncode == 0, expected, msg=result.stdout + result.stderr)

    def test_semreg_prometheus_cli_exemption_is_one_exact_flag(self) -> None:
        base = "package main\nfunc bindFlags() {}\n"
        exact = base + '\tfs.BoolVar(&cfg.PrometheusEVSEEnabled, "semantic-prometheus-evse-enabled", cfg.PrometheusEVSEEnabled, "append detached EVSE SemReg metrics when an EVSE semantic runtime is configured")\n'
        for name, modified, expected in (
            ("exact", exact, True),
            ("transport-flag", exact.replace("PrometheusEVSEEnabled", "ModbusTCPConfig.Enabled", 1), False),
            ("extra-runtime", exact + "\topenSerial()\n", False),
        ):
            with self.subTest(name=name):
                repo_path = self._create_temp_repo("cmd/gateway/gateway_cli.go", base, modified)
                result = subprocess.run(
                    ["bash", "scripts/transport_gate.sh"], cwd=repo_path,
                    env=self._script_env(TRANSPORT_GATE_BASE_REF="HEAD"),
                    text=True, capture_output=True, check=False,
                )
                self.assertEqual(result.returncode == 0, expected, msg=result.stdout + result.stderr)

    def test_config_only_exemption_rejects_nonstructural_brace_line(self) -> None:
        repo_path = self._create_temp_repo(
            "config.go",
            base_text="package gateway\n",
            modified_text="package gateway\nfunc openM2MGraphQLTransport() { openSerial() }\n",
        )
        result = subprocess.run(
            ["bash", "scripts/transport_gate.sh"],
            cwd=repo_path,
            env=self._script_env(TRANSPORT_GATE_BASE_REF="HEAD"),
            text=True,
            capture_output=True,
            check=False,
        )
        self.assertNotEqual(result.returncode, 0)
        self.assertIn("Modbus RTU production conformance", result.stdout)


if __name__ == "__main__":
    unittest.main()
