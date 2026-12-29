#!/usr/bin/env python3
"""Offline tests of the offline acceptance matrix validator.

Every matrix, page and test file here is synthetic, except the tests that read
the committed matrix and page of this repository.
"""

from __future__ import annotations

import copy
import importlib.util
import json
import os
import pathlib
import subprocess
import sys
import tempfile
import unittest
import unittest.mock

SCRIPT = pathlib.Path(__file__).with_name("offline_acceptance_matrix.py")
REPO_ROOT = SCRIPT.resolve().parents[1]
COMMITTED_MATRIX = REPO_ROOT / "docs" / "testing" / "offline-acceptance-matrix.json"
COMMITTED_PAGE = REPO_ROOT / "docs" / "testing" / "offline-acceptance-matrix.md"
SPEC = importlib.util.spec_from_file_location("offline_acceptance_matrix", SCRIPT)
assert SPEC is not None and SPEC.loader is not None
MATRIX = importlib.util.module_from_spec(SPEC)
SPEC.loader.exec_module(MATRIX)

PREFIX = "offline acceptance matrix: "
GO_TEST = "internal/sample TestComposedSourcePublishesEveryFact"
PY_TEST = "scripts/sample_test.py test_replayed_source_reaches_every_surface"
GO_SOURCE = (
    "package sample\n\nimport \"testing\"\n\n"
    "func TestComposedSourcePublishesEveryFact(t *testing.T) {}\n\n"
    "func (s *suite) TestMethodIsNotATopLevelTest(t *testing.T) {}\n\n"
    "// Not a declaration: func TestOnlyMentionedInAComment(t *testing.T)\n\n"
    "func feedPassiveSymbols(t *testing.T, symbols []byte) {}\n\n"
    "func TestHelperWithoutTestingT(count int) {}\n\n"
    "func Testlowercasesuffix(t *testing.T) {}\n\n"
    "func TestMain(m *testing.M) {}\n\n"
    "/*\nfunc TestGhostInABlockComment(t *testing.T) {}\n*/\n\n"
    "var fixture = `\nfunc TestGhostInARawString(t *testing.T) {}\n/* not a comment opener`\n\n"
    "var opener = \"/*\"\n\n"
    "var tick = '`'\n\n"
    "// a comment holding a backtick ` and a quote \"\n"
    "func TestDeclaredAfterLiteralsAndComments(t *testing.T) {}\n"
)
GO_TEST_AFTER_LITERALS = "internal/sample TestDeclaredAfterLiteralsAndComments"
OUTSIDE_SOURCE = "package outside\n\nimport \"testing\"\n\nfunc TestDeclaredOutsideTheRoot(t *testing.T) {}\n"
GO_PRODUCTION = "package sample\n\nfunc TestOnlyDeclaredInProductionCode() {}\n"
PY_SOURCE = (
    "import unittest\n\n\nclass Sample(unittest.TestCase):\n"
    "    def test_replayed_source_reaches_every_surface(self):\n        pass\n\n"
    "    def replay_fixture(self):\n        pass\n\n"
    "    GHOST = \"\"\"\n    def test_ghost_in_a_string(self):\n    \"\"\"\n\n"
    "    # def test_ghost_in_a_comment(self):\n"
)
# Go test files whose build constraint or file name decides whether the linux release build has them.
GO_CONSTRAINED_FILES = {
    "constrained_linux_test.go":
        "package sample\n\nimport \"testing\"\n\nfunc TestDeclaredInALinuxFile(t *testing.T) {}\n",
    "constrained_tag_test.go":
        "//go:build linux || darwin\n\npackage sample\n\nimport \"testing\"\n\n"
        "func TestDeclaredUnderALinuxConstraint(t *testing.T) {}\n",
    "constrained_darwin_test.go":
        "package sample\n\nimport \"testing\"\n\nfunc TestDeclaredOnlyInADarwinFile(t *testing.T) {}\n",
    "constrained_windows_amd64_test.go":
        "package sample\n\nimport \"testing\"\n\nfunc TestDeclaredOnlyInAWindowsArchFile(t *testing.T) {}\n",
    "constrained_arm64_test.go":
        "package sample\n\nimport \"testing\"\n\nfunc TestDeclaredOnlyInOneArchitectureFile(t *testing.T) {}\n",
    "constrained_not_linux_test.go":
        "// Copyright notice.\n\n//go:build !linux\n\npackage sample\n\nimport \"testing\"\n\n"
        "func TestDeclaredOnlyUnderANotLinuxConstraint(t *testing.T) {}\n",
    "constrained_custom_test.go":
        "//go:build linux && integration\n\npackage sample\n\nimport \"testing\"\n\n"
        "func TestDeclaredOnlyUnderACustomTag(t *testing.T) {}\n",
    "constrained_norace_test.go":
        "//go:build !race\n\npackage sample\n\nimport \"testing\"\n\n"
        "func TestDeclaredOnlyWithoutTheRaceDetector(t *testing.T) {}\n",
    "constrained_legacy_test.go":
        "// +build windows,amd64 plan9\n\npackage sample\n\nimport \"testing\"\n\n"
        "func TestDeclaredOnlyUnderALegacyConstraint(t *testing.T) {}\n",
    "constrained_broken_test.go":
        "//go:build linux ||\n\npackage sample\n\nimport \"testing\"\n\n"
        "func TestDeclaredOnlyUnderAnUnparsableConstraint(t *testing.T) {}\n",
    "double_constraint_test.go":
        "//go:build linux\n//go:build amd64 || arm64 || arm || 386\n\npackage sample\n\nimport \"testing\"\n\n"
        "func TestDeclaredOnlyUnderTwoBuildLines(t *testing.T) {}\n",
    "mismatched_legacy_test.go":
        "//go:build linux\n// +build windows\n\npackage sample\n\nimport \"testing\"\n\n"
        "func TestDeclaredOnlyUnderAMismatchedLegacyLine(t *testing.T) {}\n",
    "matching_legacy_test.go":
        "//go:build linux && (amd64 || arm64 || arm || 386)\n// +build linux\n// +build amd64 arm64 arm 386\n\n"
        "package sample\n\nimport \"testing\"\n\nfunc TestDeclaredUnderAMatchingLegacyLine(t *testing.T) {}\n",
    "feature_default_test.go":
        "//go:build !amd64 || amd64.v1\n\npackage sample\n\nimport \"testing\"\n\n"
        "func TestDeclaredUnderTheDefaultAmd64FeatureLevel(t *testing.T) {}\n",
    "feature_levels_test.go":
        "//go:build (amd64 && amd64.v1) || (arm64 && arm64.v8.0) || (arm && arm.5 && arm.6) || (386 && 386.sse2)"
        "\n\npackage sample\n\nimport \"testing\"\n\nfunc TestDeclaredUnderEachReleaseFeatureLevel(t *testing.T) {}\n",
    "feature_amd64_v2_test.go":
        "//go:build !amd64 || amd64.v2\n\npackage sample\n\nimport \"testing\"\n\n"
        "func TestDeclaredOnlyAboveTheDefaultAmd64FeatureLevel(t *testing.T) {}\n",
    "feature_arm_7_test.go":
        "//go:build !arm || arm.7\n\npackage sample\n\nimport \"testing\"\n\n"
        "func TestDeclaredOnlyForTheArmV7FeatureLevel(t *testing.T) {}\n",
    "feature_386_387_test.go":
        "//go:build !386 || 386.387\n\npackage sample\n\nimport \"testing\"\n\n"
        "func TestDeclaredOnlyForThe386X87FeatureLevel(t *testing.T) {}\n",
    "misplaced_plus_build_test.go":
        "// +build linux\npackage sample\n\nimport \"testing\"\n\n"
        "func TestDeclaredOnlyUnderAMisplacedPlusBuildLine(t *testing.T) {}\n",
    "misplaced_after_go_build_test.go":
        "//go:build linux\n// +build linux\npackage sample\n\nimport \"testing\"\n\n"
        "func TestDeclaredOnlyUnderAPlusBuildLineAgainstThePackageClause(t *testing.T) {}\n",
    "separated_plus_build_test.go":
        "// +build linux\n\n// Package comment.\npackage sample\n\nimport \"testing\"\n\n"
        "func TestDeclaredUnderAPlusBuildLineFollowedByABlankLine(t *testing.T) {}\n",
    "_ignored_test.go":
        "package sample\n\nimport \"testing\"\n\nfunc TestDeclaredOnlyInAnIgnoredFile(t *testing.T) {}\n",
}
# Python test functions the runner does or does not collect.
PY_COLLECTION_SOURCE = (
    "import unittest\nimport unittest as ut\nfrom unittest import TestCase as Case\n"
    "from collections import OrderedDict as TestCase\n\n\n"
    "def test_module_level_function_is_collected():\n    pass\n\n\n"
    "class ModuleAlias(ut.TestCase):\n    def test_method_of_a_module_alias_test_case(self):\n        pass\n\n\n"
    "class NameAlias(Case):\n    def test_method_of_a_name_alias_test_case(self):\n        pass\n\n\n"
    "class Shadowed(TestCase):\n    def test_method_of_a_class_whose_base_only_shares_the_name(self):\n"
    "        pass\n\n\n"
    "class TestPlainClass:\n    def test_method_of_a_test_named_class(self):\n        pass\n\n\n"
    "class Base(unittest.TestCase):\n    pass\n\n\n"
    "class Derived(Base):\n    def test_method_of_an_indirect_test_case(self):\n        pass\n\n\n"
    "def helper():\n    def test_nested_in_a_function():\n        pass\n    return test_nested_in_a_function\n\n\n"
    "class Helper:\n    def test_method_of_an_uncollected_class(self):\n        pass\n\n\n"
    "class TestWithInit:\n    def __init__(self):\n        pass\n\n"
    "    def test_method_of_a_class_with_init(self):\n        pass\n\n\n"
    "class TestWithNew:\n    def __new__(cls):\n        return super().__new__(cls)\n\n"
    "    def test_method_of_a_class_with_new(self):\n        pass\n\n\n"
    "class Constructed:\n    def __init__(self):\n        pass\n\n\n"
    "class TestInheritingInit(Constructed):\n    def test_method_of_a_class_inheriting_init(self):\n        pass\n\n\n"
    "class Allocated:\n    def __new__(cls):\n        return super().__new__(cls)\n\n\n"
    "class TestInheritingNew(Allocated):\n    def test_method_of_a_class_inheriting_new(self):\n        pass\n\n\n"
    "class Plain:\n    pass\n\n\n"
    "class TestWithAPlainBase(Plain):\n    def test_method_of_a_test_class_with_a_plain_base(self):\n        pass\n\n\n"
    "class TestOptedOut:\n    __test__ = False\n\n    def test_method_of_an_opted_out_class(self):\n        pass\n\n\n"
    "class OptedOutCase(unittest.TestCase):\n    __test__ = False\n\n"
    "    def test_method_of_an_opted_out_test_case(self):\n        pass\n\n\n"
    "class OptedOutBase:\n    __test__ = False\n\n\n"
    "class TestInheritingOptOut(OptedOutBase):\n    def test_method_of_a_class_inheriting_an_opt_out(self):\n"
    "        pass\n\n\n"
    "class TestOptedBackIn(OptedOutBase):\n    __test__ = True\n\n"
    "    def test_method_of_a_class_opting_back_in(self):\n        pass\n\n\n"
    "class Outer(unittest.TestCase):\n    class Inner:\n        def test_method_of_a_nested_class(self):\n"
    "            pass\n\n"
    "    def test_outer(self):\n        def test_nested_in_a_method():\n            pass\n"
)


def cell(state="not_run", test=None, reason=None, issue=None):
    return {"state": state, "test": test, "reason": reason, "issue": issue}


def members(prefix, count, release=None):
    entries = []
    for index in range(count):
        entry = {"id": f"{prefix}_{index}", "title": f"Synthetic {prefix} {index}"}
        if release is not None:
            entry["release"] = release
        entries.append(entry)
    return entries


def synthetic_matrix(family_count=2):
    families = members("family", family_count, release="in_0_7")
    surfaces = members("surface", 2)
    graph_rows = members("graph_row", 2)
    graph_negatives = members("negative", 2)
    conditions = members("condition", 2)

    def grid(columns):
        return {f["id"]: {c["id"]: cell() for c in columns} for f in families}

    return {
        "format": "helianthus-offline-acceptance-matrix/1",
        "note": "Synthetic matrix.",
        "families": families,
        "surfaces": surfaces,
        "graph_rows": graph_rows,
        "graph_negatives": graph_negatives,
        "conditions": conditions,
        "cells": {
            "family_surface": grid(surfaces),
            "family_graph": grid(graph_rows),
            "family_condition": grid(conditions),
            "graph_negative": {n["id"]: cell() for n in graph_negatives},
        },
    }


def every_cell(document):
    cells = document["cells"]
    for axis in ("family_surface", "family_graph", "family_condition"):
        for row in cells[axis].values():
            yield from row.values()
    yield from cells["graph_negative"].values()


def filled_matrix():
    document = synthetic_matrix()
    for item in every_cell(document):
        item.update(cell("pass", test=GO_TEST))
    return document


class SyntheticRepository:
    """A temporary repository root holding one Go test package and one Python test script."""

    def __init__(self, case):
        holder = tempfile.TemporaryDirectory()
        case.addCleanup(holder.cleanup)
        self.root = pathlib.Path(holder.name) / "repository"
        outside = pathlib.Path(holder.name) / "outside"
        outside.mkdir()
        (outside / "outside_test.go").write_text(OUTSIDE_SOURCE, encoding="utf-8")
        package = self.root / "internal" / "sample"
        package.mkdir(parents=True)
        (package / "sample_test.go").write_text(GO_SOURCE, encoding="utf-8")
        (package / "sample.go").write_text(GO_PRODUCTION, encoding="utf-8")
        for name, source in GO_CONSTRAINED_FILES.items():
            (package / name).write_text(source, encoding="utf-8")
        (self.root / "go.mod").write_text("module example.com/sample\n\ngo 1.22.0\n", encoding="utf-8")
        (self.root / "scripts").mkdir()
        (self.root / "scripts" / "sample_test.py").write_text(PY_SOURCE, encoding="utf-8")
        (self.root / "scripts" / "collection_test.py").write_text(PY_COLLECTION_SOURCE, encoding="utf-8")
        self.matrix = self.root / "matrix.json"
        self.page = self.root / "page.md"

    def write(self, document, page_tables=None):
        self.matrix.write_text(json.dumps(document, indent=2) + "\n", encoding="utf-8")
        tables = MATRIX.render(document) if page_tables is None else page_tables
        self.page.write_text(
            "# Synthetic page\n\n" + MATRIX.BEGIN + "\n\n" + tables + "\n" + MATRIX.END + "\n",
            encoding="utf-8",
        )

    def run(self, *arguments):
        env = dict(os.environ)
        env.pop("PYTHONPATH", None)
        page = ["--page", str(self.page)] if arguments[0] == "check" else []
        return subprocess.run(
            [sys.executable, str(SCRIPT), *arguments, "--root", str(self.root),
             "--matrix", str(self.matrix), *page],
            check=False, capture_output=True, text=True, env=env, timeout=60,
        )


class OfflineAcceptanceMatrixTests(unittest.TestCase):
    def setUp(self):
        self.repo = SyntheticRepository(self)

    def errors(self, document):
        return MATRIX.validate(document, self.repo.root)

    def assert_refused(self, document, fragment):
        errors = self.errors(document)
        self.assertTrue(any(fragment in error for error in errors), f"{fragment!r} not in {errors}")

    def test_valid_matrix_with_every_state_is_accepted(self):
        document = synthetic_matrix()
        surface = document["cells"]["family_surface"]["family_0"]
        surface["surface_0"] = cell("pass", test=GO_TEST)
        surface["surface_1"] = cell("pass", test=PY_TEST)
        document["cells"]["family_graph"]["family_1"]["graph_row_0"] = cell(
            "not_applicable", reason="The family publishes no relation.")
        document["cells"]["graph_negative"]["negative_1"] = cell(
            "not_in_0_7", reason="Publication is withheld by its contract.", issue="helianthus-sample#7")
        self.assertEqual(self.errors(document), [])
        self.repo.write(document)
        result = self.repo.run("check")
        self.assertEqual(result.returncode, 0, result.stderr)
        self.assertTrue(result.stdout.startswith(PREFIX), result.stdout)

    def test_axis_member_without_cell_is_refused(self):
        cases = {
            "family_surface family_1 x surface_0 has no cell":
                lambda cells: cells["family_surface"]["family_1"].pop("surface_0"),
            "family_graph family_0 x graph_row_1 has no cell":
                lambda cells: cells["family_graph"]["family_0"].pop("graph_row_1"),
            "family_condition family_1 x condition_0 has no cell":
                lambda cells: cells["family_condition"].pop("family_1"),
            "graph_negative negative_0 has no cell":
                lambda cells: cells["graph_negative"].pop("negative_0"),
        }
        for message, mutate in cases.items():
            with self.subTest(message=message):
                document = synthetic_matrix()
                mutate(document["cells"])
                self.assert_refused(document, message)

    def test_cell_naming_unknown_member_is_refused(self):
        cases = {
            "family_surface family_9 names an unknown member":
                lambda cells: cells["family_surface"].setdefault("family_9", {}),
            "family_graph family_0 x graph_row_9 names an unknown member":
                lambda cells: cells["family_graph"]["family_0"].setdefault("graph_row_9", cell()),
            "family_condition family_1 x condition_9 names an unknown member":
                lambda cells: cells["family_condition"]["family_1"].setdefault("condition_9", cell()),
            "graph_negative negative_9 names an unknown member":
                lambda cells: cells["graph_negative"].setdefault("negative_9", cell()),
            "cells.surface_graph is not an axis":
                lambda cells: cells.setdefault("surface_graph", {}),
        }
        for message, mutate in cases.items():
            with self.subTest(message=message):
                document = synthetic_matrix()
                mutate(document["cells"])
                self.assert_refused(document, message)

    def test_duplicate_cell_is_refused(self):
        text = json.dumps(synthetic_matrix(), indent=2)
        duplicated = text.replace(
            '"negative_0": {', '"negative_0": ' + json.dumps(cell()) + ',\n    "negative_0": {', 1)
        self.assertNotEqual(text, duplicated)
        self.repo.matrix.write_text(duplicated, encoding="utf-8")
        with self.assertRaisesRegex(MATRIX.MatrixError, "duplicate key 'negative_0'"):
            MATRIX.load(self.repo.matrix)
        result = self.repo.run("check")
        self.assertEqual(result.returncode, 1)
        self.assertIn(PREFIX + "duplicate key 'negative_0'", result.stderr)

    def test_duplicate_axis_member_is_refused(self):
        document = synthetic_matrix()
        document["surfaces"].append(copy.deepcopy(document["surfaces"][0]))
        self.assert_refused(document, "surfaces surface_0 is declared twice")

    def test_pass_without_test_is_refused(self):
        for test in (None, "", "   "):
            with self.subTest(test=test):
                document = synthetic_matrix()
                document["cells"]["family_surface"]["family_0"]["surface_1"] = cell("pass", test=test)
                self.assert_refused(document, "family_surface family_0 x surface_1")

    def test_pass_naming_missing_test_is_refused(self):
        cases = (
            "internal/absent TestComposedSourcePublishesEveryFact",
            "internal/sample TestComposedSourcePublishes",
            "internal/sample TestOnlyDeclaredInProductionCode",
            "internal/sample TestMethodIsNotATopLevelTest",
            "internal/sample TestOnlyMentionedInAComment",
            "scripts/absent_test.py test_replayed_source_reaches_every_surface",
            "scripts/sample_test.py test_replayed_source",
            "TestComposedSourcePublishesEveryFact",
            "internal/sample TestComposedSourcePublishesEveryFact extra",
            "../outside TestDeclaredOutsideTheRoot",
            "internal/../../outside TestDeclaredOutsideTheRoot",
            "/internal/sample TestComposedSourcePublishesEveryFact",
            "internal/sample Test(.*)",
            "internal/sample feedPassiveSymbols",
            "internal/sample TestHelperWithoutTestingT",
            "internal/sample Testlowercasesuffix",
            "internal/sample TestMain",
            "scripts/sample_test.py replay_fixture",
            "internal/sample TestGhostInABlockComment",
            "internal/sample TestGhostInARawString",
            "scripts/sample_test.py test_ghost_in_a_string",
            "scripts/sample_test.py test_ghost_in_a_comment",
        )
        for test in cases:
            with self.subTest(test=test):
                document = synthetic_matrix()
                document["cells"]["family_condition"]["family_1"]["condition_1"] = cell("pass", test=test)
                self.assert_refused(document, "family_condition family_1 x condition_1")

    def test_declaration_after_literals_and_comments_is_found(self):
        self.assertIsNone(MATRIX.missing_test(self.repo.root, GO_TEST_AFTER_LITERALS))
        self.assertIsNone(MATRIX.missing_test(self.repo.root, PY_TEST))

    def test_go_test_in_a_file_the_linux_release_build_includes_is_found(self):
        for test in ("internal/sample TestDeclaredInALinuxFile",
                     "internal/sample TestDeclaredUnderALinuxConstraint",
                     "internal/sample TestDeclaredUnderAMatchingLegacyLine",
                     "internal/sample TestDeclaredUnderTheDefaultAmd64FeatureLevel",
                     "internal/sample TestDeclaredUnderEachReleaseFeatureLevel",
                     "internal/sample TestDeclaredUnderAPlusBuildLineFollowedByABlankLine"):
            with self.subTest(test=test):
                self.assertIsNone(MATRIX.missing_test(self.repo.root, test))

    def test_go_test_only_in_a_file_the_linux_release_build_excludes_is_refused(self):
        for function in ("TestDeclaredOnlyInADarwinFile", "TestDeclaredOnlyInAWindowsArchFile",
                         "TestDeclaredOnlyInOneArchitectureFile", "TestDeclaredOnlyUnderANotLinuxConstraint",
                         "TestDeclaredOnlyUnderACustomTag", "TestDeclaredOnlyWithoutTheRaceDetector",
                         "TestDeclaredOnlyUnderALegacyConstraint",
                         "TestDeclaredOnlyUnderAnUnparsableConstraint", "TestDeclaredOnlyInAnIgnoredFile",
                         "TestDeclaredOnlyUnderTwoBuildLines", "TestDeclaredOnlyUnderAMismatchedLegacyLine",
                         "TestDeclaredOnlyAboveTheDefaultAmd64FeatureLevel",
                         "TestDeclaredOnlyForTheArmV7FeatureLevel", "TestDeclaredOnlyForThe386X87FeatureLevel",
                         "TestDeclaredOnlyUnderAMisplacedPlusBuildLine",
                         "TestDeclaredOnlyUnderAPlusBuildLineAgainstThePackageClause"):
            with self.subTest(function=function):
                problem = MATRIX.missing_test(self.repo.root, f"internal/sample {function}")
                self.assertIsNotNone(problem)
                self.assertIn("excluded from the linux release build", problem)
                document = synthetic_matrix()
                document["cells"]["family_surface"]["family_1"]["surface_0"] = cell(
                    "pass", test=f"internal/sample {function}")
                self.assert_refused(document, "family_surface family_1 x surface_0")

    def test_python_test_the_runner_collects_is_found(self):
        for function in ("test_module_level_function_is_collected", "test_method_of_a_test_named_class",
                         "test_method_of_an_indirect_test_case", "test_outer",
                         "test_method_of_a_module_alias_test_case", "test_method_of_a_name_alias_test_case",
                         "test_method_of_a_test_class_with_a_plain_base", "test_method_of_a_class_opting_back_in"):
            with self.subTest(function=function):
                self.assertIsNone(MATRIX.missing_test(self.repo.root, f"scripts/collection_test.py {function}"))

    def test_python_test_the_runner_does_not_collect_is_refused(self):
        for function in ("test_nested_in_a_function", "test_method_of_an_uncollected_class",
                         "test_method_of_a_class_with_init", "test_method_of_a_class_with_new",
                         "test_method_of_a_nested_class",
                         "test_method_of_a_class_whose_base_only_shares_the_name",
                         "test_nested_in_a_method", "test_method_of_a_class_inheriting_init",
                         "test_method_of_a_class_inheriting_new", "test_method_of_an_opted_out_class",
                         "test_method_of_an_opted_out_test_case", "test_method_of_a_class_inheriting_an_opt_out"):
            with self.subTest(function=function):
                problem = MATRIX.missing_test(self.repo.root, f"scripts/collection_test.py {function}")
                self.assertIsNotNone(problem)
                self.assertIn("that the test runner collects", problem)
                document = synthetic_matrix()
                document["cells"]["family_condition"]["family_0"]["condition_0"] = cell(
                    "pass", test=f"scripts/collection_test.py {function}")
                self.assert_refused(document, "family_condition family_0 x condition_0")

    def test_reasoned_state_without_one_line_reason_is_refused(self):
        for state in ("not_applicable", "not_in_0_7"):
            for reason in (None, "", "  ", "first line\nsecond line"):
                with self.subTest(state=state, reason=reason):
                    document = synthetic_matrix()
                    document["cells"]["graph_negative"]["negative_1"] = cell(
                        state, reason=reason, issue="helianthus-sample#7")
                    self.assert_refused(document, "graph_negative negative_1")

    def test_not_in_release_without_owner_issue_is_refused(self):
        for issue in (None, "#7", "helianthus-sample#", "helianthus-sample#0", "Helianthus Sample#7", "7"):
            with self.subTest(issue=issue):
                document = synthetic_matrix()
                document["cells"]["family_graph"]["family_0"]["graph_row_0"] = cell(
                    "not_in_0_7", reason="Outside the release.", issue=issue)
                self.assert_refused(document, "family_graph family_0 x graph_row_0")

    def test_unknown_state_or_cell_key_is_refused(self):
        document = synthetic_matrix()
        document["cells"]["family_surface"]["family_0"]["surface_0"] = cell("passed")
        self.assert_refused(document, "family_surface family_0 x surface_0 has unknown state 'passed'")
        document = synthetic_matrix()
        document["cells"]["family_surface"]["family_0"]["surface_0"]["owner"] = "someone"
        self.assert_refused(document, "family_surface family_0 x surface_0 must be an object")

    def test_require_complete_fails_on_one_not_run_cell(self):
        document = filled_matrix()
        document["cells"]["family_condition"]["family_1"]["condition_0"] = cell()
        self.repo.write(document)
        self.assertEqual(self.repo.run("check").returncode, 0)
        result = self.repo.run("check", "--require-complete")
        self.assertEqual(result.returncode, 1)
        self.assertIn(
            PREFIX + "incomplete: 1 cells not_run (family_surface 0, family_graph 0, "
            "family_condition 1, graph_negative 0)", result.stderr)
        document["cells"]["family_condition"]["family_1"]["condition_0"] = cell(
            "not_applicable", reason="The condition cannot occur for this family.")
        self.repo.write(document)
        result = self.repo.run("check", "--require-complete")
        self.assertEqual(result.returncode, 0, result.stderr)

    def test_page_tables_that_differ_from_the_rendered_tables_are_refused(self):
        document = synthetic_matrix()
        self.repo.write(document, page_tables=MATRIX.render(document).replace("not_run", "pass", 1))
        result = self.repo.run("check")
        self.assertEqual(result.returncode, 1)
        self.assertIn(PREFIX + "the generated tables of", result.stderr)

    def test_every_message_carries_the_prefix(self):
        document = synthetic_matrix()
        document["cells"]["graph_negative"].pop("negative_0")
        document["cells"]["family_surface"]["family_0"]["surface_0"] = cell("pass", test="absent TestNothing")
        self.repo.write(document, page_tables="")
        result = self.repo.run("check")
        self.assertEqual(result.returncode, 1)
        lines = result.stderr.splitlines()
        self.assertGreaterEqual(len(lines), 2)
        for line in lines:
            self.assertTrue(line.startswith(PREFIX), line)

    def test_render_prints_the_generated_tables(self):
        document = synthetic_matrix()
        self.repo.write(document)
        result = self.repo.run("render")
        self.assertEqual(result.returncode, 0, result.stderr)
        self.assertEqual(result.stdout, MATRIX.render(document))


# A package and a script whose tests many cells name. Every Go file holds a comment or a string that
# looks like a declaration, one declaration is excluded by its file name, one file is not UTF-8.
COUNTED_GO_FILES = {
    "alpha_test.go": "package counted\n\n// func TestGhost(t *testing.T)\nfunc TestAlpha(t *testing.T) {}\n",
    "beta_test.go": "package counted\n\nvar s = `\nfunc TestGhost(t *testing.T) {}\n`\n\n"
                    "func TestBeta(t *testing.T) {}\n",
    "gamma_test.go": "package counted\n\n/*\nfunc TestGhost(t *testing.T) {}\n*/\nfunc TestGamma(t *testing.T) {}\n",
    "delta_darwin_test.go": "package counted\n\nfunc TestDarwinOnly(t *testing.T) {}\n",
}
COUNTED_PY_SOURCES = {
    "counted_test.py": "def test_delta():\n    pass\n",
    "invalid_test.py": "def test_delta(:\n",
}


class DiscoveryWorkTests(unittest.TestCase):
    """One validation examines each source once, however many cells name its tests."""

    def setUp(self):
        self.repo = SyntheticRepository(self)
        self.package = self.repo.root / "internal" / "counted"
        self.package.mkdir()
        for name, source in COUNTED_GO_FILES.items():
            (self.package / name).write_text(source, encoding="utf-8")
        (self.package / "invalid_test.go").write_bytes(b"\xff\nfunc TestInvalid(t *testing.T) {}\n")
        self.other = self.repo.root / "internal" / "other"
        self.other.mkdir()
        (self.other / "other_test.go").write_text(
            "package other\n\nfunc TestOther(t *testing.T) {}\n", encoding="utf-8")
        for name, source in COUNTED_PY_SOURCES.items():
            (self.repo.root / "scripts" / name).write_text(source, encoding="utf-8")

    def validate_counting(self, tests):
        """Name the tests in turn in every cell; return the cells' problems and the work done."""
        document = synthetic_matrix(family_count=4)
        cells = list(every_cell(document))
        self.assertGreaterEqual(len(cells), 2 * len(tests))
        for index, item in enumerate(cells):
            item.update(cell("pass", test=tests[index % len(tests)]))
        real_read, real_glob, reads, globs = MATRIX._read, pathlib.Path.glob, [], []

        def read(path):
            reads.append(path.relative_to(self.repo.root).as_posix())
            return real_read(path)

        def glob(path, pattern):
            globs.append(path)
            return real_glob(path, pattern)

        with unittest.mock.patch.object(MATRIX, "_read", read), \
                unittest.mock.patch.object(pathlib.Path, "glob", glob), \
                unittest.mock.patch.object(MATRIX, "go_code", wraps=MATRIX.go_code) as normalized, \
                unittest.mock.patch.object(MATRIX, "_collected_classes",
                                           wraps=MATRIX._collected_classes) as parsed:
            errors = MATRIX.validate(document, self.repo.root)
        labels = [label for found in MATRIX.axis_states(document).values() for label, _ in found]
        problems = dict(error.rsplit(" names ", 1) for error in errors)
        # Diagnostics come one per refused cell, in declaration order.
        self.assertEqual([error.rsplit(" names ", 1)[0] for error in errors],
                         [label for label in labels if label in problems])
        outcomes = {}
        for index, label in enumerate(labels):
            outcomes.setdefault(tests[index % len(tests)], set()).add(problems.get(label))
        return outcomes, {"reads": reads, "globs": globs, "normalized": normalized.call_count,
                          "parsed": parsed.call_count}

    def assert_outcomes(self, outcomes, expected):
        self.assertEqual(set(outcomes), set(expected))
        for test, fragment in expected.items():
            with self.subTest(test=test):
                self.assertEqual(len(outcomes[test]), 1, outcomes[test])
                problem = next(iter(outcomes[test]))
                if fragment is None:
                    self.assertIsNone(problem)
                else:
                    self.assertIn(fragment, problem or "")

    def test_work_scales_with_files_and_a_later_validation_sees_edits(self):
        tests = [f"internal/counted {name}" for name in
                 ("TestAlpha", "TestBeta", "TestGamma", "TestGhost", "TestDarwinOnly", "TestInvalid")]
        tests += ["scripts/counted_test.py test_delta", "scripts/counted_test.py test_epsilon",
                  "scripts/invalid_test.py test_delta", "internal/other TestOther", "internal/other TestAlpha"]
        excluded, undeclared = "excluded from the linux release build", "declares func"
        uncollected = "that the test runner collects"
        outcomes, work = self.validate_counting(tests)
        self.assert_outcomes(outcomes, dict(zip(tests, (
            None, None, None, undeclared, excluded, undeclared, None, uncollected, uncollected, None, undeclared))))
        self.assertEqual(work["globs"], [self.package, self.other])
        self.assertEqual(work["normalized"], 5)  # the readable Go files of both packages
        self.assertEqual(work["parsed"], 1)  # the script that parses
        # Each Go file is read for its declarations, each declaring file once more for its header.
        expected_reads = {f"internal/counted/{name}": 2 for name in COUNTED_GO_FILES}
        expected_reads.update({"internal/counted/invalid_test.go": 1, "internal/other/other_test.go": 2, "go.mod": 1,
                               "scripts/counted_test.py": 1, "scripts/invalid_test.py": 1})
        self.assertEqual({path: work["reads"].count(path) for path in work["reads"]}, expected_reads)

        # A new file, a removed declaration, a new build constraint and an edited script.
        (self.package / "epsilon_test.go").write_text(
            "package counted\n\nfunc TestGhost(t *testing.T) {}\n", encoding="utf-8")
        (self.package / "alpha_test.go").write_text("package counted\n", encoding="utf-8")
        (self.package / "beta_test.go").write_text(
            "//go:build !linux\n\n" + COUNTED_GO_FILES["beta_test.go"], encoding="utf-8")
        (self.repo.root / "scripts" / "counted_test.py").write_text(
            "def test_epsilon():\n    pass\n", encoding="utf-8")
        outcomes, work = self.validate_counting(tests)
        self.assert_outcomes(outcomes, dict(zip(tests, (
            undeclared, excluded, None, None, excluded, undeclared, uncollected, None, uncollected, None, undeclared))))
        self.assertEqual(work["normalized"], 6)

    def test_a_later_validation_sees_the_go_directive_edited(self):
        (self.package / "release_tag_test.go").write_text(
            "//go:build go1.23\n\npackage counted\n\nfunc TestReleaseTag(t *testing.T) {}\n", encoding="utf-8")
        tests = ["internal/counted TestReleaseTag"]
        outcomes, _ = self.validate_counting(tests)
        self.assert_outcomes(outcomes, {tests[0]: "excluded from the linux release build"})
        (self.repo.root / "go.mod").write_text("module example.com/sample\n\ngo 1.23.0\n", encoding="utf-8")
        outcomes, _ = self.validate_counting(tests)
        self.assert_outcomes(outcomes, {tests[0]: None})


class CommittedMatrixTests(unittest.TestCase):
    def test_committed_matrix_has_a_row_per_composed_growatt_can_family(self):
        document = MATRIX.load(COMMITTED_MATRIX)
        families = {member["id"] for member in document["families"]}
        for family in ("growatt_bms_can", "growatt_bms_pcs_can", "growatt_bms_link_can"):
            self.assertIn(family, families)
            for axis in ("family_surface", "family_graph", "family_condition"):
                self.assertIn(family, document["cells"][axis])

    def test_committed_matrix_tracks_every_output_binding_surface(self):
        document = MATRIX.load(COMMITTED_MATRIX)
        surfaces = {member["id"] for member in document["surfaces"]}
        outputs = {surface for surface in surfaces if surface.endswith("_output")}
        self.assertEqual(len(outputs), 2)
        self.assertIn("matter_output", outputs)
        for surface in outputs:
            for family in document["families"]:
                self.assertIn(surface, document["cells"]["family_surface"][family["id"]])

    def test_committed_matrix_is_valid(self):
        document = MATRIX.load(COMMITTED_MATRIX)
        self.assertEqual(MATRIX.validate(document, REPO_ROOT), [])

    def test_huawei_gateway_families_are_tracked_separately(self):
        document = MATRIX.load(COMMITTED_MATRIX)
        ids = [family["id"] for family in document["families"]]
        self.assertIn("huawei_smartlogger", ids)
        self.assertIn("huawei_sdongle", ids)
        self.assertNotIn("huawei_logger_dongle", ids)
        for table in ("family_surface", "family_graph", "family_condition"):
            self.assertIn("huawei_smartlogger", document["cells"][table])
            self.assertIn("huawei_sdongle", document["cells"][table])

    def test_rendered_tables_equal_the_committed_page(self):
        document = MATRIX.load(COMMITTED_MATRIX)
        section = MATRIX.generated_section(COMMITTED_PAGE.read_text(encoding="utf-8"))
        self.assertIsNotNone(section)
        self.assertEqual(section.strip("\n"), MATRIX.render(document).strip("\n"))

    def test_committed_check_passes_and_complete_check_counts_the_open_cells(self):
        env = dict(os.environ)
        env.pop("PYTHONPATH", None)
        result = subprocess.run([sys.executable, str(SCRIPT), "check"], check=False,
                                capture_output=True, text=True, env=env, timeout=60)
        self.assertEqual(result.returncode, 0, result.stderr)
        complete = subprocess.run([sys.executable, str(SCRIPT), "check", "--require-complete"],
                                  check=False, capture_output=True, text=True, env=env, timeout=60)
        self.assertEqual(complete.returncode, 1)
        self.assertIn(PREFIX + "incomplete: ", complete.stderr)


if __name__ == "__main__":
    unittest.main()
