import re
import unittest
from pathlib import Path


RUN_SHEET = Path(__file__).with_name("installation-types-run-sheet.md")


class InstallationTypesRunSheetTests(unittest.TestCase):
    def test_withheld_charger_pilot(self):
        introduction = RUN_SHEET.read_text(encoding="utf-8").split("\n## Type A", 1)[0]
        introduction = " ".join(introduction.split())
        self.assertIn("withholds the pilot", introduction)
        self.assertIn("missing mandatory rows", introduction)
        self.assertIn("no charger or phase endpoint and no `ActiveCurrent` read", introduction)
        for row in ("FeatureMap", "PowerMode", "NumberOfMeasurementTypes", "Accuracy"):
            self.assertIn(f"`{row}`", introduction)

    def test_charger_controller_readback_is_blocked(self):
        types = re.split(
            r"^## Type ([A-E]) [^\n]+\n",
            RUN_SHEET.read_text(encoding="utf-8"),
            flags=re.M,
        )
        sections = dict(zip(types[1::2], types[2::2]))
        for installation_type in "BCD":
            with self.subTest(installation_type=installation_type):
                controller = self.section(sections[installation_type], r"[^\n]+ controller")
                evidence = self.section(sections[installation_type], "Kept evidence")
                passed = self.section(sections[installation_type], "Pass")
                self.assertIn("Expect no charger or phase endpoint", controller)
                self.assertIn("no `ActiveCurrent` read", controller)
                self.assertIn("withheld charger pilot", evidence)
                self.assertIn("charger readback remains blocked", passed)
                self.assertIn("INT-13 remains open", passed)

    @staticmethod
    def section(installation, heading):
        body = re.split(rf"^### {heading}$\n", installation, maxsplit=1, flags=re.M)[1]
        body = body.split("\n### ", 1)[0]
        return " ".join(body.split())


if __name__ == "__main__":
    unittest.main()
