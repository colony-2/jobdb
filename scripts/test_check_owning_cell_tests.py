import importlib.util
import io
import json
from pathlib import Path
import unittest


spec = importlib.util.spec_from_file_location("checker", Path(__file__).with_name("check-owning-cell-tests.py"))
checker = importlib.util.module_from_spec(spec)
spec.loader.exec_module(checker)


class OwningCellEventsTest(unittest.TestCase):
    package = "example.com/consumer"
    name = "TestConfig/handle/cell/replace"

    def events(self):
        return [
            {"Package": self.package, "Action": "start"},
            *({"Package": self.package, "Test": name, "Action": action}
              for name in ("TestConfig", self.name) for action in ("run", "pass")),
            {"Package": self.package, "Action": "pass"},
        ]

    def check(self, events):
        checker.check(io.StringIO("\n".join(map(json.dumps, events))), self.package, {self.name})

    def test_exact_package_top_level_and_leaf_events(self):
        self.check(self.events())

    def test_empty_missing_wrong_package_skipped_failed_or_duplicate_rejected(self):
        for rejection in ("empty", "missing_run", "missing_pass", "wrong_package", "skip", "fail", "duplicate"):
            with self.subTest(rejection=rejection):
                events = self.events()
                if rejection == "empty":
                    events.clear()
                elif rejection == "missing_run":
                    del events[3]
                elif rejection == "missing_pass":
                    del events[4]
                elif rejection == "wrong_package":
                    events[4]["Package"] = "example.com/wrong"
                elif rejection in ("skip", "fail"):
                    events[4]["Action"] = rejection
                else:
                    events.append(events[4])
                with self.assertRaises(ValueError):
                    self.check(events)
