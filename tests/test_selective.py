from pathlib import Path
import tempfile
import unittest

from benchmark import compare
from payrecon.engine import run_pipeline
from payrecon.fixtures import LATER, START, make_sources


class SelectiveRecovery(unittest.TestCase):
    def test_recovery_includes_missing_expected_ids(self):
        rows = list(compare(1000))
        self.assertEqual([r[2] for r in rows], [1000,100,5,0,4])

    def test_unbounded_missing_supplement_forces_full_rebuild(self):
        with tempfile.TemporaryDirectory() as d:
            root = Path(d) / "case"
            make_sources(root, 1000)
            run_pipeline(root, START)
            (root / "inbox" / "late.csv").unlink()
            result = run_pipeline(root, LATER, False)
            self.assertEqual(result["mode"], "full")
            self.assertGreater(result["summary"]["SOURCE_GAP"], 900)
            fixed = run_pipeline(root, LATER)
            self.assertEqual(fixed["mode"], "full")
            self.assertEqual(fixed["summary"]["MATCHED"], 962)
            self.assertEqual(run_pipeline(root, LATER)["evaluated"], 0)
