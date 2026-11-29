import argparse
import contextlib
import importlib.util
import io
import json
from pathlib import Path
import subprocess
import tempfile
import unittest
from unittest.mock import patch


SCRIPT = Path(__file__).resolve().parents[1] / "pg18-regress" / "pg_regress_compat.py"
SPEC = importlib.util.spec_from_file_location("pg_regress_compat", SCRIPT)
replay = importlib.util.module_from_spec(SPEC)
SPEC.loader.exec_module(replay)


class ReplayEvidenceTests(unittest.TestCase):
    def test_comparison_preserves_alternative_and_failed_output_evidence(self):
        with tempfile.TemporaryDirectory() as directory:
            root = Path(directory)
            expected = root / "expected"
            expected.mkdir()
            (expected / "fixture.out").write_text("first\n----row\n")
            (expected / "fixture_1.out").write_text("other\n")
            result = root / "result.out"
            self.assertEqual(replay.compare(root, "fixture", result, root),
                             ("no-result", None, 0, 0))
            result.write_text("other\n")
            self.assertEqual(replay.compare(root, "fixture", result, root),
                             ("pass", "fixture_1.out", 0, 0))
            result.write_text("first\n+++row\n")
            self.assertEqual(replay.compare(root, "fixture", result, root),
                             ("fail", "fixture.out", 1, 2))
            self.assertTrue((root / "fixture.diff").is_file())

    def test_diff_failure_cannot_be_ranked_as_a_zero_line_difference(self):
        with tempfile.TemporaryDirectory() as directory:
            root = Path(directory)
            (root / "expected").mkdir()
            result = root / "result.out"
            result.touch()
            (root / "expected" / "fixture.out").touch()
            failure = subprocess.CompletedProcess([], 2, "", "read error")
            with patch.object(replay.subprocess, "run", return_value=failure):
                with self.assertRaisesRegex(RuntimeError, "read error"):
                    replay.compare(root, "fixture", result, root)

    def test_matching_rows_keep_setup_schedule_and_store_custody_visible(self):
        args = argparse.Namespace(target="ref", label="fixture", managed_concurrent_indexes=False,
                                  stock_role=False, psql_client=None, adapt=False)
        row = dict(test="fixture", status="pass", scope="in", hunks=0, diff_lines=0, seconds=0,
                   matched="fixture.out", note="", fixture_generation=1)
        setup_log = [
            dict(stmt="ALTER DATABASE", rc=1),
            dict(stmt=replay.SESSION_IDENTITY_SQL, rc=0, session_identity={"database": "regression"}),
            dict(restarts=[dict(unrecoverable_store="held", test_setup_rc=7)]),
        ]
        with tempfile.TemporaryDirectory() as directory, contextlib.redirect_stdout(io.StringIO()):
            replay.write_summary(args, directory, [row], setup_log, 0, ["fixture", "later"], ["fixture"])
            summary = json.loads((Path(directory) / "summary.json").read_text())
        self.assertEqual(summary["all"]["pass"], 1)
        self.assertEqual(summary["setup_status"], "fail")
        self.assertTrue(summary["schedule"]["complete"])
        self.assertFalse(summary["schedule"]["full"])
        self.assertFalse(summary["schedule"]["continuous_store"])
        self.assertEqual(summary["tests"][0]["fixture_generation"], 1)
