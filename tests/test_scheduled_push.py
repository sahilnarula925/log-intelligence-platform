"""Check promotion safety without network access or any real git mutations."""

import os
from pathlib import Path
import subprocess
import tempfile
import unittest


SCRIPT = Path(__file__).resolve().parents[1] / ".github/scripts/promote-scheduled.sh"


class ScheduledPushTests(unittest.TestCase):
    def run_promotion(self, **overrides):
        with tempfile.TemporaryDirectory() as folder:
            root = Path(folder)
            (root / "gh").write_text('''#!/bin/bash
case "$*" in
  *'/runs?'*) echo "$CI_RESULT" ;;
  *) echo "$REPO_PRIVATE" ;;
esac
''')
            (root / "git").write_text('''#!/bin/bash
case "$1" in
  rev-parse)
    if [[ "$2" == HEAD ]]; then echo "$CHECKOUT_SHA"; else echo "$REMOTE_MASTER"; fi ;;
  fetch) exit 0 ;;
  merge-base) [[ "$FEATURE_PRESENT" == true ]] ;;
  diff) [[ "$WORKFLOWS_IDENTICAL" == true ]] ;;
  push) printf '%s\\n' "$*" >> "$PUSH_LOG" ;;
  *) exit 99 ;;
esac
''')
            for name in ["gh", "git"]:
                (root / name).chmod(0o755)
            env = dict(os.environ, PATH=f"{root}:{os.environ['PATH']}",
                GITHUB_REPOSITORY="sahilnarula925/log-intelligence-platform",
                PROMOTION_SHA="a" * 40, EXPECTED_MASTER="b" * 40, FEATURE_SHA="c" * 40,
                NOT_BEFORE_EPOCH="1000000000", CHECKOUT_SHA="a" * 40,
                REMOTE_MASTER="b" * 40, REPO_PRIVATE="false", CI_RESULT="success",
                FEATURE_PRESENT="true", WORKFLOWS_IDENTICAL="true", PUSH_LOG=str(root / "pushes"))
            env.update(overrides)
            result = subprocess.run(["bash", str(SCRIPT)], env=env, capture_output=True, text=True)
            pushes = (root / "pushes").read_text() if (root / "pushes").exists() else ""
            return result, pushes

    def test_success_pushes_only_the_scheduled_commit_without_force(self):
        result, pushes = self.run_promotion()
        self.assertEqual(result.returncode, 0, result.stderr)
        self.assertEqual(pushes, f"push origin {'a' * 40}:refs/heads/master\n")

    def test_changed_master_is_not_overwritten(self):
        result, pushes = self.run_promotion(REMOTE_MASTER="d" * 40)
        self.assertNotEqual(result.returncode, 0)
        self.assertIn("Master changed", result.stderr)
        self.assertEqual(pushes, "")

    def test_private_repository_is_rejected(self):
        result, pushes = self.run_promotion(REPO_PRIVATE="true")
        self.assertNotEqual(result.returncode, 0)
        self.assertEqual(pushes, "")

    def test_future_time_cannot_be_bypassed(self):
        result, pushes = self.run_promotion(NOT_BEFORE_EPOCH="4102444800")
        self.assertNotEqual(result.returncode, 0)
        self.assertIn("has not arrived", result.stderr)
        self.assertEqual(pushes, "")

    def test_failed_or_pending_ci_blocks_promotion(self):
        for state in ["failure", "cancelled", "pending"]:
            with self.subTest(state=state):
                result, pushes = self.run_promotion(CI_RESULT=state)
                self.assertNotEqual(result.returncode, 0)
                self.assertEqual(pushes, "")

    def test_wrong_checkout_or_missing_feature_is_rejected(self):
        for override in [{"CHECKOUT_SHA": "d" * 40}, {"FEATURE_PRESENT": "false"}]:
            with self.subTest(override=override):
                result, pushes = self.run_promotion(**override)
                self.assertNotEqual(result.returncode, 0)
                self.assertEqual(pushes, "")

    def test_repeated_promotion_is_a_noop(self):
        result, pushes = self.run_promotion(REMOTE_MASTER="a" * 40)
        self.assertEqual(result.returncode, 0, result.stderr)
        self.assertEqual(pushes, "")

    def test_unapproved_workflow_changes_are_rejected(self):
        result, pushes = self.run_promotion(WORKFLOWS_IDENTICAL="false")
        self.assertNotEqual(result.returncode, 0)
        self.assertEqual(pushes, "")
