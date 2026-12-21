"""Exercise fresh publication using a real disposable Git remote and a fake API."""
import os
from pathlib import Path
import subprocess
import tempfile
import time
import unittest

SCRIPT = Path(__file__).resolve().parents[1] / 'scripts/publish-foundation.sh'

class FreshReleaseTests(unittest.TestCase):
    def setUp(self):
        self.temp = tempfile.TemporaryDirectory()
        self.addCleanup(self.temp.cleanup)
        self.root = Path(self.temp.name)
        self.seed = self.root / 'seed'
        self.seed.mkdir()
        self.git(self.seed, 'init', '-b', 'master')
        self.git(self.seed, 'config', 'user.name', 'Fixture Author')
        self.git(self.seed, 'config', 'user.email', 'fixture@example.com')
        (self.seed / 'app.txt').write_text('base\n')
        self.commit(self.seed, 'Base')
        self.base = self.git(self.seed, 'rev-parse', 'HEAD')
        (self.seed / 'app.txt').write_text('configuration\n')
        self.commit(self.seed, 'Fix environment and port configuration')
        self.five = self.git(self.seed, 'rev-parse', 'HEAD')
        (self.seed / 'app.txt').write_text('configuration and isolation\n')
        self.commit(self.seed, 'Isolate malformed log events')
        self.six = self.git(self.seed, 'rev-parse', 'HEAD')
        self.git(self.seed, 'branch', 'source', self.six)
        self.git(self.seed, 'checkout', '-b', 'release', self.base)
        (self.seed / '.github').mkdir()
        (self.seed / '.github/setup').write_text('approved infrastructure\n')
        self.commit(self.seed, 'Configure fresh publication')
        self.setup = self.git(self.seed, 'rev-parse', 'HEAD')
        self.remote = self.root / 'remote.git'
        self.git(self.root, 'init', '--bare', str(self.remote))
        self.git(self.seed, 'remote', 'add', 'origin', str(self.remote))
        self.git(self.seed, 'push', 'origin', 'HEAD:master', 'source')
        self.work = self.root / 'work'
        self.git(self.root, 'clone', str(self.remote), str(self.work))
        self.bin = self.root / 'bin'
        self.bin.mkdir()
        gh = self.bin / 'gh'
        gh.write_text('''#!/bin/bash
case "$*" in
  workflow*) printf 'dispatched\\n' >> "$DISPATCH_LOG" ;;
  *'/runs?'*) echo "${CI_RESULT:-success}" ;;
  *) echo "${REPO_PRIVATE:-false}" ;;
esac
''')
        gh.chmod(0o755)

    def git(self, folder, *args):
        return subprocess.check_output(['git', '-c', 'commit.gpgsign=false', *args], cwd=folder, text=True, stderr=subprocess.DEVNULL).strip()

    def commit(self, folder, message):
        self.git(folder, 'add', '.')
        self.git(folder, 'commit', '-m', message)

    def master(self):
        return self.git(self.remote, 'rev-parse', 'master')

    def publish(self, source=None, base=None, **overrides):
        env = dict(os.environ, PATH=f'{self.bin}:{os.environ["PATH"]}',
            GITHUB_REPOSITORY='sahilnarula925/log-intelligence-platform', GITHUB_SHA=self.setup,
            SOURCE_SHA=source or self.five, SOURCE_BASE=base or self.base,
            NOT_BEFORE_EPOCH='1000000000', DISPATCH_LOG=str(self.root / 'dispatches'),
            GIT_AUTHOR_DATE='2001-01-01T00:00:00Z', GIT_COMMITTER_DATE='2001-01-01T00:00:00Z',
            GIT_CONFIG_COUNT='1', GIT_CONFIG_KEY_0='commit.gpgsign', GIT_CONFIG_VALUE_0='false')
        env.update(overrides)
        return subprocess.run(['bash', str(SCRIPT)], cwd=self.work, env=env, text=True, capture_output=True)

    def test_new_commits_have_current_dates_and_correct_identity_and_chain(self):
        result = self.publish()
        self.assertEqual(result.returncode, 0, result.stderr)
        published = self.master()
        self.assertNotEqual(published, self.five)
        self.assertEqual(self.git(self.work, 'show', '-s', '--format=%P', published), self.setup)
        fields = self.git(self.work, 'show', '-s', '--format=%an|%ae|%at|%ct|%s', published).split('|')
        self.assertEqual(fields[:2], ['Sahil Narula', 'sahilnarula925@gmail.com'])
        for stamp in fields[2:4]: self.assertLess(abs(time.time() - int(stamp)), 10)
        self.assertEqual(fields[4], 'Fix environment and port configuration')
        self.assertEqual((self.root / 'dispatches').read_text(), 'dispatched\n')
        result = self.publish(self.six, self.five)
        self.assertEqual(result.returncode, 0, result.stderr)
        self.assertEqual(self.git(self.work, 'show', '-s', '--format=%P', self.master()), published)
        self.assertEqual(self.git(self.work, 'show', 'HEAD:app.txt'), 'configuration and isolation')

    def test_rerun_does_not_create_duplicate_commit(self):
        self.assertEqual(self.publish().returncode, 0)
        first = self.master()
        result = self.publish()
        self.assertEqual(result.returncode, 0, result.stderr)
        self.assertEqual(self.master(), first)
        self.assertIn('already published', result.stdout)

    def test_missing_previous_release_is_rejected(self):
        result = self.publish(self.six, self.five)
        self.assertNotEqual(result.returncode, 0)
        self.assertEqual(self.master(), self.setup)

    def test_future_private_and_failed_ci_are_rejected(self):
        for override in [{'NOT_BEFORE_EPOCH':'4102444800'}, {'REPO_PRIVATE':'true'}, {'CI_RESULT':'failure'}]:
            with self.subTest(override=override):
                result = self.publish(**override)
                self.assertNotEqual(result.returncode, 0)
                self.assertEqual(self.master(), self.setup)

    def test_unrelated_application_changes_are_not_overwritten(self):
        (self.work / 'app.txt').write_text('unrelated work\n')
        self.git(self.work, 'config', 'user.name', 'Fixture Author')
        self.git(self.work, 'config', 'user.email', 'fixture@example.com')
        self.commit(self.work, 'Unrelated change')
        self.git(self.work, 'push', 'origin', 'HEAD:master')
        before = self.master()
        self.assertNotEqual(self.publish().returncode, 0)
        self.assertEqual(self.master(), before)

    def test_changed_infrastructure_requires_review(self):
        (self.work / '.github/setup').write_text('changed infrastructure\n')
        self.git(self.work, 'config', 'user.name', 'Fixture Author')
        self.git(self.work, 'config', 'user.email', 'fixture@example.com')
        self.commit(self.work, 'Change infrastructure')
        self.git(self.work, 'push', 'origin', 'HEAD:master')
        before = self.master()
        self.assertNotEqual(self.publish().returncode, 0)
        self.assertEqual(self.master(), before)

if __name__ == '__main__':
    unittest.main(verbosity=2)
