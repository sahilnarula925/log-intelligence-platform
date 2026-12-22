"""Parse Compose offline in a disposable project; do not contact the daemon."""
import json
import os
from pathlib import Path
import shutil
import subprocess
import tempfile
import unittest


@unittest.skipUnless(shutil.which("docker"), "Docker CLI unavailable")
class ComposeConfigTests(unittest.TestCase):
    def test_optional_env_overrides_defaults_and_ports(self):
        root = Path(__file__).resolve().parents[1]
        with tempfile.TemporaryDirectory() as directory:
            project = Path(directory)
            for name in ["docker-compose.yml", ".env.example"]:
                shutil.copyfile(root / name, project / name)
            (project / ".env").write_text("BATCH_SIZE=17\nAPI_PORT=18000\nWEBHOOK_PORT=18081\nFRONTEND_PORT=13000\nREDIS_URL=redis://external:6379/2\n")
            env = dict(os.environ)
            for name in ["API_PORT", "WEBHOOK_PORT", "FRONTEND_PORT", "COMPOSE_FILE", "COMPOSE_PROJECT_NAME"]:
                env.pop(name, None)
            result = subprocess.run(["docker", "compose", "--project-directory", str(project),
                "-f", str(project / "docker-compose.yml"), "config", "--format", "json"],
                env=env, capture_output=True, text=True)
            self.assertEqual(result.returncode, 0, result.stderr)
            services = json.loads(result.stdout)["services"]
            self.assertEqual(services["processor"]["environment"]["BATCH_SIZE"], "17")
            self.assertEqual(services["processor"]["environment"]["REDIS_URL"], "redis://external:6379/2")
            self.assertEqual(services["api"]["ports"][0]["target"], 18000)
            self.assertEqual(services["frontend"]["environment"]["API_PORT"], "18000")
            self.assertEqual(services["frontend"]["ports"][0]["published"], "13000")
            (project / ".env").unlink()
            result = subprocess.run(["docker", "compose", "--project-directory", str(project),
                "-f", str(project / "docker-compose.yml"), "config", "--format", "json"],
                env=env, capture_output=True, text=True)
            self.assertEqual(result.returncode, 0, result.stderr)
