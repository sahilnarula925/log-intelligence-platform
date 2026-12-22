import os
from pathlib import Path
import tempfile
import unittest
from unittest.mock import patch
from pydantic import ValidationError
from shared.settings import ConnectionSettings


class SettingsTests(unittest.TestCase):
    def test_environment_overrides_env_file(self):
        with tempfile.TemporaryDirectory() as directory, patch.dict(os.environ, {}, clear=True):
            path = Path(directory) / ".env"
            path.write_text("METRICS_PREFIX=file_stats\nPARTITION_GRANULARITY=day\n")
            self.assertEqual(ConnectionSettings(_env_file=path).metrics_prefix, "file_stats")
            os.environ["METRICS_PREFIX"] = "process_stats"
            self.assertEqual(ConnectionSettings(_env_file=path).metrics_prefix, "process_stats")

    def test_invalid_configuration_fails_early_without_printing_credentials(self):
        with self.assertRaises(ValidationError) as caught:
            ConnectionSettings(redis_url="wrong://secret-password@host")
        self.assertNotIn("secret-password", str(caught.exception))
        for changes in [{"partition_granularity": "minute"}, {"metrics_prefix": "bad prefix"},
                        {"redis_stream_key": "same", "dlq_stream_key": "same"},
                        {"redis_socket_timeout_seconds": float("inf")}]:
            with self.subTest(changes=changes), self.assertRaises(ValidationError):
                ConnectionSettings(**changes)
