from datetime import datetime, timezone
import unittest
from shared.retention import expired_partitions


class PartitionRetentionTests(unittest.TestCase):
    def test_only_whole_expired_partitions_are_selected(self):
        now = datetime(2026, 12, 18, 12, 30, tzinfo=timezone.utc)
        names = ["logs_2026121810", "logs_2026121811", "logs_2026121812",
                 "logs_20261217", "logs_20261218", "logs", "logs_backup",
                 "logs_20260230", "other_2026121700"]
        self.assertEqual(expired_partitions(names, "logs", 1, now),
                         ["logs_2026121810", "logs_20261217"])

    def test_prefix_is_literal_not_a_regular_expression(self):
        now = datetime(2026, 12, 18, tzinfo=timezone.utc)
        self.assertEqual(expired_partitions(["logsX_2026121600", "logs._2026121600"],
            "logs.", 24, now), ["logs._2026121600"])
