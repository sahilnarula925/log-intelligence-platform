"""Cross-partition retrieval regression tests."""

import unittest
from types import SimpleNamespace

from shared.ranking import merge_partition_hits, reciprocal_rank_fusion


def hit(pid, score):
    return SimpleNamespace(id=pid, score=score, payload={"message": pid})


class PartitionRankingTests(unittest.TestCase):
    def test_best_match_in_later_partition_wins(self):
        batches = [[hit("older", 0.1)], [hit("newer", 0.99)]]
        ranked = merge_partition_hits(batches, 10)
        self.assertEqual([h.id for h in ranked], ["newer", "older"])
        self.assertEqual(reciprocal_rank_fusion(ranked, [])[0][0], "newer")

    def test_partition_order_does_not_change_top_candidates(self):
        batches = [[hit("a", 0.4), hit("b", 0.2)], [hit("c", 0.8), hit("d", 0.3)]]
        self.assertEqual([h.id for h in merge_partition_hits(batches, 2)], ["c", "a"])
        self.assertEqual([h.id for h in merge_partition_hits(batches[::-1], 2)], ["c", "a"])

    def test_duplicate_points_keep_best_score_and_do_not_consume_limit(self):
        hits = merge_partition_hits([[hit("a", 0.1)], [hit("a", 0.9), hit("b", 0.8)]], 2)
        self.assertEqual([(h.id, h.score) for h in hits], [("a", 0.9), ("b", 0.8)])

    def test_rrf_rewards_both_channels_without_double_counting(self):
        fused = reciprocal_rank_fusion([hit("a", 1), hit("a", 1), hit("b", 0.5)], [hit("b", 1)])
        self.assertEqual(fused[0][0], "b")
        self.assertAlmostEqual(fused[0][1], 1 / 62 + 1 / 61)
        self.assertAlmostEqual(fused[1][1], 1 / 61)

    def test_empty_partitions_and_ties(self):
        self.assertEqual(merge_partition_hits([], 10), [])
        self.assertEqual(reciprocal_rank_fusion([], []), [])
        self.assertEqual([h.id for h in merge_partition_hits([[hit("b", 1)], [hit("a", 1)]], 2)], ["a", "b"])


