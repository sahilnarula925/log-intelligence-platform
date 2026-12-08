"""Global candidate ranking and reciprocal rank fusion for partitioned search."""

from __future__ import annotations

from typing import Any


def merge_partition_hits(batches: list[list[Any]], limit: int) -> list[Any]:
    """Take the global top unique points for one relevance channel.

    Use a stable ID tie-breaker so collection traversal order cannot affect
    rankings. A replay may leave an event in more than one collection.
    """
    hits = sorted(
        (hit for batch in batches for hit in batch),
        key=lambda hit: (-hit.score, str(hit.id)),
    )
    unique: dict[str, Any] = {}
    for hit in hits:
        unique.setdefault(str(hit.id), hit)
    return list(unique.values())[:limit]


def reciprocal_rank_fusion(
    dense_results: list[Any],
    sparse_results: list[Any],
    k: int = 60,
) -> list[tuple[str, float, dict[str, Any]]]:
    """Fuse globally ranked channels, counting an ID once per channel."""
    scores: dict[str, float] = {}
    payloads: dict[str, dict[str, Any]] = {}
    for results in (dense_results, sparse_results):
        seen: set[str] = set()
        rank = 0
        for hit in results:
            pid = str(hit.id)
            if pid in seen:
                continue
            seen.add(pid)
            rank += 1
            scores[pid] = scores.get(pid, 0.0) + 1.0 / (k + rank)
            payloads.setdefault(pid, hit.payload or {})
    ranked = sorted(scores.items(), key=lambda item: (-item[1], item[0]))
    return [(pid, score, payloads[pid]) for pid, score in ranked]
