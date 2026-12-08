"""Content-addressed cache keys for dense document embeddings."""

from __future__ import annotations

import hashlib


def dense_cache_key(message: str, model: str) -> str:
    """Version cache entries and preserve every part of the embedded message.

    Template hashes are for grouping only: they must never identify vectors.
    Including the model prevents reuse when the embedding model changes.
    """
    content = f"dense-content-v1\0{model}\0{message}"
    return hashlib.sha256(content.encode("utf-8")).hexdigest()
