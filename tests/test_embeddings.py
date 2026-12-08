"""Content cache regression tests without model downloads."""

import unittest

from shared.embeddings import dense_cache_key
from shared.templates import extract_template


class EmbeddingCacheTests(unittest.TestCase):
    def test_same_template_different_meaning_cannot_share_vectors(self):
        for source, first, second in [
            ("webhook", "[ERROR] checkout: payment timed out", "[ERROR] auth: invalid password"),
            ("wikimedia", "Alice edited Python: +42 bytes", "Bob edited Football: +1 bytes"),
            ("mastodon", "@alice posted on Mastodon: databases", "@bob posted on Mastodon: football"),
        ]:
            with self.subTest(source=source):
                self.assertEqual(extract_template(first, source), extract_template(second, source))
                self.assertNotEqual(dense_cache_key(first, "model-a"), dense_cache_key(second, "model-a"))

    def test_cache_is_repeatable_and_model_specific(self):
        key = dense_cache_key("payment timeout", "model-a")
        self.assertEqual(key, dense_cache_key("payment timeout", "model-a"))
        self.assertNotEqual(key, dense_cache_key("payment timeout", "model-b"))

    def test_preserves_distinct_numbers_and_long_message_suffixes(self):
        for first, second in [("HTTP 401", "HTTP 500"), ("x" * 150 + "timeout", "x" * 150 + "denied")]:
            self.assertNotEqual(dense_cache_key(first, "model"), dense_cache_key(second, "model"))


