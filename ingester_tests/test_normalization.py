import unittest
from ingester.sources.webhook import normalize_webhook_payload
from ingester.sources.wikimedia import normalize_wikimedia_event
from shared.templates import extract_template


class NormalizationTests(unittest.TestCase):
    def test_wikimedia_upstream_identity_is_stable_and_wiki_scoped(self):
        base = {"id": 123, "title": "Python", "timestamp": 1797595200,
                "wiki": "enwiki", "length": {"old": 100, "new": 50}}
        event = normalize_wikimedia_event(base)
        self.assertEqual(event.id, normalize_wikimedia_event(base).id)
        self.assertNotEqual(event.id, normalize_wikimedia_event({**base, "wiki": "dewiki"}).id)
        self.assertNotEqual(event.id, normalize_wikimedia_event({**base, "id": 124}).id)
        self.assertTrue(event.message.endswith("-50 bytes"))
        self.assertEqual(extract_template(event.message, "wikimedia"), "<user> edited <page>: <delta> bytes")

    def test_webhook_timestamp_offsets_have_one_identity(self):
        base = {"message": "timeout", "timestamp": "2026-12-18T12:00:00Z"}
        self.assertEqual(normalize_webhook_payload(base).id,
            normalize_webhook_payload({**base, "timestamp": "2026-12-18T07:00:00-05:00"}).id)
        self.assertNotEqual(normalize_webhook_payload(base).id,
            normalize_webhook_payload({**base, "severity": "ERROR"}).id)

    def test_webhook_rejects_non_text_and_unknown_severity(self):
        for payload in [{"message": None}, {"message": {}}, {"message": "x", "severity": "BOGUS"},
                        {"message": "x", "service": []}, {"message": "x" * 65537}]:
            with self.subTest(payload=str(payload)[:80]), self.assertRaises(ValueError):
                normalize_webhook_payload(payload)
