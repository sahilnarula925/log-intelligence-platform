from datetime import datetime, timedelta, timezone
import json
import unittest
from shared.events import InvalidEvent, LogEvent, delivery_metadata, event_to_redis_fields, event_uuid, parse_timestamp, redis_fields_to_event


class EventValidationTests(unittest.TestCase):
    def test_all_supported_timestamp_forms_become_utc(self):
        expected = datetime(2026, 12, 18, 12, tzinfo=timezone.utc)
        for value in [expected, expected.replace(tzinfo=None), "2026-12-18T12:00:00",
                      "2026-12-18T07:00:00-05:00", expected.timestamp()]:
            self.assertEqual(parse_timestamp(value), expected)
            self.assertEqual(parse_timestamp(value).tzinfo, timezone.utc)

    def test_invalid_timestamps_are_rejected_instead_of_becoming_now(self):
        for value in [None, True, [], {}, "", "bad", float("nan"), float("inf"), 1e100]:
            with self.subTest(value=value), self.assertRaises((ValueError, OverflowError)):
                parse_timestamp(value)

    def test_schema_roundtrip_and_invalid_payloads(self):
        event = LogEvent("a" * 64, parse_timestamp("2026-12-18T12:00:00Z"), "checkout", "ERROR", "timeout", "webhook", {"trace": "abc"})
        fields = event_to_redis_fields(event)
        self.assertEqual(redis_fields_to_event(fields)["raw"], {"trace": "abc"})
        for changes in [{"id": "invalid"}, {"message": " "}, {"raw": "[]"},
                        {"raw": '{"value":NaN}'}, {"severity": "CRITICAL"}, {"source": "x" * 65}]:
            with self.subTest(changes=changes), self.assertRaises((ValueError, TypeError)):
                redis_fields_to_event({**fields, **changes})

    def test_uuid_and_digest_ids_are_supported(self):
        self.assertEqual(event_uuid("a" * 64), event_uuid("a" * 32))
        self.assertEqual(event_uuid("aaaaaaaa-aaaa-aaaa-aaaa-aaaaaaaaaaaa"), event_uuid("a" * 32))

    def test_bad_delivery_metadata_is_a_permanent_record_error(self):
        self.assertEqual(delivery_metadata({}), (0, 0))
        for fields in [None, {"retry_count": "NaN"}, {"retry_count": "-1"},
                       {"retry_after": "bad"}, {"retry_after": "9999999999"}]:
            with self.subTest(fields=fields), self.assertRaises(InvalidEvent):
                delivery_metadata(fields)
