import unittest
from pydantic import ValidationError
from api.main import SearchRequest


class SearchValidationTests(unittest.TestCase):
    def test_bad_search_inputs_are_rejected(self):
        for changes in [{"query": " "}, {"query": "x" * 4097}, {"limit": 0}, {"limit": 101},
                        {"time_window_hours": 0}, {"time_window_hours": 169},
                        {"time_window_hours": float("inf")}, {"time_window_hours": float("nan")},
                        {"severity": []}, {"severity": ["INVALID"]}, {"sources": []},
                        {"sources": [" "]}, {"sources": ["x" * 65]}]:
            with self.subTest(changes=changes), self.assertRaises(ValidationError):
                SearchRequest(**{"query": "timeout", **changes})

    def test_debug_and_boundary_values_work(self):
        req = SearchRequest(query=" timeout ", severity=["DEBUG"], limit=100, time_window_hours=168)
        self.assertEqual(req.query, "timeout")
