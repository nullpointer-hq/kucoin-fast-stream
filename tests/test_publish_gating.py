"""Publish gating: republish only when a trading decision could change.

Reference size is 1000.0 quote (make_stream's max_position_size), so the
depth walk stops accumulating once it has covered 1000 quote.
"""
import unittest

from fast_market_stream import _depth_signature
from tests._support import make_stream

ASKS = [(100.0, 5.0), (101.0, 50.0), (102.0, 100.0)]
BIDS = [(99.0, 5.0), (98.0, 50.0), (97.0, 100.0)]


class PublishGatingTest(unittest.TestCase):

    def test_signature_is_deterministic(self):
        self.assertEqual(_depth_signature(ASKS, BIDS, 1000.0),
                         _depth_signature(list(ASKS), list(BIDS), 1000.0))

    def test_empty_sides_have_a_stable_signature(self):
        empty = _depth_signature([], [], 1000.0)
        self.assertEqual(empty, _depth_signature([], [], 1000.0))
        self.assertEqual(empty[0], (0.0, 0.0))

    def test_first_publish_fires(self):
        stream = make_stream()
        self.assertTrue(stream._should_publish("P", ASKS, BIDS))

    def test_identical_book_is_suppressed(self):
        stream = make_stream()
        stream._should_publish("P", ASKS, BIDS)
        self.assertFalse(stream._should_publish("P", list(ASKS), list(BIDS)))

    def test_best_price_change_republishes(self):
        stream = make_stream()
        stream._should_publish("P", ASKS, BIDS)
        moved = [(100.5, 5.0)] + ASKS[1:]
        self.assertTrue(stream._should_publish("P", moved, BIDS))

    def test_best_size_change_republishes(self):
        stream = make_stream()
        stream._should_publish("P", ASKS, BIDS)
        resized = [(100.0, 5.1)] + ASKS[1:]
        self.assertTrue(stream._should_publish("P", resized, BIDS))

    def test_deep_churn_beyond_the_walk_is_suppressed(self):
        stream = make_stream()
        stream._should_publish("P", ASKS, BIDS)
        # Level 3 sits beyond the 1000-quote walk: draining it changes nothing
        # a decision could depend on.
        churned = ASKS[:2] + [(102.0, 1.0)]
        self.assertFalse(stream._should_publish("P", churned, BIDS))

    def test_refill_inside_the_walk_republishes(self):
        stream = make_stream()
        shallow = [(100.0, 5.0), (101.0, 1.0), (102.0, 100.0)]
        stream._should_publish("P", shallow, BIDS)
        # Best price untouched; level 2 refilled so the walk now fills the full
        # reference size (a shallow-depth refusal became viable).
        refilled = [(100.0, 5.0), (101.0, 9.0), (102.0, 100.0)]
        self.assertTrue(stream._should_publish("P", refilled, BIDS))

    def test_signatures_are_tracked_per_pair(self):
        stream = make_stream()
        stream._should_publish("P1", ASKS, BIDS)
        self.assertTrue(stream._should_publish("P2", ASKS, BIDS))
        self.assertFalse(stream._should_publish("P1", list(ASKS), list(BIDS)))

    def test_reference_falls_back_to_starting_capital(self):
        stream = make_stream({"max_position_size": 0, "starting_capital": 250.0})
        self.assertEqual(stream._publish_reference, 250.0)


if __name__ == "__main__":
    unittest.main()
