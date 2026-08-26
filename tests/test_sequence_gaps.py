"""Sequence integrity: gap detection, invalidation, and the resubscribe path.

All frames are recorded KuCoin payloads in tests/fixtures; no network.
"""
import unittest

import logger
from tests._support import load_frame, make_stream, process, reset_health_log

PAIR = "BTC-USDT"
KEY = ("kucoin", "public", PAIR)


def health_events():
    return [(event, detail) for _, event, detail in logger.events]


class SequenceGapTest(unittest.TestCase):

    def setUp(self):
        reset_health_log()

    def test_snapshot_stores_book_and_publishes(self):
        stream = make_stream()
        process(stream, load_frame("snapshot.json"))
        self.assertIn(PAIR, stream._books)
        self.assertEqual(stream._sequences[PAIR], 100)
        self.assertNotIn(PAIR, stream._recovering)
        book = stream.cache.get_book(*KEY)
        self.assertIsNotNone(book)
        self.assertEqual(book["asks"][0], (110560.4, 0.23))
        self.assertEqual(book["bids"][0], (110558.1, 0.51))
        self.assertEqual(book["timestamp"], 1787702400.0)  # P is ms, stored as seconds
        self.assertIn(PAIR, stream._scanner_pending)
        self.assertTrue(stream.ws_state["data_flowing"])

    def test_snapshot_with_mismatched_sequence_recovers(self):
        stream = make_stream()
        process(stream, load_frame("snapshot_bad_sequence.json"))  # O=101, C=105
        self.assertNotIn(PAIR, stream._books)
        self.assertIn(PAIR, stream._recovering)
        self.assertEqual(stream._recovery_queue.qsize(), 1)
        self.assertIn(KEY, stream.cache.invalidations)

    def test_stale_delta_is_ignored(self):
        stream = make_stream()
        process(stream, load_frame("snapshot.json"))
        process(stream, load_frame("delta_stale.json"))  # C=100 <= previous
        self.assertEqual(stream._sequences[PAIR], 100)
        book = stream.cache.get_book(*KEY)
        self.assertEqual(book["asks"][0], (110560.4, 0.23))  # not the stale 9.99

    def test_in_sequence_delta_applies_and_republishes(self):
        stream = make_stream()
        process(stream, load_frame("snapshot.json"))
        process(stream, load_frame("delta_ok.json"))  # O=101, C=102
        self.assertEqual(stream._sequences[PAIR], 102)
        book = stream.cache.get_book(*KEY)
        self.assertEqual(book["bids"][0], (110559.0, 0.40))  # inserted level is the new best
        self.assertEqual(book["asks"][0], (110560.4, 0.30))  # size-only change applied
        # Snapshot had 3 bid levels; the delta inserted one and removed one
        # (110557.9, size 0), leaving exactly these, best first:
        self.assertEqual([price for price, _ in book["bids"]],
                         [110559.0, 110558.1, 110556.5])
        self.assertEqual(book["timestamp"], 1787702400.02)

    def test_gap_invalidates_book_and_requests_resubscribe(self):
        stream = make_stream()
        process(stream, load_frame("snapshot.json"))
        process(stream, load_frame("delta_gap.json"))  # O=105 after previous 100
        self.assertNotIn(PAIR, stream._books)  # book dropped: it can lie forever
        self.assertNotIn(PAIR, stream._sequences)
        self.assertIn(KEY, stream.cache.invalidations)
        self.assertIn(PAIR, stream._recovering)
        self.assertEqual(stream._recovery_queue.qsize(), 1)
        self.assertIn(("fast_book_sequence_gap", f"{PAIR}: 100->105"), health_events())

    def test_delta_before_any_snapshot_recovers(self):
        stream = make_stream()
        process(stream, load_frame("delta_ok.json"))
        self.assertNotIn(PAIR, stream._books)
        self.assertIn(PAIR, stream._recovering)
        self.assertIn(KEY, stream.cache.invalidations)


if __name__ == "__main__":
    unittest.main()
