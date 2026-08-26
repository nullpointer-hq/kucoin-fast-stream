"""Shadow-book bisect behavior: a delta touches only the changed levels."""
import unittest

from fast_market_stream import _IndexedSide


def make_side():
    # Unsorted, string-typed (as KuCoin sends), with dead levels mixed in.
    return _IndexedSide([
        ("100.5", "1.0"),
        ("99.5", "2.0", "ignored-extra-column"),
        ("101.0", "3.0"),
        ("98.0", "0"),     # zero size: never enters the book
        ("-1", "5"),       # non-positive price: never enters the book
    ])


class IndexedSideTest(unittest.TestCase):

    def test_snapshot_sorted_once_and_filtered(self):
        side = make_side()
        self.assertEqual(side.prices, [99.5, 100.5, 101.0])
        self.assertEqual(side.sizes[99.5], 2.0)
        self.assertTrue(side)

    def test_size_change_touches_only_that_level(self):
        side = make_side()
        before_prices = list(side.prices)
        before_sizes = dict(side.sizes)
        side.update(100.5, "7.5")  # existing price, new size
        self.assertEqual(side.prices, before_prices)  # no structural change
        changed = {p for p in side.sizes if side.sizes[p] != before_sizes.get(p)}
        self.assertEqual(changed, {100.5})

    def test_insert_new_level_lands_in_position(self):
        side = make_side()
        side.update("100.75", 1.0)
        self.assertEqual(side.prices, [99.5, 100.5, 100.75, 101.0])
        # Untouched levels keep their sizes.
        self.assertEqual(side.sizes[99.5], 2.0)
        self.assertEqual(side.sizes[101.0], 3.0)

    def test_nonpositive_size_removes_level(self):
        side = make_side()
        side.update(99.5, 0)
        self.assertEqual(side.prices, [100.5, 101.0])
        self.assertNotIn(99.5, side.sizes)
        side.update(101.0, -3)  # negative size also removes
        self.assertEqual(side.prices, [100.5])
        side.update(42.0, 0)  # removing an absent price is a no-op
        self.assertEqual(side.prices, [100.5])

    def test_top_ordering(self):
        side = make_side()
        self.assertEqual(side.top(2), [(99.5, 2.0), (100.5, 1.0)])  # asks ascend
        self.assertEqual(side.top(2, bids=True), [(101.0, 3.0), (100.5, 1.0)])  # bids descend
        self.assertEqual(len(side.top(50)), 3)  # count larger than the book
        self.assertEqual(len(side.top(0)), 1)  # count coerced to at least 1

    def test_empty_side_is_falsy(self):
        self.assertFalse(_IndexedSide([]))
        self.assertFalse(_IndexedSide([("10", "0")]))


if __name__ == "__main__":
    unittest.main()
