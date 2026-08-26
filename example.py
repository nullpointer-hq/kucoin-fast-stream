"""Live smoke run against KuCoin's public order-book increment feed.

No API keys: the feed is public market data. Subscribes to a couple of pairs
and prints the normalized top-of-book each time the publish gate lets a
decision-relevant change through.

    python example.py                          # BTC-USDT + ETH-USDT, 20 prints or 60 s
    python example.py SOL-USDT --max-updates 5 --seconds 30
"""
from __future__ import annotations

import argparse
import asyncio
import logging
import time
from contextlib import suppress

from core.profiler import report as profiler_report

from fast_market_stream import KuCoinFastBookStream
from reference_cache import ReferenceCache


class _PublicRef:
    exchange = "kucoin"
    account = "public"


class _PublicAdapter:
    """The stream only reads adapter.ref.exchange / adapter.ref.account:
    they are cache keys, nothing more."""

    ref = _PublicRef()


class PrintingScanner:
    """Scanner stand-in: prints each published top-of-book and stops the
    example after --max-updates prints."""

    def __init__(self, cache: ReferenceCache, max_updates: int) -> None:
        self._cache = cache
        self._max_updates = max_updates
        self.count = 0
        self.done = asyncio.Event()

    async def on_tick(self, key: str) -> None:
        exchange, account, pair = key.split(":", 2)
        book = self._cache.get_book(exchange, account, pair)
        if not book or not book["bids"] or not book["asks"]:
            return
        bid_price, bid_size = book["bids"][0]
        ask_price, ask_size = book["asks"][0]
        self.count += 1
        print(f"{time.strftime('%H:%M:%S')} {pair:<12} "
              f"bid {bid_price} ({bid_size:g})  ask {ask_price} ({ask_size:g})  "
              f"spread {ask_price - bid_price:g}", flush=True)
        if self.count >= self._max_updates:
            self.done.set()


async def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    parser.add_argument("pairs", nargs="*", default=["BTC-USDT", "ETH-USDT"])
    parser.add_argument("--max-updates", type=int, default=20)
    parser.add_argument("--seconds", type=float, default=60.0)
    parser.add_argument("--depth", type=int, default=20,
                        help="published depth levels per side (default 20)")
    args = parser.parse_args()

    logging.basicConfig(level=logging.INFO, format="%(levelname)s %(name)s: %(message)s")

    cache = ReferenceCache()
    scanner = PrintingScanner(cache, args.max_updates)
    ws_state: dict = {}
    stream = KuCoinFastBookStream(
        _PublicAdapter(),
        {"depth_levels": args.depth, "max_position_size": 1000.0},
        cache, ws_state, scanner,
    )

    task = asyncio.create_task(stream.run(args.pairs))
    with suppress(TimeoutError):
        await asyncio.wait_for(scanner.done.wait(), timeout=args.seconds)
    stream.stop()
    with suppress(Exception):
        await asyncio.wait_for(task, timeout=10.0)

    print(f"healthy={ws_state.get('healthy')} updates_printed={scanner.count} "
          f"profiler={profiler_report()}")


if __name__ == "__main__":
    asyncio.run(main())
