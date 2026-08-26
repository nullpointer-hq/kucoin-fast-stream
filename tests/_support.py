"""Shared wiring for the offline stream tests."""
import asyncio
import json
import os

import logger
from fast_market_stream import KuCoinFastBookStream
from reference_cache import ReferenceCache

FIXTURES = os.path.join(os.path.dirname(os.path.abspath(__file__)), "fixtures")


def load_frame(name):
    with open(os.path.join(FIXTURES, name)) as handle:
        return json.load(handle)


class _Ref:
    exchange = "kucoin"
    account = "public"


class _Adapter:
    ref = _Ref()


class RecordingScanner:
    def __init__(self):
        self.ticks = []

    async def on_tick(self, key):
        self.ticks.append(key)


def make_stream(config=None, cache=None, scanner=None):
    merged = {"depth_levels": 20, "max_position_size": 1000.0}
    if config:
        merged.update(config)
    return KuCoinFastBookStream(
        _Adapter(), merged,
        cache if cache is not None else ReferenceCache(),
        {},
        scanner if scanner is not None else RecordingScanner(),
    )


def process(stream, payload):
    """Drive one recorded frame through the ingest path, offline."""
    asyncio.run(stream._process(payload))


def reset_health_log():
    logger.events.clear()
