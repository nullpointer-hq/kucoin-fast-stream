"""KuCoin public 10 ms Increment Best 500 order-book stream.

This uses the tokenless Spot order-book push endpoint documented for the obu
channel (wss://x-push-spot.kucoin.com). The subscription starts with an exchange snapshot, then
absolute-size deltas. A sequence gap invalidates the book immediately and
forces a fresh per-symbol snapshot by resubscribing.
"""
from __future__ import annotations

import asyncio
import bisect
import json
import os
import time
from contextlib import suppress

import aiohttp
import logger
from core.profiler import track as _track

try:
    import orjson
except ImportError:  # optional speedup; correctness does not depend on it
    orjson = None

WS_URL = os.environ.get(
    "KUCOIN_MARKET_DATA_WS_URL", "wss://x-push-spot.kucoin.com"
).strip() or "wss://x-push-spot.kucoin.com"
CONNECT_TIMEOUT_S = 10.0  # bound TCP+TLS+upgrade; the session default is 300 s of silence
MAX_PAIRS_PER_SOCKET = 90
CLIENT_MESSAGE_INTERVAL_S = 0.105  # official limit: 100 messages / 10 s / connection
WELCOME_TIMEOUT_S = 5.0  # documented: the connection is usable only after the welcome message
DEFAULT_PING_INTERVAL_S = 15.0  # fallback when the welcome pingInterval is absent


def reconnect_delay_s(attempts: int) -> float:
    """Exponential reconnect backoff per shard: 0.25 s doubling to a 30 s cap.
    A fixed 0.25 s meant ~4 connect storms per second per shard during an
    outage; the counter resets on every successful connection."""
    return min(30.0, 0.25 * (2 ** max(0, int(attempts))))


class _IndexedSide:
    """Absolute-size levels with incremental price ordering.

    The 500-level snapshot is sorted once. Deltas then remove/insert only the
    touched prices with bisect; they never sort the entire side again.
    """
    __slots__ = ("sizes", "prices")

    def __init__(self, levels):
        self.sizes = {}
        for price, size, *_ in levels:
            price, size = float(price), float(size)
            if price > 0 and size > 0:
                self.sizes[price] = size
        self.prices = sorted(self.sizes)

    def __bool__(self):
        return bool(self.prices)

    def update(self, price, size):
        price, size = float(price), float(size)
        exists = price in self.sizes
        if size <= 0:
            if exists:
                del self.sizes[price]
                index = bisect.bisect_left(self.prices, price)
                if index < len(self.prices) and self.prices[index] == price:
                    self.prices.pop(index)
            return
        self.sizes[price] = size
        if not exists:
            bisect.insort(self.prices, price)

    def top(self, count, *, bids=False):
        count = max(1, int(count))
        prices = reversed(self.prices[-count:]) if bids else self.prices[:count]
        return [(price, self.sizes[price]) for price in prices]


def _depth_signature(asks_top, bids_top, reference):
    """Everything a trading decision could depend on: the two best prices plus
    the depth-walk outcome for the largest deployable size. Churn deeper than
    that walk can never alter a trade; a refill INSIDE the walk (a
    shallow-depth refusal becoming viable) changes the signature and must
    republish. Deterministic: same levels in, same signature out."""
    def walk(levels):
        quote = 0.0
        base = 0.0
        for price, size in levels:
            if quote >= reference:
                break
            take = min(price * size, reference - quote)
            quote += take
            base += take / price
        return (round(quote, 6), round(quote / base, 8) if base > 0 else 0.0)
    a0 = asks_top[0] if asks_top else (0.0, 0.0)
    b0 = bids_top[0] if bids_top else (0.0, 0.0)
    return (a0, b0, walk(asks_top), walk(bids_top))


def _loads(raw):
    with _track("ws_parse"):
        if isinstance(raw, str):
            return json.loads(raw)
        return orjson.loads(raw) if orjson is not None else json.loads(raw)


def _event_time_ns(payload, data):
    """KuCoin's P/M event-time fields are milliseconds on every KuCoin feed;
    this stream historically consumed them as nanoseconds, producing 1970
    timestamps and garbage staleness math. Normalize by magnitude (ms ~1e12,
    ns ~1e18) in one place used by every path."""
    value = int(payload.get("P", 0) or data.get("M", 0) or 0)
    if value and value < 1_000_000_000_000_000:
        value *= 1_000_000
    return value


class KuCoinFastBookStream:
    def __init__(self, adapter, config, cache, ws_state, scanner):
        self.adapter, self.config, self.cache = adapter, config, cache
        self.ws_state, self.scanner = ws_state, scanner
        self.exchange, self.account = adapter.ref.exchange, adapter.ref.account
        self.recorder=config.get("_episode_recorder")
        # Read once: the stream's own subscription is fixed at connect, so a
        # per-message config read buys nothing (measured waste).
        self._depth_levels=int(config.get("depth_levels", 20))
        self._running = True
        self._pairs: list[str] = []
        self._generation = 0
        self._session = None
        self._sockets: set = set()
        self._socket_for_pair = {}
        self._send_locks = {}
        self._send_history = {}
        self._books = {}
        self._sequences = {}
        self._published_sig = {}
        # Publish-trigger reference: the largest size any trade could deploy.
        # Churn deeper than that walk can never affect a trading decision.
        self._publish_reference = (float(config.get("max_position_size", 0) or 0)
                                   or float(config.get("starting_capital", 0) or 0))
        self._recovering = set()
        self._recovery_queue = asyncio.Queue(maxsize=1000)
        self._message_queue = asyncio.Queue(maxsize=int(config.get("market_data_queue_size", 20000)))
        self._scanner_queue = asyncio.Queue(maxsize=max(1000, int(config.get("market_data_queue_size", 20000)) // 4))
        self._scanner_pending = set()
        self._shard_health = {}
        self._overflow_drops = 0
        self.ws_state.update({
            "market_data_requested": "kucoin_increment_best500_10ms",
            "market_data_active": "connecting",
            "documented_publish_ms": 10,
            "market_data_endpoint": WS_URL,
            "deprecated":False,"deprecation_checked_at":"2026-07-31",
            "best_available_route":"kucoin_increment_best500_10ms",
            "best_available_active":True,
        })

    @staticmethod
    def _command(action: str, pair: str) -> dict:
        return {"id": str(time.time_ns()), "action": action, "channel": "obu",
                "tradeType": "SPOT", "symbol": pair,
                "depth": "increment@10ms", "rpiFilter": 0}

    async def _send(self, ws, payload):
        lock = self._send_locks.setdefault(ws, asyncio.Lock())
        async with lock:
            # Apply the exchange's 100 messages / 10 seconds limit across all
            # writers sharing this socket, including sequence-gap recovery.
            history = self._send_history.setdefault(ws, [])
            now = time.monotonic()
            history[:] = [sent for sent in history if now - sent < 10.0]
            if len(history) >= 90:  # safety margin below the official ceiling
                await asyncio.sleep(max(0.0, 10.0 - (now - history[0]) + 0.01))
                now = time.monotonic()
                history[:] = [sent for sent in history if now - sent < 10.0]
            await ws.send_json(payload)
            history.append(time.monotonic())

    def _should_publish(self, pair, asks_top, bids_top):
        sig = _depth_signature(asks_top, bids_top, self._publish_reference)
        if self._published_sig.get(pair) == sig:
            return False
        self._published_sig[pair] = sig
        return True

    async def _subscribe(self, ws, pairs):
        for index, pair in enumerate(pairs):
            if not self._running or ws.closed:
                return
            if index:
                await asyncio.sleep(CLIENT_MESSAGE_INTERVAL_S)
            await self._send(ws, self._command("SUBSCRIBE", pair))
            self._socket_for_pair[pair] = ws

    def _request_recovery(self, pair):
        if not pair or pair in self._recovering:
            return
        self._recovering.add(pair)
        try:
            self._recovery_queue.put_nowait(pair)
        except asyncio.QueueFull:
            self._recovering.discard(pair)
            self.ws_state["healthy"] = False

    async def _recovery_worker(self):
        while self._running:
            pair = await self._recovery_queue.get()
            try:
                ws = self._socket_for_pair.get(pair)
                if not ws or ws.closed:
                    continue
                await self._send(ws, self._command("UNSUBSCRIBE", pair))
                await asyncio.sleep(CLIENT_MESSAGE_INTERVAL_S)
                await self._send(ws, self._command("SUBSCRIBE", pair))
                logger.log_health_event("fast_book_snapshot_requested", pair)
            except asyncio.CancelledError:
                raise
            except Exception as exc:
                logger.log_health_event("fast_book_recovery_error", f"{pair}: {exc}")
            finally:
                self._recovery_queue.task_done()

    def _update_shard_health(self, shard_key, healthy):
        """Aggregate multi-shard health: the feed is healthy only when every
        shard of the current generation is healthy: one failed shard cannot
        hide behind its siblings."""
        self._shard_health[shard_key] = bool(healthy)
        active = [value for key, value in self._shard_health.items() if key[0] == self._generation]
        self.ws_state["healthy"] = bool(active) and all(active)
        self.ws_state["shard_health"] = {
            f"{key[0]}:{key[1]}": value for key, value in sorted(self._shard_health.items())}

    async def _await_welcome(self, ws):
        """Wait for the server welcome before subscribing and return the
        keepalive interval in seconds.

        KuCoin documents the connection as usable only once the welcome
        message has been received; that message also carries the recommended
        pingInterval in milliseconds. If no welcome arrives within a short
        window, subscribe anyway so an unexpected server shape cannot wedge
        startup forever, and fall back to the default keepalive interval.
        """
        try:
            message = await asyncio.wait_for(ws.receive(), timeout=WELCOME_TIMEOUT_S)
        except (asyncio.TimeoutError, aiohttp.ClientError, OSError):
            return DEFAULT_PING_INTERVAL_S
        if message.type not in (aiohttp.WSMsgType.TEXT, aiohttp.WSMsgType.BINARY):
            return DEFAULT_PING_INTERVAL_S
        try:
            payload = _loads(message.data)
        except (ValueError, TypeError):
            return DEFAULT_PING_INTERVAL_S
        if payload.get("type") == "error" or payload.get("code"):
            logger.log_health_event("fast_market_data_error", str(payload))
        try:
            interval_ms = float(payload.get("pingInterval") or 0)
        except (TypeError, ValueError):
            interval_ms = 0.0
        if interval_ms > 0:
            return max(1.0, min(interval_ms / 1000.0, 30.0))
        return DEFAULT_PING_INTERVAL_S

    async def _ping_loop(self, ws, interval_s):
        """Application-level keepalive for the public push socket.

        The Pro push docs require the client to send a {"type": "ping"}
        message every pingInterval and warn that the server disconnects idle
        clients; only the dedicated order socket is documented to also accept
        bare protocol ping frames. Pings go through _send so they share the
        100 messages / 10 s per-connection budget with subscriptions.
        """
        try:
            while self._running and not ws.closed:
                await asyncio.sleep(interval_s)
                if ws.closed:
                    break
                await self._send(ws, {"id": f"ping-{time.time_ns()}", "type": "ping"})
        except asyncio.CancelledError:
            raise
        except Exception as exc:
            logger.log_health_event("fast_book_ping_error", f"{type(exc).__name__}: {exc}")

    async def _run_shard(self, pairs, generation, shard_id):
        reconnect_attempts = 0
        while self._running and generation == self._generation:
            ws = None
            ping_task = None
            try:
                logger.log_health_event(
                    "fast_market_data_connecting",
                    f"shard={shard_id} pairs={len(pairs)} url={WS_URL}")
                # The ws_connect timeout kwarg only governs the established
                # socket; the TCP+TLS+upgrade phase would otherwise inherit
                # the 300 s session default and sit silent for minutes when
                # the network path drops the handshake. Bound it so a blocked
                # endpoint surfaces as an error instead of a frozen feed.
                # autoping stays on (free pong replies); the client protocol
                # heartbeat is removed: the app-level KuCoin ping loop below
                # is the documented keepalive and the two shared one budget.
                ws = await asyncio.wait_for(
                    self._session.ws_connect(
                        WS_URL, autoping=True, heartbeat=None,
                        receive_timeout=40, timeout=aiohttp.ClientWSTimeout(ws_close=10.0)),
                    timeout=CONNECT_TIMEOUT_S)
                self._sockets.add(ws)
                ping_interval = await self._await_welcome(ws)
                ping_task = asyncio.create_task(self._ping_loop(ws, ping_interval))
                await self._subscribe(ws, pairs)
                logger.log_health_event(
                    "fast_market_data_connected", f"shard={shard_id} pairs={len(pairs)}")
                reconnect_attempts = 0
                self._update_shard_health((generation, shard_id), True)
                self.ws_state["market_data_active"] = "kucoin_increment_best500_10ms"
                async for message in ws:
                    if generation != self._generation or not self._running:
                        return
                    # This endpoint serves its JSON payloads as BINARY frames
                    # (opcode=2); accept both frame types or every message is
                    # silently dropped.
                    if message.type in (aiohttp.WSMsgType.TEXT, aiohttp.WSMsgType.BINARY):
                        try:
                            payload = _loads(message.data)
                        except (ValueError, TypeError):
                            continue
                        if payload.get("T") != "obu.SPOT":
                            if payload.get("type") == "error" or payload.get("code"):
                                logger.log_health_event("fast_market_data_error", str(payload))
                            continue
                        try:
                            self._message_queue.put_nowait(payload)
                            depth = self._message_queue.qsize()
                            if depth > self.ws_state.get("market_data_queue_high_water", 0):
                                self.ws_state["market_data_queue_high_water"] = depth
                        except asyncio.QueueFull:
                            # Per-pair recovery, NOT a shard teardown: the old
                            # RuntimeError dropped ~175 books for one full queue,
                            # and the resubscribe storm made the next overflow
                            # arrive sooner.
                            pair = str((payload.get("d") or {}).get("s", ""))
                            self.cache.invalidate_book(pair, self.exchange, self.account)
                            self._books.pop(pair, None); self._sequences.pop(pair, None)
                            self._overflow_drops += 1
                            self.ws_state["overflow_drops"] = self._overflow_drops
                            self._request_recovery(pair)
                    elif message.type in (aiohttp.WSMsgType.CLOSED, aiohttp.WSMsgType.ERROR):
                        break
            except asyncio.CancelledError:
                raise
            except Exception as exc:
                logger.log_health_event("fast_market_data_reconnect", f"{type(exc).__name__}: {exc}")
            finally:
                if ping_task is not None:
                    ping_task.cancel()
                    await asyncio.gather(ping_task, return_exceptions=True)
                if ws:
                    self._sockets.discard(ws); self._send_locks.pop(ws, None)
                    self._send_history.pop(ws, None)
                    with suppress(Exception):
                        await ws.close()
                for pair in pairs:
                    if self._socket_for_pair.get(pair) is ws:
                        self._socket_for_pair.pop(pair, None)
                    self.cache.invalidate_book(pair, self.exchange, self.account)
                    self._books.pop(pair, None); self._sequences.pop(pair, None)
                self._update_shard_health((generation, shard_id), False)
            if self._running and generation == self._generation:
                await asyncio.sleep(reconnect_delay_s(reconnect_attempts))
                reconnect_attempts += 1

    async def _process_worker(self):
        while self._running:
            payload = await self._message_queue.get()
            try:
                await self._process(payload)
            except asyncio.CancelledError:
                raise
            except Exception as exc:
                pair = str(((payload.get("d") or {}).get("s", "")))
                if pair:
                    self.cache.invalidate_book(pair, self.exchange, self.account)
                    self._books.pop(pair, None); self._sequences.pop(pair, None)
                    self._request_recovery(pair)
                logger.log_health_event("fast_book_process_error", f"{type(exc).__name__}: {exc}")
            finally:
                self._message_queue.task_done()

    async def _process(self, payload):
        data = payload.get("d") or {}
        pair = str(data.get("s", ""))
        if not pair:
            return
        try:
            start, end = int(data.get("O", 0)), int(data.get("C", 0))
        except (ValueError, TypeError):
            return
        kind = payload.get("t")
        if kind == "snapshot":
            asks = _IndexedSide(data.get("a", []))
            bids = _IndexedSide(data.get("b", []))
            if not asks or not bids or start != end:
                self.cache.invalidate_book(pair, self.exchange, self.account)
                self._request_recovery(pair)
                return
            self._books[pair] = (asks, bids); self._sequences[pair] = end
            # Book (re)creation invalidates any stored publish signature;
            # every removal path funnels through here, so one pop covers all.
            self._published_sig.pop(pair, None)
            self._recovering.discard(pair)
            if self.recorder:self.recorder.on_snapshot(self.exchange,self.account,pair,end,
                asks.top(self.recorder.depth),bids.top(self.recorder.depth,bids=True),
                _event_time_ns(payload,data),time.time_ns(),time.monotonic_ns(),source="kucoin_increment_best500_10ms")
        elif kind == "delta":
            previous = self._sequences.get(pair)
            book = self._books.get(pair)
            if previous is None or book is None:
                self.cache.invalidate_book(pair, self.exchange, self.account)
                self._request_recovery(pair); return
            if end <= previous:
                return
            if start > previous + 1:
                self.cache.invalidate_book(pair, self.exchange, self.account)
                self._books.pop(pair, None); self._sequences.pop(pair, None)
                logger.log_health_event("fast_book_sequence_gap", f"{pair}: {previous}->{start}")
                if self.recorder:self.recorder.on_gap(self.exchange,self.account,pair,previous,start,"sequence_gap")
                self._request_recovery(pair); return
            asks, bids = book
            for target, updates in ((asks, data.get("a", [])), (bids, data.get("b", []))):
                for price, size, *_ in updates:
                    target.update(price, size)
            self._sequences[pair] = end
            event_ns = _event_time_ns(payload, data)
            if self.recorder:self.recorder.on_delta(self.exchange,self.account,pair,start,end,
                {"asks":data.get("a",[]),"bids":data.get("b",[])},
                event_ns,time.time_ns(),time.monotonic_ns())
        else:
            return
        asks, bids = self._books[pair]
        depth = self._depth_levels
        asks_top, bids_top = asks.top(depth), bids.top(depth, bids=True)
        if not asks_top or not bids_top:
            self._published_sig.pop(pair, None)
            self.cache.invalidate_book(pair, self.exchange, self.account); return
        event_ns = _event_time_ns(payload, data)
        now_ns = time.time_ns()
        # Liveness belongs to every received delta, not only to publishes:
        # quiet books (no actionable change) must not make the venue look dead.
        self.ws_state["data_flowing"] = True
        self.ws_state["last_data_mono"] = time.monotonic()
        if event_ns:
            self.ws_state["exchange_to_receive_ms"] = round(max(0, now_ns-event_ns)/1e6, 3)
        # Publish only when something a trading decision could depend on
        # changed: best prices, or the depth-walk outcome for the largest
        # deployable size. A deeper refill that enables a previously
        # shallow-depth arb IS such a change.
        if not self._should_publish(pair, asks_top, bids_top):
            return
        event_ts = event_ns / 1e9 if event_ns else None
        with _track("book_update"):
            _updated = self.cache.update_book(pair, asks_top, bids_top, self.exchange, self.account,
                                              timestamp=event_ts, _presorted=True)
        if _updated:
            # update_book now keeps the price store in sync from the tops: no
            # second update call here (and no IndexError on one-sided books).
            if pair not in self._scanner_pending:
                try:
                    self._scanner_queue.put_nowait((pair, time.monotonic()))
                    self._scanner_pending.add(pair)
                except asyncio.QueueFull:
                    self.ws_state["scanner_queue_drops"] = int(self.ws_state.get("scanner_queue_drops", 0)) + 1

    async def _scanner_worker(self):
        # Scan independently so a costly triangle evaluation cannot block book ingestion.
        # Per-tick isolation: one bad tick (e.g. a depth-sizing error escaping
        # Scanner.on_tick) must NEVER kill this worker: a dead worker leaves
        # the bot looking alive (ws healthy, data flowing) while never
        # scanning again, silently filling the queue and dropping every tick.
        while self._running:
            pair, queued_at = await self._scanner_queue.get()
            self._scanner_pending.discard(pair)
            try:
                self.ws_state["book_to_scanner_ms"] = round((time.monotonic()-queued_at)*1000, 3)
                await self.scanner.on_tick(f"{self.exchange}:{self.account}:{pair}")
            except Exception as exc:
                self.ws_state["scanner_tick_errors"] = int(self.ws_state.get("scanner_tick_errors", 0)) + 1
                logger.log_health_event("scanner_tick_error",
                    f"{self.exchange}:{self.account}:{pair}: {type(exc).__name__}: {exc}")
            finally:
                self._scanner_queue.task_done()

    async def update_subscriptions(self, pairs):
        pairs = list(dict.fromkeys(pairs))
        if pairs == self._pairs:
            return
        removed = set(self._pairs) - set(pairs)
        for pair in removed:
            self.cache.invalidate_book(pair, self.exchange, self.account)
            self._books.pop(pair, None); self._sequences.pop(pair, None)
        self._pairs = pairs; self._generation += 1
        self._shard_health.clear()
        for ws in tuple(self._sockets):
            with suppress(Exception):
                await ws.close()

    async def run(self, pairs):
        self._pairs = list(dict.fromkeys(pairs))
        serializer = ((lambda value: orjson.dumps(value).decode()) if orjson else json.dumps)
        self._session = aiohttp.ClientSession(json_serialize=serializer)
        worker = asyncio.create_task(self._process_worker())
        scanner_worker = asyncio.create_task(self._scanner_worker())
        recovery = asyncio.create_task(self._recovery_worker())
        try:
            while self._running:
                generation = self._generation
                shards = [self._pairs[i:i+MAX_PAIRS_PER_SOCKET]
                          for i in range(0, len(self._pairs), MAX_PAIRS_PER_SOCKET)]
                if not shards:
                    await asyncio.sleep(0.25); continue
                await asyncio.gather(*(self._run_shard(shard, generation, index) for index, shard in enumerate(shards)))
        finally:
            self.ws_state["healthy"] = False
            worker.cancel(); scanner_worker.cancel(); recovery.cancel()
            await asyncio.gather(worker, scanner_worker, recovery, return_exceptions=True)
            for ws in tuple(self._sockets):
                with suppress(Exception): await ws.close()
            if self._session and not self._session.closed: await self._session.close()

    def stop(self):
        self._running = False
        for ws in tuple(self._sockets):
            asyncio.create_task(ws.close())
