# KuCoin fast order-book stream

A file from a private trading project. Public, tokenless KuCoin spot endpoint (`wss://x-push-spot.kucoin.com`), 10 ms increment channel.

What was annoying to overcome :

* The 10 ms increment feed exists only at depth 500. The stream maintains a 500-level shadow book per pair (dict plus bisect inserts, so deltas touch only the prices they change) and publishes the top 20.
* Publish gating by decision-relevance: a book update republishes only if the best prices or the depth-walk outcome for the largest deployable size changed. Churn deeper than that walk cannot affect a trading decision, so it never wakes the rest of the system. Quiet books still count as liveness.
* Sequence-gap handling: any gap invalidates the book immediately and forces a fresh per-symbol snapshot via resubscribe. A full queue triggers per-pair recovery.
* KuCoin serves JSON as BINARY frames on this endpoint; both frame types are accepted.
* The exchange's 100 messages / 10 s per-connection limit is enforced client-side across every writer on a shared socket, keepalive pings included.
* Sharded at 90 pairs per socket with per-shard health aggregation: the feed reports healthy only when every shard of the current generation is healthy.

Measured on the reference deployment: 11 to 15 ms Tokyo-to-KuCoin round trip, roughly 0.2 lightsail cores ( other unoptimised processes inflate cpu use ) and 150 MB RAM for about 170 pairs.

Status: for portfolio purposes. The surrounding system (execution, accounting, recovery) is private. The file imports the project's cache, logger and profiler.
