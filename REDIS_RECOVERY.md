# Redis late acknowledgement and worker recovery

A worker may exit after it receives a message and before it acknowledges the delivery. A replacement worker should be able to receive that same message with its original Celery task ID. This design targets at-least-once delivery on standalone Redis with a surviving broker and a consumer for the queue.

## Claim, acknowledge, recover

A claim script pops the ready message and records its original bytes under a fresh delivery ID. A sorted set records the visibility deadline using Redis server time. The task ID identifies the task across attempts. The delivery ID identifies the individual claim. A successful ACK removes only its own claim. A consumer periodically restores expired claims to their original ready queue in bounded batches. For a late-acknowledged task, an explicit retry moves the owned claim to the queue with the incremented retry header. Crash redelivery preserves the original message and retry count.

## Comparison with Python Celery 5.7 and Kombu 5.7 Redis defaults

| Behavior | Kombu | Rust transport | Design purpose |
|---|---|---|---|
| Redelivery | Restore an unacknowledged delivery after a visibility window | Restore original message bytes after a visibility window | Preserve the source task ID so either implementation can execute a compatible ready message |
| Recovery scope | Consumers sharing the transport namespace scan common `unacked` and `unacked_index` keys | Each queue has a Rust-owned claims hash and expiry index | Isolate recovery across queues with different execution times |
| Timeout calculation | The scanning consumer applies its configured window to the receipt timestamp | The claiming consumer fixes the deadline using the Redis clock | Keep the granted window stable across consumers and worker clock differences |
| Claim and stale ACK | Kombu registers the received delivery in its own QoS bookkeeping | One Lua operation claims and registers the message. ACK and late retry check ownership by delivery ID | Close the worker-crash gap between pop and registration, and protect the replacement delivery from a delayed ACK |

Rust and Python workers can consume compatible messages from the same ready queue. **In-flight recovery belongs to the transport that claimed the message.** Python workers cannot recover Rust claims, and Rust workers cannot recover Kombu claims. Interoperable recovery would require a shared record format, routing and timeout policy, and a mixed-version protocol for competing restorers. Queue isolation is an explicit trade-off.

## Operation and migration

`CELERY_REDIS_VISIBILITY_TIMEOUT` defaults to 3600 seconds. Set it above the longest normal interval from reservation through ACK, including prefetch delay and shutdown margin. A healthy worker can still be executing when its deadline expires. In that case redelivery can cause concurrent execution. `CELERY_REDIS_UNACKED_SWEEP_INTERVAL` defaults to 10 seconds. Each scan restores up to 64 entries. Consumer availability, scheduling and backlog affect actual recovery time.

For a transport cutover, pause new dispatch, keep the old recovery consumer for each queue, and verify its outstanding claims drain or return to the ready queue before retiring it. Pre-patch `_process_map` entries have no reliable expiry. Reconcile any remaining entries against completed or in-progress work before replay. Applications own idempotency of external effects and recovery of any external job IDs.

## Verification

To run the recovery tests against a disposable local Redis from the repository root:

```sh
CELERY_REDIS_TEST_URL=redis://127.0.0.1:6379/15 cargo test --lib broker::redis
```

The Redis-backed cases require `CELERY_REDIS_TEST_URL` to exercise the broker. Regression tests exercise concurrent claims, stale and duplicate ACK/retry, early ACK followed by retry, invalid messages, idle recovery and legacy records. In a separate process-level check, a worker was killed after task start. A replacement consumed the original task ID and completed it. A visibility window shorter than the task duration also reproduced duplicate execution, as expected for at-least-once delivery.
