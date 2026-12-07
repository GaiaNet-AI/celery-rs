//! Lua scripts shared by the Redis broker.
//!
//! All of them are written so that a delivery whose claim was already restored (or
//! already acknowledged) can never be enqueued a second time: the caller gets a
//! distinct return code and decides what to log, instead of blindly re-pushing.

/// Claim one message: pop, register a per-delivery id with its expiry, keep the payload.
///
/// * `KEYS[1]` queue, `KEYS[2]` unacked index (ZSET), `KEYS[3]` unacked payloads (HASH)
/// * `ARGV[1]` delivery id, `ARGV[2]` claim deadline in unix milliseconds
///
/// Returns the raw payload, or `nil` when the queue is empty.
pub(super) const CLAIM: &str = r#"
local payload = redis.call('RPOP', KEYS[1])
if not payload then
    return nil
end
redis.call('ZADD', KEYS[2], ARGV[2], ARGV[1])
redis.call('HSET', KEYS[3], ARGV[1], payload)
return payload
"#;

/// Acknowledge a claim *only if this delivery still owns it*.
///
/// * `KEYS[1]` unacked index, `KEYS[2]` unacked payloads, `ARGV[1]` delivery id
///
/// Returns `1` when released here, `0` when the claim was already gone (late ACK after
/// the sweeper restored it, or a duplicate ACK). Never fails and never touches the queue.
pub(super) const ACK: &str = r#"
if redis.call('ZREM', KEYS[1], ARGV[1]) == 1 then
    redis.call('HDEL', KEYS[2], ARGV[1])
    return 1
end
return 0
"#;

/// Hand a claim over to another queue, *only if this delivery still owns it*.
///
/// * `KEYS[1]` unacked index, `KEYS[2]` unacked payloads, `KEYS[3]` target queue
/// * `ARGV[1]` delivery id, `ARGV[2]` payload to enqueue
///
/// Returns `1` when the message was moved, `0` when the claim was already gone. A
/// worker whose claim expired must **not** enqueue anything: the sweeper already put
/// the original payload back, and pushing again would duplicate the task.
pub(super) const MOVE: &str = r#"
if redis.call('ZREM', KEYS[1], ARGV[1]) == 1 then
    redis.call('HDEL', KEYS[2], ARGV[1])
    redis.call('LPUSH', KEYS[3], ARGV[2])
    return 1
end
return 0
"#;

/// Restore expired claims onto the queue they came from, original payload intact.
///
/// * `KEYS[1]` unacked index, `KEYS[2]` unacked payloads, `KEYS[3]` queue
/// * `ARGV[1]` "now" in unix milliseconds (supplied by Redis `TIME`), `ARGV[2]` batch size
///
/// Returns how many messages were restored.
pub(super) const RECOVER: &str = r#"
local ids = redis.call('ZRANGEBYSCORE', KEYS[1], '-inf', ARGV[1], 'LIMIT', 0, ARGV[2])
local recovered = 0
for i = 1, #ids do
    local id = ids[i]
    local payload = redis.call('HGET', KEYS[2], id)
    redis.call('ZREM', KEYS[1], id)
    if payload then
        redis.call('HDEL', KEYS[2], id)
        redis.call('LPUSH', KEYS[3], payload)
        recovered = recovered + 1
    end
end
return recovered
"#;

/// Current Redis server time in unix milliseconds.
///
/// Claims are always scored with the **server** clock: workers with skewed clocks would
/// otherwise restore messages early (duplicate work) or late (stuck tasks).
pub(super) const SERVER_TIME_MS: &str = r#"
local t = redis.call('TIME')
return tonumber(t[1]) * 1000 + math.floor(tonumber(t[2]) / 1000)
"#;
