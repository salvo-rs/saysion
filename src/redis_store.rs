//! Redis-backed session store.
//!
//! Enabled by the `redis` cargo feature.

use redis::aio::{ConnectionManager, ConnectionManagerConfig};
use redis::{AsyncCommands, Client};

use crate::session_store::record_result;
use crate::{
    ActiveSessionStore, PrincipalSessionStore, Result, Session, SessionSnapshot, SessionStore,
};

const DEFAULT_PREFIX: &str = "saysion/";
const SCAN_BATCH_SIZE: usize = 256;
// Removing the last permanent member must restore expiry for the remaining
// timed sessions. Redis drops an empty sorted set automatically. The sentinel
// below is PERMANENT_PRINCIPAL_SCORE, the largest exact integer score we use.
macro_rules! with_principal_removal {
    ($body:expr) => {
        concat!(
            "\
local function remove_members(key, ...)
    local removed = redis.call('ZREM', key, ...)
    if removed > 0 and redis.call('PTTL', key) == -1 then
        local top = redis.call('ZRANGE', key, -1, -1, 'WITHSCORES')
        if #top == 2 and tonumber(top[2]) < 9007199254740991 then
            redis.call('PEXPIREAT', key, top[2])
        end
    end
end
",
            $body
        )
    };
}

macro_rules! with_record_helpers {
    ($body:literal) => {
        with_principal_removal!(concat!(
            "\
local function extract_principal(raw)
    local len = #raw
    if len >= 39 and string.sub(raw, 1, 7) == '{\"id\":\"' then
        if string.sub(raw, -8) == '},\"v\":2}' then
            return true, nil
        end
        if len >= 52 and string.sub(raw, -2) == '\"}' then
            local pos = len - 2
            local has_escape = false
            local valid_chars = true
            local open_quote = nil
            while pos >= 28 do
                local b = string.byte(raw, pos)
                if b == 34 then
                    local slashes = 0
                    local s = pos - 1
                    while s >= 1 and string.byte(raw, s) == 92 do
                        slashes = slashes + 1
                        s = s - 1
                    end
                    if slashes % 2 == 0 then
                        open_quote = pos
                        break
                    end
                    has_escape = true
                    pos = s
                else
                    if b == 92 then
                        has_escape = true
                    elseif b < 32 then
                        valid_chars = false
                        break
                    end
                    pos = pos - 1
                end
            end
            if valid_chars and open_quote and string.sub(raw, open_quote - 20, open_quote - 1) == '},\"v\":2,\"principal\":' then
                if not has_escape then
                    return true, string.sub(raw, open_quote + 1, len - 2)
                end
                local ok, arr = pcall(cjson.decode, '[' .. string.sub(raw, open_quote, len - 1) .. ']')
                if ok and type(arr) == 'table' and type(arr[1]) == 'string' then
                    return true, arr[1]
                end
            end
        end
    end
    local ok, parsed = pcall(cjson.decode, raw)
    if not ok or type(parsed) ~= 'table' then
        return false, nil
    end
    if type(parsed.principal) == 'string' then
        return true, parsed.principal
    end
    return true, nil
end
",
            $body
        ))
    };
}

const ROTATE_LUA: &str = with_record_helpers!(
    "\
local old_raw = redis.call('GET', KEYS[1])
if not old_raw or redis.call('EXISTS', KEYS[2]) == 1 then
    return 0
end
local ttl = tonumber(ARGV[2])
if ttl > 0 then
    redis.call('SET', KEYS[2], ARGV[1], 'PX', ttl)
elseif ttl == 0 then
    redis.call('SET', KEYS[2], ARGV[1])
end
redis.call('DEL', KEYS[1])
local ok, old_principal = extract_principal(old_raw)
if ok and old_principal ~= nil then
    remove_members(ARGV[8] .. old_principal, ARGV[3])
end
if ttl >= 0 and KEYS[3] ~= '' and ARGV[4] ~= '' then
    local score = tonumber(ARGV[5])
    local now_ms = tonumber(ARGV[6])
    local perm_score = tonumber(ARGV[7])
    redis.call('ZADD', KEYS[3], score, ARGV[4])
    redis.call('ZREMRANGEBYSCORE', KEYS[3], '-inf', now_ms)
    local top = redis.call('ZRANGE', KEYS[3], -1, -1, 'WITHSCORES')
    if #top == 2 then
        local max_score = tonumber(top[2])
        if max_score >= perm_score then
            redis.call('PERSIST', KEYS[3])
        else
            redis.call('PEXPIREAT', KEYS[3], max_score)
        end
    end
end
return 1"
);
const ROTATE_SHA1: &str = "124d600b0ebb335373f5afabf01283b8186db002";
const TOUCH_LUA: &str = with_record_helpers!(
    "\
local raw = redis.call('GET', KEYS[1])
if not raw then
    return 0
end
local ok, principal = extract_principal(raw)
if not ok then
    return -1
end
local pkey = ''
if principal ~= nil then
    pkey = ARGV[8] .. principal
end
local ttl = tonumber(ARGV[3])
if ttl < 0 then
    redis.call('DEL', KEYS[1])
    if pkey ~= '' and ARGV[4] ~= '' then
        remove_members(pkey, ARGV[4])
    end
    return 1
end
local prefix = ARGV[1]
if string.sub(raw, 1, #prefix) ~= prefix then
    return -1
end
local data_pos = string.find(raw, ',\"data\":', #prefix + 1, true)
if not data_pos then
    return -1
end
local old_exp = string.sub(raw, #prefix + 1, data_pos - 1)
if old_exp ~= 'null' then
    if #old_exp < 2 or string.byte(old_exp, 1) ~= 34 or string.byte(old_exp, -1) ~= 34 then
        return -1
    end
    local inner_exp = string.sub(old_exp, 2, -2)
    if string.find(inner_exp, '\"', 1, true) or string.find(inner_exp, '\\\\', 1, true) then
        return -1
    end
end
local updated = ARGV[2] .. string.sub(raw, data_pos)
if ttl > 0 then
    redis.call('SET', KEYS[1], updated, 'PX', ttl)
else
    redis.call('SET', KEYS[1], updated)
end
if pkey ~= '' and ARGV[4] ~= '' then
    local score = tonumber(ARGV[5])
    local now_ms = tonumber(ARGV[6])
    local perm_score = tonumber(ARGV[7])
    redis.call('ZADD', pkey, score, ARGV[4])
    redis.call('ZREMRANGEBYSCORE', pkey, '-inf', now_ms)
    local top = redis.call('ZRANGE', pkey, -1, -1, 'WITHSCORES')
    if #top == 2 then
        local max_score = tonumber(top[2])
        if max_score >= perm_score then
            redis.call('PERSIST', pkey)
        else
            redis.call('PEXPIREAT', pkey, max_score)
        end
    end
end
return 1"
);
const TOUCH_SHA1: &str = "1baba367398f9052d218bcf0084468f619e9d338";

fn is_no_script_error(error: &redis::RedisError) -> bool {
    error.kind() == redis::ErrorKind::Server(redis::ServerErrorKind::NoScript)
}

#[allow(clippy::too_many_arguments)]
async fn eval_touch(
    conn: &mut ConnectionManager,
    key: &str,
    expected_prefix: &str,
    new_prefix: &str,
    ttl_ms: i64,
    id: &str,
    score: i64,
    now_ms: i64,
    principal_prefix: &str,
) -> std::result::Result<i64, redis::RedisError> {
    let result = redis::cmd("EVALSHA")
        .arg(TOUCH_SHA1)
        .arg(1)
        .arg(key)
        .arg(expected_prefix)
        .arg(new_prefix)
        .arg(ttl_ms)
        .arg(id)
        .arg(score)
        .arg(now_ms)
        .arg(PERMANENT_PRINCIPAL_SCORE)
        .arg(principal_prefix)
        .query_async(conn)
        .await;
    match result {
        Err(error) if is_no_script_error(&error) => {
            redis::cmd("EVAL")
                .arg(TOUCH_LUA)
                .arg(1)
                .arg(key)
                .arg(expected_prefix)
                .arg(new_prefix)
                .arg(ttl_ms)
                .arg(id)
                .arg(score)
                .arg(now_ms)
                .arg(PERMANENT_PRINCIPAL_SCORE)
                .arg(principal_prefix)
                .query_async(conn)
                .await
        }
        other => other,
    }
}

#[allow(clippy::too_many_arguments)]
async fn eval_rotate(
    conn: &mut ConnectionManager,
    old_key: &str,
    new_key: &str,
    new_pkey: &str,
    json: &str,
    ttl_ms: i64,
    old_id: &str,
    new_id: &str,
    score: i64,
    now_ms: i64,
    principal_prefix: &str,
) -> std::result::Result<i64, redis::RedisError> {
    let result = redis::cmd("EVALSHA")
        .arg(ROTATE_SHA1)
        .arg(3)
        .arg(old_key)
        .arg(new_key)
        .arg(new_pkey)
        .arg(json)
        .arg(ttl_ms)
        .arg(old_id)
        .arg(new_id)
        .arg(score)
        .arg(now_ms)
        .arg(PERMANENT_PRINCIPAL_SCORE)
        .arg(principal_prefix)
        .query_async(conn)
        .await;
    match result {
        Err(error) if is_no_script_error(&error) => {
            redis::cmd("EVAL")
                .arg(ROTATE_LUA)
                .arg(3)
                .arg(old_key)
                .arg(new_key)
                .arg(new_pkey)
                .arg(json)
                .arg(ttl_ms)
                .arg(old_id)
                .arg(new_id)
                .arg(score)
                .arg(now_ms)
                .arg(PERMANENT_PRINCIPAL_SCORE)
                .arg(principal_prefix)
                .query_async(conn)
                .await
        }
        other => other,
    }
}

// Maximum exact integer representable in IEEE-754 f64 (Redis ZSET score).
const PERMANENT_PRINCIPAL_SCORE: i64 = 9_007_199_254_740_991;

// Atomically store/update/delete a non-rotating session key while deriving any
// previous principal binding directly from the stored Redis record so stale
// concurrent snapshots never leave orphaned ZSET entries.
const STORE_LUA: &str = with_record_helpers!(
    "\
local ttl = tonumber(ARGV[2])
local old_raw = nil
if ARGV[3] == 'XX' then
    old_raw = redis.call('GET', KEYS[1])
    if not old_raw then
        return 0
    end
elseif redis.call('EXISTS', KEYS[1]) == 1 then
    return 0
end
local old_pkey = ''
if old_raw then
    local ok, old_principal = extract_principal(old_raw)
    if ok and old_principal ~= nil then
        old_pkey = ARGV[8] .. old_principal
    end
end
if ttl < 0 then
    if ARGV[3] == 'XX' then
        redis.call('DEL', KEYS[1])
        if old_pkey ~= '' and ARGV[4] ~= '' then
            remove_members(old_pkey, ARGV[4])
        end
    end
    return 1
end
if ttl > 0 then
    redis.call('SET', KEYS[1], ARGV[1], 'PX', ttl)
else
    redis.call('SET', KEYS[1], ARGV[1])
end
if old_pkey ~= '' and old_pkey ~= KEYS[2] and ARGV[4] ~= '' then
    remove_members(old_pkey, ARGV[4])
end
if KEYS[2] ~= '' and ARGV[4] ~= '' then
    local score = tonumber(ARGV[5])
    local now_ms = tonumber(ARGV[6])
    local perm_score = tonumber(ARGV[7])
    redis.call('ZADD', KEYS[2], score, ARGV[4])
    redis.call('ZREMRANGEBYSCORE', KEYS[2], '-inf', now_ms)
    local top = redis.call('ZRANGE', KEYS[2], -1, -1, 'WITHSCORES')
    if #top == 2 then
        local max_score = tonumber(top[2])
        if max_score >= perm_score then
            redis.call('PERSIST', KEYS[2])
        else
            redis.call('PEXPIREAT', KEYS[2], max_score)
        end
    end
end
return 1"
);
const STORE_SHA1: &str = "8edfc39ecc1304c3ed1c290eb6db069055004531";

// Atomically delete a session key and remove its ID from whatever principal
// ZSET is recorded inside the stored session JSON.
const DESTROY_LUA: &str = with_record_helpers!(
    "\
local raw = redis.call('GET', KEYS[1])
if not raw then
    return 0
end
redis.call('DEL', KEYS[1])
local ok, principal = extract_principal(raw)
if ok and principal ~= nil then
    remove_members(ARGV[2] .. principal, ARGV[1])
end
return 1"
);
const DESTROY_SHA1: &str = "f5308b80124ba3ea8b2eb108e38efeaed40dc147";

// Atomically delete a single session key only if its stored JSON record is
// currently bound to the expected principal, returning the raw deleted payload
// so the caller can verify exact timestamp expiry.
const DESTROY_PRINCIPAL_SESSION_LUA: &str = with_record_helpers!(
    "\
local raw = redis.call('GET', KEYS[1])
if not raw then
    remove_members(KEYS[2], ARGV[2])
    return {0, ''}
end
local ok, principal = extract_principal(raw)
if not ok then
    return {-1, raw}
end
if principal ~= ARGV[1] then
    remove_members(KEYS[2], ARGV[2])
    return {0, ''}
end
redis.call('DEL', KEYS[1])
remove_members(KEYS[2], ARGV[2])
return {1, raw}"
);
const DESTROY_PRINCIPAL_SESSION_SHA1: &str = "0403e702339d987f68f9dde7442a9b68a53c5b54";

// Capture the eligible IDs once. Reading the live ZSET again after each
// batch could revoke newly created sessions and chase additions forever.
const PRINCIPAL_SNAPSHOT_LUA: &str = "
redis.call('ZREMRANGEBYSCORE', KEYS[1], '-inf', ARGV[1])
return redis.call('ZRANGE', KEYS[1], 0, -1)";

// The session may have changed principal since the snapshot. Recheck
// membership and unlink in one operation, just like the binding updates.
const PRINCIPAL_DESTROY_LUA: &str = with_principal_removal!(
    "
local keys = {}
local members = {}
for i = 2, #ARGV do
    if redis.call('ZSCORE', KEYS[1], ARGV[i]) then
        keys[#keys + 1] = ARGV[1] .. ARGV[i]
        members[#members + 1] = ARGV[i]
    end
end
if #keys == 0 then
    return 0
end
local removed = redis.call('UNLINK', unpack(keys))
remove_members(KEYS[1], unpack(members))
return removed"
);

fn unix_millis_at(ts: jiff::Timestamp) -> i64 {
    i64::try_from(ts.as_nanosecond().div_euclid(1_000_000)).unwrap_or(0)
}

fn now_unix_millis() -> i64 {
    unix_millis_at(jiff::Timestamp::now())
}

fn principal_score(expiry: Option<jiff::Timestamp>) -> i64 {
    match expiry {
        Some(ts) => {
            // Expiry is strict (expiry < now). Even an exact millisecond
            // remains valid at equality. Both the inclusive ZSET prune and
            // PEXPIREAT must use the first millisecond strictly after it.
            let millis = ts.as_nanosecond().div_euclid(1_000_000) + 1;
            i64::try_from(millis)
                .unwrap_or(PERMANENT_PRINCIPAL_SCORE - 1)
                .min(PERMANENT_PRINCIPAL_SCORE - 1)
        }
        None => PERMANENT_PRINCIPAL_SCORE,
    }
}

#[allow(clippy::too_many_arguments)]
async fn eval_store(
    conn: &mut ConnectionManager,
    key: &str,
    new_pkey: &str,
    json: &str,
    ttl_ms: i64,
    mode: &str,
    id: &str,
    score: i64,
    now_ms: i64,
    principal_prefix: &str,
) -> std::result::Result<i64, redis::RedisError> {
    let result = redis::cmd("EVALSHA")
        .arg(STORE_SHA1)
        .arg(2)
        .arg(key)
        .arg(new_pkey)
        .arg(json)
        .arg(ttl_ms)
        .arg(mode)
        .arg(id)
        .arg(score)
        .arg(now_ms)
        .arg(PERMANENT_PRINCIPAL_SCORE)
        .arg(principal_prefix)
        .query_async(conn)
        .await;
    match result {
        Err(error) if is_no_script_error(&error) => {
            redis::cmd("EVAL")
                .arg(STORE_LUA)
                .arg(2)
                .arg(key)
                .arg(new_pkey)
                .arg(json)
                .arg(ttl_ms)
                .arg(mode)
                .arg(id)
                .arg(score)
                .arg(now_ms)
                .arg(PERMANENT_PRINCIPAL_SCORE)
                .arg(principal_prefix)
                .query_async(conn)
                .await
        }
        other => other,
    }
}

async fn eval_destroy(
    conn: &mut ConnectionManager,
    key: &str,
    id: &str,
    principal_prefix: &str,
) -> std::result::Result<i64, redis::RedisError> {
    let result = redis::cmd("EVALSHA")
        .arg(DESTROY_SHA1)
        .arg(1)
        .arg(key)
        .arg(id)
        .arg(principal_prefix)
        .query_async(conn)
        .await;
    match result {
        Err(error) if is_no_script_error(&error) => {
            redis::cmd("EVAL")
                .arg(DESTROY_LUA)
                .arg(1)
                .arg(key)
                .arg(id)
                .arg(principal_prefix)
                .query_async(conn)
                .await
        }
        other => other,
    }
}

async fn eval_destroy_principal_session(
    conn: &mut ConnectionManager,
    session_key: &str,
    principal_key: &str,
    principal: &str,
    session_id: &str,
) -> std::result::Result<(i64, String), redis::RedisError> {
    let result = redis::cmd("EVALSHA")
        .arg(DESTROY_PRINCIPAL_SESSION_SHA1)
        .arg(2)
        .arg(session_key)
        .arg(principal_key)
        .arg(principal)
        .arg(session_id)
        .query_async(conn)
        .await;
    match result {
        Err(error) if is_no_script_error(&error) => {
            redis::cmd("EVAL")
                .arg(DESTROY_PRINCIPAL_SESSION_LUA)
                .arg(2)
                .arg(session_key)
                .arg(principal_key)
                .arg(principal)
                .arg(session_id)
                .query_async(conn)
                .await
        }
        other => other,
    }
}

async fn principal_snapshot_at(
    conn: &mut ConnectionManager,
    pkey: &str,
    now_ms: i64,
) -> std::result::Result<Vec<String>, redis::RedisError> {
    redis::cmd("EVAL")
        .arg(PRINCIPAL_SNAPSHOT_LUA)
        .arg(1)
        .arg(pkey)
        .arg(now_ms)
        .query_async(conn)
        .await
}

async fn principal_snapshot(
    conn: &mut ConnectionManager,
    pkey: &str,
) -> std::result::Result<Vec<String>, redis::RedisError> {
    principal_snapshot_at(conn, pkey, now_unix_millis()).await
}

async fn eval_principal_destroy_batch(
    conn: &mut ConnectionManager,
    pkey: &str,
    prefix: &str,
    members: &[String],
) -> std::result::Result<u64, redis::RedisError> {
    redis::cmd("EVAL")
        .arg(PRINCIPAL_DESTROY_LUA)
        .arg(1)
        .arg(pkey)
        .arg(prefix)
        .arg(members)
        .query_async(conn)
        .await
}

fn prefix_pattern(prefix: &str) -> String {
    let mut pattern = String::with_capacity(prefix.len() + 1);
    for character in prefix.chars() {
        if matches!(character, '*' | '?' | '[' | ']' | '\\') {
            pattern.push('\\');
        }
        pattern.push(character);
    }
    pattern.push('*');
    pattern
}

fn ttl_millis(ttl: std::time::Duration) -> Result<u64> {
    Ok(u64::try_from(ttl.as_nanos().div_ceil(1_000_000))?.max(1))
}

/// A session store backed by Redis.
///
/// Internally uses [`redis::aio::ConnectionManager`] which provides
/// multiplexed connection reuse and automatic reconnection. Clones share the
/// same underlying connection; this is not a pool of independent connections.
///
/// Use a single Redis server with a dedicated prefix. Principal updates derive
/// index keys from the stored binding inside Lua. Redis Cluster and proxies
/// requiring all script keys up front are unsupported.
#[derive(Clone)]
pub struct RedisStore {
    conn: ConnectionManager,
    prefix: String,
}

impl std::fmt::Debug for RedisStore {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("RedisStore")
            .field("prefix", &self.prefix)
            .finish()
    }
}

impl RedisStore {
    /// Create a new `RedisStore` from an existing redis [`Client`].
    pub async fn new(client: Client) -> Result<Self> {
        Self::new_with_config(client, ConnectionManagerConfig::default()).await
    }

    /// Create a store with explicit connection, response timeout and retry settings.
    ///
    /// Applications can customize or disable the default connection and response
    /// timeouts via [`ConnectionManagerConfig`]; an outer request deadline can
    /// also bound the complete operation, including retries.
    pub async fn new_with_config(client: Client, config: ConnectionManagerConfig) -> Result<Self> {
        let conn = ConnectionManager::new_with_config(client, config).await?;
        Ok(Self::from_connection_manager(conn))
    }

    /// Use an existing manager, preserving its timeout and reconnection settings.
    pub fn from_connection_manager(conn: ConnectionManager) -> Self {
        Self {
            conn,
            prefix: DEFAULT_PREFIX.to_string(),
        }
    }

    /// Connect to redis using a connection URL such as
    /// `redis://127.0.0.1:6379`.
    pub async fn from_url(url: &str) -> Result<Self> {
        Self::new(Client::open(url)?).await
    }

    /// Set the key prefix used for stored sessions. Defaults to
    /// `saysion/`.
    pub fn with_prefix(mut self, prefix: impl Into<String>) -> Self {
        self.prefix = prefix.into();
        self
    }

    fn key(&self, id: &str) -> String {
        format!("{}{}", self.prefix, id)
    }

    fn principal_prefix(&self) -> String {
        format!("{}principal:", self.prefix)
    }

    fn principal_key(&self, principal: &str) -> String {
        format!("{}principal:{}", self.prefix, principal)
    }

    /// Destroy all sessions currently indexed under `principal`, returning the
    /// number of live session keys removed.
    ///
    /// Takes one snapshot of the currently indexed IDs, then deletes them in
    /// atomic batches of up to 256. New IDs created after the snapshot survive,
    /// as do IDs no longer bound to this principal when their batch runs.
    /// The snapshot uses memory proportional to this principal's session count.
    /// Interrupted calls may have removed only part of the snapshot.
    pub async fn destroy_principal(&self, principal: &str) -> Result<u64> {
        let mut conn = self.conn.clone();
        let pkey = self.principal_key(principal);
        let members = principal_snapshot(&mut conn, &pkey).await?;
        let mut removed = 0_u64;
        for batch in members.chunks(SCAN_BATCH_SIZE) {
            removed += eval_principal_destroy_batch(&mut conn, &pkey, &self.prefix, batch).await?;
        }
        Ok(removed)
    }

    /// Destroy all sessions currently indexed under `principal` except the
    /// session whose ID equals `keep_id`, returning the number of live session
    /// keys removed.
    ///
    /// Uses the same snapshot-and-batch revocation semantics as
    /// [`Self::destroy_principal`], preserving `keep_id` in both the keyspace
    /// and the principal index (and restoring `PEXPIREAT` on the principal
    /// sorted set when permanent sibling sessions are removed while a timed
    /// `keep_id` remains).
    pub async fn destroy_principal_except(&self, principal: &str, keep_id: &str) -> Result<u64> {
        let mut conn = self.conn.clone();
        let pkey = self.principal_key(principal);
        let mut members = principal_snapshot(&mut conn, &pkey).await?;
        members.retain(|id| id != keep_id);
        let mut removed = 0_u64;
        for batch in members.chunks(SCAN_BATCH_SIZE) {
            removed += eval_principal_destroy_batch(&mut conn, &pkey, &self.prefix, batch).await?;
        }
        Ok(removed)
    }

    /// Return read-only [`SessionSnapshot`]s of all active (unexpired) sessions
    /// currently indexed under `principal`, sorted by [`SessionSnapshot::id`]
    /// ascending.
    ///
    /// Captures one candidate ID snapshot from the principal index (pruning
    /// expired index members) and fetches stored JSON records in bounded `MGET`
    /// batches of up to 256 keys, verifying both exact principal binding and
    /// exact timestamp expiry on each fetched record.
    pub async fn list_principal(&self, principal: &str) -> Result<Vec<SessionSnapshot>> {
        let now = jiff::Timestamp::now();
        let mut conn = self.conn.clone();
        let pkey = self.principal_key(principal);
        let members = principal_snapshot_at(&mut conn, &pkey, unix_millis_at(now)).await?;
        if members.is_empty() {
            return Ok(Vec::new());
        }
        let mut snapshots = Vec::with_capacity(members.len());
        for batch in members.chunks(SCAN_BATCH_SIZE) {
            let keys: Vec<String> = batch.iter().map(|id| self.key(id)).collect();
            let values: Vec<Option<String>> =
                redis::cmd("MGET").arg(&keys).query_async(&mut conn).await?;
            for (member_id, raw) in batch.iter().zip(values) {
                let Some(json) = raw else {
                    continue;
                };
                let snapshot = SessionSnapshot::from_json(&json)?;
                if snapshot.id() != member_id {
                    return Err(crate::SessionError::invalid_token(
                        "stored session ID does not match record key",
                    ));
                }
                if snapshot.principal() == Some(principal)
                    && snapshot.expiry().is_none_or(|&expiry| expiry >= now)
                {
                    snapshots.push(snapshot);
                }
            }
        }
        snapshots.sort_by(|a, b| a.id().cmp(b.id()));
        Ok(snapshots)
    }

    /// Atomically delete `session_id` only if it currently exists, is not
    /// expired, and is bound to `principal`.
    pub async fn destroy_principal_session(
        &self,
        principal: &str,
        session_id: &str,
    ) -> Result<bool> {
        let now = jiff::Timestamp::now();
        let mut conn = self.conn.clone();
        let (status, raw) = eval_destroy_principal_session(
            &mut conn,
            &self.key(session_id),
            &self.principal_key(principal),
            principal,
            session_id,
        )
        .await?;
        match status {
            0 => Ok(false),
            -1 => {
                let _ = SessionSnapshot::from_json(&raw)?;
                Err(crate::SessionError::codec(
                    "stored Redis session has unrecognized JSON layout",
                ))
            }
            _ => {
                let snapshot = SessionSnapshot::from_json(&raw)?;
                if snapshot.id() != session_id {
                    return Err(crate::SessionError::invalid_token(
                        "stored session ID does not match record key",
                    ));
                }
                Ok(snapshot.principal() == Some(principal)
                    && snapshot.expiry().is_none_or(|&expiry| expiry >= now))
            }
        }
    }

    async fn scan_session_count(&self) -> Result<u64> {
        let mut conn = self.conn.clone();
        let pattern = prefix_pattern(&self.prefix);
        let principal_prefix = self.principal_prefix();
        let mut cursor = 0;
        let mut total = 0_u64;
        loop {
            let (next, keys): (u64, Vec<Vec<u8>>) = redis::cmd("SCAN")
                .arg(cursor)
                .arg("MATCH")
                .arg(&pattern)
                .arg("COUNT")
                .arg(SCAN_BATCH_SIZE)
                .query_async(&mut conn)
                .await?;
            total += keys
                .iter()
                .filter(|key| {
                    key.starts_with(self.prefix.as_bytes())
                        && !key.starts_with(principal_prefix.as_bytes())
                })
                .count() as u64;
            cursor = next;
            if cursor == 0 {
                return Ok(total);
            }
        }
    }

    /// Count sessions using incremental `SCAN` calls.
    ///
    /// The prefix is matched literally, including Redis glob characters.
    /// The count is an estimate while keys are concurrently modified, since
    /// `SCAN` can return duplicates or omit keys added during iteration.
    /// A complete iteration visits the database keyspace even for a selective
    /// prefix; the scan batch hint does not bound total work or elapsed time.
    pub async fn count(&self) -> Result<usize> {
        Ok(usize::try_from(self.scan_session_count().await?)?)
    }

    /// Count active (unexpired) sessions using incremental `SCAN` calls.
    ///
    /// Redis evicts expired session keys natively via millisecond `PX` TTLs
    /// (excluding them from `SCAN` results), while principal index keys are
    /// filtered out. As with [`Self::count`], the count is an estimate under
    /// concurrent key modifications and visits the database keyspace.
    pub async fn count_active(&self) -> Result<u64> {
        self.scan_session_count().await
    }
}

impl SessionStore for RedisStore {
    fn capabilities(&self) -> crate::StoreCapabilities {
        crate::StoreCapabilities::SERVER_SIDE
    }

    async fn load_session(&self, cookie_value: String) -> Result<Option<Session>> {
        record_result("redis", "load", self.load_inner(cookie_value).await)
    }

    async fn store_session(&self, session: Session) -> Result<Option<String>> {
        record_result("redis", "store", self.store_inner(session).await)
    }

    async fn touch_session(&self, session: Session) -> Result<Option<String>> {
        record_result("redis", "touch", self.touch_inner(session).await)
    }

    async fn destroy_session(&self, session: Session) -> Result {
        record_result("redis", "destroy", self.destroy_inner(session).await)
    }

    /// Clear this prefix using incremental scans and bounded `UNLINK` batches.
    ///
    /// Requires Redis 4 or later. This operation is not atomic: writes made
    /// during the scan may survive or be removed. Quiesce writers if a complete
    /// clear is required. An empty prefix intentionally matches the whole DB.
    /// Scanning visits the database keyspace even with a nonempty prefix.
    /// Consider a dedicated database or instance when unrelated keys dominate.
    async fn clear_store(&self) -> Result {
        record_result("redis", "clear", self.clear_inner().await)
    }
}

impl RedisStore {
    async fn load_inner(&self, cookie_value: String) -> Result<Option<Session>> {
        let id = Session::id_from_cookie_value(&cookie_value)?;
        let mut conn = self.conn.clone();
        let value: Option<String> = conn.get(self.key(&id)).await?;
        match value {
            None => Ok(None),
            Some(v) => serde_json::from_str::<Session>(&v)?.validate_loaded(&cookie_value),
        }
    }

    async fn store_inner(&self, session: Session) -> Result<Option<String>> {
        let (captured, origin, mut write) = session
            .begin_store_write(true, |source| Ok(source.serialize_json()?))
            .await?;
        let id = captured.id.clone();
        let mut conn = self.conn.clone();
        let principal_prefix = self.principal_prefix();
        if let Some(old_id) = origin.as_deref().filter(|old_id| *old_id != id) {
            let ttl = match captured.expiry {
                // Expired rotations still verify the source and target atomically
                // and revoke the source without creating a replacement record.
                Some(_) => match captured.expires_in() {
                    Some(ttl) => i64::try_from(ttl_millis(ttl)?)?,
                    None => -1,
                },
                None => 0,
            };
            let new_pkey = captured
                .principal
                .as_deref()
                .map(|p| self.principal_key(p))
                .unwrap_or_default();
            let rotated = eval_rotate(
                &mut conn,
                &self.key(old_id),
                &self.key(&id),
                &new_pkey,
                &captured.json,
                ttl,
                old_id,
                &id,
                principal_score(captured.expiry),
                now_unix_millis(),
                &principal_prefix,
            )
            .await?;
            if rotated == 0 {
                return Err(crate::SessionConflict.into());
            }
            if ttl < 0 {
                if let Err(error) = write.finish() {
                    write.confirm_removed();
                    return Err(error);
                }
                session.acknowledge_revision(captured.revision);
                return Ok(None);
            }
            if let Err(error) = write.finish() {
                write.require_cleanup();
                let _ = eval_destroy(&mut conn, &self.key(&id), &id, &principal_prefix).await?;
                write.confirm_removed();
                return Err(error);
            }
            session.mark_persisted();
            session.acknowledge_revision(captured.revision);
            return Ok(session.into_cookie_value());
        }
        let ttl = captured.expires_in();
        if origin.is_some() || captured.principal.is_some() {
            let ttl_ms = match captured.expiry {
                Some(_) => match ttl {
                    Some(ttl) => i64::try_from(ttl_millis(ttl)?)?,
                    None => -1,
                },
                None => 0,
            };
            let new_pkey = if ttl_ms < 0 {
                String::new()
            } else {
                captured
                    .principal
                    .as_deref()
                    .map(|p| self.principal_key(p))
                    .unwrap_or_default()
            };
            let mode = if origin.is_some() { "XX" } else { "NX" };
            let saved = eval_store(
                &mut conn,
                &self.key(&id),
                &new_pkey,
                &captured.json,
                ttl_ms,
                mode,
                &id,
                principal_score(captured.expiry),
                now_unix_millis(),
                &principal_prefix,
            )
            .await?;
            if saved == 0 {
                return Err(crate::SessionConflict.into());
            }
            if ttl_ms < 0 {
                if let Err(error) = write.finish() {
                    write.confirm_removed();
                    return Err(error);
                }
                session.acknowledge_revision(captured.revision);
                return Ok(None);
            }
            if let Err(error) = write.finish() {
                write.require_cleanup();
                let _ = eval_destroy(&mut conn, &self.key(&id), &id, &principal_prefix).await?;
                write.confirm_removed();
                return Err(error);
            }
            session.mark_persisted();
            session.acknowledge_revision(captured.revision);
            return Ok(session.into_cookie_value());
        }
        if captured.expiry.is_some() && ttl.is_none() {
            let exists: bool = conn.exists(self.key(&id)).await?;
            if exists {
                return Err(crate::SessionConflict.into());
            }
            if let Err(error) = write.finish() {
                write.confirm_removed();
                return Err(error);
            }
            session.acknowledge_revision(captured.revision);
            return Ok(None);
        }
        let mut command = redis::cmd("SET");
        command.arg(self.key(&id)).arg(&captured.json);
        if let Some(ttl) = ttl {
            let millis = ttl_millis(ttl)?;
            command.arg("PX").arg(millis);
        }
        command.arg("NX");
        let saved: Option<String> = command.query_async(&mut conn).await?;
        if saved.is_none() {
            return Err(crate::SessionConflict.into());
        }
        if let Err(error) = write.finish() {
            write.require_cleanup();
            let _: () = conn.del(self.key(&id)).await?;
            write.confirm_removed();
            return Err(error);
        }
        session.mark_persisted();
        session.acknowledge_revision(captured.revision);
        Ok(session.into_cookie_value())
    }

    async fn touch_inner(&self, session: Session) -> Result<Option<String>> {
        let Some(touch) = session.prepare_touch()? else {
            return self.store_inner(session).await;
        };
        let id = touch.id.clone();
        let principal_prefix = self.principal_prefix();
        let origin = touch.origin.clone();
        let ttl = match touch.expiry {
            Some(_) => match touch.expires_in() {
                Some(ttl) => i64::try_from(ttl_millis(ttl)?)?,
                None => -1,
            },
            None => 0,
        };
        let id_json = serde_json::to_string(&id)?;
        let expiry_json = serde_json::to_string(&touch.expiry)?;
        let expected_prefix = format!("{{\"id\":{id_json},\"expiry\":");
        let new_prefix = format!("{expected_prefix}{expiry_json}");
        let mut write = session.begin_backend_write(&origin, true).await?;
        let mut conn = self.conn.clone();
        let touched = eval_touch(
            &mut conn,
            &self.key(&id),
            &expected_prefix,
            &new_prefix,
            ttl,
            &id,
            principal_score(touch.expiry),
            now_unix_millis(),
            &principal_prefix,
        )
        .await?;
        match touched {
            0 => return Err(crate::SessionConflict.into()),
            -1 => {
                return Err(crate::SessionError::codec(
                    "stored Redis session has unrecognized JSON layout",
                ));
            }
            _ => {}
        }
        if ttl < 0 {
            if let Err(error) = write.finish() {
                write.confirm_removed();
                return Err(error);
            }
            return Ok(None);
        }
        if let Err(error) = write.finish() {
            write.require_cleanup();
            let _ = eval_destroy(&mut conn, &self.key(&id), &id, &principal_prefix).await?;
            write.confirm_removed();
            return Err(error);
        }
        session.mark_persisted();
        Ok(session.into_cookie_value())
    }

    async fn destroy_inner(&self, mut session: Session) -> Result {
        let deletion = session.begin_delete().await?;
        if !deletion.requires_backend_delete() {
            return Ok(());
        }
        let mut conn = self.conn.clone();
        let _ = eval_destroy(
            &mut conn,
            &self.key(deletion.id()),
            deletion.id(),
            &self.principal_prefix(),
        )
        .await?;
        Ok(())
    }

    async fn clear_inner(&self) -> Result {
        let mut conn = self.conn.clone();
        let pattern = prefix_pattern(&self.prefix);
        let mut cursor = 0;
        loop {
            let (next, mut keys): (u64, Vec<Vec<u8>>) = redis::cmd("SCAN")
                .arg(cursor)
                .arg("MATCH")
                .arg(&pattern)
                .arg("COUNT")
                .arg(SCAN_BATCH_SIZE)
                .query_async(&mut conn)
                .await?;
            keys.retain(|key| key.starts_with(self.prefix.as_bytes()));
            // COUNT is a scan hint, not a strict response-size guarantee.
            for batch in keys.chunks(SCAN_BATCH_SIZE) {
                let _: usize = redis::cmd("UNLINK")
                    .arg(batch)
                    .query_async(&mut conn)
                    .await?;
            }
            cursor = next;
            if cursor == 0 {
                return Ok(());
            }
        }
    }
}

impl ActiveSessionStore for RedisStore {
    async fn count_active(&self) -> Result<u64> {
        RedisStore::count_active(self).await
    }
}

impl PrincipalSessionStore for RedisStore {
    async fn destroy_principal(&self, principal: &str) -> Result<u64> {
        RedisStore::destroy_principal(self, principal).await
    }

    async fn destroy_principal_except(&self, principal: &str, keep_id: &str) -> Result<u64> {
        RedisStore::destroy_principal_except(self, principal, keep_id).await
    }

    async fn list_principal(&self, principal: &str) -> Result<Vec<SessionSnapshot>> {
        RedisStore::list_principal(self, principal).await
    }

    async fn destroy_principal_session(&self, principal: &str, session_id: &str) -> Result<bool> {
        RedisStore::destroy_principal_session(self, principal, session_id).await
    }
}

#[cfg(test)]
mod tests {
    use std::time::Duration;

    use super::*;

    fn sha1_hex(data: &[u8]) -> String {
        let mut h0: u32 = 0x6745_2301;
        let mut h1: u32 = 0xEFCD_AB89;
        let mut h2: u32 = 0x98BA_DCFE;
        let mut h3: u32 = 0x1032_5476;
        let mut h4: u32 = 0xC3D2_E1F0;
        let bit_len = (data.len() as u64) * 8;
        let mut padded = data.to_vec();
        padded.push(0x80);
        while (padded.len() % 64) != 56 {
            padded.push(0);
        }
        padded.extend_from_slice(&bit_len.to_be_bytes());
        for chunk in padded.chunks_exact(64) {
            let mut w = [0u32; 80];
            for (i, word) in chunk.chunks_exact(4).enumerate() {
                w[i] = u32::from_be_bytes(word.try_into().unwrap());
            }
            for i in 16..80 {
                w[i] = (w[i - 3] ^ w[i - 8] ^ w[i - 14] ^ w[i - 16]).rotate_left(1);
            }
            let (mut a, mut b, mut c, mut d, mut e) = (h0, h1, h2, h3, h4);
            for (i, &word) in w.iter().enumerate() {
                let (f, k) = match i {
                    0..=19 => ((b & c) | ((!b) & d), 0x5A82_7999),
                    20..=39 => (b ^ c ^ d, 0x6ED9_EBA1),
                    40..=59 => ((b & c) | (b & d) | (c & d), 0x8F1B_BCDC),
                    _ => (b ^ c ^ d, 0xCA62_C1D6),
                };
                let temp = a
                    .rotate_left(5)
                    .wrapping_add(f)
                    .wrapping_add(e)
                    .wrapping_add(k)
                    .wrapping_add(word);
                e = d;
                d = c;
                c = b.rotate_left(30);
                b = a;
                a = temp;
            }
            h0 = h0.wrapping_add(a);
            h1 = h1.wrapping_add(b);
            h2 = h2.wrapping_add(c);
            h3 = h3.wrapping_add(d);
            h4 = h4.wrapping_add(e);
        }
        format!("{h0:08x}{h1:08x}{h2:08x}{h3:08x}{h4:08x}")
    }

    #[test]
    fn offline_redis_script_sha1_digests_match_embedded_lua() {
        // Sanity-check RFC 3174 test vector first.
        assert_eq!(sha1_hex(b"abc"), "a9993e364706816aba3e25717850c26c9cd0d89d");
        let actuals: Vec<(&str, String, &str)> = [
            ("ROTATE", ROTATE_LUA, ROTATE_SHA1),
            ("TOUCH", TOUCH_LUA, TOUCH_SHA1),
            ("STORE", STORE_LUA, STORE_SHA1),
            ("DESTROY", DESTROY_LUA, DESTROY_SHA1),
            (
                "DESTROY_PRINCIPAL_SESSION",
                DESTROY_PRINCIPAL_SESSION_LUA,
                DESTROY_PRINCIPAL_SESSION_SHA1,
            ),
        ]
        .into_iter()
        .map(|(name, script, expected)| (name, sha1_hex(script.as_bytes()), expected))
        .collect();
        for (name, actual, expected) in &actuals {
            if actual != expected {
                panic!("SHA1 digests: {actuals:?} (mismatch on {name})");
            }
        }
    }

    #[test]
    fn principal_index_expires_strictly_after_the_session_deadline() {
        for (nanos, first_expired_ms) in [
            (-1_000_001, -1),
            (-1_000_000, 0),
            (-1, 0),
            (0, 1),
            (1, 1),
            (999_999, 1),
            (1_000_000, 2),
            (1_000_001, 2),
        ] {
            let expiry = jiff::Timestamp::from_nanosecond(nanos).unwrap();
            assert_eq!(principal_score(Some(expiry)), first_expired_ms);
        }
        assert_eq!(principal_score(None), PERMANENT_PRINCIPAL_SCORE);
    }

    #[tokio::test]
    #[ignore = "requires Redis"]
    async fn principal_deadline_tracks_redis_store_touch_and_rotation() -> Result {
        let url = std::env::var("REDIS_URL").unwrap_or_else(|_| "redis://127.0.0.1:6379".into());
        let store = RedisStore::from_url(&url)
            .await?
            .with_prefix(format!("saysion-deadline/{:016x}/", rand::random::<u64>()));
        let mut conn = store.conn.clone();
        let key = store.principal_key("alice");
        let mut session = Session::new();
        session.set_principal("alice");
        let mut cookie = None;
        let base_ms = now_unix_millis() + 60_000;
        for step in 0..3 {
            if step == 2 {
                session.regenerate();
            }
            let millis = base_ms + step;
            let deadline = jiff::Timestamp::from_nanosecond(
                i128::from(millis) * 1_000_000 + i128::from(step),
            )?;
            session.set_expiry(deadline);
            let id = session.id();
            if step == 1 {
                store.touch_session(session).await?;
            } else {
                cookie = store.store_session(session).await?;
            }
            let score: i64 = conn.zscore(&key, &id).await?;
            assert_eq!(score, millis + 1);
            session = store.load_session(cookie.clone().unwrap()).await?.unwrap();
        }
        assert_eq!(store.destroy_principal("alice").await?, 1);
        assert_eq!(store.count().await?, 0);
        Ok(())
    }

    #[tokio::test]
    #[ignore = "requires Redis"]
    async fn redis_script_digests_match_embedded_lua() -> Result {
        let url = std::env::var("REDIS_URL").unwrap_or_else(|_| "redis://127.0.0.1:6379".into());
        let mut conn = RedisStore::from_url(&url).await?.conn;
        for (script, expected) in [
            (ROTATE_LUA, ROTATE_SHA1),
            (TOUCH_LUA, TOUCH_SHA1),
            (STORE_LUA, STORE_SHA1),
            (DESTROY_LUA, DESTROY_SHA1),
            (
                DESTROY_PRINCIPAL_SESSION_LUA,
                DESTROY_PRINCIPAL_SESSION_SHA1,
            ),
        ] {
            let actual: String = redis::cmd("SCRIPT")
                .arg("LOAD")
                .arg(script)
                .query_async(&mut conn)
                .await?;
            assert_eq!(actual, expected);
        }
        Ok(())
    }

    #[tokio::test]
    #[ignore = "requires Redis"]
    async fn removing_last_permanent_session_restores_principal_expiry() -> Result {
        let url = std::env::var("REDIS_URL").unwrap_or_else(|_| "redis://127.0.0.1:6379".into());
        let store = RedisStore::from_url(&url)
            .await?
            .with_prefix(format!("saysion-persist/{:016x}/", rand::random::<u64>()));
        let mut conn = store.conn.clone();
        let key = store.principal_key("alice");
        let mut timed = Session::new();
        timed.set_principal("alice");
        timed.expire_in(Duration::from_secs(60));
        store.store_session(timed).await?;
        for clear in [false, true] {
            let mut permanent = Session::new();
            permanent.set_principal("alice");
            let cookie = store.store_session(permanent).await?.unwrap();
            let ttl: i64 = conn.pttl(&key).await?;
            assert_eq!(ttl, -1);
            let mut loaded = store.load_session(cookie.clone()).await?.unwrap();
            if clear {
                loaded.clear_principal();
                store.store_session(loaded).await?;
                let unbound = store.load_session(cookie).await?.unwrap();
                store.destroy_session(unbound).await?;
            } else {
                store.destroy_session(loaded).await?;
            }
            let ttl: i64 = conn.pttl(&key).await?;
            assert!((1..=60_001).contains(&ttl));
        }

        // Removing a permanent sibling via `destroy_principal_except` while keeping
        // the timed session must also restore `PEXPIREAT` on the principal ZSET.
        let mut permanent = Session::new();
        permanent.set_principal("alice");
        let permanent_cookie = store.store_session(permanent).await?.unwrap();
        let ttl: i64 = conn.pttl(&key).await?;
        assert_eq!(ttl, -1);
        let members = principal_snapshot(&mut conn, &key).await?;
        assert_eq!(members.len(), 2);
        let permanent_id = Session::id_from_cookie_value(&permanent_cookie)?;
        let timed_id = members
            .into_iter()
            .find(|id| id != &permanent_id)
            .expect("timed session member");
        assert_eq!(store.destroy_principal_except("alice", &timed_id).await?, 1);
        assert!(store.load_session(permanent_cookie).await?.is_none());
        let ttl: i64 = conn.pttl(&key).await?;
        assert!((1..=60_001).contains(&ttl));
        assert_eq!(store.count_active().await?, 1);

        assert_eq!(store.destroy_principal("alice").await?, 1);
        assert_eq!(store.count_active().await?, 0);
        Ok(())
    }

    #[tokio::test]
    #[ignore = "requires Redis"]
    async fn principal_revocation_preserves_additions_and_rebindings_between_batches() -> Result {
        let url = std::env::var("REDIS_URL").unwrap_or_else(|_| "redis://127.0.0.1:6379".into());
        let store = RedisStore::from_url(&url)
            .await?
            .with_prefix(format!("saysion-revoke/{:016x}/", rand::random::<u64>()));
        let mut conn = store.conn.clone();
        let pkey = store.principal_key("alice");
        let mut cookies = std::collections::HashMap::new();
        for n in 1..=SCAN_BATCH_SIZE + 2 {
            let mut session = Session::new();
            session.set_principal("alice");
            let id = session.id();
            cookies.insert(id, store.store_session(session).await?.unwrap());
            if (SCAN_BATCH_SIZE - 1..=SCAN_BATCH_SIZE + 1).contains(&n) {
                assert_eq!(principal_snapshot(&mut conn, &pkey).await?.len(), n);
            }
        }
        let snapshot = principal_snapshot(&mut conn, &pkey).await?;
        let (first, rest) = snapshot.split_at(SCAN_BATCH_SIZE);
        assert_eq!(
            eval_principal_destroy_batch(&mut conn, &pkey, &store.prefix, first).await?,
            256
        );

        let mut new = Session::new();
        new.set_principal("alice");
        let added = store.store_session(new).await?.unwrap();
        let rebound = cookies[&rest[0]].clone();
        let mut moved = store.load_session(rebound.clone()).await?.unwrap();
        moved.set_principal("bob");
        store.store_session(moved).await?;
        assert_eq!(
            eval_principal_destroy_batch(&mut conn, &pkey, &store.prefix, rest).await?,
            1
        );
        assert!(store.load_session(added).await?.is_some());
        assert!(store.load_session(rebound).await?.is_some());
        assert_eq!(store.destroy_principal("alice").await?, 1);
        assert_eq!(store.destroy_principal("bob").await?, 1);
        assert_eq!(store.count().await?, 0);
        Ok(())
    }

    #[tokio::test]
    #[ignore = "requires Redis"]
    async fn real_redis_v0_8_0_rolling_upgrade_and_adversarial_decoys() -> Result {
        const V0_8_0_TOUCH_LUA: &str = with_principal_removal!(
            "\
local raw = redis.call('GET', KEYS[1])
if not raw then
    return 0
end
local ok, parsed = pcall(cjson.decode, raw)
if not ok or type(parsed) ~= 'table' then
    return -1
end
local pkey = ''
if type(parsed.principal) == 'string' then
    pkey = ARGV[8] .. parsed.principal
end
local ttl = tonumber(ARGV[3])
if ttl < 0 then
    redis.call('DEL', KEYS[1])
    if pkey ~= '' and ARGV[4] ~= '' then
        remove_members(pkey, ARGV[4])
    end
    return 1
end
local prefix = ARGV[1]
if string.sub(raw, 1, #prefix) ~= prefix then
    return -1
end
local data_pos = string.find(raw, ',\"data\":', #prefix + 1, true)
if not data_pos then
    return -1
end
local updated = ARGV[2] .. string.sub(raw, data_pos)
if ttl > 0 then
    redis.call('SET', KEYS[1], updated, 'PX', ttl)
else
    redis.call('SET', KEYS[1], updated)
end
if pkey ~= '' and ARGV[4] ~= '' then
    local score = tonumber(ARGV[5])
    local now_ms = tonumber(ARGV[6])
    local perm_score = tonumber(ARGV[7])
    redis.call('ZADD', pkey, score, ARGV[4])
    redis.call('ZREMRANGEBYSCORE', pkey, '-inf', now_ms)
    local top = redis.call('ZRANGE', pkey, -1, -1, 'WITHSCORES')
    if #top == 2 then
        local max_score = tonumber(top[2])
        if max_score >= perm_score then
            redis.call('PERSIST', pkey)
        else
            redis.call('PEXPIREAT', pkey, max_score)
        end
    end
end
return 1"
        );
        assert_eq!(
            sha1_hex(V0_8_0_TOUCH_LUA.as_bytes()),
            "0f97f58ff744d7aca4df9c9d53f2dabac7491e67"
        );

        let url = std::env::var("REDIS_URL").unwrap_or_else(|_| "redis://127.0.0.1:6379".into());
        let store = RedisStore::from_url(&url)
            .await?
            .with_prefix(format!("saysion-rolling/{:016x}/", rand::random::<u64>()));
        let mut conn = store.conn.clone();

        for maybe_principal in [
            None,
            Some("alice"),
            Some("a\"b\\c},\"v\":2,\"principal\":\"d\n\t\u{0007}🦀\\\\"),
        ] {
            let mut s = Session::new();
            if let Some(p) = maybe_principal {
                s.set_principal(p);
            }
            s.insert("principal", "decoy")?;
            s.insert("evil", "},\"v\":2,\"principal\":\"mallory\"")?;
            s.expire_in(Duration::from_secs(60));
            let id = s.id();
            let cookie = store.store_session(s).await?.unwrap();

            // Old v0.8.0 node executes literal V0_8_0_TOUCH_LUA in Redis Lua 5.1 VM.
            let old_exp = jiff::Timestamp::now() + jiff::SignedDuration::from_secs(300);
            let id_json = serde_json::to_string(&id)?;
            let exp_json = serde_json::to_string(&Some(old_exp))?;
            let expected_prefix = format!("{{\"id\":{id_json},\"expiry\":");
            let new_prefix = format!("{expected_prefix}{exp_json}");
            let v080_rc: i64 = redis::cmd("EVAL")
                .arg(V0_8_0_TOUCH_LUA)
                .arg(1)
                .arg(store.key(&id))
                .arg(&expected_prefix)
                .arg(&new_prefix)
                .arg(300_000_i64)
                .arg(&id)
                .arg(principal_score(Some(old_exp)))
                .arg(now_unix_millis())
                .arg(PERMANENT_PRINCIPAL_SCORE)
                .arg(store.principal_prefix())
                .query_async(&mut conn)
                .await?;
            assert_eq!(v080_rc, 1);

            // Current node loads, touches, rotates, and revokes cleanly.
            let mut loaded = store.load_session(cookie).await?.unwrap();
            assert_eq!(loaded.expiry(), Some(old_exp));
            assert_eq!(loaded.principal().as_deref(), maybe_principal);
            let new_exp = jiff::Timestamp::now() + jiff::SignedDuration::from_secs(600);
            loaded.set_expiry(new_exp);
            store.touch_session(loaded.clone()).await?;

            loaded.regenerate();
            let rotated_cookie = store.store_session(loaded).await?.unwrap();
            assert_eq!(store.destroy_principal("decoy").await?, 0);
            assert_eq!(store.destroy_principal("mallory").await?, 0);
            if let Some(p) = maybe_principal {
                assert_eq!(store.destroy_principal(p).await?, 1);
            } else {
                let reloaded = store.load_session(rotated_cookie.clone()).await?.unwrap();
                store.destroy_session(reloaded).await?;
            }
            assert!(store.load_session(rotated_cookie).await?.is_none());
        }
        store.clear_store().await?;
        Ok(())
    }

    #[test]
    fn redis_ttl_rounds_up_to_milliseconds() {
        assert_eq!(ttl_millis(Duration::ZERO).unwrap(), 1);
        assert_eq!(ttl_millis(Duration::from_nanos(1)).unwrap(), 1);
        assert_eq!(ttl_millis(Duration::from_micros(1_001)).unwrap(), 2);
        assert_eq!(ttl_millis(Duration::from_millis(1_999)).unwrap(), 1_999);
    }

    #[test]
    fn scan_prefix_escapes_glob_metacharacters() {
        assert_eq!(prefix_pattern(r"app*?[]\/"), r"app\*\?\[\]\\/*");
        assert_eq!(prefix_pattern("plain/"), "plain/*");
        assert_eq!(prefix_pattern(""), "*");
    }

    mod mock_resp {
        use std::collections::HashMap;
        use std::sync::{Arc, Mutex};
        use std::time::Duration;

        use tokio::io::{AsyncBufReadExt, AsyncReadExt, AsyncWriteExt, BufReader};
        use tokio::net::{TcpListener, TcpStream};
        use tokio::task::JoinHandle;

        use super::{
            DESTROY_LUA, DESTROY_PRINCIPAL_SESSION_LUA, DESTROY_PRINCIPAL_SESSION_SHA1,
            DESTROY_SHA1, PRINCIPAL_DESTROY_LUA, PRINCIPAL_SNAPSHOT_LUA, ROTATE_LUA, ROTATE_SHA1,
            STORE_LUA, STORE_SHA1, TOUCH_LUA, TOUCH_SHA1,
        };
        use crate::{RedisStore, Session, SessionConflict, SessionStore};

        #[derive(Default)]
        struct MockState {
            kv: HashMap<Vec<u8>, Vec<u8>>,
            zsets: HashMap<Vec<u8>, HashMap<Vec<u8>, i64>>,
            rotate_cached: bool,
            touch_cached: bool,
            store_cached: bool,
            destroy_cached: bool,
            destroy_principal_session_cached: bool,
            evalsha_calls: usize,
            eval_calls: usize,
            touch_evalsha_calls: usize,
            touch_eval_calls: usize,
            del_calls: usize,
            fast_tail_extractions: usize,
            fast_escaped_principal_decodes: usize,
            legacy_full_decodes: usize,
            simulate_v0_8_0_touch: bool,
        }

        struct MockRedis {
            url: String,
            state: Arc<Mutex<MockState>>,
            task: JoinHandle<()>,
        }

        impl Drop for MockRedis {
            fn drop(&mut self) {
                self.task.abort();
            }
        }

        async fn read_command(reader: &mut BufReader<TcpStream>) -> std::io::Result<Vec<Vec<u8>>> {
            let mut line = String::new();
            if reader.read_line(&mut line).await? == 0 {
                return Err(std::io::ErrorKind::UnexpectedEof.into());
            }
            let count: usize = line.trim().strip_prefix('*').unwrap().parse().unwrap();
            let mut args = Vec::with_capacity(count);
            for _ in 0..count {
                line.clear();
                reader.read_line(&mut line).await?;
                let size: usize = line.trim().strip_prefix('$').unwrap().parse().unwrap();
                let mut arg = vec![0; size];
                reader.read_exact(&mut arg).await?;
                let mut crlf = [0; 2];
                reader.read_exact(&mut crlf).await?;
                args.push(arg);
            }
            Ok(args)
        }

        fn extract_principal_mirror(
            state: &mut MockState,
            raw: &[u8],
        ) -> Result<Option<String>, ()> {
            let len = raw.len();
            if len >= 39 && raw.starts_with(b"{\"id\":\"") {
                if raw.ends_with(b"},\"v\":2}") {
                    state.fast_tail_extractions += 1;
                    return Ok(None);
                }
                if len >= 52 && raw.ends_with(b"\"}") {
                    let mut pos = len - 3;
                    let mut has_escape = false;
                    let mut valid_chars = true;
                    let mut open_quote = None;
                    while pos >= 27 {
                        let b = raw[pos];
                        if b == b'"' {
                            let mut slashes = 0usize;
                            let mut s = pos;
                            while s > 0 && raw[s - 1] == b'\\' {
                                slashes += 1;
                                s -= 1;
                            }
                            if slashes.is_multiple_of(2) {
                                open_quote = Some(pos);
                                break;
                            }
                            has_escape = true;
                            if s == 0 {
                                break;
                            }
                            pos = s - 1;
                        } else {
                            if b == b'\\' {
                                has_escape = true;
                            } else if b < 0x20 {
                                valid_chars = false;
                                break;
                            }
                            pos -= 1;
                        }
                    }
                    if valid_chars
                        && let Some(q) = open_quote
                        && raw.get(q - 20..q) == Some(b"},\"v\":2,\"principal\":")
                    {
                        if !has_escape {
                            if let Ok(s) = std::str::from_utf8(&raw[q + 1..len - 2]) {
                                state.fast_tail_extractions += 1;
                                return Ok(Some(s.to_owned()));
                            }
                        } else {
                            let mut arr_json = Vec::with_capacity(len - 1 - q + 2);
                            arr_json.push(b'[');
                            arr_json.extend_from_slice(&raw[q..len - 1]);
                            arr_json.push(b']');
                            if let Ok([decoded]) = serde_json::from_slice::<[String; 1]>(&arr_json)
                            {
                                state.fast_tail_extractions += 1;
                                state.fast_escaped_principal_decodes += 1;
                                return Ok(Some(decoded));
                            }
                        }
                    }
                }
            }
            state.legacy_full_decodes += 1;
            let parsed: serde_json::Value = serde_json::from_slice(raw).map_err(|_| ())?;
            let Some(obj) = parsed.as_object() else {
                return Err(());
            };
            let principal = obj
                .get("principal")
                .and_then(serde_json::Value::as_str)
                .map(str::to_owned);
            Ok(principal)
        }

        fn zset_add_and_prune(
            state: &mut MockState,
            pkey: &[u8],
            member: &[u8],
            score: i64,
            now_ms: i64,
        ) {
            if pkey.is_empty() || member.is_empty() {
                return;
            }
            let zset = state.zsets.entry(pkey.to_vec()).or_default();
            zset.insert(member.to_vec(), score);
            zset.retain(|_, &mut s| s > now_ms);
            if zset.is_empty() {
                state.zsets.remove(pkey);
            }
        }

        fn zset_remove(state: &mut MockState, pkey: &[u8], member: &[u8]) {
            if let Some(zset) = state.zsets.get_mut(pkey) {
                zset.remove(member);
                if zset.is_empty() {
                    state.zsets.remove(pkey);
                }
            }
        }

        fn exec_rotate(state: &mut MockState, args: &[Vec<u8>]) -> &'static [u8] {
            let old_key = &args[3];
            let new_key = &args[4];
            let new_pkey = &args[5];
            let payload = &args[6];
            let ttl: i64 = std::str::from_utf8(&args[7]).unwrap().parse().unwrap();
            let old_id = &args[8];
            let new_id = &args[9];
            let score: i64 = std::str::from_utf8(&args[10]).unwrap().parse().unwrap();
            let now_ms: i64 = std::str::from_utf8(&args[11]).unwrap().parse().unwrap();
            let principal_prefix = &args[13];
            let Some(old_raw) = state.kv.get(old_key).cloned() else {
                return b":0\r\n";
            };
            if state.kv.contains_key(new_key) {
                return b":0\r\n";
            }
            if ttl >= 0 {
                state.kv.insert(new_key.clone(), payload.clone());
            }
            state.kv.remove(old_key);
            if let Ok(Some(old_principal)) = extract_principal_mirror(state, &old_raw) {
                let mut old_pkey = principal_prefix.clone();
                old_pkey.extend_from_slice(old_principal.as_bytes());
                zset_remove(state, &old_pkey, old_id);
            }
            if ttl >= 0 {
                zset_add_and_prune(state, new_pkey, new_id, score, now_ms);
            }
            b":1\r\n"
        }

        // Exact mirror of saysion v0.8.0's TOUCH_LUA for bidirectional rolling-upgrade testing.
        fn exec_touch_v0_8_0(state: &mut MockState, args: &[Vec<u8>]) -> &'static [u8] {
            let key = &args[3];
            let expected_prefix = &args[4];
            let new_prefix = &args[5];
            let ttl: i64 = std::str::from_utf8(&args[6]).unwrap().parse().unwrap();
            let id = &args[7];
            let score: i64 = std::str::from_utf8(&args[8]).unwrap().parse().unwrap();
            let now_ms: i64 = std::str::from_utf8(&args[9]).unwrap().parse().unwrap();
            let principal_prefix = &args[11];
            let Some(raw) = state.kv.get(key).cloned() else {
                return b":0\r\n";
            };
            let Ok(parsed) = serde_json::from_slice::<serde_json::Value>(&raw) else {
                return b":-1\r\n";
            };
            let Some(obj) = parsed.as_object() else {
                return b":-1\r\n";
            };
            let pkey = obj
                .get("principal")
                .and_then(serde_json::Value::as_str)
                .map(|p| {
                    let mut k = principal_prefix.clone();
                    k.extend_from_slice(p.as_bytes());
                    k
                });
            if ttl < 0 {
                state.kv.remove(key);
                if let Some(pkey) = &pkey {
                    zset_remove(state, pkey, id);
                }
                return b":1\r\n";
            }
            if !raw.starts_with(expected_prefix) {
                return b":-1\r\n";
            }
            let tail = &raw[expected_prefix.len()..];
            let Some(rel_pos) = tail
                .windows(b",\"data\":".len())
                .position(|w| w == b",\"data\":")
            else {
                return b":-1\r\n";
            };
            let mut updated = Vec::with_capacity(new_prefix.len() + tail.len() - rel_pos);
            updated.extend_from_slice(new_prefix);
            updated.extend_from_slice(&tail[rel_pos..]);
            state.kv.insert(key.clone(), updated);
            if let Some(pkey) = &pkey {
                zset_add_and_prune(state, pkey, id, score, now_ms);
            }
            b":1\r\n"
        }

        fn exec_touch(state: &mut MockState, args: &[Vec<u8>]) -> &'static [u8] {
            if state.simulate_v0_8_0_touch {
                return exec_touch_v0_8_0(state, args);
            }
            let key = &args[3];
            let expected_prefix = &args[4];
            let new_prefix = &args[5];
            let ttl: i64 = std::str::from_utf8(&args[6]).unwrap().parse().unwrap();
            let id = &args[7];
            let score: i64 = std::str::from_utf8(&args[8]).unwrap().parse().unwrap();
            let now_ms: i64 = std::str::from_utf8(&args[9]).unwrap().parse().unwrap();
            let principal_prefix = &args[11];
            let Some(raw) = state.kv.get(key).cloned() else {
                return b":0\r\n";
            };
            let Ok(principal) = extract_principal_mirror(state, &raw) else {
                return b":-1\r\n";
            };
            let pkey = principal.map(|p| {
                let mut k = principal_prefix.clone();
                k.extend_from_slice(p.as_bytes());
                k
            });
            if ttl < 0 {
                state.kv.remove(key);
                if let Some(pkey) = &pkey {
                    zset_remove(state, pkey, id);
                }
                return b":1\r\n";
            }
            if !raw.starts_with(expected_prefix) {
                return b":-1\r\n";
            }
            let tail = &raw[expected_prefix.len()..];
            let Some(rel_pos) = tail
                .windows(b",\"data\":".len())
                .position(|w| w == b",\"data\":")
            else {
                return b":-1\r\n";
            };
            let old_exp = &tail[..rel_pos];
            if old_exp != b"null" {
                if old_exp.len() < 2
                    || old_exp.first() != Some(&b'"')
                    || old_exp.last() != Some(&b'"')
                {
                    return b":-1\r\n";
                }
                let inner_exp = &old_exp[1..old_exp.len() - 1];
                if inner_exp.contains(&b'"') || inner_exp.contains(&b'\\') {
                    return b":-1\r\n";
                }
            }
            let mut updated = Vec::with_capacity(new_prefix.len() + tail.len() - rel_pos);
            updated.extend_from_slice(new_prefix);
            updated.extend_from_slice(&tail[rel_pos..]);
            state.kv.insert(key.clone(), updated);
            if let Some(pkey) = &pkey {
                zset_add_and_prune(state, pkey, id, score, now_ms);
            }
            b":1\r\n"
        }

        fn exec_store(state: &mut MockState, args: &[Vec<u8>]) -> &'static [u8] {
            let key = &args[3];
            let new_pkey = &args[4];
            let payload = &args[5];
            let ttl: i64 = std::str::from_utf8(&args[6]).unwrap().parse().unwrap();
            let mode = std::str::from_utf8(&args[7]).unwrap();
            let id = &args[8];
            let score: i64 = std::str::from_utf8(&args[9]).unwrap().parse().unwrap();
            let now_ms: i64 = std::str::from_utf8(&args[10]).unwrap().parse().unwrap();
            let principal_prefix = &args[12];
            let old_raw = if mode == "XX" {
                let Some(existing) = state.kv.get(key).cloned() else {
                    return b":0\r\n";
                };
                Some(existing)
            } else {
                if state.kv.contains_key(key) {
                    return b":0\r\n";
                }
                None
            };
            let old_pkey = old_raw
                .as_deref()
                .and_then(|raw| extract_principal_mirror(state, raw).ok())
                .flatten()
                .map(|p| {
                    let mut k = principal_prefix.clone();
                    k.extend_from_slice(p.as_bytes());
                    k
                });
            if ttl < 0 {
                if mode == "XX" {
                    state.kv.remove(key);
                    if let Some(old_pkey) = &old_pkey {
                        zset_remove(state, old_pkey, id);
                    }
                }
                return b":1\r\n";
            }
            state.kv.insert(key.clone(), payload.clone());
            if let Some(old_pkey) = &old_pkey
                && old_pkey.as_slice() != new_pkey.as_slice()
            {
                zset_remove(state, old_pkey, id);
            }
            zset_add_and_prune(state, new_pkey, id, score, now_ms);
            b":1\r\n"
        }

        fn exec_destroy(state: &mut MockState, args: &[Vec<u8>]) -> &'static [u8] {
            let key = &args[3];
            let id = &args[4];
            let principal_prefix = &args[5];
            let Some(raw) = state.kv.remove(key) else {
                return b":0\r\n";
            };
            if let Ok(Some(principal)) = extract_principal_mirror(state, &raw) {
                let mut pkey = principal_prefix.clone();
                pkey.extend_from_slice(principal.as_bytes());
                zset_remove(state, &pkey, id);
            }
            b":1\r\n"
        }

        fn exec_principal_snapshot(state: &mut MockState, args: &[Vec<u8>]) -> Vec<u8> {
            let pkey = &args[3];
            let now_ms: i64 = std::str::from_utf8(&args[4]).unwrap().parse().unwrap();
            let mut members = Vec::new();
            if let Some(zset) = state.zsets.get_mut(pkey) {
                zset.retain(|_, &mut s| s > now_ms);
                members.extend(zset.keys().cloned());
                if zset.is_empty() {
                    state.zsets.remove(pkey);
                }
            }
            let mut resp = format!("*{}\r\n", members.len()).into_bytes();
            for m in members {
                resp.extend_from_slice(format!("${}\r\n", m.len()).as_bytes());
                resp.extend_from_slice(&m);
                resp.extend_from_slice(b"\r\n");
            }
            resp
        }

        fn exec_principal_destroy(state: &mut MockState, args: &[Vec<u8>]) -> Vec<u8> {
            let pkey = &args[3];
            let prefix = &args[4];
            let mut removed = 0usize;
            for member in &args[5..] {
                let indexed = state
                    .zsets
                    .get(pkey)
                    .is_some_and(|zset| zset.contains_key(member));
                if indexed {
                    let mut skey = prefix.clone();
                    skey.extend_from_slice(member);
                    if state.kv.remove(&skey).is_some() {
                        removed += 1;
                    }
                    zset_remove(state, pkey, member);
                }
            }
            format!(":{removed}\r\n").into_bytes()
        }

        fn exec_destroy_principal_session(state: &mut MockState, args: &[Vec<u8>]) -> Vec<u8> {
            let session_key = &args[3];
            let principal_key = &args[4];
            let expected_principal = &args[5];
            let session_id = &args[6];
            let Some(raw) = state.kv.get(session_key).cloned() else {
                zset_remove(state, principal_key, session_id);
                return b"*2\r\n:0\r\n$0\r\n\r\n".to_vec();
            };
            let Ok(rec_principal) = extract_principal_mirror(state, &raw) else {
                let mut out = format!("*2\r\n:-1\r\n${}\r\n", raw.len()).into_bytes();
                out.extend_from_slice(&raw);
                out.extend_from_slice(b"\r\n");
                return out;
            };
            if rec_principal.as_deref().map(str::as_bytes) != Some(expected_principal.as_slice()) {
                zset_remove(state, principal_key, session_id);
                return b"*2\r\n:0\r\n$0\r\n\r\n".to_vec();
            }
            state.kv.remove(session_key);
            zset_remove(state, principal_key, session_id);
            let mut out = format!("*2\r\n:1\r\n${}\r\n", raw.len()).into_bytes();
            out.extend_from_slice(&raw);
            out.extend_from_slice(b"\r\n");
            out
        }

        async fn spawn_mock_redis() -> std::io::Result<MockRedis> {
            let listener = TcpListener::bind("127.0.0.1:0").await?;
            let url = format!("redis://{}", listener.local_addr()?);
            let state = Arc::new(Mutex::new(MockState::default()));
            let shared = state.clone();
            let task = tokio::spawn(async move {
                while let Ok((socket, _)) = listener.accept().await {
                    let state = shared.clone();
                    tokio::spawn(async move {
                        let mut reader = BufReader::new(socket);
                        while let Ok(args) = read_command(&mut reader).await {
                            let cmd = String::from_utf8_lossy(&args[0]).to_ascii_uppercase();
                            let reply: Vec<u8> = {
                                let mut s = state.lock().unwrap();
                                match cmd.as_str() {
                                    "SET" => {
                                        let key = args[1].clone();
                                        let val = args[2].clone();
                                        let upper: Vec<String> = args[3..]
                                            .iter()
                                            .map(|a| {
                                                String::from_utf8_lossy(a).to_ascii_uppercase()
                                            })
                                            .collect();
                                        let nx = upper.iter().any(|a| a == "NX");
                                        let xx = upper.iter().any(|a| a == "XX");
                                        if (nx && s.kv.contains_key(&key))
                                            || (xx && !s.kv.contains_key(&key))
                                        {
                                            b"$-1\r\n".to_vec()
                                        } else {
                                            s.kv.insert(key, val);
                                            b"+OK\r\n".to_vec()
                                        }
                                    }
                                    "GET" => match s.kv.get(&args[1]) {
                                        Some(val) => {
                                            let mut out =
                                                format!("${}\r\n", val.len()).into_bytes();
                                            out.extend_from_slice(val);
                                            out.extend_from_slice(b"\r\n");
                                            out
                                        }
                                        None => b"$-1\r\n".to_vec(),
                                    },
                                    "MGET" => {
                                        let mut out =
                                            format!("*{}\r\n", args.len() - 1).into_bytes();
                                        for key in &args[1..] {
                                            match s.kv.get(key) {
                                                Some(val) => {
                                                    out.extend_from_slice(
                                                        format!("${}\r\n", val.len()).as_bytes(),
                                                    );
                                                    out.extend_from_slice(val);
                                                    out.extend_from_slice(b"\r\n");
                                                }
                                                None => out.extend_from_slice(b"$-1\r\n"),
                                            }
                                        }
                                        out
                                    }
                                    "DEL" => {
                                        s.del_calls += 1;
                                        let removed = usize::from(s.kv.remove(&args[1]).is_some());
                                        format!(":{removed}\r\n").into_bytes()
                                    }
                                    "EXISTS" => {
                                        let exists = usize::from(s.kv.contains_key(&args[1]));
                                        format!(":{exists}\r\n").into_bytes()
                                    }
                                    "SCAN" => {
                                        let keys: Vec<&[u8]> =
                                            s.kv.keys()
                                                .chain(s.zsets.keys())
                                                .map(Vec::as_slice)
                                                .collect();
                                        let mut out =
                                            format!("*2\r\n$1\r\n0\r\n*{}\r\n", keys.len())
                                                .into_bytes();
                                        for key in keys {
                                            out.extend_from_slice(
                                                format!("${}\r\n", key.len()).as_bytes(),
                                            );
                                            out.extend_from_slice(key);
                                            out.extend_from_slice(b"\r\n");
                                        }
                                        out
                                    }
                                    "UNLINK" => {
                                        let mut removed = 0usize;
                                        for key in &args[1..] {
                                            let hit_kv = s.kv.remove(key).is_some();
                                            let hit_zset = s.zsets.remove(key).is_some();
                                            removed += usize::from(hit_kv || hit_zset);
                                        }
                                        format!(":{removed}\r\n").into_bytes()
                                    }
                                    "EVALSHA" => {
                                        s.evalsha_calls += 1;
                                        if args[1] == ROTATE_SHA1.as_bytes() {
                                            if s.rotate_cached {
                                                exec_rotate(&mut s, &args).to_vec()
                                            } else {
                                                b"-NOSCRIPT No matching script. Please use EVAL.\r\n"
                                                    .to_vec()
                                            }
                                        } else if args[1] == TOUCH_SHA1.as_bytes() {
                                            s.touch_evalsha_calls += 1;
                                            if s.touch_cached {
                                                exec_touch(&mut s, &args).to_vec()
                                            } else {
                                                b"-NOSCRIPT No matching script. Please use EVAL.\r\n"
                                                    .to_vec()
                                            }
                                        } else if args[1] == STORE_SHA1.as_bytes() {
                                            if s.store_cached {
                                                exec_store(&mut s, &args).to_vec()
                                            } else {
                                                b"-NOSCRIPT No matching script. Please use EVAL.\r\n"
                                                    .to_vec()
                                            }
                                        } else if args[1] == DESTROY_SHA1.as_bytes() {
                                            if s.destroy_cached {
                                                exec_destroy(&mut s, &args).to_vec()
                                            } else {
                                                b"-NOSCRIPT No matching script. Please use EVAL.\r\n"
                                                    .to_vec()
                                            }
                                        } else if args[1]
                                            == DESTROY_PRINCIPAL_SESSION_SHA1.as_bytes()
                                        {
                                            if s.destroy_principal_session_cached {
                                                exec_destroy_principal_session(&mut s, &args)
                                            } else {
                                                b"-NOSCRIPT No matching script. Please use EVAL.\r\n"
                                                    .to_vec()
                                            }
                                        } else {
                                            panic!("unexpected EVALSHA digest");
                                        }
                                    }
                                    "EVAL" => {
                                        s.eval_calls += 1;
                                        if args[1] == ROTATE_LUA.as_bytes() {
                                            s.rotate_cached = true;
                                            exec_rotate(&mut s, &args).to_vec()
                                        } else if args[1] == TOUCH_LUA.as_bytes() {
                                            s.touch_eval_calls += 1;
                                            s.touch_cached = true;
                                            exec_touch(&mut s, &args).to_vec()
                                        } else if args[1] == STORE_LUA.as_bytes() {
                                            s.store_cached = true;
                                            exec_store(&mut s, &args).to_vec()
                                        } else if args[1] == DESTROY_LUA.as_bytes() {
                                            s.destroy_cached = true;
                                            exec_destroy(&mut s, &args).to_vec()
                                        } else if args[1]
                                            == DESTROY_PRINCIPAL_SESSION_LUA.as_bytes()
                                        {
                                            s.destroy_principal_session_cached = true;
                                            exec_destroy_principal_session(&mut s, &args)
                                        } else if args[1] == PRINCIPAL_SNAPSHOT_LUA.as_bytes() {
                                            exec_principal_snapshot(&mut s, &args)
                                        } else if args[1] == PRINCIPAL_DESTROY_LUA.as_bytes() {
                                            exec_principal_destroy(&mut s, &args)
                                        } else {
                                            panic!("unexpected EVAL script");
                                        }
                                    }
                                    _ => b"+OK\r\n".to_vec(),
                                }
                            };
                            if reader.get_mut().write_all(&reply).await.is_err() {
                                break;
                            }
                        }
                    });
                }
            });
            Ok(MockRedis { url, state, task })
        }

        #[tokio::test]
        async fn expired_saves_preserve_conflict_and_revision_contracts() -> crate::Result {
            let mock = spawn_mock_redis().await?;
            let store = RedisStore::from_url(&mock.url).await?;
            let past = jiff::Timestamp::now() - jiff::SignedDuration::from_secs(5);

            // 1. Fresh already-expired session must not DEL an unowned colliding key,
            // and when uncollided it must acknowledge its revision cleanly.
            let mut colliding = Session::new();
            let colliding_key = format!("saysion/{}", colliding.id()).into_bytes();
            mock.state
                .lock()
                .unwrap()
                .kv
                .insert(colliding_key.clone(), b"existing".to_vec());
            colliding.set_expiry(past);
            let err = store.store_session(colliding).await.unwrap_err();
            assert!(err.downcast_ref::<SessionConflict>().is_some());
            assert_eq!(mock.state.lock().unwrap().del_calls, 0);
            assert!(mock.state.lock().unwrap().kv.contains_key(&colliding_key));

            let mut fresh_expired = Session::new();
            fresh_expired.insert("k", 1)?;
            let observer = fresh_expired.clone();
            fresh_expired.set_expiry(past);
            assert!(store.store_session(fresh_expired).await?.is_none());
            assert!(!observer.data_changed());
            assert_eq!(mock.state.lock().unwrap().del_calls, 0);

            // 2. Loaded session saved with past expiry acknowledges revision on first
            // removal and returns SessionConflict if already removed.
            let original = Session::new();
            let mut live = original.clone();
            let cookie = store.store_session(original).await?.unwrap();
            let stale = store.load_session(cookie).await?.unwrap();
            let observer = live.clone();
            live.insert("updated", true)?;
            live.set_expiry(past);
            assert!(store.store_session(live).await?.is_none());
            assert!(!observer.data_changed());

            let mut stale = stale;
            stale.set_expiry(past);
            let err = store.store_session(stale).await.unwrap_err();
            assert!(err.downcast_ref::<SessionConflict>().is_some());
            Ok(())
        }

        #[tokio::test]
        async fn rotation_caches_evalsha_and_validates_expired_rotations() -> crate::Result {
            let mock = spawn_mock_redis().await?;
            let store = RedisStore::from_url(&mock.url).await?;
            let past = jiff::Timestamp::now() - jiff::SignedDuration::from_secs(5);

            // First rotation triggers EVALSHA -> NOSCRIPT -> EVAL, caching the script.
            let first_cookie = store.store_session(Session::new()).await?.unwrap();
            let mut first = store.load_session(first_cookie).await?.unwrap();
            first.regenerate();
            let second_cookie = store.store_session(first).await?.unwrap();
            {
                let s = mock.state.lock().unwrap();
                assert_eq!(s.evalsha_calls, 1);
                assert_eq!(s.eval_calls, 1);
            }

            // Second rotation (expired) uses cached EVALSHA directly without EVAL,
            // deletes the source, acknowledges data, and rejects stale replays.
            let mut rotating = store.load_session(second_cookie.clone()).await?.unwrap();
            let mut stale_rotating = store.load_session(second_cookie).await?.unwrap();
            let observer = rotating.clone();
            rotating.insert("step", 2)?;
            rotating.regenerate();
            rotating.set_expiry(past);
            assert!(store.store_session(rotating).await?.is_none());
            assert!(!observer.data_changed());
            {
                let s = mock.state.lock().unwrap();
                assert_eq!(s.evalsha_calls, 2);
                assert_eq!(s.eval_calls, 1);
            }

            stale_rotating.regenerate();
            stale_rotating.set_expiry(past);
            let err = store.store_session(stale_rotating).await.unwrap_err();
            assert!(err.downcast_ref::<SessionConflict>().is_some());
            Ok(())
        }

        #[tokio::test]
        async fn touch_renews_expiry_without_clobbering_concurrent_data_updates() -> crate::Result {
            let mock = spawn_mock_redis().await?;
            let store = RedisStore::from_url(&mock.url).await?;

            let mut seed = Session::new();
            seed.insert("cart", vec!["book"])?;
            seed.insert("nested_marker", r#"{"id":"x","data":{"inner":1}}"#)?;
            seed.expire_in(Duration::from_secs(30));
            let cookie = store.store_session(seed).await?.unwrap();

            // Simulate two concurrent requests loading the same session:
            // Request A writes new cart data; Request B is read-only with sliding expiry.
            let mut writer = store.load_session(cookie.clone()).await?.unwrap();
            let mut reader = store.load_session(cookie.clone()).await?.unwrap();

            writer.insert("cart", vec!["book", "pen"])?;
            assert!(store.store_session(writer).await?.is_none());

            let extended = jiff::Timestamp::now() + jiff::SignedDuration::from_secs(600);
            reader.set_expiry(extended);
            reader.insert("unsaved_local_draft", "ignore_me")?;
            let local_observer = reader.clone();
            assert!(store.touch_session(reader).await?.is_none());
            // Unsaved data changes were neither persisted nor falsely acknowledged.
            assert!(local_observer.data_changed());

            let reloaded = store.load_session(cookie.clone()).await?.unwrap();
            assert_eq!(reloaded.expiry(), Some(extended));
            assert_eq!(
                reloaded.get::<Vec<String>>("cart"),
                Some(vec!["book".to_owned(), "pen".to_owned()])
            );
            assert_eq!(
                reloaded.get::<String>("nested_marker").as_deref(),
                Some(r#"{"id":"x","data":{"inner":1}}"#)
            );
            assert_eq!(reloaded.get::<String>("unsaved_local_draft"), None);

            // Second touch uses cached TOUCH_SHA1 without falling back to EVAL.
            let mut second_touch = reloaded;
            second_touch.expire_in(Duration::from_secs(900));
            assert!(store.touch_session(second_touch).await?.is_none());
            {
                let s = mock.state.lock().unwrap();
                assert_eq!(s.touch_evalsha_calls, 2);
                assert_eq!(s.touch_eval_calls, 1);
            }

            // Touching a revoked session returns SessionConflict.
            let to_destroy = store.load_session(cookie.clone()).await?.unwrap();
            let mut stale_reader = store.load_session(cookie).await?.unwrap();
            store.destroy_session(to_destroy).await?;
            stale_reader.expire_in(Duration::from_secs(900));
            let err = store.touch_session(stale_reader).await.unwrap_err();
            assert!(err.downcast_ref::<SessionConflict>().is_some());
            Ok(())
        }

        #[tokio::test]
        async fn fast_tail_skips_full_decode_and_never_saved_destroy_skips_roundtrip()
        -> crate::Result {
            let mock = spawn_mock_redis().await?;
            let store = RedisStore::from_url(&mock.url).await?;

            // 1. Never-saved session destruction performs zero Redis commands.
            let mut unsaved = Session::new();
            unsaved.insert("draft", "local-only")?;
            store.destroy_session(unsaved).await?;
            {
                let s = mock.state.lock().unwrap();
                assert_eq!(s.evalsha_calls, 0);
                assert_eq!(s.eval_calls, 0);
                assert_eq!(s.del_calls, 0);
            }

            // 2. Special-character principal (containing quotes, backslashes, control chars,
            // emoji, and the exact `},"v":2,"principal":"` decoy substring) + large payload
            // never triggers full JSON decode across store (XX), touch, rotate, destroy,
            // and destroy_principal.
            let tricky_principal =
                "a\"b\\c},\"v\":2,\"principal\":\"d\n\t\u{0007}🦀,\"id\":\"decoy\\\\";
            let mut session = Session::new();
            session.set_principal(tricky_principal);
            session.insert("blob", "x".repeat(16_384))?;
            session.expire_in(Duration::from_secs(120));
            let cookie = store.store_session(session).await?.unwrap();

            // Update existing session (STORE_LUA XX), touch (TOUCH_LUA), rotate (ROTATE_LUA).
            let mut loaded = store.load_session(cookie).await?.unwrap();
            assert_eq!(loaded.principal().as_deref(), Some(tricky_principal));
            loaded.insert("step", 2_u32)?;
            store.store_session(loaded.clone()).await?;

            loaded.expire_in(Duration::from_secs(300));
            store.touch_session(loaded.clone()).await?;

            loaded.regenerate();
            let rotated_cookie = store.store_session(loaded).await?.unwrap();
            let after_rotate = store.load_session(rotated_cookie.clone()).await?.unwrap();
            assert_eq!(after_rotate.principal().as_deref(), Some(tricky_principal));
            assert_eq!(after_rotate.get::<u32>("step"), Some(2));
            assert_eq!(after_rotate.get::<String>("blob").unwrap().len(), 16_384);

            // Rebind principal -> cleans up old ZSET without full JSON decode.
            let mut rebinding = after_rotate;
            rebinding.set_principal("plain-principal");
            store.store_session(rebinding).await?;
            assert_eq!(store.destroy_principal(tricky_principal).await?, 0);
            let escaped_decodes = mock.state.lock().unwrap().fast_escaped_principal_decodes;
            assert_eq!(escaped_decodes, 4);

            // Destroy session (DESTROY_LUA) cleans up plain-principal ZSET with zero JSON decode at
            // all.
            let for_destroy = store.load_session(rotated_cookie).await?.unwrap();
            store.destroy_session(for_destroy).await?;
            assert_eq!(store.destroy_principal("plain-principal").await?, 0);

            let s = mock.state.lock().unwrap();
            assert_eq!(
                s.legacy_full_decodes, 0,
                "WireSession v2 records must never fall back to full-payload JSON decoding"
            );
            assert_eq!(
                s.fast_escaped_principal_decodes, escaped_decodes,
                "unescaped principal must not invoke even single-string JSON decode"
            );
            assert_eq!(s.fast_tail_extractions, 5);
            Ok(())
        }

        #[tokio::test]
        async fn adversarial_data_decoys_never_fool_tail_principal_extraction() -> crate::Result {
            let mock = spawn_mock_redis().await?;
            let store = RedisStore::from_url(&mock.url).await?;

            // Case 1: principal = None, data contains decoy "principal" keys and raw tail markers.
            let mut unbound = Session::new();
            unbound.insert("principal", "decoy")?;
            unbound.insert("v", 2_u8)?;
            unbound.insert(
                "nested",
                serde_json::json!({"v": 2, "principal": "nested-decoy"}),
            )?;
            unbound.insert("attack", "},\"v\":2,\"principal\":\"evil\"")?;
            unbound.expire_in(Duration::from_secs(60));
            let unbound_cookie = store.store_session(unbound).await?.unwrap();

            let mut loaded_unbound = store.load_session(unbound_cookie.clone()).await?.unwrap();
            assert_eq!(loaded_unbound.principal(), None);
            loaded_unbound.expire_in(Duration::from_secs(180));
            store.touch_session(loaded_unbound.clone()).await?;
            loaded_unbound.insert("extra", 1_u32)?;
            store.store_session(loaded_unbound).await?;
            assert!(mock.state.lock().unwrap().zsets.is_empty());

            // Case 2: principal = Some("alice"), data contains competing decoys.
            let mut bound = Session::new();
            bound.set_principal("alice");
            bound.insert("principal", "bob")?;
            bound.insert("evil", "},\"v\":2,\"principal\":\"mallory\"")?;
            bound.expire_in(Duration::from_secs(60));
            let bound_cookie = store.store_session(bound).await?.unwrap();

            let mut loaded_bound = store.load_session(bound_cookie.clone()).await?.unwrap();
            loaded_bound.expire_in(Duration::from_secs(300));
            store.touch_session(loaded_bound).await?;
            assert_eq!(store.destroy_principal("bob").await?, 0);
            assert_eq!(store.destroy_principal("mallory").await?, 0);
            assert_eq!(store.destroy_principal("decoy").await?, 0);
            assert_eq!(store.destroy_principal("evil").await?, 0);
            assert!(store.load_session(bound_cookie.clone()).await?.is_some());
            assert_eq!(store.destroy_principal("alice").await?, 1);
            assert!(store.load_session(bound_cookie).await?.is_none());

            let to_destroy = store.load_session(unbound_cookie.clone()).await?.unwrap();
            store.destroy_session(to_destroy).await?;
            assert!(store.load_session(unbound_cookie).await?.is_none());

            // Zero full-payload decodes and zero escaped-principal decodes occurred.
            {
                let s = mock.state.lock().unwrap();
                assert_eq!(s.legacy_full_decodes, 0);
                assert_eq!(s.fast_escaped_principal_decodes, 0);
                assert!(s.fast_tail_extractions >= 3);
            }

            // Case 3: Corrupted expiry header or truncated principal quote is rejected cleanly.
            let mut bad_seed = Session::new();
            bad_seed.expire_in(Duration::from_secs(60));
            let bad_cookie = store.store_session(bad_seed).await?.unwrap();
            let bad_id = Session::id_from_cookie_value(&bad_cookie)?;
            let mut loaded_for_corrupt = store.load_session(bad_cookie).await?.unwrap();
            mock.state.lock().unwrap().kv.insert(
                format!("saysion/{bad_id}").into_bytes(),
                format!(
                    "{{\"id\":{},\"expiry\":null,\"other\":{{\"x\":1,\"data\":{{}}}},\"v\":2}}",
                    serde_json::to_string(&bad_id)?
                )
                .into_bytes(),
            );
            loaded_for_corrupt.expire_in(Duration::from_secs(300));
            let err = store.touch_session(loaded_for_corrupt).await.unwrap_err();
            assert!(matches!(err, crate::SessionError::Codec(_)));

            let mut trunc_seed = Session::new();
            trunc_seed.expire_in(Duration::from_secs(60));
            let trunc_cookie = store.store_session(trunc_seed).await?.unwrap();
            let trunc_id = Session::id_from_cookie_value(&trunc_cookie)?;
            let mut loaded_for_trunc = store.load_session(trunc_cookie).await?.unwrap();
            mock.state.lock().unwrap().kv.insert(
                format!("saysion/{trunc_id}").into_bytes(),
                format!(
                    "{{\"id\":{},\"expiry\":null,\"data\":{{}},\"v\":2,\"principal\":\"abc\\\"}}",
                    serde_json::to_string(&trunc_id)?
                )
                .into_bytes(),
            );
            loaded_for_trunc.expire_in(Duration::from_secs(300));
            let err = store.touch_session(loaded_for_trunc).await.unwrap_err();
            assert!(matches!(err, crate::SessionError::Codec(_)));
            Ok(())
        }

        #[tokio::test]
        async fn v0_8_0_and_current_nodes_interoperate_bidirectionally() -> crate::Result {
            let mock = spawn_mock_redis().await?;
            let store = RedisStore::from_url(&mock.url).await?;

            // 1. Current node writes both unbound and principal-bound sessions.
            // Verify wire payload is 100% byte-for-byte identical to v0.8.0 Session JSON,
            // and an old v0.8.0 node's TOUCH_LUA touches both without -1 Codec errors.
            for maybe_principal in [None, Some("rolling:alice"), Some("quote:\"bob\"\\ops")] {
                let mut created = Session::new();
                if let Some(p) = maybe_principal {
                    created.set_principal(p);
                }
                created.insert("payload", "y".repeat(4096))?;
                created.expire_in(Duration::from_secs(60));
                let expected_v0_8_0_json = serde_json::to_string(&created)?;
                let id = created.id();
                let cookie = store.store_session(created).await?.unwrap();

                let raw_in_redis = String::from_utf8(
                    mock.state
                        .lock()
                        .unwrap()
                        .kv
                        .get(format!("saysion/{id}").as_bytes())
                        .unwrap()
                        .clone(),
                )
                .unwrap();
                assert_eq!(raw_in_redis, expected_v0_8_0_json);

                // Simulate old v0.8.0 node touching the record written by current node.
                let mut loaded_on_old = store.load_session(cookie.clone()).await?.unwrap();
                let old_extended = jiff::Timestamp::now() + jiff::SignedDuration::from_secs(300);
                loaded_on_old.set_expiry(old_extended);
                mock.state.lock().unwrap().simulate_v0_8_0_touch = true;
                store.touch_session(loaded_on_old).await?;
                mock.state.lock().unwrap().simulate_v0_8_0_touch = false;

                // Current node loads & touches the record touched by v0.8.0 with ZERO full decodes.
                let decodes_before = mock.state.lock().unwrap().legacy_full_decodes;
                let mut loaded_on_new = store.load_session(cookie.clone()).await?.unwrap();
                assert_eq!(loaded_on_new.expiry(), Some(old_extended));
                assert_eq!(loaded_on_new.principal().as_deref(), maybe_principal);
                assert_eq!(loaded_on_new.get::<String>("payload").unwrap().len(), 4096);

                let new_extended = jiff::Timestamp::now() + jiff::SignedDuration::from_secs(600);
                loaded_on_new.set_expiry(new_extended);
                store.touch_session(loaded_on_new).await?;
                assert_eq!(
                    mock.state.lock().unwrap().legacy_full_decodes,
                    decodes_before,
                    "current node must fast-path records touched/written by v0.8.0"
                );

                // Rotate on current node, then touch on v0.8.0 node again.
                let mut rotating = store.load_session(cookie).await?.unwrap();
                rotating.regenerate();
                let rotated_cookie = store.store_session(rotating).await?.unwrap();
                assert_eq!(
                    mock.state.lock().unwrap().legacy_full_decodes,
                    decodes_before
                );

                let mut after_rotate_on_old =
                    store.load_session(rotated_cookie.clone()).await?.unwrap();
                after_rotate_on_old.expire_in(Duration::from_secs(900));
                mock.state.lock().unwrap().simulate_v0_8_0_touch = true;
                store.touch_session(after_rotate_on_old).await?;
                mock.state.lock().unwrap().simulate_v0_8_0_touch = false;

                if let Some(p) = maybe_principal {
                    assert_eq!(store.destroy_principal(p).await?, 1);
                    assert!(store.load_session(rotated_cookie).await?.is_none());
                } else {
                    let done = store.load_session(rotated_cookie.clone()).await?.unwrap();
                    store.destroy_session(done).await?;
                    assert!(store.load_session(rotated_cookie).await?.is_none());
                }
            }
            assert_eq!(mock.state.lock().unwrap().legacy_full_decodes, 0);

            // 2. Legacy v1 record (string-wrapped values, no `v` field) still falls back cleanly
            // and upgrades to WireSession v2 upon store_session.
            let seed_v1 = Session::new();
            let v1_id = seed_v1.id();
            let v1_cookie = seed_v1.into_cookie_value().unwrap();
            let legacy_v1_json = format!(
                "{{\"id\":{},\"expiry\":null,\"data\":{{\"count\":\"42\"}}}}",
                serde_json::to_string(&v1_id)?
            );
            mock.state.lock().unwrap().kv.insert(
                format!("saysion/{v1_id}").into_bytes(),
                legacy_v1_json.into_bytes(),
            );

            let mut loaded_v1 = store.load_session(v1_cookie.clone()).await?.unwrap();
            assert_eq!(loaded_v1.get::<u64>("count"), Some(42));
            loaded_v1.expire_in(Duration::from_secs(120));
            store.touch_session(loaded_v1).await?;
            assert_eq!(mock.state.lock().unwrap().legacy_full_decodes, 1);

            let mut to_upgrade = store.load_session(v1_cookie.clone()).await?.unwrap();
            to_upgrade.set_principal("upgraded:user");
            store.store_session(to_upgrade).await?;
            assert_eq!(mock.state.lock().unwrap().legacy_full_decodes, 2);

            let mut upgraded = store.load_session(v1_cookie.clone()).await?.unwrap();
            upgraded.expire_in(Duration::from_secs(300));
            store.touch_session(upgraded).await?;
            assert_eq!(
                mock.state.lock().unwrap().legacy_full_decodes,
                2,
                "upgraded v2 record must use fast tail extraction without full decode"
            );
            assert_eq!(store.destroy_principal("upgraded:user").await?, 1);
            assert!(store.load_session(v1_cookie).await?.is_none());
            Ok(())
        }

        #[tokio::test]
        async fn destroy_principal_except_batches_and_count_active_excludes_principal_zsets()
        -> crate::Result {
            use crate::{ActiveSessionStore, PrincipalSessionStore};

            let mock = spawn_mock_redis().await?;
            let store = RedisStore::from_url(&mock.url).await?;

            // Unrelated key outside `saysion/` prefix must never be counted.
            mock.state
                .lock()
                .unwrap()
                .kv
                .insert(b"other-app/key".to_vec(), b"unrelated".to_vec());

            let mut keep = Session::new();
            keep.set_principal("alice");
            keep.insert("role", "current-device")?;
            let keep_id = keep.id();
            let keep_cookie = store.store_session(keep).await?.unwrap();

            // Create 260 sibling sessions for `alice` so revocation spans >1 batch of 256.
            let mut sibling_cookies = Vec::with_capacity(260);
            for idx in 0..260 {
                let mut sibling = Session::new();
                sibling.set_principal("alice");
                sibling.insert("idx", idx)?;
                sibling_cookies.push(store.store_session(sibling).await?.unwrap());
            }

            let mut bob = Session::new();
            bob.set_principal("bob");
            let bob_cookie = store.store_session(bob).await?.unwrap();

            // `count_active` counts the 262 live sessions while excluding both
            // `saysion/principal:alice` / `saysion/principal:bob` ZSET keys and
            // `other-app/key`.
            assert_eq!(store.count_active().await?, 262);
            assert_eq!(ActiveSessionStore::count_active(&store).await?, 262);

            let removed =
                PrincipalSessionStore::destroy_principal_except(&store, "alice", &keep_id).await?;
            assert_eq!(removed, 260);

            // `keep_cookie` and `bob_cookie` remain active; all 260 siblings are gone.
            let loaded_keep = store.load_session(keep_cookie.clone()).await?.unwrap();
            assert_eq!(
                loaded_keep.get::<String>("role").as_deref(),
                Some("current-device")
            );
            assert!(store.load_session(bob_cookie.clone()).await?.is_some());
            for cookie in sibling_cookies {
                assert!(store.load_session(cookie).await?.is_none());
            }
            assert_eq!(store.count_active().await?, 2);

            // Calling again with the same `keep_id` removes 0; calling with a non-existent
            // `keep_id` removes the kept session and cleans up `alice`'s ZSET.
            assert_eq!(store.destroy_principal_except("alice", &keep_id).await?, 0);
            assert_eq!(
                store
                    .destroy_principal_except("alice", "missing-id")
                    .await?,
                1
            );
            assert!(store.load_session(keep_cookie).await?.is_none());
            assert!(store.load_session(bob_cookie).await?.is_some());
            assert_eq!(store.count_active().await?, 1);
            assert!(
                !mock
                    .state
                    .lock()
                    .unwrap()
                    .zsets
                    .contains_key(b"saysion/principal:alice".as_slice())
            );
            Ok(())
        }

        #[tokio::test]
        async fn list_principal_batches_mget_and_destroy_principal_session_blocks_idor()
        -> crate::Result {
            use crate::PrincipalSessionStore;

            let mock = spawn_mock_redis().await?;
            let store = RedisStore::from_url(&mock.url).await?;

            // Insert 260 active sessions for `alice` (> SCAN_BATCH_SIZE = 256)
            // so `list_principal` exercises multi-batch MGET and deterministic ID sorting.
            let mut alice_ids = Vec::with_capacity(260);
            let mut first_cookie = None;
            for idx in 0..260_u32 {
                let mut s = Session::new();
                s.set_principal("alice");
                s.insert("device_idx", idx)?;
                if idx % 2 == 0 {
                    s.expire_in(Duration::from_secs(300));
                }
                alice_ids.push(s.id());
                let cookie = store.store_session(s).await?.unwrap();
                if idx == 0 {
                    first_cookie = Some(cookie);
                }
            }

            // Add an expired record whose JSON expiry is already in the past
            // (simulating sub-millisecond expiry before Redis PX eviction).
            let mut sub_ms_expired = Session::new();
            sub_ms_expired.set_principal("alice");
            sub_ms_expired.insert("device_idx", 999_u32)?;
            sub_ms_expired.expire_in(Duration::from_secs(60));
            let expired_id = sub_ms_expired.id();
            let _ = store.store_session(sub_ms_expired).await?.unwrap();
            {
                let past = jiff::Timestamp::now() - jiff::SignedDuration::from_millis(5);
                let mut expired_wire = Session::new();
                expired_wire.set_principal("alice");
                expired_wire.set_expiry(past);
                let patched_json = serde_json::to_string(&expired_wire)?.replace(
                    &serde_json::to_string(&expired_wire.id())?,
                    &serde_json::to_string(&expired_id)?,
                );
                mock.state.lock().unwrap().kv.insert(
                    format!("saysion/{expired_id}").into_bytes(),
                    patched_json.into_bytes(),
                );
            }

            let mut bob = Session::new();
            bob.set_principal("bob");
            bob.insert("device", "bob-mac")?;
            let bob_id = bob.id();
            let bob_cookie = store.store_session(bob).await?.unwrap();

            let mut anon = Session::new();
            anon.insert("guest", true)?;
            let anon_id = anon.id();
            let anon_cookie = store.store_session(anon).await?.unwrap();

            let listed = PrincipalSessionStore::list_principal(&store, "alice").await?;
            assert_eq!(listed.len(), 260);
            let mut sorted_expected = alice_ids.clone();
            sorted_expected.sort();
            assert_eq!(
                listed.iter().map(|snap| snap.id()).collect::<Vec<_>>(),
                sorted_expected
                    .iter()
                    .map(String::as_str)
                    .collect::<Vec<_>>()
            );
            assert!(
                listed.iter().all(|snap| snap.principal() == Some("alice")
                    && snap.get::<u32>("device_idx").is_some())
            );

            // 1. IDOR attempt: Alice cannot revoke Bob's session or an anonymous session.
            assert!(
                !PrincipalSessionStore::destroy_principal_session(&store, "alice", &bob_id).await?
            );
            assert!(
                !PrincipalSessionStore::destroy_principal_session(&store, "alice", &anon_id)
                    .await?
            );
            assert!(store.load_session(bob_cookie.clone()).await?.is_some());
            assert!(store.load_session(anon_cookie.clone()).await?.is_some());
            assert!(
                mock.state.lock().unwrap().destroy_principal_session_cached,
                "first call caches DESTROY_PRINCIPAL_SESSION_LUA after NOSCRIPT"
            );

            // 2. Already-expired own session returns Ok(false) and cleans up key + ZSET entry.
            let eval_before = mock.state.lock().unwrap().eval_calls;
            assert!(
                !store
                    .destroy_principal_session("alice", &expired_id)
                    .await?
            );
            assert_eq!(
                mock.state.lock().unwrap().eval_calls,
                eval_before,
                "subsequent calls use cached EVALSHA without EVAL"
            );
            assert!(
                !mock
                    .state
                    .lock()
                    .unwrap()
                    .kv
                    .contains_key(format!("saysion/{expired_id}").as_bytes())
            );

            // 3. Own active session returns Ok(true) once, then Ok(false).
            let target_id = &alice_ids[0];
            assert!(store.destroy_principal_session("alice", target_id).await?);
            assert!(!store.destroy_principal_session("alice", target_id).await?);
            assert!(store.load_session(first_cookie.unwrap()).await?.is_none());
            assert_eq!(store.list_principal("alice").await?.len(), 259);
            assert_eq!(store.list_principal("bob").await?.len(), 1);
            Ok(())
        }
    }
}
