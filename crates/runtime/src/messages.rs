//! Owner-local message IDs. Committing the row precedes publishing its event.
use crate::{
    core::{Error, Result, message::Message},
    store,
};
use rusqlite::{Connection, OptionalExtension, params};
use serde_json::{Value, json};
use std::path::Path;

mod database;
mod monitor;
use database::open;
pub use database::{Database, reap_idle, run};
pub(crate) use database::{DrainDeadline, MemberStore, run_inbox};
pub(crate) use monitor::Monitor;
mod lookups;
pub use lookups::{observed, resource, uid_for};
mod operations;
mod recall;
mod recent;
pub use operations::{claim_operation, finish_operation};
pub use recall::recall;
pub use recent::{
    recent, recent_local, recent_with_details, recent_with_metadata, save_recent,
    save_recent_details, save_sync,
};

fn db_error(_: rusqlite::Error) -> Error {
    Error {
        code: "MESSAGE_INDEX_IO",
    }
}

// 只在收信内部区分可安全重试的锁冲突，公开接口仍返回原有错误码。
#[derive(Debug)]
pub(crate) enum ReceiveError {
    Busy,
    Failed(Error),
    Unknown(Error),
}
type ReceiveResult<T> = std::result::Result<T, ReceiveError>;

impl From<Error> for ReceiveError {
    fn from(error: Error) -> Self {
        Self::Failed(error)
    }
}

impl ReceiveError {
    // 仅用于尚未进入写事务的步骤。不能把事务内部、提交或任务异常当成锁重试。
    fn before_write(error: rusqlite::Error) -> Self {
        if error.sqlite_error_code() == Some(rusqlite::ErrorCode::DatabaseBusy) {
            Self::Busy
        } else {
            Self::Failed(db_error(error))
        }
    }

    pub(crate) fn into_error(self) -> Error {
        match self {
            Self::Busy => Error {
                code: "MESSAGE_INDEX_IO",
            },
            Self::Failed(e) | Self::Unknown(e) => e,
        }
    }
}

fn initialize(conn: &Connection) -> ReceiveResult<()> {
    const VERSION: u32 = 5;
    let version: u32 = conn
        .pragma_query_value(None, "user_version", |r| r.get(0))
        .map_err(ReceiveError::before_write)?;
    if version >= VERSION {
        return Ok(());
    }
    let tx = rusqlite::Transaction::new_unchecked(conn, rusqlite::TransactionBehavior::Immediate)
        .map_err(ReceiveError::before_write)?;
    let version: u32 = tx
        .pragma_query_value(None, "user_version", |r| r.get(0))
        .map_err(db_error)?;
    if version >= VERSION {
        return tx.commit().map_err(|e| ReceiveError::Failed(db_error(e)));
    }
    // Version 1's history backfill must only run for uninitialized databases.
    // Upgrading query indexes never rewrites messages or latest-message state.
    if version < 1 {
        tx.execute_batch(
        "CREATE TABLE IF NOT EXISTS messages (
        id INTEGER PRIMARY KEY CHECK(id BETWEEN 1 AND 2147483647),
        identity TEXT NOT NULL UNIQUE, kind TEXT NOT NULL, peer INTEGER NOT NULL,
        timestamp INTEGER NOT NULL, event TEXT NOT NULL);
        CREATE TABLE IF NOT EXISTS message_aliases(identity TEXT PRIMARY KEY,id INTEGER NOT NULL);
        CREATE TABLE IF NOT EXISTS notifications(identity TEXT PRIMARY KEY);
        CREATE TABLE IF NOT EXISTS pokes(id TEXT PRIMARY KEY,record TEXT NOT NULL,recalled INTEGER NOT NULL DEFAULT 0);
        CREATE TABLE IF NOT EXISTS reactions(peer INTEGER NOT NULL,sequence INTEGER NOT NULL,code TEXT NOT NULL,count INTEGER NOT NULL,timestamp INTEGER NOT NULL,PRIMARY KEY(peer,sequence,code));
        CREATE TABLE IF NOT EXISTS receipt_claims(id INTEGER PRIMARY KEY);
        CREATE TABLE IF NOT EXISTS operation_results(identity TEXT PRIMARY KEY,delivery TEXT NOT NULL);
        CREATE TABLE IF NOT EXISTS group_invites(group_id INTEGER NOT NULL,sequence TEXT NOT NULL,invitor INTEGER NOT NULL,uid TEXT NOT NULL,timestamp INTEGER NOT NULL,handled INTEGER NOT NULL DEFAULT 0,PRIMARY KEY(group_id,sequence,invitor));
        CREATE TABLE IF NOT EXISTS recent_contacts(kind TEXT NOT NULL,peer INTEGER NOT NULL,timestamp INTEGER NOT NULL,contact TEXT NOT NULL,PRIMARY KEY(kind,peer));
        CREATE TABLE IF NOT EXISTS recent_sync(id INTEGER PRIMARY KEY CHECK(id=1),unsupported INTEGER NOT NULL CHECK(unsupported>=0));
        CREATE TABLE IF NOT EXISTS recent_sync_details(id INTEGER PRIMARY KEY CHECK(id=1),details TEXT NOT NULL);
        CREATE INDEX IF NOT EXISTS messages_peer ON messages(kind,peer,timestamp,id);",
    )
    .map_err(db_error)?;
        tx.execute_batch(include_str!("messages/latest.sql"))
            .map_err(db_error)?;
    }
    if version < 2 {
        tx.execute_batch(include_str!("messages/queries.sql"))
            .map_err(db_error)?;
    }
    if version < 3 {
        tx.execute_batch(include_str!("messages/lookups.sql"))
            .map_err(db_error)?;
    }
    // 旧记录没有可靠的发布来源，沿用原来的去重语义，不在升级或重连时重放。
    tx.execute_batch(
        "CREATE TABLE IF NOT EXISTS history_only(id INTEGER PRIMARY KEY);
         CREATE TRIGGER IF NOT EXISTS history_only_delete AFTER DELETE ON messages BEGIN
             DELETE FROM history_only WHERE id=OLD.id;
         END;
         CREATE INDEX IF NOT EXISTS messages_private_sequence ON messages(
             peer,json_extract(event,'$.message_seq')) WHERE kind='private';
         CREATE INDEX IF NOT EXISTS messages_private_nt ON messages(
             peer,json_extract(event,'$.nt_sequence')) WHERE kind='private';",
    )
    .map_err(db_error)?;
    tx.execute_batch(include_str!("messages/private_receipts.sql"))
        .map_err(db_error)?;
    tx.pragma_update(None, "user_version", VERSION)
        .map_err(db_error)?;
    tx.commit().map_err(|e| ReceiveError::Failed(db_error(e)))
}
fn event_json(raw: String, id: i64) -> Result<Value> {
    let mut v: Value = serde_json::from_str(&raw).map_err(|_| Error {
        code: "MESSAGE_INDEX_INVALID",
    })?;
    v["message_id"] = id.into();
    Ok(v)
}
fn same_temporary_route(old: &Value, event: &Value) -> Result<()> {
    if old["sub_type"] == "group" || event["sub_type"] == "group" {
        crate::core::check(
            old["sub_type"] == event["sub_type"] && old["group_id"] == event["group_id"],
            "MESSAGE_IDENTITY_CONFLICT",
        )?;
    }
    Ok(())
}
pub fn insert(root: &Path, key: &str, event: Value, peer: i64) -> Result<Option<Value>> {
    let mut conn = open(root)?;
    let tx = conn
        .transaction_with_behavior(rusqlite::TransactionBehavior::Immediate)
        .map_err(db_error)?;
    let (event, change) = insert_on(&tx, key, event, peer, Source::Index)?;
    tx.commit().map_err(db_error)?;
    Ok((change != Change::Existing).then_some(event))
}

enum Source {
    Index,
    Push,
    Receipt,
}

#[derive(PartialEq, Eq)]
enum Change {
    Inserted,
    Claimed,
    Alias,
    Existing,
}

impl Change {
    fn publish(&self) -> bool {
        matches!(self, Self::Inserted | Self::Claimed)
    }
}

// 在合并前从同一写事务领取历史行，权限和发布权共用这一次判定。
// 仅推送和新匹配的回执别名可以领取；重复回执仍按原规则报冲突。
fn claim_live(tx: &Connection, id: i64, source: Source, change: Change) -> Result<Change> {
    let live = match source {
        Source::Index => false,
        Source::Push => true,
        Source::Receipt => change == Change::Alias,
    };
    if live
        && tx
            .execute("DELETE FROM history_only WHERE id=?1", [id])
            .map_err(db_error)?
            == 1
    {
        return Ok(Change::Claimed);
    }
    Ok(change)
}

/// 本地已确认发送仍需返回稳定 ID，即使 QQ 回推已经发布过该消息。
pub fn record_sent(
    root: &Path,
    key: &str,
    event: Value,
    peer: i64,
) -> Result<Option<(Value, bool)>> {
    let mut conn = open(root)?;
    let tx = conn
        .transaction_with_behavior(rusqlite::TransactionBehavior::Immediate)
        .map_err(db_error)?;
    let (mut event, change) = insert_on(&tx, key, event, peer, Source::Receipt)?;
    if change == Change::Existing {
        return Ok(None);
    }
    tx.commit().map_err(db_error)?;
    event["post_type"] = "message_sent".into();
    Ok(Some((event, change.publish())))
}

// 私聊 NT 序号为零等同于缺失。回执和已存记录不一定经过当前解码器。
fn normalize_private_nt(event: &mut Value) -> bool {
    let zero = event["message_type"] == "private" && event["nt_sequence"] == 0;
    if zero {
        event["nt_sequence"] = Value::Null;
    }
    zero
}

// 旧回执的推送别名可能仍含 NT 序号。换用更完整的正文时，不能连同错误序号一起换回去。
fn preserve_receipt_client(event: &mut Value, client: Option<u32>) {
    if let Some(client) = client {
        event["message_seq"] = client.into();
        event["client_sequence"] = client.into();
    }
}

// 正文可以补全，权限只取首次实时发布的快照。未知时三个字段都要缺省。
fn merge_group_sender(selected: &mut Value, other: &Value, take_permissions: bool) {
    if selected["message_type"] != "group" {
        return;
    }
    let other = &other["sender"];
    let Some(sender) = selected.get_mut("sender").and_then(Value::as_object_mut) else {
        if take_permissions && other.is_object() {
            selected["sender"] = other.clone();
        }
        return;
    };
    for key in ["nickname", "card"] {
        if sender
            .get(key)
            .and_then(Value::as_str)
            .is_none_or(str::is_empty)
            && other[key].as_str().is_some_and(|s| !s.is_empty())
        {
            sender.insert(key.into(), other[key].clone());
        }
    }
    if take_permissions {
        for key in ["role", "is_admin", "is_owner"] {
            if let Some(value) = other.get(key) {
                sender.insert(key.into(), value.clone());
            } else {
                sender.remove(key);
            }
        }
    }
}

fn insert_on(
    tx: &Connection,
    key: &str,
    mut event: Value,
    peer: i64,
    source: Source,
) -> Result<(Value, Change)> {
    normalize_private_nt(&mut event);
    let stored = |r: &rusqlite::Row<'_>| -> rusqlite::Result<(i64, String, Option<u32>)> {
        Ok((r.get(0)?, r.get(1)?, r.get(2)?))
    };
    let existing = tx
        .prepare_cached(
            "SELECT m.id,m.event,m.receipt_client FROM message_events m WHERE m.identity=?1
            OR m.id=(SELECT id FROM message_aliases WHERE identity=?1) LIMIT 1",
        )
        .map_err(db_error)?
        .query_row([key], stored)
        .optional()
        .map_err(db_error)?;
    if let Some((id, raw, receipt_client)) = existing {
        let mut old: Value = serde_json::from_str(&raw).map_err(|_| Error {
            code: "MESSAGE_INDEX_INVALID",
        })?;
        let normalized = normalize_private_nt(&mut old);
        crate::core::check(
            ["message_random", "qq_message_uid", "nt_sequence"]
                .iter()
                .all(|key| {
                    old[*key].is_null() || event[*key].is_null() || old[*key] == event[*key]
                }),
            "MESSAGE_IDENTITY_CONFLICT",
        )?;
        same_temporary_route(&old, &event)?;
        let change = claim_live(tx, id, source, Change::Existing)?;
        // 历史与实时消息可以互补正文和身份字段，不能用缺失字段覆盖已知值。
        let richer_body = event["message"]
            .as_array()
            .is_some_and(|p| p.len() > old["message"].as_array().map_or(0, Vec::len));
        let mut merged = if richer_body {
            merge_group_sender(&mut event, &old, change != Change::Claimed);
            event.take()
        } else {
            let mut merged = old.clone();
            merge_group_sender(&mut merged, &event, change == Change::Claimed);
            merged
        };
        for key in [
            "sub_appid",
            "nt_sequence",
            "qq_message_uid",
            "client_sequence",
        ] {
            if !old[key].is_null() {
                merged[key] = old[key].clone();
            } else if !event[key].is_null() {
                merged[key] = event[key].clone();
            }
        }
        preserve_receipt_client(&mut merged, receipt_client);
        if normalized || merged != old {
            tx.execute(
                "UPDATE messages SET event=?1 WHERE id=?2",
                params![merged.to_string(), id],
            )
            .map_err(db_error)?;
        }
        merged["message_id"] = id.into();
        return Ok((merged, change));
    }
    let private = event["message_type"] == "private";
    let sequence = event[if private {
        "nt_sequence"
    } else {
        "message_seq"
    }]
    .as_i64()
    .filter(|n| *n > 0);
    let client = event["client_sequence"].as_i64().filter(|n| *n > 0);
    if event["user_id"] == event["self_id"]
        && (sequence.is_some() || (private && client.is_some()))
        && event["message_random"].as_u64().is_some_and(|n| n > 0)
    {
        // 私聊回推可能缺少 NT 序号；仅在一侧缺失时才比较双方的客户端序号。
        let prior = tx.query_row(
            "SELECT id,event,receipt_client FROM message_events WHERE kind=?1 AND peer=?2 AND timestamp=?3
             AND json_extract(event,'$.user_id')=?4
             AND json_extract(event,'$.message_random')=?6
             AND CASE WHEN kind='group' THEN json_extract(event,'$.message_seq')=?5
                      WHEN ?5 IS NOT NULL AND json_extract(event,'$.nt_sequence')>0 THEN json_extract(event,'$.nt_sequence')=?5
                      ELSE json_extract(event,'$.client_sequence')=?7 END ORDER BY id LIMIT 1",
            params![event["message_type"].as_str(),peer,event["time"].as_i64(),event["user_id"].as_i64(),sequence,event["message_random"].as_i64(),client],
            stored).optional().map_err(db_error)?;
        if let Some((id, raw, receipt_client)) = prior {
            let mut old: Value = serde_json::from_str(&raw).map_err(|_| Error {
                code: "MESSAGE_INDEX_INVALID",
            })?;
            same_temporary_route(&old, &event)?;
            crate::core::check(
                old["qq_message_uid"].is_null()
                    || event["qq_message_uid"].is_null()
                    || old["qq_message_uid"] == event["qq_message_uid"],
                "MESSAGE_IDENTITY_CONFLICT",
            )?;
            let change = claim_live(tx, id, source, Change::Alias)?;
            if let Some(id) = old.get("sub_appid") {
                event["sub_appid"] = id.clone();
            }
            // 别名可能来自回执，也可能是另一份自身推送；选择正文时不能丢失已知序号。
            let old_nt = old["nt_sequence"].as_i64().filter(|n| *n > 0);
            if old["post_type"] == "message_sent" && event["post_type"] == "message" {
                event["client_sequence"] = old["client_sequence"].clone();
                if old["message"].as_array().map_or(0, Vec::len)
                    > event["message"].as_array().map_or(0, Vec::len)
                {
                    event["message"] = old["message"].clone();
                    event["raw_message"] = old["raw_message"].clone();
                }
            }
            if event["post_type"] == "message_sent" {
                merge_group_sender(&mut old, &event, change == Change::Claimed);
                let client = event["client_sequence"].clone();
                event = old;
                event["client_sequence"] = client;
            } else {
                merge_group_sender(&mut event, &old, change != Change::Claimed);
            }
            if private {
                event["nt_sequence"] = sequence.or(old_nt).into();
                preserve_receipt_client(&mut event, receipt_client);
            }
            tx.execute(
                "UPDATE messages SET event=?1 WHERE id=?2",
                params![event.to_string(), id],
            )
            .map_err(db_error)?;
            tx.execute(
                "INSERT INTO message_aliases(identity,id) VALUES(?1,?2)",
                params![key, id],
            )
            .map_err(db_error)?;
            event["message_id"] = id.into();
            return Ok((event, change));
        }
    }
    let count = tx
        .prepare_cached(
            "INSERT INTO messages(identity,kind,peer,timestamp,event)
            VALUES(?1,?2,?3,?4,?5) ON CONFLICT(identity) DO NOTHING",
        )
        .map_err(db_error)?
        .execute(params![
            key,
            event["message_type"].as_str(),
            peer,
            event["time"].as_i64(),
            event.to_string()
        ])
        .map_err(db_error)?;
    crate::core::check(count == 1, "MESSAGE_INDEX_CONFLICT")?;
    event["message_id"] = tx.last_insert_rowid().into();
    Ok((event, Change::Inserted))
}
pub fn receive(root: &Path, owner: &str, m: &Message) -> Result<Option<Value>> {
    receive_with_timeout(root, owner, m, database::BUSY_TIMEOUT).map_err(ReceiveError::into_error)
}

pub(crate) fn receive_with_timeout(
    root: &Path,
    owner: &str,
    m: &Message,
    wait: std::time::Duration,
) -> ReceiveResult<Option<Value>> {
    let mut conn = database::open_with_timeout(root, wait)?;
    let tx = conn
        .transaction_with_behavior(rusqlite::TransactionBehavior::Immediate)
        .map_err(ReceiveError::before_write)?;
    let (mut event, change) = receive_on(&tx, owner, m, Source::Push)?;
    tx.commit()
        .map_err(|e| ReceiveError::Unknown(db_error(e)))?;
    if event["user_id"] == event["self_id"] {
        event["post_type"] = "message_sent".into();
    }
    Ok(change.publish().then_some(event))
}
fn receive_on(
    conn: &Connection,
    owner: &str,
    m: &Message,
    source: Source,
) -> Result<(Value, Change)> {
    let owner_uin = owner.parse::<u32>().map_err(|_| Error {
        code: "ONEBOT_ID_UNRESOLVED",
    })?;
    for resource in m.resources_for_owner(owner_uin) {
        save_resource_on(conn, &resource)?;
    }
    let number = |s: &str| {
        s.parse::<i64>().map_err(|_| Error {
            code: "ONEBOT_ID_UNRESOLVED",
        })
    };
    let user = number(m.sender_uin.as_deref().ok_or(Error {
        code: "ONEBOT_ID_UNRESOLVED",
    })?)?;
    let owner = number(owner)?;
    if let Some(uid) = &m.sender_uid {
        conn.prepare_cached(
            "INSERT INTO identities(uid,uin) VALUES(?1,?2)
            ON CONFLICT(uid) DO UPDATE SET uin=excluded.uin WHERE uin<>excluded.uin",
        )
        .map_err(db_error)?
        .execute(params![uid, user])
        .map_err(db_error)?;
    }
    // OneBot 11 requires `sender.nickname` and `sender.card` on group messages
    // and the membership `sender.role` beside them; a private sender carries
    // the nickname alone. A group nickname falls back to the displayed card
    // when the member roster could not be read, and an unresolved role stays
    // absent rather than being guessed.
    let mut sender = json!({"user_id":user});
    if m.kind == "group" {
        sender["nickname"] = m
            .sender_nickname
            .clone()
            .or_else(|| m.sender_name.clone())
            .unwrap_or_default()
            .into();
        sender["card"] = m.sender_name.clone().unwrap_or_default().into();
    } else if let Some(name) = &m.sender_name {
        sender["nickname"] = name.clone().into();
    }
    if let Some(role) = m.sender_role {
        sender["role"] = role.into();
        if let Some((is_owner, is_admin)) = crate::core::contacts::role_flags(role) {
            sender["is_owner"] = is_owner.into();
            sender["is_admin"] = is_admin.into();
        }
    }
    let mut event = json!({"post_type":"message","message_type":m.kind,"sub_type":if m.kind=="group"{"normal"}else if m.temporary_group_uin.is_some(){"group"}else{"friend"},
        "self_id":owner,"user_id":user,"sender":sender,"time":number(&m.time_seconds)?,"font":0,
        "message_seq":number(&m.sequence)?,"completeText":m.complete_text,"unsupportedFields":m.unsupported_fields});
    if m.kind == "group" {
        // Anonymous group messages are not decoded; the field is present and
        // null so callers can rely on its shape.
        event["anonymous"] = Value::Null;
    }
    event["client_sequence"] = m.client_sequence.into();
    event["unsupportedDetails"] = json!(m.unsupported_details);
    event["nt_sequence"] = json!(m.nt_sequence);
    event["message_random"] = m.random.into();
    if let Some(id) = m.sub_app_id {
        event["sub_appid"] = id.into();
    }
    event["qq_message_id"] = m.message_id.clone().into();
    if let Some(uid) = &m.message_uid {
        event["qq_message_uid"] = uid.clone().into();
    }
    let peer = if let Some(group) = &m.group_uin {
        let id = number(group)?;
        event["group_id"] = id.into();
        if let Some(name) = &m.group_name {
            event["group_name"] = name.clone().into();
        }
        id
    } else if user == owner {
        number(m.recipient_uin.as_deref().ok_or(Error {
            code: "ONEBOT_ID_UNRESOLVED",
        })?)?
    } else {
        user
    };
    if m.kind == "private" {
        event["target_id"] = peer.into();
        if let Some(group) = &m.temporary_group_uin {
            event["group_id"] = number(group)?.into();
        }
    }
    let (segments, raw) = received_segments(conn, owner_uin, m, 0)?;
    event["message"] = segments.into();
    event["raw_message"] = raw.into();
    // Only an incoming private message addressed to this owner can supply the
    // invitation tuple. Forward-card contents and outbound cards are excluded.
    if m.kind == "private"
        && user != owner
        && m.recipient_uin
            .as_deref()
            .is_some_and(|s| s.parse::<i64>().ok() == Some(owner))
    {
        for segment in &m.segments {
            if let crate::core::message::Segment::Json { data } = segment
                && let Some((group, sequence)) = invitation_tuple(data)
            {
                conn.execute("INSERT INTO group_invites(group_id,sequence,invitor,uid,timestamp) VALUES(?1,?2,?3,?4,?5) ON CONFLICT DO NOTHING",
                    params![group,sequence.to_string(),user,m.sender_uid.as_deref().unwrap_or(""),number(&m.time_seconds)?]).map_err(db_error)?;
            }
        }
    }
    let key = format!(
        "{}:{peer}:{user}:{}:{}:{}",
        m.kind, m.message_id, m.sequence, m.time_seconds
    );
    insert_on(conn, &key, event, peer, source)
}
/// Convert quote previews recursively using each source conversation, never
/// the outer forwarder as a substitute for an unknown private participant.
fn received_segments(
    conn: &Connection,
    owner: u32,
    m: &Message,
    depth: usize,
) -> Result<(Vec<Value>, String)> {
    crate::core::check(depth <= 8, "QUOTE_DEPTH_LIMIT")?;
    let peer = if m.kind == "group" {
        m.group_uin.as_deref().and_then(|v| v.parse::<u32>().ok())
    } else {
        let sender = m.sender_uin.as_deref().and_then(|v| v.parse::<u32>().ok());
        let recipient = m
            .recipient_uin
            .as_deref()
            .and_then(|v| v.parse::<u32>().ok());
        if sender == Some(owner) {
            recipient
        } else if recipient == Some(owner) {
            sender
        } else {
            None
        }
    };
    let mut segments = Vec::new();
    let mut raw = String::new();
    for segment in &m.segments {
        if let crate::core::message::Segment::Source {
            sequence,
            sender,
            time,
            content,
        } = segment
        {
            let found: Option<i64> = if let Some(peer) = peer {
                conn.query_row("SELECT CASE WHEN COUNT(*)=1 THEN MIN(id) END FROM messages WHERE kind=?1 AND peer=?2 AND timestamp=?3 AND json_extract(event,'$.user_id')=?4 AND CASE WHEN kind='private' THEN json_extract(event,'$.client_sequence') ELSE json_extract(event,'$.message_seq') END=?5",
                params![m.kind,peer,time,sender,sequence],|r|r.get(0)).map_err(db_error)?
            } else {
                None
            };
            let mut data =
                json!({"seq":sequence,"qq":sender,"time":time,"id_available":found.is_some()});
            if let Some(content) = content {
                data["message"] = received_segments(conn, owner, content, depth + 1)?.0.into();
                data["completeText"] = content.complete_text.into();
            }
            if let Some(id) = found {
                data["id"] = id.to_string().into();
                raw.push_str(&format!("[CQ:reply,id={id}]"));
            } else {
                // The source may predate the local index. Its wire identity
                // and preview remain valid; do not invent a local message ID.
                raw.push_str(&format!(
                    "[CQ:reply,seq={sequence},qq={sender},time={time}]"
                ));
            }
            segments.push(json!({"type":"reply","data":data}));
        } else {
            segments.push(json!(segment));
            raw.push_str(&segment.cq());
        }
    }
    Ok((segments, raw))
}
fn invitation_tuple(data: &str) -> Option<(u32, u64)> {
    let card: Value = serde_json::from_str(data).ok()?;
    if !matches!(
        card["app"].as_str(),
        Some("com.tencent.qun.invite" | "com.tencent.tuwen.lua")
    ) {
        return None;
    }
    let url = reqwest::Url::parse(card["meta"]["news"]["jumpUrl"].as_str()?).ok()?;
    if url.scheme() != "mqqapi" || url.host_str() != Some("group") || url.path() != "/invite_join" {
        return None;
    }
    let pairs: Vec<_> = url.query_pairs().collect();
    let number = |name: &str| -> Option<u64> {
        let values: Vec<_> = pairs.iter().filter(|(k, _)| k == name).collect();
        if values.len() != 1 {
            return None;
        }
        let v = values[0].1.parse::<u64>().ok()?;
        (v > 0).then_some(v)
    };
    Some((number("groupcode")?.try_into().ok()?, number("msgseq")?))
}
pub fn group_invites(root: &Path, owner: u32) -> Result<Vec<Value>> {
    let conn = open(root)?;
    let mut stmt=conn.prepare("SELECT group_id,sequence,invitor,uid,timestamp FROM group_invites WHERE handled=0 ORDER BY timestamp DESC LIMIT 1001").map_err(db_error)?;
    let values = stmt
        .query_map([], |r| {
            Ok((
                r.get::<_, u32>(0)?,
                r.get::<_, String>(1)?,
                r.get::<_, u32>(2)?,
                r.get::<_, String>(3)?,
                r.get::<_, i64>(4)?,
            ))
        })
        .map_err(db_error)?;
    let mut rows = Vec::new();
    for value in values {
        let (group, sequence, invitor, uid, time) = value.map_err(db_error)?;
        rows.push(json!({"group_id":group,"request_id":sequence,"flag":format!("slreq:1:{sequence}:{group}:2:0"),"event_type":2,"target_uin":owner,"invitor_uin":invitor,"invitor_uid":uid,"requester_uin":invitor,"checked":false,"filtered":false,"time":time,"source":"received_invitation_card"}));
    }
    crate::core::check(rows.len() <= 1000, "GROUP_INVITE_CACHE_LIMIT")?;
    Ok(rows)
}
pub fn group_invite_handled(root: &Path, group: u32, sequence: u64) -> Result<()> {
    open(root)?
        .execute(
            "UPDATE group_invites SET handled=1 WHERE group_id=?1 AND sequence=?2",
            params![group, sequence.to_string()],
        )
        .map_err(db_error)?;
    Ok(())
}
pub fn save_resource(root: &Path, resource: &crate::core::media::Resource) -> Result<()> {
    let mut conn = open(root)?;
    let transaction = conn.transaction().map_err(db_error)?;
    save_resource_on(&transaction, resource)?;
    transaction.commit().map_err(db_error)
}
fn save_resource_on(
    transaction: &Connection,
    resource: &crate::core::media::Resource,
) -> Result<()> {
    let mut resource = std::borrow::Cow::Borrowed(resource);
    if resource.index.is_empty() && (resource.group.is_none() || resource.peer.is_none()) {
        let previous: Option<String> = transaction
            .query_row(
                "SELECT resource FROM media WHERE id=?1",
                [&resource.id],
                |row| row.get(0),
            )
            .optional()
            .map_err(db_error)?;
        if let Some(previous) = previous {
            let previous: crate::core::media::Resource =
                serde_json::from_str(&previous).map_err(|_| Error {
                    code: "MEDIA_INDEX_INVALID",
                })?;
            // An imported forward can omit its original chat. Only identical
            // legacy metadata in this owner's database may supply that context.
            if previous.kind == resource.kind
                && previous.index.is_empty()
                && previous.size == resource.size
                && previous.md5 == resource.md5
                && previous.sha1 == resource.sha1
                && previous.info == resource.info
                && (resource.group.is_none() || resource.group == previous.group)
                && (resource.peer.is_none() || resource.peer == previous.peer)
            {
                let resource = resource.to_mut();
                resource.group = resource.group.or(previous.group);
                resource.peer = resource.peer.or(previous.peer);
            }
        }
    }
    transaction.execute("INSERT INTO media(id,kind,name,md5,resource) VALUES(?1,?2,?3,?4,?5) ON CONFLICT(id) DO UPDATE SET kind=excluded.kind,name=excluded.name,md5=excluded.md5,resource=excluded.resource",
        params![resource.id, resource.kind, resource.name, resource.md5, serde_json::to_string(&resource).map_err(|_| Error { code: "MEDIA_INDEX_INVALID" })?]).map_err(db_error)?;
    Ok(())
}
fn check_identity(uid: &str, uin: u32) -> Result<()> {
    crate::core::check(
        uin > 0 && uid.starts_with("u_") && uid.len() <= 128,
        "ONEBOT_ID_UNRESOLVED",
    )
}
pub fn remember_identity(root: &Path, uid: &str, uin: u32) -> Result<()> {
    check_identity(uid, uin)?;
    let conn = open(root)?;
    remember_identity_on(&conn, uid, uin)
}
fn remember_identity_on(conn: &Connection, uid: &str, uin: u32) -> Result<()> {
    conn.execute(
        "INSERT INTO identities(uid,uin) VALUES(?1,?2) ON CONFLICT(uid) DO NOTHING",
        params![uid, uin],
    )
    .map_err(db_error)?;
    let old: u32 = conn
        .query_row("SELECT uin FROM identities WHERE uid=?1", [uid], |row| {
            row.get(0)
        })
        .map_err(db_error)?;
    crate::core::check(old == uin, "PROFILE_OWNER_MISMATCH")
}
fn resolve_notice_user(conn: &Connection, owner: u32, own_uid: &str, uid: &str) -> Result<u32> {
    if uid == own_uid {
        return Ok(owner);
    }
    conn.query_row("SELECT uin FROM identities WHERE uid=?1", [uid], |r| {
        r.get(0)
    })
    .optional()
    .map_err(db_error)?
    .ok_or(Error {
        code: "ONEBOT_ID_UNRESOLVED",
    })
}

pub fn poke(
    root: &Path,
    owner: u32,
    own_uid: &str,
    p: crate::core::interactions::Poke,
) -> Result<Option<Value>> {
    use base64::Engine;
    use sha2::{Digest, Sha256};
    let conn = open(root)?;
    let resolve = |uid: &str| -> Result<u32> {
        // The gray-tip uin_str1/uin_str2 fields normally contain decimal QQ
        // numbers. Missing fields must never match empty routing UIDs.
        if !uid.starts_with("u_") {
            return uid
                .parse::<u32>()
                .ok()
                .filter(|&uin| uin > 0 && uid.bytes().all(|b| b.is_ascii_digit()))
                .ok_or(Error {
                    code: "ONEBOT_ID_UNRESOLVED",
                });
        }
        if uid == own_uid {
            return Ok(owner);
        }
        if uid == p.from_uid && p.from > 0 {
            return Ok(p.from);
        }
        if uid == p.to_uid && p.to > 0 {
            return Ok(p.to);
        }
        resolve_notice_user(&conn, owner, own_uid, uid)
    };
    let actor = resolve(&p.actor)?;
    let target = resolve(&p.target)?;
    let mut identity = format!(
        "poke:{}:{}:{}:{}:{}:{}",
        p.group, p.peer, p.business, p.tips, actor, target
    );
    if p.tips == 0 {
        // Distinguish successive pokes by the same pair without minting a
        // recall reference from the transport sequence.
        identity.push_str(&format!(
            ":{}:{}:{}",
            p.message_uid, p.sequence, p.timestamp
        ));
    }
    let mut event = json!({
        "post_type":"notice", "notice_type":"notify", "sub_type":"poke",
        "time":p.timestamp, "self_id":owner, "user_id":actor, "target_id":target,
        "action":p.action, "action_img_url":p.action_img_url, "suffix":p.suffix,
        "raw_info":[{"type":"nor","txt":p.action},{"type":"nor","txt":p.suffix}]
    });
    event[if p.group { "group_id" } else { "peer_id" }] = p.peer.into();
    if p.recallable && actor == owner {
        let id = format!(
            "poke_{}",
            base64::engine::general_purpose::URL_SAFE_NO_PAD
                .encode(Sha256::digest(format!("{owner}:{identity}")))
        );
        conn.execute(
            "INSERT INTO pokes(id,record) VALUES(?1,?2) ON CONFLICT DO NOTHING",
            params![
                id,
                serde_json::to_string(&p).map_err(|_| Error {
                    code: "POKE_INDEX_INVALID"
                })?
            ],
        )
        .map_err(db_error)?;
        event["poke_id"] = id.into();
        event["recall_mode"] = if p.group {
            "group_uid_fallback"
        } else {
            "private"
        }
        .into();
    }
    unique_notice(&conn, identity, event)
}
pub fn poke_target(root: &Path, id: &str) -> Result<crate::core::interactions::Poke> {
    let conn = open(root)?;
    let row: Option<(String, bool)> = conn
        .query_row("SELECT record,recalled FROM pokes WHERE id=?1", [id], |r| {
            Ok((r.get(0)?, r.get(1)?))
        })
        .optional()
        .map_err(db_error)?;
    let (raw, recalled) = row.ok_or(Error {
        code: "POKE_NOT_FOUND",
    })?;
    crate::core::check(!recalled, "POKE_ALREADY_RECALLED")?;
    serde_json::from_str(&raw).map_err(|_| Error {
        code: "POKE_INDEX_INVALID",
    })
}
pub fn poke_recalled(root: &Path, id: &str) -> Result<()> {
    open(root)?
        .execute("UPDATE pokes SET recalled=1 WHERE id=?1", [id])
        .map_err(db_error)?;
    Ok(())
}
pub fn reaction(
    root: &Path,
    owner: u32,
    own_uid: &str,
    r: crate::core::interactions::Reaction,
) -> Result<Option<Value>> {
    let conn = open(root)?;
    let identity = format!(
        "reaction:{}:{}:{}:{}:{}:{}:{}",
        r.group, r.sequence, r.code, r.count, r.operator, r.timestamp, r.add
    );
    let event = unique_notice(
        &conn,
        identity,
        json!({"post_type":"notice","notice_type":"group_msg_emoji_like","time":r.timestamp,"self_id":owner,"group_id":r.group,"message_seq":r.sequence,"is_add":r.add,"likes":[{"emoji_id":r.code,"count":r.count}]}),
    )?;
    let Some(mut event) = event else {
        return Ok(None);
    };
    conn.execute("INSERT INTO reactions(peer,sequence,code,count,timestamp) VALUES(?1,?2,?3,?4,?5) ON CONFLICT(peer,sequence,code) DO UPDATE SET count=excluded.count,timestamp=excluded.timestamp WHERE excluded.timestamp>=reactions.timestamp",params![r.group,r.sequence,r.code,r.count,r.timestamp]).map_err(db_error)?;
    if let Ok(user) = resolve_notice_user(&conn, owner, own_uid, &r.operator) {
        event["user_id"] = user.into();
    }
    if let Ok(Some(message)) = by_group_sequence(root, r.group, r.sequence) {
        event["message_id"] = message["message_id"].clone();
    }
    Ok(Some(event))
}
pub fn reaction_summary(root: &Path, group: u32, sequence: u32) -> Result<Vec<Value>> {
    let conn = open(root)?;
    let mut statement=conn.prepare("SELECT code,count,timestamp FROM reactions WHERE peer=?1 AND sequence=?2 ORDER BY code").map_err(db_error)?;
    let result=statement.query_map(params![group,sequence],|r|Ok(json!({"emoji_id":r.get::<_,String>(0)?,"count":r.get::<_,u32>(1)?,"last_reaction_time":r.get::<_,u64>(2)?}))).map_err(db_error)?.collect::<std::result::Result<Vec<_>,_>>().map_err(db_error)?;
    crate::core::check(!result.is_empty(), "REACTION_SUMMARY_NOT_OBSERVED")?;
    Ok(result)
}
pub fn claim_receipt(root: &Path, id: i64) -> Result<()> {
    let count = open(root)?
        .execute(
            "INSERT INTO receipt_claims(id) VALUES(?1) ON CONFLICT DO NOTHING",
            [id],
        )
        .map_err(db_error)?;
    crate::core::check(count == 1, "MESSAGE_RECEIPT_ALREADY_CLAIMED")
}

fn unique_notice(conn: &Connection, identity: String, event: Value) -> Result<Option<Value>> {
    let inserted = conn
        .execute(
            "INSERT INTO notifications(identity) VALUES (?1) ON CONFLICT DO NOTHING",
            [identity],
        )
        .map_err(db_error)?;
    Ok((inserted == 1).then_some(event))
}

pub fn friend_request(
    root: &Path,
    owner: u32,
    own_uid: &str,
    request: crate::core::message::FriendRequest,
) -> Result<Option<Value>> {
    let conn = open(root)?;
    let user = match request.source_uin {
        Some(n) => n,
        None => resolve_notice_user(&conn, owner, own_uid, &request.source_uid)?,
    };
    let event = json!({"time":request.time,"self_id":owner,"user_id":user,"post_type":"request",
        "request_type":"friend","comment":request.comment,"flag":request.source_uid});
    unique_notice(&conn, request.identity, event)
}

pub fn notify(
    root: &Path,
    owner: &str,
    own_uid: &str,
    n: crate::core::message::Notification,
) -> Result<Option<Value>> {
    let conn = open(root)?;
    notify_on(&conn, owner, own_uid, n)
}

fn notify_on(
    conn: &Connection,
    owner: &str,
    own_uid: &str,
    n: crate::core::message::Notification,
) -> Result<Option<Value>> {
    let owner = owner.parse::<u32>().map_err(|_| Error {
        code: "ONEBOT_ID_UNRESOLVED",
    })?;
    let resolve = |uid: &str| resolve_notice_user(conn, owner, own_uid, uid);
    let user = resolve(&n.member)?;
    let mut event = json!({"time":n.time,"self_id":owner,"user_id":user,"group_id":n.group,"sub_type":n.subtype});
    if n.kind == "group_request" {
        event["post_type"] = "request".into();
        event["request_type"] = "group".into();
        event["comment"] = "".into();
        event["flag"] = format!("{}:{}:{}", n.subtype, n.group, n.member).into();
    } else {
        event["post_type"] = "notice".into();
        event["notice_type"] = n.kind.into();
        if matches!(n.kind, "group_increase" | "group_decrease") {
            let operator = match n.operator.as_deref().map(resolve).transpose() {
                Ok(value) => value,
                Err(e) if e.code == "ONEBOT_ID_UNRESOLVED" => None,
                Err(e) => return Err(e),
            };
            event["operator_id"] = operator.unwrap_or(0).into();
            if operator.is_none() {
                event["operator_id_available"] = false.into();
            }
        }
    }
    unique_notice(conn, n.identity, event)
}

impl MemberStore<'_> {
    pub(crate) fn remember_identity(&self, uid: &str, uin: u32) -> Result<()> {
        check_identity(uid, uin)?;
        self.write(|conn| remember_identity_on(conn, uid, uin))
            .map_err(ReceiveError::into_error)
    }

    pub(crate) fn notify(
        &self,
        owner: &str,
        own_uid: &str,
        n: crate::core::message::Notification,
    ) -> Result<Option<Value>> {
        self.write(|conn| notify_on(conn, owner, own_uid, n))
            .map_err(ReceiveError::into_error)
    }
}
pub fn data(mut event: Value) -> Value {
    if let Some(o) = event.as_object_mut() {
        o.remove("self_id");
        o.remove("post_type");
    }
    event["real_id"] = event["message_id"].clone();
    event
}
pub fn uin_for(root: &Path, uid: &str) -> Result<Option<u32>> {
    let conn = open(root)?;
    uin_for_on(&conn, uid).map_err(db_error)
}
fn uin_for_on(conn: &Connection, uid: &str) -> rusqlite::Result<Option<u32>> {
    conn.query_row("SELECT uin FROM identities WHERE uid=?1", [uid], |r| {
        r.get(0)
    })
    .optional()
}
pub fn get(root: &Path, id: i64) -> Result<Value> {
    let conn = open(root)?;
    let raw = conn
        .query_row("SELECT event FROM message_events WHERE id=?1", [id], |r| {
            r.get::<_, String>(0)
        })
        .optional()
        .map_err(db_error)?
        .ok_or(Error {
            code: "MESSAGE_NOT_FOUND",
        })?;
    Ok(data(event_json(raw, id)?))
}
pub fn by_group_sequence(root: &Path, group: u32, sequence: u32) -> Result<Option<Value>> {
    let conn = open(root)?;
    let mut stmt = conn.prepare_cached("SELECT id,event FROM messages WHERE kind='group' AND peer=?1 AND json_extract(event,'$.message_seq')=?2 ORDER BY id LIMIT 17").map_err(db_error)?;
    let rows = stmt
        .query_map(params![group, sequence], |r| {
            Ok((r.get::<_, i64>(0)?, r.get::<_, String>(1)?))
        })
        .map_err(db_error)?
        .collect::<std::result::Result<Vec<_>, _>>()
        .map_err(db_error)?;
    crate::core::check(rows.len() <= 16, "MESSAGE_IDENTITY_CONFLICT")?;
    if rows.len() > 1 {
        let first: Value = serde_json::from_str(&rows[0].1).map_err(|_| Error {
            code: "MESSAGE_INDEX_INVALID",
        })?;
        for (_, raw) in &rows[1..] {
            let next: Value = serde_json::from_str(raw).map_err(|_| Error {
                code: "MESSAGE_INDEX_INVALID",
            })?;
            crate::core::check(
                first["message_random"].as_u64().is_some_and(|n| n > 0)
                    && ["user_id", "time", "message_random"]
                        .iter()
                        .all(|key| first[*key] == next[*key]),
                "MESSAGE_IDENTITY_CONFLICT",
            )?;
        }
    }
    rows.into_iter()
        .next()
        .map(|(id, raw)| event_json(raw, id).map(data))
        .transpose()
}
// 两支各自按会话和序号检索，合并后再限制两条，才能发现跨新旧记录的歧义。
const PRIVATE_CLIENT_ANCHOR: &str = "
    SELECT m.id,json_extract(m.event,'$.nt_sequence') FROM messages m
    WHERE m.kind='private' AND m.peer=?1 AND json_extract(m.event,'$.message_seq')=?2
      AND NOT EXISTS (SELECT 1 FROM legacy_private_receipts r WHERE r.id=m.id)
    UNION ALL
    SELECT m.id,json_extract(m.event,'$.nt_sequence') FROM legacy_private_receipts r
    JOIN messages m ON m.id=r.id WHERE r.peer=?1 AND r.client_sequence=?2 LIMIT 2";
const PRIVATE_NT_ANCHOR: &str = "
    SELECT id,json_extract(event,'$.nt_sequence') FROM messages
    WHERE kind='private' AND peer=?1 AND json_extract(event,'$.nt_sequence')=?2 LIMIT 2";

/// 私聊的客户端序号不是 NT 漫游序号。仅接受当前账号与会话内唯一且完整的映射。
pub fn private_history_anchor(
    root: &Path,
    peer: u32,
    sequence: u32,
    nt: bool,
) -> Result<(i64, u32)> {
    let conn = open(root)?;
    let sql = if nt {
        PRIVATE_NT_ANCHOR
    } else {
        PRIVATE_CLIENT_ANCHOR
    };
    let mut stmt = conn.prepare_cached(sql).map_err(db_error)?;
    let mut rows = stmt.query(params![peer, sequence]).map_err(db_error)?;
    let row = rows.next().map_err(db_error)?.ok_or(Error {
        code: "HISTORY_SEQUENCE_NOT_FOUND",
    })?;
    let id = row.get(0).map_err(db_error)?;
    let mapped = row.get::<_, Option<u32>>(1).ok().flatten();
    crate::core::check(
        rows.next().map_err(db_error)?.is_none(),
        "HISTORY_SEQUENCE_AMBIGUOUS",
    )?;
    Ok((
        id,
        mapped.filter(|v| *v > 0).ok_or(Error {
            code: "HISTORY_NT_SEQUENCE_MISSING",
        })?,
    ))
}
pub fn history_message(root: &Path, owner: &str, message: &Message) -> Result<Value> {
    let mut conn = open(root)?;
    let tx = conn
        .transaction_with_behavior(rusqlite::TransactionBehavior::Immediate)
        .map_err(db_error)?;
    let result = history_message_on(&tx, owner, message)?;
    tx.commit().map_err(db_error)?;
    Ok(result)
}
fn history_message_on(conn: &Connection, owner: &str, message: &Message) -> Result<Value> {
    let (event, change) = receive_on(conn, owner, message, Source::Index)?;
    if change == Change::Inserted {
        conn.execute(
            "INSERT INTO history_only(id) VALUES(?1)",
            [event["message_id"].as_i64()],
        )
        .map_err(db_error)?;
    }
    Ok(data(event))
}
/// Web digest rows carry an authoritative group sequence, sender, timestamp and
/// random. Reuse an existing matching index; never publish them as new pushes.
pub fn digest_message(root: &Path, key: &str, event: Value, peer: i64) -> Result<Value> {
    let conn = open(root)?;
    let mut stmt=conn.prepare("SELECT id,event FROM messages WHERE kind='group' AND peer=?1 AND timestamp=?2 AND json_extract(event,'$.message_seq')=?3 AND json_extract(event,'$.user_id')=?4").map_err(db_error)?;
    let rows = stmt
        .query_map(
            params![
                peer,
                event["time"].as_i64(),
                event["message_seq"].as_i64(),
                event["user_id"].as_i64()
            ],
            |r| Ok((r.get::<_, i64>(0)?, r.get::<_, String>(1)?)),
        )
        .map_err(db_error)?
        .collect::<std::result::Result<Vec<_>, _>>()
        .map_err(db_error)?;
    crate::core::check(rows.len() <= 1, "MESSAGE_IDENTITY_CONFLICT")?;
    if let Some((id, raw)) = rows.into_iter().next() {
        let row = event_json(raw, id)?;
        crate::core::check(
            row["message_random"].is_null() || row["message_random"] == event["message_random"],
            "MESSAGE_IDENTITY_CONFLICT",
        )?;
        return Ok(data(row));
    }
    drop(stmt);
    if let Some(row) = insert(root, key, event, peer)? {
        return Ok(data(row));
    }
    let (id, raw) = conn
        .query_row(
            "SELECT id,event FROM messages WHERE identity=?1",
            [key],
            |r| Ok((r.get::<_, i64>(0)?, r.get::<_, String>(1)?)),
        )
        .map_err(db_error)?;
    Ok(data(event_json(raw, id)?))
}
pub fn history(
    root: &Path,
    kind: &str,
    peer: i64,
    anchor: i64,
    count: u32,
    older: bool,
) -> Result<Value> {
    let conn = open(root)?;
    let (stamp, id) = if anchor == 0 {
        (i64::MAX, i64::MAX)
    } else {
        conn.query_row(
            "SELECT timestamp,id FROM messages WHERE id=?1 AND kind=?2 AND peer=?3",
            params![anchor, kind, peer],
            |r| Ok((r.get::<_, i64>(0)?, r.get::<_, i64>(1)?)),
        )
        .optional()
        .map_err(db_error)?
        .ok_or(Error {
            code: "MESSAGE_NOT_FOUND",
        })?
    };
    let descending = older || anchor == 0;
    let ordering = if descending {
        "<= (?3,?4) ORDER BY timestamp DESC,id DESC"
    } else {
        ">= (?3,?4) ORDER BY timestamp,id"
    };
    let sql = format!(
        "SELECT id,event FROM message_events WHERE kind=?1 AND peer=?2 AND (timestamp,id) {ordering} LIMIT ?5"
    );
    history_page(
        &conn,
        &sql,
        params![kind, peer, stamp, id, count],
        descending,
    )
}

/// 仅用于离线序号锚点。私聊消息头序号须先通过 private_history_anchor 映射为 NT 序号。
pub fn history_by_sequence(
    root: &Path,
    kind: &str,
    peer: i64,
    (id, sequence): (i64, u32),
    count: u32,
    older: bool,
) -> Result<Value> {
    crate::core::check(count <= 200, "HISTORY_PAGE_LIMIT")?;
    crate::core::check(sequence > 0, "HISTORY_SEQUENCE_NOT_FOUND")?;
    let path = match kind {
        "group" => "$.message_seq",
        "private" => "$.nt_sequence",
        _ => {
            return Err(Error {
                code: "HISTORY_SEQUENCE_NOT_FOUND",
            });
        }
    };
    let conn = open(root)?;
    let stamp: i64 = conn
        .query_row(
            "SELECT timestamp FROM messages WHERE id=?1 AND kind=?2 AND peer=?3
             AND json_type(event,?4)='integer' AND json_extract(event,?4)=?5",
            params![id, kind, peer, path, sequence],
            |row| row.get(0),
        )
        .optional()
        .map_err(db_error)?
        .ok_or(Error {
            code: "HISTORY_SEQUENCE_NOT_FOUND",
        })?;
    history_page(
        &conn,
        &sequence_history_sql(older),
        params![kind, peer, stamp, sequence, id, count, path],
        older,
    )
}

fn sequence_history_sql(older: bool) -> String {
    let (cmp, order, bounds) = if older {
        ("<", "DESC", "1 AND ?4")
    } else {
        (">", "ASC", "?4 AND 4294967295")
    };
    // 分开检索同秒和跨秒，让 messages_latest_order 直接定位序号范围，而非遍历整秒。
    // 排序表达式与 latest.sql 一致；正文仍读 message_events，保留旧私聊回执的序号修正。
    // 同秒无有效序号时无法判断锚点哪一侧；其他秒仍按时间保留这些旧消息。
    format!(
        "WITH timeline AS NOT MATERIALIZED (
            SELECT src.id,ev.event,src.timestamp,
                   CASE src.kind WHEN 'group' THEN json_extract(src.event,'$.message_seq')
                                 ELSE json_extract(src.event,'$.nt_sequence') END AS seq
            FROM messages src JOIN message_events ev ON ev.id=src.id
            WHERE src.kind=?1 AND src.peer=?2
         )
         SELECT id,event,timestamp,seq FROM timeline
         WHERE timestamp=?3 AND seq BETWEEN {bounds} AND (seq,id) {cmp}= (?4,?5)
           AND json_type(event,?7)='integer'
         UNION ALL
         SELECT id,event,timestamp,seq FROM timeline WHERE timestamp {cmp} ?3
         ORDER BY timestamp {order},seq {order},id {order} LIMIT ?6"
    )
}

fn history_page(
    conn: &Connection,
    sql: &str,
    args: impl rusqlite::Params,
    descending: bool,
) -> Result<Value> {
    let mut stmt = conn.prepare(sql).map_err(db_error)?;
    let rows = stmt
        .query_map(args, |r| Ok((r.get::<_, i64>(0)?, r.get::<_, String>(1)?)))
        .map_err(db_error)?;
    let mut messages = Vec::new();
    for row in rows {
        let (id, raw) = row.map_err(db_error)?;
        messages.push(data(event_json(raw, id)?));
    }
    if descending {
        messages.reverse();
    }
    Ok(json!({"messages":messages}))
}

#[test]
fn sequence_history_seeks_inside_a_busy_second_without_sorting() {
    use rusqlite::StatementStatus;

    let conn = Connection::open_in_memory().unwrap();
    initialize(&conn).unwrap();
    for (kind, path) in [("group", "$.message_seq"), ("private", "$.nt_sequence")] {
        conn.execute(
            "WITH RECURSIVE rows(n) AS (VALUES(1) UNION ALL SELECT n+1 FROM rows WHERE n<2048)
             INSERT INTO messages(identity,kind,peer,timestamp,event)
             SELECT ?1||n,?1,42,100,json_set('{}',?2,n) FROM rows",
            params![kind, path],
        )
        .unwrap();
        let id: i64 = conn
            .query_row(
                "SELECT id FROM messages WHERE identity=?1||1024",
                [kind],
                |r| r.get(0),
            )
            .unwrap();
        for older in [true, false] {
            let sql = sequence_history_sql(older);
            let args = params![kind, 42, 100, 1024, id, 5, path];
            let plan = conn
                .prepare(&format!("EXPLAIN QUERY PLAN {sql}"))
                .unwrap()
                .query_map(args, |row| row.get::<_, String>(3))
                .unwrap()
                .collect::<rusqlite::Result<Vec<_>>>()
                .unwrap();
            println!("EXPLAIN: {kind} older={older} {plan:?}");
            assert_eq!(
                plan.iter()
                    .filter(|s| s.contains("SEARCH") && s.contains("messages_latest_order"))
                    .count(),
                2,
                "{plan:?}"
            );
            assert!(
                !plan
                    .iter()
                    .any(|s| s.contains("TEMP B-TREE") || s.contains("SCAN")),
                "{plan:?}"
            );
            let mut stmt = conn.prepare(&sql).unwrap();
            let seqs = stmt
                .query_map(args, |r| r.get::<_, u32>(3))
                .unwrap()
                .collect::<rusqlite::Result<Vec<_>>>()
                .unwrap();
            assert_eq!(
                seqs,
                if older {
                    [1024, 1023, 1022, 1021, 1020]
                } else {
                    [1024, 1025, 1026, 1027, 1028]
                }
            );
            assert_eq!(stmt.get_status(StatementStatus::FullscanStep), 0);
            assert_eq!(stmt.get_status(StatementStatus::Sort), 0);
            let steps = stmt.get_status(StatementStatus::VmStep);
            assert!(steps < 1000, "同秒查找不应遍历锚点之前的消息：{steps}");
        }
    }
}
