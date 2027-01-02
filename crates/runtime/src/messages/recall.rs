use super::*;

// 分开写明会话类型和序号表达式，让 SQLite 用已有的部分索引直接定位候选。
const GROUP_RECALL: &str = "SELECT id,event FROM messages
    WHERE kind='group' AND peer=?1 AND json_extract(event,'$.message_seq')=?2
      AND json_extract(event,'$.user_id')=?3
    LIMIT 17";

// 私聊撤回只认当前账号的正整数 NT 序号，不能用客户端序号补位。
const PRIVATE_RECALL: &str = "SELECT id,event FROM messages
    WHERE kind='private' AND peer=?1 AND json_extract(event,'$.nt_sequence')=?2
      AND ?2>0 AND json_type(event,'$.nt_sequence')='integer'
      AND json_extract(event,'$.user_id')=?3 AND json_extract(event,'$.self_id')=?4
    LIMIT 17";

pub fn recall(
    root: &Path,
    owner: u32,
    own_uid: &str,
    n: crate::core::message::recall::Recall,
) -> Result<Option<Value>> {
    let conn = open(root)?;
    let author = resolve_notice_user(&conn, owner, own_uid, &n.author)?;
    let operator = n
        .operator
        .as_deref()
        .map(|uid| resolve_notice_user(&conn, owner, own_uid, uid))
        .transpose()?
        .unwrap_or(0);
    let read = |r: &rusqlite::Row<'_>| Ok((r.get::<_, i64>(0)?, r.get::<_, String>(1)?));
    let mut stmt;
    let rows = if let Some(group) = n.group {
        stmt = conn.prepare(GROUP_RECALL).map_err(db_error)?;
        stmt.query_map(params![group, n.sequence, author], read)
    } else {
        let recipient = resolve_notice_user(
            &conn,
            owner,
            own_uid,
            n.recipient.as_deref().ok_or(Error {
                code: "RECALL_FORMAT",
            })?,
        )?;
        crate::core::check(
            author == owner || recipient == owner,
            "RECALL_OWNER_MISMATCH",
        )?;
        let peer = if author == owner { recipient } else { author };
        stmt = conn.prepare(PRIVATE_RECALL).map_err(db_error)?;
        stmt.query_map(params![peer, n.sequence, author, owner], read)
    }
    .map_err(db_error)?;
    let mut matches = Vec::new();
    for (index, row) in rows.enumerate() {
        let (id, raw) = row.map_err(db_error)?;
        // 第 17 条用于检测溢出；截断后不能靠时间和随机数推断唯一匹配。
        crate::core::check(index < 16, "MESSAGE_IDENTITY_CONFLICT")?;
        let row = event_json(raw, id)?;
        if n.message_time
            .is_some_and(|t| row["time"].as_u64() != Some(t))
            || n.random
                .is_some_and(|r| row["message_random"].as_u64() != Some(r.into()))
        {
            continue;
        }
        matches.push(id);
    }
    crate::core::check(matches.len() <= 1, "MESSAGE_IDENTITY_CONFLICT")?;
    // Missing notification time is normal in protobuf control pushes. Use the
    // receipt time, never the original message's timestamp, in that case.
    let time = if n.time == 0 {
        crate::core::clock_micros()? / 1_000_000
    } else {
        n.time
    };
    let mut event = json!({"post_type":"notice","notice_type":if n.group.is_some(){"group_recall"}else{"friend_recall"},
        "time":time,"self_id":owner,"user_id":author,"message_seq":n.sequence,
        "message_id":matches.first().copied().unwrap_or(0),"message_id_available":!matches.is_empty()});
    if let Some(group) = n.group {
        event["group_id"] = group.into();
        event["operator_id"] = operator.into();
    }
    unique_notice(&conn, n.identity, event)
}

#[cfg(test)]
mod tests {
    use super::*;
    use rusqlite::StatementStatus;

    #[test]
    fn group_recall_seeks_by_sequence() {
        check_plan("group", GROUP_RECALL, "messages_group_sequence");
    }

    #[test]
    fn private_recall_seeks_by_nt_sequence() {
        check_plan("private", PRIVATE_RECALL, "messages_private_nt");
    }

    fn check_plan(kind: &str, sql: &str, index: &str) {
        let temp = tempfile::tempdir().unwrap();
        let db = open(&temp.path().join(".private")).unwrap();
        let mut baseline = [0; 3];
        let mut from = 1;
        for size in [1_000, 20_000] {
            // 同一会话内两种序号错开，目标序号 55 唯一、56 重复、20001 不存在。
            db.execute(
                "WITH RECURSIVE n(i) AS (VALUES(?1) UNION ALL SELECT i+1 FROM n WHERE i<?2)
                 INSERT INTO messages(id,identity,kind,peer,timestamp,event)
                 SELECT i,i,?3,42,100+i,json_object('user_id',42,'self_id',123,
                     'message_seq',CASE WHEN ?3='private' THEN i+2 WHEN i=57 THEN 56 ELSE i END,
                     'nt_sequence',CASE WHEN ?3='group' THEN i+2 WHEN i=57 THEN 56 ELSE i END,
                     'raw_message',hex(zeroblob(512))) FROM n",
                params![from, size, kind],
            )
            .unwrap();
            from = size + 1;
            let cases = [(55, vec![55]), (20_001, vec![]), (56, vec![56, 57])];
            for (i, (seq, expected)) in cases.into_iter().enumerate() {
                let group = params![42, seq, 42];
                let private = params![42, seq, 42, 123];
                let args = if kind == "group" { group } else { private };
                let plan: String = db
                    .query_row(&format!("EXPLAIN QUERY PLAN {sql}"), args, |r| r.get(3))
                    .unwrap();
                let mut stmt = db.prepare(sql).unwrap();
                let mut ids = stmt
                    .query_map(args, |r| r.get::<_, i64>(0))
                    .unwrap()
                    .collect::<rusqlite::Result<Vec<_>>>()
                    .unwrap();
                ids.sort_unstable();
                assert_eq!(ids, expected);
                let steps = stmt.get_status(StatementStatus::VmStep);
                eprintln!("{kind} 规模={size} 序号={seq} 步数={steps} 计划={plan}");
                assert!(plan.contains("SEARCH") && plan.contains(index), "{plan}");
                assert_eq!(stmt.get_status(StatementStatus::FullscanStep), 0);
                // 仅按会话查找也可能没有全表扫描，必须限制实际执行步数。
                assert!(steps < 100, "{plan} 步数={steps}");
                if size == 1_000 {
                    baseline[i] = steps;
                } else {
                    assert!(steps < baseline[i] * 3, "{plan} 步数={steps}");
                }
            }
        }
    }
}
