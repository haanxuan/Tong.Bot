//! 直接按旧版建库，不能让当前初始化逻辑提前修正测试数据。
use rusqlite::{Connection, params};
use serde_json::{Value, json};
use std::path::PathBuf;
use tong_runtime::{
    core::{
        codec::{bytes as b, uint as u},
        message::{self, Segment, recall::Recall},
    },
    messages,
};

const REQUEST: &str = "12345678-1234-4123-8123-123456789abc";
const PUSH: &str = "private:42:999:77:22:100";

fn legacy(version: u32) -> (tempfile::TempDir, PathBuf, Connection) {
    let temp = tempfile::tempdir().unwrap();
    let root = temp.path().join(".private");
    std::fs::create_dir(&root).unwrap();
    let db = Connection::open(root.join("messages.sqlite")).unwrap();
    // 9e53129 的消息表、身份表、索引和触发器；不经过新版迁移或写入路径。
    db.execute_batch(
        "CREATE TABLE messages(id INTEGER PRIMARY KEY CHECK(id BETWEEN 1 AND 2147483647),
            identity TEXT NOT NULL UNIQUE,kind TEXT NOT NULL,peer INTEGER NOT NULL,
            timestamp INTEGER NOT NULL,event TEXT NOT NULL);
         CREATE TABLE message_aliases(identity TEXT PRIMARY KEY,id INTEGER NOT NULL);
         CREATE TABLE notifications(identity TEXT PRIMARY KEY);
         CREATE INDEX messages_peer ON messages(kind,peer,timestamp,id);",
    )
    .unwrap();
    db.execute_batch(include_str!("../src/messages/latest.sql"))
        .unwrap();
    db.execute_batch(include_str!("../src/messages/queries.sql"))
        .unwrap();
    db.execute_batch(include_str!("../src/messages/lookups.sql"))
        .unwrap();
    if version == 4 {
        db.execute_batch(
            "CREATE TABLE history_only(id INTEGER PRIMARY KEY);
             CREATE TRIGGER history_only_delete AFTER DELETE ON messages BEGIN
                DELETE FROM history_only WHERE id=OLD.id;
             END;
             CREATE INDEX messages_private_sequence ON messages(peer,json_extract(event,'$.message_seq')) WHERE kind='private';
             CREATE INDEX messages_private_nt ON messages(peer,json_extract(event,'$.nt_sequence')) WHERE kind='private';",
        ).unwrap();
    }
    db.pragma_update(None, "user_version", version).unwrap();
    (temp, root, db)
}

fn receipt() -> Value {
    json!({"post_type":"message_sent","message_type":"private","sub_type":"friend",
        "user_id":999,"self_id":999,"target_id":42,"sender":{"user_id":999},"time":100,
        "message_seq":333,"client_sequence":22,"nt_sequence":333,"message_random":77,
        "message":[{"type":"image","data":{"file":"pic"}}],"raw_message":"[CQ:image,file=pic]","font":0})
}

fn add(db: &Connection, id: i64, key: &str, row: &Value) {
    db.execute(
        "INSERT INTO messages VALUES(?1,?2,?3,42,100,?4)",
        params![id, key, row["message_type"].as_str(), row.to_string()],
    )
    .unwrap();
}

fn version(db: &Connection) -> u32 {
    db.pragma_query_value(None, "user_version", |r| r.get(0))
        .unwrap()
}

fn raw(db: &Connection) -> String {
    db.query_row("SELECT event FROM messages WHERE id=71", [], |r| r.get(0))
        .unwrap()
}

fn check_upgrade(from: u32) {
    let (_temp, root, db) = legacy(from);
    let row = receipt();
    add(&db, 71, REQUEST, &row);
    db.execute("INSERT INTO message_aliases VALUES(?1,71)", [PUSH])
        .unwrap();
    db.execute("INSERT INTO identities VALUES('u_peer',42)", [])
        .unwrap();
    let resource = json!({"id":"pic","kind":"image","name":"fixture.jpg","md5":"abc",
        "size":1,"sha1":"","index":[1],"info":[],"url":""});
    db.execute(
        "INSERT INTO media VALUES('pic','image','fixture.jpg','abc',?1)",
        [resource.to_string()],
    )
    .unwrap();
    if from == 4 {
        let mut other = row.clone();
        other["message_seq"] = 12.into();
        other["client_sequence"] = 12.into();
        other["nt_sequence"] = 123.into();
        add(&db, 70, "other", &other);
        db.execute("INSERT INTO history_only VALUES(70)", [])
            .unwrap();
    }
    let owner = messages::Database::new(&root);
    for _ in 0..2 {
        assert_eq!(
            messages::private_history_anchor(&root, 42, 22, false).unwrap(),
            (71, 333)
        );
        assert_eq!(
            messages::private_history_anchor(&root, 42, 333, true).unwrap(),
            (71, 333)
        );
        assert_eq!(
            messages::private_history_anchor(&root, 42, 333, false)
                .unwrap_err()
                .code,
            "HISTORY_SEQUENCE_NOT_FOUND"
        );
        assert_eq!(
            messages::private_history_anchor(&root, 43, 22, false)
                .unwrap_err()
                .code,
            "HISTORY_SEQUENCE_NOT_FOUND"
        );
        let mut expected = row.clone();
        expected["message_seq"] = 22.into();
        expected["message_id"] = 71.into();
        assert_eq!(
            messages::recent_local(&root, 1).unwrap()[0]["lastestMsg"],
            expected
        );
        let data = messages::data(expected);
        assert_eq!(messages::get(&root, 71).unwrap(), data);
        assert_eq!(
            messages::history(&root, "private", 42, 71, 1, true).unwrap()["messages"],
            json!([data])
        );
        let anchor = messages::private_history_anchor(&root, 42, 22, false).unwrap();
        for older in [true, false] {
            let page =
                messages::history_by_sequence(&root, "private", 42, anchor, 1, older).unwrap();
            assert_eq!(page["messages"], json!([data]));
        }
        assert_eq!(
            messages::resource(&root, "abc", Some("image")).unwrap().id,
            "pic"
        );
        assert_eq!(version(&db), 5);
        assert_eq!(raw(&db), row.to_string());
        assert_eq!(
            db.query_row(
                "SELECT id FROM message_aliases WHERE identity=?1",
                [PUSH],
                |r| r.get::<_, i64>(0)
            )
            .unwrap(),
            71
        );
        let history_only: Vec<i64> = db
            .prepare("SELECT id FROM history_only")
            .unwrap()
            .query_map([], |r| r.get(0))
            .unwrap()
            .collect::<rusqlite::Result<_>>()
            .unwrap();
        assert_eq!(history_only, if from == 4 { vec![70] } else { vec![] });
        owner.close_idle();
    }
    let recall = Recall {
        identity: "notice".into(),
        time: 200,
        group: None,
        author: "u_owner".into(),
        operator: None,
        recipient: Some("u_peer".into()),
        sequence: 333,
        message_time: Some(100),
        random: Some(77),
    };
    assert_eq!(
        messages::recall(&root, 999, "u_owner", recall)
            .unwrap()
            .unwrap()["message_id"],
        71
    );
    let mut reply = message::decode(
        &[
            b(1, [u(1, 42), u(5, 999)].concat()),
            b(2, [u(1, 166), u(4, 88), u(5, 23), u(6, 101)].concat()),
            b(3, b(1, b(2, b(1, b(1, "回复"))))),
        ]
        .concat(),
    )
    .unwrap();
    reply.segments = vec![Segment::Source {
        sequence: 22,
        sender: 999,
        time: 100,
        content: None,
    }];
    let saved = messages::history_message(&root, "999", &reply).unwrap();
    assert_eq!(saved["message"][0]["data"]["id"], "71");
}

#[test]
fn original_v3_receipt_preserves_local_links() {
    check_upgrade(3);
}

#[test]
fn already_upgraded_v4_receipt_preserves_local_links() {
    check_upgrade(4);
}

#[test]
fn same_numbers_in_distinct_namespaces_and_duplicate_clients() {
    let (_temp, root, db) = legacy(4);
    add(&db, 71, REQUEST, &receipt());
    let mut current = receipt();
    current["message_random"] = 88.into();
    current["client_sequence"] = 333.into();
    current["nt_sequence"] = 22.into();
    add(&db, 22, "new", &current);
    assert_eq!(
        messages::private_history_anchor(&root, 42, 333, false).unwrap(),
        (22, 22)
    );
    assert_eq!(
        messages::private_history_anchor(&root, 42, 22, false).unwrap(),
        (71, 333)
    );
    assert_eq!(
        messages::private_history_anchor(&root, 42, 333, true).unwrap(),
        (71, 333)
    );
    assert_eq!(
        messages::private_history_anchor(&root, 42, 22, true).unwrap(),
        (22, 22)
    );
    assert_eq!(messages::get(&root, 22).unwrap()["message_seq"], 333);
    current["message_seq"] = 22.into();
    current["client_sequence"] = 22.into();
    current["nt_sequence"] = 444.into();
    let (sent, publish) = messages::record_sent(&root, "duplicate", current, 42)
        .unwrap()
        .unwrap();
    assert!(publish);
    assert_eq!(sent["message_seq"], 22);
    assert_eq!(
        messages::private_history_anchor(&root, 42, 22, false)
            .unwrap_err()
            .code,
        "HISTORY_SEQUENCE_AMBIGUOUS"
    );
    assert_eq!(
        messages::private_history_anchor(&root, 42, 444, true).unwrap(),
        (sent["message_id"].as_i64().unwrap(), 444)
    );
}

#[test]
fn enriched_receipt_requires_evidence_in_either_identity() {
    for (identity, alias) in [(REQUEST, PUSH), (PUSH, REQUEST)] {
        let (_temp, root, db) = legacy(3);
        let mut row = receipt();
        row["post_type"] = "message".into();
        row["qq_message_uid"] = "1234".into();
        add(&db, 71, identity, &row);
        db.execute("INSERT INTO message_aliases VALUES(?1,71)", [alias])
            .unwrap();
        assert_eq!(messages::get(&root, 71).unwrap()["message_seq"], 22);
        assert_eq!(
            messages::private_history_anchor(&root, 42, 22, false).unwrap(),
            (71, 333)
        );
        row["message_seq"] = 22.into();
        row["message"] =
            json!([{"type":"text","data":{"text":"补全"}}, {"type":"image","data":{"file":"pic"}}]);
        assert!(
            messages::insert(&root, PUSH, row.clone(), 42)
                .unwrap()
                .is_none()
        );
        let saved = messages::get(&root, 71).unwrap();
        assert_eq!(saved["message"], row["message"]);
        assert_eq!(saved["message_seq"], 22);
        assert_eq!(
            messages::private_history_anchor(&root, 42, 22, false).unwrap(),
            (71, 333)
        );
        assert_eq!(
            messages::private_history_anchor(&root, 42, 333, false)
                .unwrap_err()
                .code,
            "HISTORY_SEQUENCE_NOT_FOUND"
        );
    }
}

#[test]
fn richer_history_cannot_restore_the_old_nt_as_client_sequence() {
    let (_temp, root, db) = legacy(3);
    let mut row = receipt();
    row["post_type"] = "message".into();
    row["message"] = json!([]);
    add(&db, 71, REQUEST, &row);
    // V3 用当时的 message_seq 匹配自身推送，别名中仍是 333，不能改写该身份。
    db.execute(
        "INSERT INTO message_aliases VALUES('private:42:999:77:333:100',71)",
        [],
    )
    .unwrap();
    let history = message::decode(
        &[
            b(1, [u(1, 999), u(5, 42)].concat()),
            b(
                2,
                [u(1, 166), u(4, 77), u(5, 333), u(6, 100), u(11, 333)].concat(),
            ),
            b(3, b(1, b(2, b(1, b(1, "历史补全"))))),
        ]
        .concat(),
    )
    .unwrap();
    let saved = messages::history_message(&root, "999", &history).unwrap();
    assert_eq!(saved["message_id"], 71);
    assert_eq!(saved["raw_message"], "历史补全");
    assert_eq!(saved["client_sequence"], 22);
    assert_eq!(saved["message_seq"], 22);
    assert_eq!(saved["nt_sequence"], 333);
    assert!(messages::receive(&root, "999", &history).unwrap().is_none());
    assert_eq!(messages::get(&root, 71).unwrap(), saved);
    // 第二次补全时仍需识别旧身份；新别名也只能指向同一行。
    let mut richer = history.clone();
    richer.segments.extend(history.segments.clone());
    let updated = messages::history_message(&root, "999", &richer).unwrap();
    assert_eq!(updated["message"].as_array().unwrap().len(), 2);
    assert_eq!(updated["message_seq"], 22);
    richer.message_id = "777".into();
    let alias = messages::history_message(&root, "999", &richer).unwrap();
    assert_eq!(alias["message_id"], 71);
    assert_eq!(alias["message_seq"], 22);
    assert_eq!(alias["client_sequence"], 22);
    assert_eq!(alias["nt_sequence"], 333);
    assert!(messages::receive(&root, "999", &richer).unwrap().is_none());
    assert_eq!(
        messages::private_history_anchor(&root, 42, 22, false).unwrap(),
        (71, 333)
    );
}

#[test]
fn deleted_receipt_does_not_override_reused_id() {
    let (_temp, root, db) = legacy(4);
    add(&db, 71, REQUEST, &receipt());
    assert_eq!(messages::get(&root, 71).unwrap()["message_seq"], 22);
    db.execute("DELETE FROM messages WHERE id=71", []).unwrap();
    let mut replacement = receipt();
    replacement["client_sequence"] = 55.into();
    replacement["message_seq"] = 55.into();
    add(&db, 71, "replacement", &replacement);
    assert_eq!(messages::get(&root, 71).unwrap()["message_seq"], 55);
    assert_eq!(
        messages::private_history_anchor(&root, 42, 22, false)
            .unwrap_err()
            .code,
        "HISTORY_SEQUENCE_NOT_FOUND"
    );
}

#[test]
fn unknown_history_invalid_sequences_and_groups_are_not_reclassified() {
    let (_temp, root, db) = legacy(4);
    for (i, (field, value)) in [
        ("post_type", json!("message")),
        ("post_type", Value::Null),
        ("user_id", json!(42)),
        ("target_id", json!(43)),
        ("client_sequence", json!(0)),
        ("client_sequence", json!("22")),
        ("client_sequence", json!(4294967296_u64)),
        ("client_sequence", Value::Null),
        ("nt_sequence", json!(555)),
        ("message_type", json!("group")),
    ]
    .into_iter()
    .enumerate()
    {
        let mut row = receipt();
        row[field] = value;
        add(&db, i as i64 + 1, &format!("unknown-{i}"), &row);
    }
    for id in 1..=10 {
        assert_eq!(
            messages::get(&root, id).unwrap()["message_seq"],
            333,
            "{id}"
        );
    }
    assert_eq!(
        messages::private_history_anchor(&root, 42, 22, false)
            .unwrap_err()
            .code,
        "HISTORY_SEQUENCE_NOT_FOUND"
    );
}

#[test]
fn failed_upgrade_rolls_back_and_retries_on_both_versions() {
    for from in [3, 4] {
        let (_temp, root, db) = legacy(from);
        add(&db, 71, REQUEST, &receipt());
        db.execute("INSERT INTO message_aliases VALUES(?1,71)", [PUSH])
            .unwrap();
        // 让最后的索引创建失败，验证前面的建表、回填和版本号同事务回滚。
        db.execute_batch("CREATE TABLE legacy_private_sequence(x)")
            .unwrap();
        assert_eq!(
            messages::get(&root, 71).unwrap_err().code,
            "MESSAGE_INDEX_IO"
        );
        assert_eq!(version(&db), from);
        assert_eq!(raw(&db), receipt().to_string());
        assert_eq!(
            db.query_row("PRAGMA integrity_check", [], |r| r.get::<_, String>(0))
                .unwrap(),
            "ok"
        );
        let indexes = db.query_row(
            "SELECT count(*) FROM sqlite_master WHERE name IN
             ('legacy_private_receipts','message_events','legacy_private_update','legacy_private_delete',
              'history_only','messages_private_sequence','messages_private_nt')", [], |r| r.get::<_, i64>(0)
        ).unwrap();
        assert_eq!(indexes, if from == 3 { 0 } else { 3 });
        assert_eq!(
            db.query_row(
                "SELECT id FROM message_aliases WHERE identity=?1",
                [PUSH],
                |r| r.get::<_, i64>(0)
            )
            .unwrap(),
            71
        );
        db.execute_batch("DROP TABLE legacy_private_sequence")
            .unwrap();
        assert_eq!(
            messages::private_history_anchor(&root, 42, 22, false).unwrap(),
            (71, 333)
        );
        assert_eq!(version(&db), 5);
    }
}
