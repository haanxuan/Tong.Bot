use rusqlite::{Connection, params};
use serde_json::json;
use tong_runtime::{
    core::{
        codec::{bytes as b, uint as u},
        message::Message,
        sso::sync::Skipped,
    },
    messages,
};

fn message(seq: u64) -> Message {
    tong_runtime::core::message::decode(
        &[
            b(1, [u(1, 23456789), u(5, 12345678)].concat()),
            b(2, [u(1, 166), u(4, seq), u(5, seq), u(6, 100)].concat()),
            b(3, b(1, b(2, b(1, b(1, "fixture"))))),
        ]
        .concat(),
    )
    .unwrap()
}

#[test]
fn migration_and_triggers_match_history_order_after_update_delete_and_rollback() {
    let temp = tempfile::tempdir().unwrap();
    let root = temp.path().join(".private");
    std::fs::create_dir(&root).unwrap();
    let mut conn = Connection::open(root.join("messages.sqlite")).unwrap();
    conn.execute_batch("CREATE TABLE messages(id INTEGER PRIMARY KEY,identity TEXT UNIQUE,kind TEXT,peer INTEGER,timestamp INTEGER,event TEXT);").unwrap();
    for (id, seq) in [(1, Some(8)), (2, Some(7)), (3, None)] {
        conn.execute(
            "INSERT INTO messages VALUES(?1,?2,'private',42,100,?3)",
            params![
                id,
                id.to_string(),
                json!({"message_type":"private","time":100,"nt_sequence":seq,"message":[]})
                    .to_string()
            ],
        )
        .unwrap();
    }
    let owner = messages::Database::new(&root);
    assert_eq!(
        messages::recent_local(&root, 10).unwrap()[0]["lastestMsg"]["message_id"],
        1
    );
    conn.execute(
        "UPDATE messages SET event=?1 WHERE id=2",
        [json!({"message_type":"private","time":100,"nt_sequence":9,"message":[]}).to_string()],
    )
    .unwrap();
    assert_eq!(
        messages::recent_local(&root, 10).unwrap()[0]["lastestMsg"]["message_id"],
        2
    );
    {
        let tx = conn.transaction().unwrap();
        tx.execute("DELETE FROM messages WHERE id=2", []).unwrap();
        tx.rollback().unwrap();
    }
    assert_eq!(
        messages::recent_local(&root, 10).unwrap()[0]["lastestMsg"]["message_id"],
        2
    );
    conn.execute("DELETE FROM messages WHERE id=2", []).unwrap();
    assert_eq!(
        messages::recent_local(&root, 10).unwrap()[0]["lastestMsg"]["message_id"],
        1
    );
    let plan: Vec<String>=conn.prepare("EXPLAIN QUERY PLAN SELECT m.id,m.kind,m.peer,m.event FROM latest_messages l JOIN message_events m ON m.id=l.id ORDER BY l.timestamp DESC,l.id DESC LIMIT 10").unwrap().query_map([],|r|r.get(3)).unwrap().map(Result::unwrap).collect();
    assert!(
        plan.iter().any(|s| s.contains("latest_messages_time")),
        "{plan:?}"
    );
    assert!(!plan.iter().any(|s| s.contains("TEMP B-TREE")), "{plan:?}");
    drop(owner);
    drop(conn);
    std::fs::remove_dir_all(root).unwrap();
}

#[test]
fn sync_batch_rolls_back_messages_and_metadata_on_invalid_message() {
    let temp = tempfile::tempdir().unwrap();
    let root = temp.path().join(".private");
    let skipped = Skipped {
        non_qq_sessions: 0,
        unavailable_group_messages: 0,
        unsupported_messages: 0,
    };
    let first = message(1);
    let mut invalid = message(2);
    invalid.sender_uin = None;
    assert!(
        messages::save_sync(
            &root,
            "12345678",
            &[first.clone(), invalid],
            vec![],
            0,
            &skipped
        )
        .is_err()
    );
    assert_eq!(
        messages::recent_with_details(&root, 10).unwrap(),
        (vec![], None, None)
    );
    let conn = Connection::open(root.join("messages.sqlite")).unwrap();
    let row_counts = || {
        conn.query_row(
            "SELECT (SELECT COUNT(*) FROM messages), (SELECT COUNT(*) FROM history_only)",
            [],
            |row| Ok((row.get::<_, i64>(0)?, row.get::<_, i64>(1)?)),
        )
        .unwrap()
    };
    assert_eq!(row_counts(), (0, 0));

    let () = messages::save_sync(
        &root,
        "12345678",
        &[first.clone(), message(2)],
        vec![],
        0,
        &skipped,
    )
    .unwrap();
    // 历史同步只入库，两条消息都应保留首次实时发布权。
    assert_eq!(row_counts(), (2, 2));
    let history = messages::history(&root, "private", 23456789, 0, 10, true).unwrap();
    let rows = history["messages"].as_array().unwrap();
    assert_eq!(rows.len(), 2);
    assert!(rows.iter().all(|row| row.get("post_type").is_none()));
    let stored = rows.iter().find(|row| row["message_seq"] == 1).unwrap();
    let history_id = stored["message_id"].as_i64().unwrap();

    let event = messages::receive(&root, "12345678", &first)
        .unwrap()
        .expect("首次实时推送应产生事件");
    assert_eq!(event["post_type"], "message");
    assert_eq!(event["message_id"], history_id);
    assert_eq!(row_counts(), (2, 1));
    assert!(
        messages::receive(&root, "12345678", &first)
            .unwrap()
            .is_none()
    );
    assert_eq!(row_counts(), (2, 1));
    let (_, unsupported, details) = messages::recent_with_details(&root, 10).unwrap();
    assert_eq!(unsupported, Some(0));
    assert_eq!(details, Some(skipped));
}

#[tokio::test(flavor = "current_thread")]
async fn database_job_keeps_runtime_responsive_and_commits_before_reply() {
    let temp = tempfile::tempdir().unwrap();
    let root = temp.path().join(".private");
    let copy = root.clone();
    let (started, ready) = tokio::sync::oneshot::channel();
    let (release, wait) = std::sync::mpsc::channel();
    let job = tokio::spawn(messages::run(root, move |root| {
        started.send(()).unwrap();
        wait.recv_timeout(std::time::Duration::from_secs(3))
            .unwrap();
        messages::receive(root, "12345678", &message(1))
    }));
    ready.await.unwrap();
    tokio::time::sleep(std::time::Duration::from_millis(1)).await;
    release.send(()).unwrap();
    let event = job.await.unwrap().unwrap().unwrap();
    assert!(messages::get(&copy, event["message_id"].as_i64().unwrap()).is_ok());
}

#[test]
fn background_commit_keeps_owner_lock_after_caller_releases_store() {
    let temp = tempfile::tempdir().unwrap();
    let root = temp.path().join(".private");
    let owner = tong_runtime::store::Store::acquire(&root).unwrap();
    let worker = owner.clone();
    drop(owner);
    assert_eq!(
        tong_runtime::store::Store::acquire(&root)
            .err()
            .unwrap()
            .code,
        "SESSION_STORE_BUSY"
    );
    drop(worker);
    assert!(tong_runtime::store::Store::acquire(&root).is_ok());
}
