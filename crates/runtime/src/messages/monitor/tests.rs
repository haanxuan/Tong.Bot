use super::*;

#[tokio::test]
async fn monitoring_legacy_and_missing_databases_never_creates_migrates_or_prunes() {
    let dir = tempfile::tempdir().unwrap();
    let root = dir.path().join(".private");
    let (id, other) = (Uuid::new_v4(), Uuid::new_v4());
    let owner = root.join(id.to_string());
    std::fs::create_dir_all(&owner).unwrap();
    let path = owner.join("messages.sqlite");
    let db = Connection::open(&path).unwrap();
    db.execute_batch("CREATE TABLE messages(id INTEGER PRIMARY KEY,identity TEXT UNIQUE,kind TEXT,peer INTEGER,timestamp INTEGER,event TEXT);
        INSERT INTO messages VALUES(77,'a','group',1,200,'{}'),(80,'b','group',2,100,'{}');").unwrap();
    let before = std::fs::read(&path).unwrap();
    let monitor = Monitor::default();
    let views = monitor.snapshot(root.clone(), vec![id, other]).await;
    assert_eq!(views[&id]["bytes"], before.len());
    assert_eq!(views[&id]["messageCount"], 2);
    assert_eq!(views[&id]["earliestTime"], 100);
    assert_eq!(views[&id]["latestTime"], 200);
    assert!(views.get(&other).is_none_or(Value::is_null));
    assert!(!root.join(other.to_string()).exists());
    assert_eq!(std::fs::read(&path).unwrap(), before);
    // 只有正常业务打开才执行旧库迁移；缓存清理与重建均不得删除历史数据。
    drop(super::super::database::open(&owner).unwrap());
    assert_eq!(
        db.query_row("PRAGMA user_version", [], |r| r.get::<_, u32>(0))
            .unwrap(),
        5
    );
    monitor.remove(id).await;
    assert!(!monitor.0.lock().await.contains_key(&id));
    assert_eq!(
        monitor.snapshot(root.clone(), vec![id]).await[&id]["messageCount"],
        2
    );
    assert_eq!(
        db.query_row("SELECT id FROM latest_messages WHERE peer=1", [], |r| r
            .get::<_, i64>(0))
            .unwrap(),
        77
    );
    db.execute_batch("BEGIN EXCLUSIVE").unwrap();
    monitor.remove(id).await;
    let locked = monitor.snapshot(root, vec![id]).await;
    assert!(locked[&id]["bytes"].is_number());
    assert!(locked[&id]["messageCount"].is_null());
    db.execute_batch("ROLLBACK").unwrap();
}

#[test]
fn interrupted_scan_resumes_without_duplicates_and_includes_late_history() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("messages.sqlite");
    let db = Connection::open(&path).unwrap();
    db.execute_batch(
        "CREATE TABLE messages(id INTEGER PRIMARY KEY,timestamp INTEGER);
        WITH RECURSIVE n(i) AS (VALUES(1) UNION ALL SELECT i+1 FROM n WHERE i<600)
        INSERT INTO messages SELECT i,1000+i FROM n;",
    )
    .unwrap();
    let mut scan = Scan::default();
    assert_eq!(scan.advance(&path, Instant::now()).unwrap(), Some(600));
    assert_eq!(scan.count, BATCH as u64);
    db.execute_batch("INSERT INTO messages VALUES(700,50)")
        .unwrap();
    for _ in 0..2 {
        assert_eq!(scan.advance(&path, Instant::now() + REFRESH).unwrap(), None);
        assert_eq!(
            (scan.count, scan.first, scan.last),
            (601, Some(50), Some(1600))
        );
    }
}

#[test]
fn naive_retention_reuses_the_highest_id_and_breaks_aliases_even_with_latest_triggers() {
    let dir = tempfile::tempdir().unwrap();
    let root = dir.path().join(".private");
    let mut db = super::super::database::open(&root).unwrap();
    // 最后写入的是一条补拉的旧消息。仅在临时库中演示直接按时间清理的后果。
    db.execute_batch("INSERT INTO messages VALUES(1,'recent','group',1,200,'{}'),(2,'history','group',1,100,'{}');
        INSERT INTO message_aliases VALUES('old-alias',2);
        INSERT INTO history_only VALUES(2);").unwrap();
    let lookup = |conn: &Connection| {
        conn.query_row(
        "SELECT m.identity FROM message_aliases a JOIN messages m ON m.id=a.id WHERE a.identity='old-alias'",
        [], |r| r.get::<_, String>(0),
    ).unwrap()
    };
    assert_eq!(lookup(&db), "history");
    let tx = db.transaction().unwrap();
    tx.execute_batch(
        "DELETE FROM messages WHERE timestamp<150;
        INSERT INTO messages(identity,kind,peer,timestamp,event) VALUES('new','group',1,300,'{}');",
    )
    .unwrap();
    assert_eq!(tx.last_insert_rowid(), 2);
    assert_eq!(lookup(&tx), "new");
    tx.rollback().unwrap();
    assert_eq!(lookup(&db), "history");
    assert_eq!(
        db.query_row("SELECT id FROM history_only", [], |r| r.get::<_, i64>(0))
            .unwrap(),
        2
    );
    assert_eq!(
        db.query_row("SELECT id FROM latest_messages", [], |r| r.get::<_, i64>(0))
            .unwrap(),
        1
    );
}
