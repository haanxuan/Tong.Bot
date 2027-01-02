use super::*;
use crate::{
    core::codec::{bytes as b, uint as u},
    roster::{Kind, Query, Snapshot},
};
const OWNER: &str = "12345678";
const SLOW: u32 = 123456;
const FAST: u32 = 123457;
const USER: u32 = 23456789;

fn raw(group: Option<u32>, seq: u64) -> Raw {
    let route = if let Some(group) = group {
        b(8, u(1, group.into()))
    } else {
        [u(5, OWNER.parse().unwrap()), b(7, b(6, "私聊"))].concat()
    };
    let bytes = [
        b(1, [u(1, USER.into()), b(2, "u_test"), route].concat()),
        b(
            2,
            [
                u(1, if group.is_some() { 82 } else { 166 }),
                u(4, seq),
                u(5, seq),
                u(6, 100),
            ]
            .concat(),
        ),
        b(3, b(1, b(2, b(1, b(1, "模拟消息"))))),
    ]
    .concat();
    let message = core::message::decode(&bytes).unwrap();
    Raw::new(bytes, &message, OWNER)
}

fn setup(root: &std::path::Path) -> (Arc<Account>, Store, tokio::sync::mpsc::Receiver<Query>) {
    let account = Account::new(root.to_owned(), Events::new(), false);
    *account.expected_uin.write().unwrap() = Some(OWNER.into());
    {
        let mut status = account.status.lock().unwrap();
        status.running = true;
        status.state = "online-verified".into();
        status.registered = true;
        status.verified_at = Some(core::clock_micros().unwrap() / 1000);
    }
    let (tx, rx) = tokio::sync::mpsc::channel(16);
    *account.roster_queries.try_lock().unwrap() = Some(tx);
    (account, Store::acquire(root).unwrap(), rx)
}

fn snapshot(role: &'static str) -> Arc<Snapshot> {
    Arc::new(Snapshot::Members {
        members: vec![core::contacts::Member {
            user_id: USER,
            uid: "u_test".into(),
            nickname: "昵称".into(),
            card: String::new(),
            title: String::new(),
            title_expire_time: None,
            role,
            level: 1,
            join_time: 0,
            last_sent_time: 0,
            shut_up_timestamp: 0,
        }],
        robot_ranges: Arc::new([]),
    })
}

#[tokio::test]
async fn full_drain_shares_busy_budget_and_keeps_failed_ids_retryable() {
    let _shared = TEST_DECODED_BUDGET.read().await;
    let tmp = tempfile::tempdir().unwrap();
    let (account, store, _rx) = setup(&tmp.path().join(".private/owner"));
    messages::remember_identity(&store.root, "u_test", USER).unwrap();
    let db = rusqlite::Connection::open(store.root.join("messages.sqlite")).unwrap();
    db.execute_batch("BEGIN IMMEDIATE").unwrap();
    let mut events = account.events.onebot_events(OWNER);
    let mut inbox = Inbox::new(&account, &store, OWNER, "u_self", 0);
    let mut seen = RecentIds::default();
    for n in 1..=CAPACITY {
        inbox.push(raw(None, n as u64));
    }
    assert!(inbox.full());
    // 不给 64 条消息分别等待五秒的机会，并为账号停止留出清理时间。
    timeout(Duration::from_secs(17), inbox.drain(vec![], &mut seen))
        .await
        .unwrap()
        .unwrap();
    assert_eq!(inbox.len(), 0);
    assert!(events.is_empty());
    let metrics = account.diagnostics(&account.status().await);
    assert_eq!(metrics["messageStoreRetries"], 1);
    assert_eq!(metrics["messageStoreRetryExhausted"], CAPACITY);
    assert_eq!(metrics["messageStoreFailed"], CAPACITY);
    assert_eq!(metrics["messageStoreUnknown"], 0);
    assert_eq!(metrics["messageStoreRecovered"], 0);
    assert_eq!(metrics["receivedMessages"], CAPACITY);
    assert_eq!(
        db.query_row("SELECT count(*) FROM messages", [], |r| r.get::<_, u32>(0))
            .unwrap(),
        0
    );
    db.execute_batch("ROLLBACK").unwrap();
    // 最终失败不占用去重权。真实重推仍可提交，紧跟的副本只发布一次。
    let mut fresh = Inbox::new(&account, &store, OWNER, "u_self", 0);
    fresh.push(raw(None, 1));
    fresh.push(raw(None, 1));
    fresh.drain(vec![], &mut seen).await.unwrap();
    assert_eq!(events.try_recv().unwrap()["message_seq"], 1);
    assert!(events.is_empty());
}

#[tokio::test]
async fn corrupt_index_and_commit_busy_are_not_retried() {
    let _shared = TEST_DECODED_BUDGET.read().await;
    for corrupt in [true, false] {
        let tmp = tempfile::tempdir().unwrap();
        let (account, store, _rx) = setup(&tmp.path().join(".private/owner"));
        let path = store.root.join("messages.sqlite");
        let reader = if corrupt {
            std::fs::write(&path, [0xff; 256]).unwrap();
            None
        } else {
            messages::remember_identity(&store.root, "u_test", USER).unwrap();
            let db = rusqlite::Connection::open(&path).unwrap();
            // 读事务允许 BEGIN IMMEDIATE，却阻止提交取得独占锁。
            db.execute_batch("BEGIN; SELECT count(*) FROM messages")
                .unwrap();
            Some(db)
        };
        let events = account.events.onebot_events(OWNER);
        let mut status = account.events.subscribe();
        let mut inbox = Inbox::new(&account, &store, OWNER, "u_self", 0);
        inbox
            .drain_deadline
            .set(Instant::now() + Duration::from_millis(500))
            .unwrap();
        inbox.push(raw(None, 1));
        inbox
            .drain(vec![], &mut RecentIds::default())
            .await
            .unwrap();
        let metrics = account.diagnostics(&account.status().await);
        assert_eq!(metrics["messageStoreRetries"], 0);
        assert_eq!(metrics["messageStoreFailed"], 1);
        assert_eq!(metrics["messageStoreRetryExhausted"], 0);
        assert_eq!(metrics["messageStoreUnknown"], u64::from(!corrupt));
        assert_eq!(metrics["receivedMessages"], 1);
        assert!(events.is_empty());
        let error = status.try_recv().unwrap();
        assert_eq!(error.data["state"], "onebot-message-unavailable");
        assert_eq!(error.data["code"], "MESSAGE_INDEX_IO");
        if let Some(db) = reader {
            db.execute_batch("ROLLBACK").unwrap();
            assert_eq!(
                db.query_row("SELECT count(*) FROM messages", [], |r| r.get::<_, u32>(0))
                    .unwrap(),
                0
            );
        } else {
            assert_eq!(std::fs::read(path).unwrap(), [0xff; 256]);
        }
    }
}

#[tokio::test]
#[ignore = "手动测量：模拟名单响应，保留真实收件箱、SQLite 和发布路径"]
async fn simulate_inbox_workload() {
    let mut times = vec![];
    let mut peak = 0;
    let mut requests = 0;
    for _ in 0..5 {
        let tmp = tempfile::tempdir().unwrap();
        let (account, store, mut rx) = setup(&tmp.path().join(".private/owner"));
        let mut events = account.events.onebot_events(OWNER);
        let mut inbox = Inbox::new(&account, &store, OWNER, "u_self", 0);
        let mut seen = RecentIds::default();
        let start = Instant::now();
        inbox.push(raw(Some(SLOW), 1));
        for seq in 2..=40 {
            inbox.push(raw((seq % 2 == 0).then_some(FAST), seq));
        }
        peak = peak.max(inbox.len());
        let mut delay: Option<(Instant, Query)> = None;
        let mut expected = [2, 3];
        while inbox.len() != 0 {
            tokio::select! {
                _ = inbox.advance(&mut seen) => {},
                Some(q) = rx.recv() => {
                    requests += 1;
                    if matches!(q.kind, Kind::Members(SLOW)) {
                        delay = Some((Instant::now()+Duration::from_millis(250),q));
                    } else {
                        assert!(matches!(q.kind, Kind::Members(FAST)));
                        assert!(q.reply.send(Ok(snapshot("member"))).is_ok());
                    }
                },
                _ = async {tokio::time::sleep_until(delay.as_ref().unwrap().0).await}, if delay.is_some() => {
                    assert!(delay.take().unwrap().1.reply.send(Ok(snapshot("member"))).is_ok());
                },
            }
            while let Ok(event) = events.try_recv() {
                times.push(start.elapsed().as_micros());
                let seq = event["message_seq"].as_u64().unwrap();
                if seq != 1 {
                    let index = (seq % 2) as usize;
                    assert_eq!(seq, expected[index]);
                    expected[index] += 2;
                }
            }
        }
        assert_eq!(expected, [42, 41]);
    }
    assert_eq!(times.len(), 200);
    times.sort_unstable();
    println!(
        "样本={} 逻辑名单请求={requests} 队列峰值={peak} 耗时微秒 P50={} P95={} P99={}",
        times.len(),
        times[99],
        times[189],
        times[197]
    );
}

#[tokio::test]
async fn slow_group_does_not_hold_other_chats_and_draining_releases_waiters() {
    let _exclusive = TEST_DECODED_BUDGET.write().await;
    let tmp = tempfile::tempdir().unwrap();
    let (account, store, mut rx) = setup(&tmp.path().join(".private/owner"));
    let mut events = account.events.onebot_events(OWNER);
    let mut inbox = Inbox::new(&account, &store, OWNER, "u_self", 0);
    let mut seen = RecentIds::default();
    for (group, seq) in [
        (Some(SLOW), 1),
        (Some(SLOW), 2),
        (Some(FAST), 3),
        (None, 4),
        (Some(FAST), 3),
        (None, 5),
    ] {
        let message = raw(group, seq);
        // 第一条按超大消息计费：等待慢群名单时不能占住全进程的展开预算。
        inbox.push(if seq == 1 {
            message.with_max_charge()
        } else {
            message
        });
    }
    let mut held = None;
    let mut fast = vec![];
    timeout(Duration::from_secs(2),async {
        while fast.len() < 3 || held.is_none() {
            tokio::select! {
                _ = inbox.advance(&mut seen) => {},
                Some(query) = rx.recv() => match query.kind {
                    Kind::Members(SLOW) => assert!(held.replace(query).is_none()),
                    Kind::Members(FAST) => assert!(query.reply.send(Ok(snapshot("member"))).is_ok()),
                    _ => panic!("非预期查询"),
                },
            }
            while let Ok(event) = events.try_recv() {
                fast.push(event["message_seq"].as_u64().unwrap());
            }
        }
    }).await.unwrap();
    assert!(fast.contains(&3));
    assert_eq!(
        fast.into_iter().filter(|&seq| seq != 3).collect::<Vec<_>>(),
        [4, 5]
    );
    let held = held.unwrap();
    timeout(Duration::from_secs(2), inbox.drain(vec![], &mut seen))
        .await
        .unwrap()
        .unwrap();
    assert!(held.reply.is_closed());
    assert_eq!(inbox.len(), 0);
    assert!(inbox.incoming.is_empty());
    for seq in [1, 2] {
        let event = events.try_recv().unwrap();
        assert_eq!(event["message_seq"], seq);
        assert!(event["sender"].get("role").is_none());
    }
    assert!(events.is_empty());
}

#[tokio::test]
async fn membership_boundary_and_recall_follow_the_indexed_group_message() {
    let tmp = tempfile::tempdir().unwrap();
    let (account, store, mut rx) = setup(&tmp.path().join(".private/owner"));
    let mut events = account.events.onebot_events(OWNER);
    let mut inbox = Inbox::new(&account, &store, OWNER, "u_self", 0);
    let mut seen = RecentIds::default();
    inbox.push(raw(Some(SLOW), 1));
    let stale = loop {
        tokio::select! {
            _ = inbox.advance(&mut seen) => {},
            Some(query) = rx.recv() => break query,
        }
    };
    inbox.notice(
        Notification {
            identity: "撤权".into(),
            time: 101,
            group: SLOW,
            member: "u_test".into(),
            operator: None,
            kind: "group_admin",
            subtype: "unset",
        },
        None,
    );
    inbox.recall(
        vec![Recall {
            identity: "撤回".into(),
            time: 102,
            group: Some(SLOW),
            author: "u_test".into(),
            operator: None,
            recipient: None,
            sequence: 1,
            message_time: None,
            random: None,
        }],
        None,
    );
    inbox.push(raw(Some(SLOW), 2));
    assert!(stale.reply.send(Ok(snapshot("admin"))).is_ok());
    timeout(Duration::from_secs(2), async {
        while inbox.len() != 0 {
            tokio::select! {
                _ = inbox.advance(&mut seen) => {},
                Some(q) = rx.recv() => assert!(q.reply.send(Ok(snapshot("member"))).is_ok()),
            }
        }
    })
    .await
    .unwrap();
    let first = events.try_recv().unwrap();
    assert!(first["sender"].get("role").is_none());
    assert_eq!(events.try_recv().unwrap()["notice_type"], "group_admin");
    let recall = events.try_recv().unwrap();
    assert_eq!(recall["message_id_available"], true);
    assert_eq!(recall["message_id"], first["message_id"]);
    assert_eq!(events.try_recv().unwrap()["sender"]["role"], "member");
    assert!(events.is_empty());
}

#[tokio::test]
async fn private_order_uses_the_remote_peer_in_both_directions() {
    let tmp = tempfile::tempdir().unwrap();
    let (account, store, mut rx) = setup(&tmp.path().join(".private/owner"));
    let mut events = account.events.onebot_events(OWNER);
    let mut inbox = Inbox::new(&account, &store, OWNER, "u_self", 0);
    let mut seen = RecentIds::default();
    let owner = OWNER.parse::<u32>().unwrap();
    for (seq, from, to) in [(1, USER, owner), (2, owner, USER), (3, USER + 1, owner)] {
        let mut route = [u(1, from.into()), u(5, to.into())].concat();
        if seq != 1 {
            route.extend(b(7, b(6, "已有昵称")));
        }
        let bytes = [
            b(1, route),
            b(2, [u(1, 166), u(4, seq), u(5, seq), u(6, 100)].concat()),
            b(3, b(1, b(2, b(1, b(1, "私聊消息"))))),
        ]
        .concat();
        let message = core::message::decode(&bytes).unwrap();
        inbox.push(Raw::new(bytes, &message, OWNER));
    }
    let mut held = None;
    timeout(Duration::from_secs(3), async {
        while inbox.len() != 0 {
            tokio::select! {
                Some(q) = rx.recv() => {
                    assert!(matches!(q.kind, Kind::Profile(USER)));
                    held = Some(q.reply);
                },
                _ = inbox.advance(&mut seen) => {},
            }
            if let Some(reply) = held.take() {
                if events.is_empty() {
                    held = Some(reply);
                    continue;
                }
                let fast = events.try_recv().unwrap();
                assert_eq!(fast["message_seq"], 3);
                assert_eq!(fast["target_id"], USER + 1);
                assert!(
                    reply
                        .send(Err(Error {
                            code: "REQUEST_TIMEOUT"
                        }))
                        .is_ok()
                );
            }
        }
    })
    .await
    .unwrap();
    for seq in [1, 2] {
        let event = events.try_recv().unwrap();
        assert_eq!(event["message_seq"], seq);
        assert_eq!(event["target_id"], USER);
    }
    assert!(events.is_empty());
}
