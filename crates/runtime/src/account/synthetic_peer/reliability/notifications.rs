//! 通过真实回环连接收取 ACK，不能以入队或账号侧写完成代替对端收包。
use super::*;
use crate::core::codec::{bytes as b, uint as u};

mod contention;

const GROUP: u32 = 123456;
const HOLD: Duration = Duration::from_millis(700);
const LIMIT: Duration = Duration::from_millis(400);

fn envelope(raw: Vec<u8>) -> Vec<u8> {
    [b(1, raw), u(3, 1), b(4, "notice-cookie")].concat()
}

fn notice(typ: u64, sub: u64, content: Vec<u8>) -> Vec<u8> {
    envelope(
        [
            b(1, []),
            b(2, [u(1, typ), u(2, sub), u(6, 200)].concat()),
            b(3, b(2, content)),
        ]
        .concat(),
    )
}

fn framed(content: Vec<u8>) -> Vec<u8> {
    [
        GROUP.to_be_bytes().as_slice(),
        &[1],
        &(content.len() as u16).to_be_bytes(),
        &content,
    ]
    .concat()
}

fn poke(n: u64) -> Vec<u8> {
    envelope(group_sender_tests::group_poke(n, GROUP))
}

fn lock(h: &Harness) -> rusqlite::Connection {
    crate::messages::remember_identity(&h.account.root, "u_sender", 12345679).unwrap();
    let db = rusqlite::Connection::open(h.account.root.join("messages.sqlite")).unwrap();
    db.execute_batch("BEGIN IMMEDIATE").unwrap();
    db
}

async fn ack(peer: &mut TcpStream) {
    assert_eq!(request(peer).await.1, sso::ACK);
}

async fn locked(body: Vec<u8>, field: &str, kind: &str) {
    let mut h = Harness::start().await;
    let mut peer = h.online().await;
    let mut changes = h.account.roster_changes.subscribe();
    let db = lock(&h);
    let start = Instant::now();
    let observe = async {
        peer.write_all(&response(sso::PUSH, 100, body.clone(), UIN))
            .await
            .unwrap();
        // 首帧即使侥幸先写出 ACK，后续推送也不能卡在首帧的 SQLite 上。
        let (first, ()) = tokio::join!(
            async {
                ack(&mut peer).await;
                start.elapsed()
            },
            tokio::time::sleep(Duration::from_millis(50))
        );
        let next = Instant::now();
        peer.write_all(&response(sso::PUSH, 101, body, UIN))
            .await
            .unwrap();
        ack(&mut peer).await;
        let second = next.elapsed();
        if matches!(kind, "group_admin" | "group_increase" | "group_decrease") {
            assert!(matches!(
                changes.recv().await.unwrap(),
                crate::roster::Change::Group(GROUP)
            ));
        }
        (first, second, start.elapsed())
    };
    // 解锁不能依赖可能被同步 SQLite 卡住的 Tokio 定时器。
    let before_release = h.notices.resubscribe();
    let release = tokio::task::spawn_blocking(move || {
        std::thread::sleep(HOLD.saturating_sub(start.elapsed()));
        assert!(before_release.is_empty());
        db.execute_batch("ROLLBACK").unwrap();
        (start.elapsed(), db)
    });
    let (observed, released) = tokio::join!(timeout(Duration::from_secs(3), observe), release);
    let (released, db) = released.unwrap();
    let (first, second, complete) = observed.unwrap();
    let event = timeout(Duration::from_secs(3), h.notices.recv())
        .await
        .unwrap()
        .unwrap();
    assert_eq!(event[field], kind);
    h.account.stop().await.unwrap();
    h.result.await.unwrap().unwrap();
    assert!(h.notices.is_empty());
    assert_eq!(
        db.query_row("SELECT count(*) FROM notifications", [], |row| row
            .get::<_, u32>(0))
            .unwrap(),
        1
    );
    eprintln!(
        "{kind} 对端首帧 ACK={first:?}，第二帧 ACK={second:?}，两帧完成={complete:?}，释放锁={released:?}"
    );
    assert!(
        first < LIMIT && second < LIMIT && complete < released,
        "{kind} 的 ACK 或缓存失效等到了数据库解锁"
    );
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn poke_ack_under_write_lock() {
    locked(poke(1), "sub_type", "poke").await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn demotion_ack_under_write_lock() {
    let content = [u(1, GROUP.into()), b(4, b(1, b(1, "u_sender")))].concat();
    locked(notice(44, 0, content), "notice_type", "group_admin").await;
}

#[tokio::test]
async fn demotion_recovers_after_first_lock_wait_in_drain_order() {
    let _shared = inbox::TEST_DECODED_BUDGET.read().await;
    timeout(Duration::from_secs(15), async {
        let mut h = Harness::start().await;
        let mut peer = h.online().await;
        let db = lock(&h);
        let start = Instant::now();
        let content = [u(1, GROUP.into()), b(4, b(1, b(1, "u_sender")))].concat();
        for (seq, body) in [(401, notice(44, 0, content)), (402, message())] {
            peer.write_all(&response(sso::PUSH, seq, body, UIN))
                .await
                .unwrap();
            timeout(Duration::from_secs(1), async {
                ack(&mut peer).await;
                // 收到 ACK 不代表已经取得数据库名额。首帧须进入写锁等待，
                // 再送普通消息并断流，否则可能只测到并行用例造成的排队。
                if seq == 401 {
                    while h.account._database.running_jobs() == 0 {
                        tokio::task::yield_now().await;
                    }
                }
            })
            .await
            .unwrap();
        }
        peer.shutdown().await.unwrap();
        wait_draining(&h).await;
        // 只送一次降级，不能靠对端重推掩盖首次等待超时后的丢失。
        tokio::time::sleep_until(start + Duration::from_secs(6)).await;
        assert!(h.notices.is_empty());
        db.execute_batch("ROLLBACK").unwrap();
        let demotion = h.notices.recv().await.unwrap();
        assert_eq!(demotion["notice_type"], "group_admin");
        assert_eq!(demotion["sub_type"], "unset");
        let message = h.notices.recv().await.unwrap();
        assert_eq!(message["post_type"], "message");
        assert_eq!(message["group_id"], demotion["group_id"]);
        assert_eq!(
            h.notices.recv().await.unwrap()["notice_type"],
            "bot_offline"
        );
        h.account.stop().await.unwrap();
        assert!(h.notices.is_empty());
        while !h.events.is_empty() {
            let event = h.events.try_recv().unwrap();
            assert_ne!(event.data["code"], "MESSAGE_INDEX_IO");
        }
        assert_eq!(
            db.query_row("SELECT count(*) FROM notifications", [], |r| r
                .get::<_, u32>(0))
                .unwrap(),
            1
        );
    })
    .await
    .unwrap();
}

async fn message_after_demotion(disconnect: bool) {
    let mut h = Harness::start().await;
    let mut peer = h.online().await;
    crate::messages::remember_identity(&h.account.root, "u_sender", 12345679).unwrap();
    let (_, raw) = core::message::envelope(&message()).unwrap();
    let mut old = core::message::decode(&raw.unwrap()).unwrap();
    old.sender_role = Some("admin");
    let history = crate::messages::history_message(&h.account.root, UIN, &old).unwrap();
    assert_eq!(history["sender"]["role"], "admin");
    let content = [u(1, GROUP.into()), b(4, b(1, b(1, "u_sender")))].concat();
    peer.write_all(&response(sso::PUSH, 201, notice(44, 0, content), UIN))
        .await
        .unwrap();
    ack(&mut peer).await;
    let demotion = h.notices.recv().await.unwrap();
    assert_eq!(demotion["notice_type"], "group_admin");
    assert_eq!(demotion["sub_type"], "unset");

    peer.write_all(&response(sso::PUSH, 202, message(), UIN))
        .await
        .unwrap();
    let (mut acked, mut lookup, mut ranges) = (false, false, false);
    for _ in 0..3 {
        let (seq, cmd) = request(&mut peer).await;
        match cmd.as_str() {
            sso::ACK => acked = true,
            core::contacts::ROBOT_RANGES => ranges = roster_reply(&mut peer, seq, &cmd).await,
            core::contacts::MEMBERS => {
                lookup = true;
                if !disconnect {
                    let user = b(1, [u(4, 12345679), b(2, "u_sender")].concat());
                    let member = b(2, [user, u(107, 0)].concat());
                    let body = b(4, [u(1, GROUP.into()), member].concat());
                    peer.write_all(&response(&cmd, seq, body, UIN))
                        .await
                        .unwrap();
                }
            }
            _ => panic!("非预期请求：{cmd}"),
        }
    }
    assert!(acked && lookup && ranges);
    if disconnect {
        peer.shutdown().await.unwrap();
    }
    let event = h.notices.recv().await.unwrap();
    assert_eq!(event["post_type"], "message");
    assert_eq!(event["message_id"], history["message_id"]);
    if disconnect {
        assert_eq!(
            h.notices.recv().await.unwrap()["notice_type"],
            "bot_offline"
        );
    }
    h.account.stop().await.unwrap();
    assert!(h.notices.is_empty());
    let id = event["message_id"].as_i64().unwrap();
    let saved = crate::messages::get(&h.account.root, id).unwrap();
    assert_eq!(saved["sender"], event["sender"]);
    if disconnect {
        for key in ["role", "is_admin", "is_owner"] {
            assert!(event["sender"].get(key).is_none());
        }
    } else {
        assert_eq!(event["sender"]["role"], "member");
        assert_eq!(event["sender"]["is_admin"], false);
        assert_eq!(event["sender"]["is_owner"], false);
    }
}

#[tokio::test]
async fn demotion_overrides_history_when_members_confirmed() {
    timeout(Duration::from_secs(6), message_after_demotion(false))
        .await
        .unwrap();
}

#[tokio::test]
async fn demotion_clears_history_when_members_interrupted() {
    timeout(Duration::from_secs(6), message_after_demotion(true))
        .await
        .unwrap();
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn friend_request_ack_under_write_lock() {
    let info = [b(5, "u_sender"), b(10, "本地申请")].concat();
    locked(notice(0x210, 35, b(1, info)), "request_type", "friend").await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn reaction_ack_under_write_lock() {
    let item = [b(1, "66"), u(3, 1), b(4, "u_sender"), u(5, 1)].concat();
    let info = [b(2, u(1, 99)), b(3, item)].concat();
    let content = framed([u(4, GROUP.into()), u(13, 35), b(44, b(1, b(1, info)))].concat());
    locked(
        notice(0x2dc, 16, content),
        "notice_type",
        "group_msg_emoji_like",
    )
    .await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn notice_throughput() {
    let mut h = Harness::start().await;
    let mut peer = h.online().await;
    // 初始化表不计入稳态吞吐；从发出首帧计到收齐全部 ACK 和 OneBot 通知。
    crate::messages::remember_identity(&h.account.root, "u_sender", 12345679).unwrap();
    const N: u32 = 96;
    let frames: Vec<_> = (1..=N)
        .flat_map(|n| response(sso::PUSH, 100 + n, poke(n.into()), UIN))
        .collect();
    let start = Instant::now();
    timeout(Duration::from_secs(5), async {
        peer.write_all(&frames).await.unwrap();
        for _ in 0..N {
            ack(&mut peer).await;
            assert_eq!(h.notices.recv().await.unwrap()["sub_type"], "poke");
        }
    })
    .await
    .unwrap();
    let elapsed = start.elapsed();
    let peak = h.account.diagnostics(&h.account.status().await)["queuePeak"]
        .as_u64()
        .unwrap();
    eprintln!(
        "无锁 {N} 条通知：{elapsed:?}，{:.1} 条/秒，窗口峰值 {peak}",
        f64::from(N) / elapsed.as_secs_f64()
    );
    assert!(peak <= 64);
    h.account.stop().await.unwrap();
    h.result.await.unwrap().unwrap();
    assert!(h.notices.is_empty());
}

fn member(group: u32, typ: u64, uid: &str) -> Vec<u8> {
    notice(typ, 0, [u(1, group.into()), b(3, uid), u(4, 130)].concat())
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn group_request_and_membership_under_write_lock() {
    locked(member(GROUP, 84, "u_sender"), "request_type", "group").await;
    for (typ, kind) in [(33, "group_increase"), (34, "group_decrease")] {
        locked(member(GROUP, typ, "u_sender"), "notice_type", kind).await;
    }
}

async fn writing(h: &Harness, peer: &mut TcpStream) -> rusqlite::Connection {
    let db = lock(h);
    peer.write_all(&response(sso::PUSH, 100, poke(1), UIN))
        .await
        .unwrap();
    timeout(LIMIT, async {
        ack(peer).await;
        while h.account._database.running_jobs() == 0 {
            tokio::task::yield_now().await;
        }
    })
    .await
    .unwrap();
    assert_eq!(h.account._database.running_jobs(), 1);
    assert!(h.notices.is_empty());
    db
}

#[tokio::test]
async fn heartbeat_and_control_during_locked_notice() {
    let mut h = Harness::start().await;
    let mut peer = h.online().await;
    let mut controls = h.account.owner_pushes();
    let db = writing(&h, &mut peer).await;
    // 只快进到正常 D2 到期点，网络往返与数据库锁均为真实的。
    tokio::time::pause();
    tokio::time::advance(Duration::from_secs(121)).await;
    tokio::time::resume();
    timeout(LIMIT, async {
        let (seq, command) = request(&mut peer).await;
        assert_eq!(command, sso::D2_HEARTBEAT);
        peer.write_all(
            &[
                response(sso::sync::PUSH, 101, b"control".to_vec(), UIN),
                response(&command, seq, u(3, 120), UIN),
            ]
            .concat(),
        )
        .await
        .unwrap();
        let (generation, OwnerPush::InfoSync(data)) = controls.recv().await.unwrap() else {
            panic!("未收到控制帧")
        };
        assert_eq!(generation, 1);
        assert_eq!(data.as_slice(), b"control");
        h.state("online-verified").await;
        assert_eq!(h.account.status().await.heartbeat_count, 2);
    })
    .await
    .unwrap();
    assert_eq!(h.account._database.running_jobs(), 1);
    db.execute_batch("ROLLBACK").unwrap();
    h.account.stop().await.unwrap();
    assert_eq!(h.notices.try_recv().unwrap()["sub_type"], "poke");
    assert!(h.notices.is_empty());
}

async fn wait_draining(h: &Harness) {
    timeout(LIMIT, async {
        while h.account.status().await.registered {
            tokio::task::yield_now().await;
        }
    })
    .await
    .unwrap();
    assert!(h.notices.is_empty());
    assert_eq!(h.account._database.running_jobs(), 1);
    assert_eq!(
        Store::acquire(&h.account.root).err().unwrap().code,
        "SESSION_STORE_BUSY"
    );
}

#[tokio::test]
async fn stop_waits_for_active_notice_and_directory_lock() {
    let mut h = Harness::start().await;
    let mut peer = h.online().await;
    let db = writing(&h, &mut peer).await;
    let stop = h.account.stop();
    tokio::pin!(stop);
    tokio::select! {
        result = &mut stop => panic!("写库完成前提前退出：{result:?}"),
        () = wait_draining(&h) => {}
    }
    db.execute_batch("ROLLBACK").unwrap();
    timeout(Duration::from_secs(2), stop)
        .await
        .unwrap()
        .unwrap();
    h.result.await.unwrap().unwrap();
    assert_eq!(h.account._database.running_jobs(), 0);
    assert_eq!(h.notices.try_recv().unwrap()["sub_type"], "poke");
    assert!(h.notices.is_empty());
    Store::acquire(&h.account.root).unwrap();
}

#[tokio::test]
async fn disconnect_drains_before_reconnect_and_kick_interrupts_locked_notice() {
    timeout(Duration::from_secs(8), async {
        let mut h = Harness::start().await;
        let mut peer = h.online().await;
        let db = writing(&h, &mut peer).await;
        drop(peer);
        wait_draining(&h).await;
        db.execute_batch("ROLLBACK").unwrap();
        assert_eq!(h.notices.recv().await.unwrap()["sub_type"], "poke");
        assert_eq!(
            h.notices.recv().await.unwrap()["notice_type"],
            "bot_offline"
        );
        let mut peer = h.online().await;
        assert_eq!(h.account.online_generation(), Some(2));
        // 新连接重推同一通知，仍须 ACK，但不能跨代重复发布。
        let db = writing(&h, &mut peer).await;
        peer.write_all(&response(KICK, 101, vec![], UIN))
            .await
            .unwrap();
        wait_draining(&h).await;
        assert_eq!(
            h.account.status().await.last_disconnect.unwrap().0,
            "ACCOUNT_KICKED"
        );
        db.execute_batch("ROLLBACK").unwrap();
        assert_eq!(h.result.await.unwrap().unwrap_err().code, "ACCOUNT_KICKED");
        assert_eq!(h.notices.try_recv().unwrap()["code"], "ACCOUNT_KICKED");
        assert!(h.notices.is_empty());
        h.account.stop().await.unwrap();
        Store::acquire(&h.account.root).unwrap();
    })
    .await
    .unwrap();
}

#[tokio::test]
async fn delayed_join_does_not_block_other_group_message_and_recall() {
    timeout(Duration::from_secs(5), async {
        let mut h = Harness::start().await;
        let mut peer = h.online().await;
        let join = member(GROUP + 1, 33, "u_new");
        peer.write_all(&response(sso::PUSH, 100, join, UIN))
            .await
            .unwrap();
        let mut profile = None;
        let mut acks = 0;
        while profile.is_none() || acks == 0 {
            let (seq, cmd) = request(&mut peer).await;
            match cmd.as_str() {
                sso::ACK => acks += 1,
                core::contacts::PROFILE => assert!(profile.replace(seq).is_none()),
                _ => panic!("非预期请求：{cmd}"),
            }
        }
        // 故意不回复上一群的 UID 请求；本群先发消息，再重复撤回同一条消息。
        let db = lock(&h);
        let item = [u(1, 99), b(6, "u_sender")].concat();
        let recall = notice(
            0x2dc,
            17,
            framed([u(4, GROUP.into()), b(11, b(3, item))].concat()),
        );
        peer.write_all(
            &[
                response(sso::PUSH, 101, message(), UIN),
                response(sso::PUSH, 102, recall.clone(), UIN),
                response(sso::PUSH, 103, recall, UIN),
            ]
            .concat(),
        )
        .await
        .unwrap();
        let (mut members, mut ranges) = (0, 0);
        while acks != 4 || members == 0 || ranges == 0 {
            let (seq, cmd) = request(&mut peer).await;
            if cmd == sso::ACK {
                acks += 1;
                continue;
            }
            match cmd.as_str() {
                core::contacts::MEMBERS => members += 1,
                core::contacts::ROBOT_RANGES => ranges += 1,
                _ => panic!("补查未结束时出现额外请求：{cmd}"),
            }
            assert!(roster_reply(&mut peer, seq, &cmd).await);
        }
        assert_eq!((members, ranges), (1, 1));
        assert!(h.notices.is_empty());
        db.execute_batch("ROLLBACK").unwrap();
        timeout(Duration::from_secs(1), async {
            let first = h.notices.recv().await.unwrap();
            assert_eq!(first["message_type"], "group");
            assert_eq!(first["group_id"], GROUP);
            let recall = h.notices.recv().await.unwrap();
            assert_eq!(recall["notice_type"], "group_recall");
            assert_eq!(recall["message_id_available"], true);
            assert_eq!(recall["message_id"], first["message_id"]);
        })
        .await
        .unwrap();
        let reply = b(4, b(1, [b(1, "u_new"), b(2, []), u(3, 23456789)].concat()));
        peer.write_all(&response(
            core::contacts::PROFILE,
            profile.unwrap(),
            reply,
            UIN,
        ))
        .await
        .unwrap();
        let joined = h.notices.recv().await.unwrap();
        assert_eq!(joined["notice_type"], "group_increase");
        assert_eq!(joined["group_id"], GROUP + 1);
        assert_eq!(joined["user_id"], 23456789);
        h.account.stop().await.unwrap();
        assert!(h.notices.is_empty());
    })
    .await
    .unwrap();
}

#[tokio::test]
async fn private_recall_waits_for_uid_and_nt_index_but_not_ack() {
    let mut h = Harness::start().await;
    let mut peer = h.online().await;
    let db = lock(&h);
    // 独占锁也阻挡读取。路由时尚无此 UID，消息落库后才能查到对端和 NT 序号。
    db.execute_batch("ROLLBACK; BEGIN EXCLUSIVE").unwrap();
    let route = [
        u(1, 23456789),
        b(2, "u_private"),
        u(5, 12345678),
        b(7, b(6, "本地昵称")),
    ]
    .concat();
    let head = [u(1, 166), u(4, 1), u(5, 2), u(6, 100), u(11, 55)].concat();
    let private = envelope(
        [
            b(1, route),
            b(2, head),
            b(3, b(1, b(2, b(1, b(1, "私聊"))))),
        ]
        .concat(),
    );
    let recall = notice(
        0x210,
        138,
        b(
            1,
            [b(1, "u_private"), b(2, "u_synthetic"), u(20, 55)].concat(),
        ),
    );
    peer.write_all(
        &[
            response(sso::PUSH, 100, private, UIN),
            response(sso::PUSH, 101, recall.clone(), UIN),
            response(sso::PUSH, 102, recall, UIN),
        ]
        .concat(),
    )
    .await
    .unwrap();
    timeout(LIMIT, async {
        for _ in 0..3 {
            ack(&mut peer).await;
        }
    })
    .await
    .unwrap();
    assert!(h.notices.is_empty());
    db.execute_batch("ROLLBACK").unwrap();
    h.account.stop().await.unwrap();
    let first = h.notices.try_recv().unwrap();
    assert_eq!(first["message_type"], "private");
    assert_eq!(first["nt_sequence"], 55);
    let recall = h.notices.try_recv().unwrap();
    assert_eq!(recall["notice_type"], "friend_recall");
    assert_eq!(recall["message_id_available"], true);
    assert_eq!(recall["message_id"], first["message_id"]);
    assert!(h.notices.is_empty());
}

#[tokio::test]
async fn locked_burst_shares_the_window_and_one_writer() {
    let mut h = Harness::start().await;
    let mut peer = h.online().await;
    let mut controls = h.account.owner_pushes();
    let metrics = tokio::runtime::Handle::current().metrics();
    let tasks = metrics.num_alive_tasks();
    let db = writing(&h, &mut peer).await;
    let mut frames: Vec<_> = (2..=80)
        .flat_map(|n| response(sso::PUSH, 100 + n, poke(n.into()), UIN))
        .collect();
    frames.extend(response(sso::sync::PUSH, 181, b"control".to_vec(), UIN));
    peer.write_all(&frames).await.unwrap();
    timeout(LIMIT, async {
        for _ in 2..=64 {
            ack(&mut peer).await;
        }
        assert!(matches!(
            controls.recv().await.unwrap().1,
            OwnerPush::InfoSync(_)
        ));
    })
    .await
    .unwrap();
    let status = h.account.diagnostics(&h.account.status().await);
    assert_eq!(status["queueDepth"], 64);
    assert_eq!(status["queuePeak"], 64);
    assert_eq!(h.account._database.running_jobs(), 1);
    assert!(metrics.num_alive_tasks() <= tasks);
    assert!(h.notices.is_empty());
    db.execute_batch("ROLLBACK").unwrap();
    timeout(Duration::from_secs(3), async {
        for _ in 65..=80 {
            ack(&mut peer).await;
        }
        for _ in 1..=80 {
            assert_eq!(h.notices.recv().await.unwrap()["sub_type"], "poke");
        }
    })
    .await
    .unwrap();
    h.account.stop().await.unwrap();
    assert_eq!(h.account._database.running_jobs(), 0);
    assert_eq!(
        h.account.diagnostics(&h.account.status().await)["queueDepth"],
        0
    );
    assert_eq!(
        db.query_row("SELECT count(*) FROM notifications", [], |r| r
            .get::<_, u32>(0))
            .unwrap(),
        80
    );
    assert!(h.notices.is_empty());
}

async fn mixed_drain(count: usize, release: bool) {
    let mut h = Harness::start().await;
    let mut peer = h.online().await;
    let db = lock(&h);
    // 首帧的五条撤回共占一个窗口位置，断线时它的阻塞任务已经启动。
    let items: Vec<_> = (1..=5)
        .flat_map(|seq| b(3, [u(1, seq), b(6, "u_sender")].concat()))
        .collect();
    let mut frames = vec![
        notice(
            0x2dc,
            17,
            framed([u(4, GROUP.into()), b(11, items)].concat()),
        ),
        notice(
            44,
            0,
            [u(1, GROUP.into()), b(4, b(1, b(1, "u_sender")))].concat(),
        ),
    ];
    frames.extend((1..=count - 5).map(|n| poke(n as u64)));
    frames.extend([98, 98, 99].map(|seq| group_sender_tests::push(seq, 12345679, "u_sender")));
    assert_eq!(frames.len(), count);
    timeout(Duration::from_secs(3), async {
        // ACK 使用本连接的发送序号；逐帧实收后才发送下一帧。
        let mut acks = std::collections::HashSet::new();
        for (i, frame) in frames.into_iter().enumerate() {
            let seq = 300 + i as u32;
            peer.write_all(&response(sso::PUSH, seq, frame, UIN))
                .await
                .unwrap();
            let (id, cmd) = request(&mut peer).await;
            assert_eq!(cmd, sso::ACK);
            assert!(acks.insert(id));
            if i == 0 {
                while h.account._database.running_jobs() == 0 {
                    tokio::task::yield_now().await;
                }
            }
        }
        assert_eq!(acks.len(), count);
    })
    .await
    .unwrap();
    peer.shutdown().await.unwrap();
    wait_draining(&h).await;
    let during = h.account.status().await;
    let (code, at) = during.last_disconnect.unwrap();
    assert_eq!(code, "CONNECTION_CLOSED");
    assert_eq!(h.account.diagnostics(&during)["queueDepth"], count);
    // 64 条 ACK 诊断加上 68 条失败会超过订阅容量。确认仍全部积压后只订阅排空阶段。
    let mut draining = h.events.resubscribe();
    let cancel = h.account.cancel.lock().await.clone();
    let began = Instant::now();
    let (stopped, ()) = tokio::join!(h.account.stop(), async {
        cancel.cancelled().await;
        if release {
            db.execute_batch("ROLLBACK").unwrap();
        }
    });
    if !release {
        db.execute_batch("ROLLBACK").unwrap();
    }
    stopped.unwrap();
    assert!(began.elapsed() < Duration::from_secs(17));
    h.result.await.unwrap().unwrap();
    let status = h.account.status().await;
    assert_eq!(status.last_disconnect, during.last_disconnect);
    assert_eq!((status.generation, status.reconnects), (1, 0));
    let metrics = h.account.diagnostics(&status);
    assert_eq!(metrics["queueDepth"], 0);
    assert_eq!(metrics["messageStoreUnknown"], 0);
    assert_eq!(metrics["messageStoreFailed"], if release { 0 } else { 3 });
    let rows: u32 = db
        .query_row("SELECT count(*) FROM messages", [], |r| r.get(0))
        .unwrap();
    assert_eq!(rows, if release { 2 } else { 0 });
    if release {
        for seq in 1..=5 {
            let recall = h.notices.try_recv().unwrap();
            assert_eq!(recall["notice_type"], "group_recall");
            assert_eq!(recall["message_seq"], seq);
        }
        assert_eq!(h.notices.try_recv().unwrap()["notice_type"], "group_admin");
        for _ in 0..count - 5 {
            assert_eq!(h.notices.try_recv().unwrap()["sub_type"], "poke");
        }
        for seq in [98, 99] {
            assert_eq!(h.notices.try_recv().unwrap()["message_seq"], seq);
        }
    } else {
        // 失败不占用去重权，三次普通推送及同帧每条撤回都要有错误记录。
        let mut failures = 0;
        while !draining.is_empty() {
            let event = draining.try_recv().unwrap();
            if event.kind == "message-status" && event.data["code"] == "MESSAGE_INDEX_IO" {
                failures += 1;
            }
        }
        assert_eq!(failures, count + 4);
        assert_eq!(metrics["messageStoreRetryExhausted"], 3);
    }
    let offline = h.notices.try_recv().unwrap();
    assert_eq!(offline["notice_type"], "bot_offline");
    assert_eq!(offline["code"], code);
    assert_eq!(offline["time"], at.unwrap() / 1000);
    assert!(h.notices.is_empty());
    assert_eq!(h.account._database.running_jobs(), 0);
    Store::acquire(&h.account.root).unwrap();
    eprintln!(
        "混合排空：实收 ACK={count}，停止={:?}，入库={rows}，掉线=1",
        began.elapsed()
    );
}

#[tokio::test]
async fn mixed_drain_releases_in_order_without_duplicate_messages() {
    let _shared = inbox::TEST_DECODED_BUDGET.read().await;
    for count in [5, 16] {
        timeout(Duration::from_secs(8), mixed_drain(count, true))
            .await
            .unwrap();
    }
}

#[tokio::test]
async fn mixed_drain_full_window_cannot_restart_the_lock_budget() {
    let _shared = inbox::TEST_DECODED_BUDGET.read().await;
    timeout(Duration::from_secs(26), mixed_drain(64, false))
        .await
        .unwrap();
}
