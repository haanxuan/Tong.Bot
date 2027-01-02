//! 真实回环与独立临时库：其他账号的写锁不能耗尽正常账号的停止时间。
use super::*;
use futures_util::future::join_all;

const OTHERS: [&str; 16] = [
    "23000001", "23000002", "23000003", "23000004", "23000005", "23000006", "23000007", "23000008",
    "23000009", "23000010", "23000011", "23000012", "23000013", "23000014", "23000015", "23000016",
];

async fn background(peer: &mut TcpStream, uin: &str, at: Instant, ack: oneshot::Sender<()>) {
    let mut ack = Some(ack);
    let mut sent = false;
    let mut first_byte = [0];
    loop {
        // 两批账号都要持续回复心跳。先窥读一个字节，定时发送不能打断半帧读取。
        tokio::select! {
            _ = tokio::time::sleep_until(at), if !sent => {
                let content = [u(1, GROUP.into()), b(4, b(1, b(1, "u_sender")))].concat();
                peer.write_all(&response(sso::PUSH, 100, notice(44, 0, content), uin)).await.unwrap();
                sent = true;
            }
            ready = peer.peek(&mut first_byte) => {
                assert_eq!(ready.unwrap(), 1);
                let (seq, cmd) = request(peer).await;
                match cmd.as_str() {
                    sso::ALIVE => peer.write_all(&response(&cmd, seq, 4u32.to_be_bytes().to_vec(), uin)).await.unwrap(),
                    sso::ACK if sent => ack.take().unwrap().send(()).unwrap(),
                    _ => panic!("非预期请求：{cmd}"),
                }
            }
        }
    }
}

async fn contention(locked_batches: usize) {
    let mut h = Harness::start().await;
    let mut peer = h.online().await;
    crate::messages::remember_identity(&h.account.root, "u_sender", 12345679).unwrap();
    let mut others = Vec::new();
    let mut locks = Vec::new();
    let mut peers = Vec::new();
    for (i, uin) in OTHERS.into_iter().enumerate() {
        let mut other = Harness::start_for(uin, Events::new()).await;
        peers.push(other.online().await);
        if i / 8 < locked_batches {
            locks.push(lock(&other));
        } else {
            crate::messages::remember_identity(&other.account.root, "u_sender", 12345679).unwrap();
        }
        others.push(other);
    }
    let start = Instant::now();
    let mut workers = Vec::new();
    let mut acks = Vec::new();
    for (i, stream) in peers.iter_mut().enumerate() {
        let (tx, rx) = oneshot::channel();
        let at = start + Duration::from_secs(if i < 8 { 0 } else { 10 });
        workers.push(background(stream, OTHERS[i], at, tx));
        acks.push(rx);
    }
    let observe = async {
        for rx in acks.drain(..8) {
            rx.await.unwrap();
        }
        if locked_batches != 0 {
            while others[..8]
                .iter()
                .any(|o| o.account._database.running_jobs() == 0)
            {
                tokio::task::yield_now().await;
            }
            assert_eq!(crate::messages::Database::available_jobs(), 0);
        }
        assert!(start.elapsed() < Duration::from_secs(5));
        for (seq, body) in [(201, poke(1)), (202, message())] {
            peer.write_all(&response(sso::PUSH, seq, body, UIN))
                .await
                .unwrap();
            ack(&mut peer).await;
        }
        peer.shutdown().await.unwrap();
        let first = loop {
            if let Some(first) = h.account.status().await.last_disconnect {
                break first;
            }
            tokio::task::yield_now().await;
        };
        assert_eq!(first.0, "CONNECTION_CLOSED");
        // 单独计时，不能把等待第二批回执的时间计入目标账号停止耗时。
        let began = Instant::now();
        let stopped = h.account.stop().await;
        let elapsed = began.elapsed();
        for rx in acks {
            rx.await.unwrap();
        }
        (stopped, elapsed, first)
    };
    let (stopped, elapsed, first) = tokio::select! {
        _ = join_all(workers) => unreachable!(),
        observed = observe => observed,
    };
    for db in locks {
        db.execute_batch("ROLLBACK").unwrap();
    }
    for other in others {
        other.account.stop().await.unwrap();
        other.result.await.unwrap().unwrap();
        assert_eq!(other.account._database.running_jobs(), 0);
        Store::acquire(&other.account.root).unwrap();
    }
    let db = rusqlite::Connection::open(h.account.root.join("messages.sqlite")).unwrap();
    let rows: u32 = db
        .query_row("SELECT count(*) FROM messages", [], |r| r.get(0))
        .unwrap();
    eprintln!(
        "复核：受阻批次={locked_batches}，背景 ACK=8+8，目标 ACK=2，首次断线={first:?}，停止={elapsed:?}，结果={stopped:?}，入库={rows}"
    );
    stopped.unwrap();
    h.result.await.unwrap().unwrap();
    let status = h.account.status().await;
    assert_eq!(status.last_disconnect, Some(first));
    assert_eq!(crate::messages::Database::available_jobs(), 8);
    assert_eq!((status.generation, status.reconnects), (1, 0));
    assert_eq!(h.account.diagnostics(&status)["queueDepth"], 0);
    assert_eq!(h.account._database.running_jobs(), 0);
    Store::acquire(&h.account.root).unwrap();
    assert_eq!(rows, 1);
    assert_eq!(h.notices.try_recv().unwrap()["sub_type"], "poke");
    let message = h.notices.try_recv().unwrap();
    assert_eq!(message["post_type"], "message");
    assert_eq!(message["group_id"], GROUP);
    let offline = h.notices.try_recv().unwrap();
    assert_eq!(offline["notice_type"], "bot_offline");
    assert_eq!(offline["code"], first.0);
    assert_eq!(offline["time"], first.1.unwrap() / 1000);
    assert!(h.notices.is_empty());
    assert!(
        timeout(Duration::from_millis(50), h.listener.accept())
            .await
            .is_err()
    );
    assert!(h.notices.is_empty());
}

#[tokio::test]
async fn member_contention_drain() {
    let _shared = inbox::TEST_DECODED_BUDGET.read().await;
    for locked_batches in 0..=2 {
        // 每组的 17 个账号共用同一套名额，不与其他并行用例抢占。
        let group = crate::messages::Database::with_isolated_jobs(contention(locked_batches));
        timeout(Duration::from_secs(35), group).await.unwrap();
    }
}
