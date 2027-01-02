use super::*;
use tokio::net::{TcpListener, TcpStream};
use tokio::sync::{broadcast, oneshot};

struct Harness {
    _dir: tempfile::TempDir,
    listener: TcpListener,
    account: Arc<Account>,
    events: broadcast::Receiver<Arc<crate::Event>>,
    notices: broadcast::Receiver<Arc<serde_json::Value>>,
    result: oneshot::Receiver<Result<()>>,
}

impl Harness {
    async fn start() -> Self {
        let dir = tempfile::tempdir().unwrap();
        let root = dir.path().join(".private/account");
        let session = session_fixture(&root);
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let mut account = Account::new(root, Events::new(), false);
        Arc::get_mut(&mut account).unwrap().address = listener.local_addr().unwrap().to_string();
        *account.expected_uin.write().unwrap() = Some(UIN.to_owned());
        let events = account.events.subscribe();
        let notices = account.events.onebot_events(UIN);
        let (done, result) = oneshot::channel();
        let cancel = CancellationToken::new();
        *account.cancel.lock().await = cancel.clone();
        let this = account.clone();
        *account.task.lock().await = Some(tokio::spawn(async move {
            let store = Store::acquire(&this.root).unwrap();
            this.status.lock().unwrap().running = true;
            let outcome = this.run(session, &store, &cancel, None, None).await;
            this.status.lock().unwrap().running = false;
            let _ = done.send(outcome);
        }));
        Self {
            _dir: dir,
            listener,
            account,
            events,
            notices,
            result,
        }
    }

    async fn state(&mut self, state: &str) -> Arc<crate::Event> {
        loop {
            let event = self.events.recv().await.unwrap();
            if event.kind == "account" && event.data["state"] == state {
                return event;
            }
        }
    }

    async fn online(&mut self) -> TcpStream {
        let mut peer = self.listener.accept().await.unwrap().0;
        for (command, body) in [
            (sso::ALIVE, 4u32.to_be_bytes().to_vec()),
            (
                sso::REGISTER,
                [codec::uint(1, 0), codec::uint(4, 120)].concat(),
            ),
            (sso::D2_HEARTBEAT, codec::uint(3, 120)),
        ] {
            let (seq, actual) = request(&mut peer).await;
            assert_eq!(command, actual);
            peer.write_all(&response(command, seq, body, UIN))
                .await
                .unwrap();
        }
        self.state("online-verified").await;
        peer
    }
}

#[tokio::test]
async fn repeated_stable_sessions_each_get_one_notice_and_stop_interrupts_backoff() {
    let mut h = Harness::start().await;
    for generation in 1..=5 {
        let mut peer = timeout(Duration::from_secs(3), h.online()).await.unwrap();
        assert_eq!(h.account.online_generation(), Some(generation));
        let metrics = h.account.diagnostics(&h.account.status().await);
        assert_eq!(metrics["reconnects"], generation - 1);
        assert!(metrics["onlineSeconds"].as_u64().unwrap() < 3);
        tokio::time::pause();
        tokio::time::advance(Duration::from_secs(31)).await;
        let metrics = h.account.diagnostics(&h.account.status().await);
        assert!(metrics["onlineSeconds"].as_u64().unwrap() >= 31);
        tokio::time::resume();
        // 让长连接心跳处于等待回复中，期间 ACK 也必须继续发送。
        let (_, cmd) = timeout(Duration::from_secs(1), request(&mut peer))
            .await
            .unwrap();
        assert_eq!(cmd, sso::ALIVE);
        let ack_only = [codec::uint(3, 1), codec::bytes(4, "ack")].concat();
        peer.write_all(&response(sso::PUSH, 100, ack_only, UIN))
            .await
            .unwrap();
        let (_, cmd) = timeout(Duration::from_secs(1), request(&mut peer))
            .await
            .unwrap();
        assert_eq!(cmd, sso::ACK);
        drop(peer);
        let retry = timeout(Duration::from_secs(2), h.state("reconnecting"))
            .await
            .unwrap();
        assert_eq!(retry.data["attempt"], 1);
        let metrics = h.account.diagnostics(&h.account.status().await);
        assert!(metrics["onlineSeconds"].is_null());
        assert_eq!(metrics["lastDisconnect"]["code"], retry.data["code"]);
        assert!(metrics["lastDisconnect"]["at"].is_number());
        assert_eq!(h.notices.try_recv().unwrap()["notice_type"], "bot_offline");
        assert!(h.notices.is_empty());
    }
    timeout(Duration::from_millis(500), h.account.stop())
        .await
        .unwrap()
        .unwrap();
    h.result.await.unwrap().unwrap();
    assert!(h.account.task.lock().await.is_none());
    assert!(h.account.sender.lock().await.is_none());
    assert!(h.account.roster_queries.lock().await.is_none());
    assert!(h.account.packets.lock().await.is_none());
    assert!(h.notices.is_empty());
    Store::acquire(&h.account.root).unwrap();
}

#[tokio::test]
async fn disconnect_during_members_after_ack_commits_once_before_reconnect_and_kick() {
    timeout(Duration::from_secs(8), async {
        let mut h = Harness::start().await;
        let mut peer = h.online().await;
        let frame = response(sso::PUSH, 100, message(), UIN);
        peer.write_all(&frame).await.unwrap();
        let (mut ack, mut lookup) = (false, false);
        while !ack || !lookup {
            let (seq, command) = request(&mut peer).await;
            match command.as_str() {
                sso::ACK => ack = true,
                core::contacts::MEMBERS => lookup = true,
                _ => assert!(roster_reply(&mut peer, seq, &command).await),
            }
        }
        // 不返回成员权限。连接终止不应等待二十秒或吞掉消息。
        drop(peer);
        let event = h.notices.recv().await.unwrap();
        assert_eq!(event["post_type"], "message");
        assert!(event["sender"].get("role").is_none());
        let id = event["message_id"].as_i64().unwrap();
        assert_eq!(
            crate::messages::get(&h.account.root, id).unwrap()["message"],
            event["message"]
        );
        assert_eq!(
            h.notices.recv().await.unwrap()["notice_type"],
            "bot_offline"
        );
        let mut next = h.online().await;
        assert!(h.notices.is_empty());
        // QQ 重推和踢下线与 EOF 紧邻，关闭信号不能隐藏踢下线，也不能重复发布。
        next.write_all(&[frame, response("StatusService.KickNT", 101, vec![], UIN)].concat())
            .await
            .unwrap();
        next.shutdown().await.unwrap();
        assert_eq!(h.result.await.unwrap().unwrap_err().code, "ACCOUNT_KICKED");
        assert_eq!(h.notices.try_recv().unwrap()["code"], "ACCOUNT_KICKED");
        assert!(h.notices.is_empty());
        assert_eq!(h.account.status().await.received_messages, 1);
        assert_eq!(h.account.status().await.generation, 2);
        h.account.stop().await.unwrap();
        Store::acquire(&h.account.root).unwrap();
    })
    .await
    .unwrap();
}

#[tokio::test]
async fn failed_reconnects_exhaust_one_budget_without_repeating_the_notice() {
    let mut h = Harness::start().await;
    drop(timeout(Duration::from_secs(3), h.online()).await.unwrap());
    for attempt in 1..=reconnect::MAX_RETRIES {
        let retry = timeout(Duration::from_secs(2), h.state("reconnecting"))
            .await
            .unwrap();
        assert_eq!(retry.data["attempt"], attempt);
        assert_eq!(retry.data["maxAttempts"], reconnect::MAX_RETRIES);
        assert_eq!(h.notices.len(), 1);
        tokio::time::pause();
        tokio::time::advance(Duration::from_secs(61)).await;
        tokio::time::resume();
        let mut socket = timeout(Duration::from_secs(2), h.listener.accept())
            .await
            .unwrap()
            .unwrap()
            .0;
        assert_eq!(
            timeout(Duration::from_secs(2), request(&mut socket))
                .await
                .unwrap()
                .1,
            sso::ALIVE
        );
        drop(socket);
    }
    let error = timeout(Duration::from_secs(2), h.result)
        .await
        .unwrap()
        .unwrap()
        .unwrap_err();
    assert_eq!(error.code, "CONNECTION_CLOSED");
    assert_eq!(h.notices.try_recv().unwrap()["notice_type"], "bot_offline");
    assert!(h.notices.is_empty());
    h.account.stop().await.unwrap();
}

#[tokio::test]
async fn saturated_lookups_allow_control_and_all_acks_without_duplicate_delivery() {
    timeout(Duration::from_secs(6), async {
        let mut h = Harness::start().await;
        let mut peer = h.online().await;
        let mut pushes = h.account.owner_pushes();
        let mut frames: Vec<_> = (1..=80)
            .flat_map(|n| response(sso::PUSH, n + 100, message(), UIN))
            .collect();
        frames.extend(response(sso::sync::PUSH, 181, b"control".to_vec(), UIN));
        peer.write_all(&frames).await.unwrap();
        let mut count = 0;
        while count != 80 {
            let (_, command) = request(&mut peer).await;
            if command == sso::ACK {
                count += 1;
            } else {
                // 保持名单请求悬挂，不能让队头的 20 秒查询占住全部容量。
                assert!(matches!(
                    command.as_str(),
                    core::contacts::MEMBERS | core::contacts::ROBOT_RANGES
                ));
            }
        }
        loop {
            if let OwnerPush::InfoSync(body) = pushes.recv().await.unwrap().1 {
                assert_eq!(body.as_slice(), b"control");
                break;
            }
        }
        assert_eq!(h.account.online_generation(), Some(1));
        h.account.stop().await.unwrap();
        assert_eq!(h.notices.try_recv().unwrap()["post_type"], "message");
        assert!(h.notices.is_empty());
        assert_eq!(h.account.status().await.received_messages, 1);
        Store::acquire(&h.account.root).unwrap();
    })
    .await
    .unwrap();
}
