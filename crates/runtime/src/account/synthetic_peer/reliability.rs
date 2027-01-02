use super::*;
use tokio::net::{TcpListener, TcpStream};
use tokio::sync::{broadcast, oneshot};

mod notifications;
mod offline;

struct Harness {
    _dir: tempfile::TempDir,
    uin: &'static str,
    listener: TcpListener,
    account: Arc<Account>,
    events: broadcast::Receiver<Arc<crate::Event>>,
    notices: broadcast::Receiver<Arc<serde_json::Value>>,
    result: oneshot::Receiver<Result<()>>,
}

impl Harness {
    async fn start() -> Self {
        Self::start_for(UIN, Events::new()).await
    }

    async fn start_for(uin: &'static str, events: Events) -> Self {
        let dir = tempfile::tempdir().unwrap();
        let root = dir.path().join(".private/account");
        let session = session_fixture(&root, uin);
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let mut account = Account::new(root, events, false);
        Arc::get_mut(&mut account).unwrap().address = listener.local_addr().unwrap().to_string();
        *account.expected_uin.write().unwrap() = Some(uin.to_owned());
        let events = account.events.subscribe();
        let notices = account.events.onebot_events(uin);
        let (done, result) = oneshot::channel();
        let cancel = CancellationToken::new();
        *account.cancel.lock().await = cancel.clone();
        let this = account.clone();
        let task = crate::messages::Database::inherit_jobs(async move {
            let store = Store::acquire(&this.root).unwrap();
            this.status.lock().unwrap().running = true;
            let outcome = this.run(session, &store, &cancel, None, None).await;
            this.status.lock().unwrap().running = false;
            let _ = done.send(outcome);
        });
        *account.task.lock().await = Some(tokio::spawn(task));
        Self {
            _dir: dir,
            uin,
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

    async fn awaiting(&self, pending: &str) -> (TcpStream, u32) {
        timeout(Duration::from_secs(3), async {
            let mut peer = self.listener.accept().await.unwrap().0;
            for (command, body) in [
                (sso::ALIVE, 4u32.to_be_bytes().to_vec()),
                (
                    sso::REGISTER,
                    [codec::uint(1, 0), codec::uint(4, 120)].concat(),
                ),
            ] {
                let (seq, actual) = request(&mut peer).await;
                assert_eq!(command, actual);
                if command == pending {
                    return (peer, seq);
                }
                peer.write_all(&response(command, seq, body, self.uin))
                    .await
                    .unwrap();
            }
            let (seq, actual) = request(&mut peer).await;
            assert_eq!(actual, sso::D2_HEARTBEAT);
            assert_eq!(actual, pending);
            (peer, seq)
        })
        .await
        .unwrap()
    }

    async fn received(&self, count: u64) {
        let traffic = self.account.traffic.lock().unwrap().clone().unwrap();
        timeout(Duration::from_secs(2), async {
            while traffic.snapshot()["received_packets"] != count {
                tokio::task::yield_now().await;
            }
        })
        .await
        .unwrap();
    }

    async fn online(&mut self) -> TcpStream {
        let (mut peer, seq) = self.awaiting(sso::D2_HEARTBEAT).await;
        peer.write_all(&response(
            sso::D2_HEARTBEAT,
            seq,
            codec::uint(3, 120),
            self.uin,
        ))
        .await
        .unwrap();
        self.state("online-verified").await;
        peer
    }

    async fn kicked(mut self, was_online: bool) {
        let started = Instant::now();
        let result = tokio::select! {
            biased;
            next = self.listener.accept() => {
                let _peer = next.unwrap();
                panic!("踢下线后再次拨号，generation={}", self.account.status().await.generation);
            }
            result = timeout(Duration::from_secs(19), &mut self.result) => result.unwrap().unwrap(),
        };
        assert_eq!(result.unwrap_err().code, "ACCOUNT_KICKED");
        assert!(
            started.elapsed() < Duration::from_secs(3),
            "不应等待握手超时"
        );
        // 账号任务已退出，再检查监听队列，覆盖第一次退避及其抖动。
        tokio::time::pause();
        assert!(
            timeout(Duration::from_secs(2), self.listener.accept())
                .await
                .is_err()
        );
        tokio::time::resume();
        let status = self.account.status().await;
        assert_eq!(status.generation, 1);
        assert_eq!(status.reconnects, 0);
        assert_eq!(status.received_messages, 0);
        assert_eq!(status.heartbeat_count, u64::from(was_online));
        if was_online {
            let notice = self.notices.try_recv().unwrap();
            assert_eq!(notice["notice_type"], "bot_offline");
            assert_eq!(notice["code"], "ACCOUNT_KICKED");
            assert_eq!(status.last_disconnect.unwrap().0, "ACCOUNT_KICKED");
        } else {
            assert_eq!(status.last_disconnect, None);
        }
        assert!(self.notices.is_empty());
        self.account.stop().await.unwrap();
    }
}

const KICK: &str = "StatusService.KickNT";

#[tokio::test]
async fn kick_during_register_interrupts_an_open_socket() {
    let h = Harness::start().await;
    let (mut peer, _) = h.awaiting(sso::REGISTER).await;
    peer.write_all(&response(KICK, 100, vec![], UIN))
        .await
        .unwrap();
    h.kicked(false).await;
}

#[tokio::test]
async fn kick_during_first_heartbeat_interrupts_an_open_socket() {
    let h = Harness::start().await;
    let (mut peer, _) = h.awaiting(sso::D2_HEARTBEAT).await;
    peer.write_all(&response(KICK, 100, vec![], UIN))
        .await
        .unwrap();
    h.kicked(false).await;
}

#[tokio::test]
async fn kick_during_first_heartbeat_survives_eof() {
    let h = Harness::start().await;
    let (mut peer, _) = h.awaiting(sso::D2_HEARTBEAT).await;
    peer.write_all(&response(KICK, 100, vec![], UIN))
        .await
        .unwrap();
    peer.shutdown().await.unwrap();
    h.kicked(false).await;
}

#[tokio::test]
async fn kick_behind_pushes_precedes_a_coalesced_first_heartbeat_reply() {
    let h = Harness::start().await;
    let (mut peer, seq) = h.awaiting(sso::D2_HEARTBEAT).await;
    peer.write_all(
        &[
            response(sso::PUSH, 100, message(), UIN),
            response(KICK, 101, vec![], UIN),
            response(sso::D2_HEARTBEAT, seq, codec::uint(3, 120), UIN),
        ]
        .concat(),
    )
    .await
    .unwrap();
    h.kicked(false).await;
}

#[tokio::test]
async fn kick_in_full_queue_tail_wins_over_request_timeout() {
    let h = Harness::start().await;
    let (mut peer, _) = h.awaiting(sso::D2_HEARTBEAT).await;
    // 先让请求只剩 300 毫秒，再填满 32 个推送槽。尾帧已读完，入队宽限期还有 500 毫秒。
    let mut frames: Vec<_> = (100..132)
        .flat_map(|seq| response(sso::PUSH, seq, message(), UIN))
        .collect();
    frames.extend(response(KICK, 132, vec![], UIN));
    tokio::time::pause();
    tokio::time::advance(Duration::from_millis(14_700)).await;
    tokio::time::resume();
    peer.write_all(&frames).await.unwrap();
    h.received(2 + 32 + 1).await;
    tokio::time::pause();
    tokio::time::advance(Duration::from_millis(350)).await;
    tokio::time::resume();
    h.kicked(false).await;
}

#[tokio::test]
async fn kick_after_verification_publishes_exactly_one_offline_notice() {
    let mut h = Harness::start().await;
    let mut peer = timeout(Duration::from_secs(3), h.online()).await.unwrap();
    peer.write_all(&response(KICK, 100, vec![], UIN))
        .await
        .unwrap();
    h.kicked(true).await;
}

#[tokio::test]
async fn first_heartbeat_timeout_reconnects_with_or_without_a_wrong_account_kick() {
    for wrong_account in [false, true] {
        let mut h = Harness::start().await;
        let (mut peer, _) = h.awaiting(sso::D2_HEARTBEAT).await;
        if wrong_account {
            peer.write_all(&response(KICK, 100, vec![], "87654321"))
                .await
                .unwrap();
            h.received(3).await;
        }
        tokio::time::pause();
        tokio::time::advance(Duration::from_secs(16)).await;
        tokio::time::resume();
        let retry = timeout(Duration::from_secs(2), h.state("reconnecting"))
            .await
            .unwrap();
        assert_eq!(retry.data["code"], "REQUEST_TIMEOUT");
        assert_eq!(retry.data["attempt"], 1);
        let _next = timeout(Duration::from_secs(4), h.online()).await.unwrap();
        assert_eq!(h.account.online_generation(), Some(2));
        assert!(h.notices.is_empty());
        assert_eq!(h.account.status().await.last_disconnect, None);
        h.account.stop().await.unwrap();
        h.result.await.unwrap().unwrap();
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
        let before = core::clock_micros().unwrap() / 1000;
        drop(peer);
        let retry = timeout(Duration::from_secs(2), h.state("reconnecting"))
            .await
            .unwrap();
        assert_eq!(retry.data["attempt"], 1);
        let metrics = h.account.diagnostics(&h.account.status().await);
        assert!(metrics["onlineSeconds"].is_null());
        assert_eq!(metrics["lastDisconnect"]["code"], retry.data["code"]);
        assert!(metrics["lastDisconnect"]["at"].is_number());
        let at = metrics["lastDisconnect"]["at"].as_u64().unwrap();
        assert!((before..=core::clock_micros().unwrap() / 1000).contains(&at));
        let notice = h.notices.try_recv().unwrap();
        assert_eq!(notice["notice_type"], "bot_offline");
        assert_eq!(notice["code"], metrics["lastDisconnect"]["code"]);
        assert_eq!(notice["time"], at / 1000);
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
    let mut first = None;
    for attempt in 1..=reconnect::MAX_RETRIES {
        let retry = timeout(Duration::from_secs(2), h.state("reconnecting"))
            .await
            .unwrap();
        assert_eq!(retry.data["attempt"], attempt);
        assert_eq!(retry.data["maxAttempts"], reconnect::MAX_RETRIES);
        assert_eq!(h.notices.len(), 1);
        let disconnected = h.account.status().await.last_disconnect.unwrap();
        assert_eq!(disconnected.0, "CONNECTION_CLOSED");
        assert!(disconnected.1.is_some());
        assert_eq!(*first.get_or_insert(disconnected), disconnected);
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
    assert_eq!(h.account.status().await.last_disconnect, first);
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
