use super::*;

fn now_ms() -> u64 {
    core::clock_micros().unwrap() / 1000
}

impl Harness {
    // 必须从对端读到 ACK 和成员查询，不能把尚未收取的推送当作排空中的消息。
    async fn block_message(
        &self,
        peer: &mut TcpStream,
        answer_members: bool,
    ) -> rusqlite::Connection {
        let watchers = self.account.roster_changes.receiver_count();
        peer.write_all(&response(sso::PUSH, 100, message(), self.uin))
            .await
            .unwrap();
        let (mut ack, mut lookup, mut ranges) = (false, None, false);
        while !ack || lookup.is_none() || !ranges {
            let (seq, command) = request(peer).await;
            match command.as_str() {
                sso::ACK => ack = true,
                core::contacts::MEMBERS => lookup = Some(seq),
                core::contacts::ROBOT_RANGES => {
                    assert!(roster_reply(peer, seq, &command).await);
                    ranges = true;
                }
                _ => panic!("意外请求：{command}"),
            }
        }
        crate::messages::remember_identity(&self.account.root, "u_sender", 12345679).unwrap();
        let db = rusqlite::Connection::open(self.account.root.join("messages.sqlite")).unwrap();
        db.execute_batch("BEGIN IMMEDIATE").unwrap();
        if answer_members {
            // 成员权限已应用、查询观察者已释放，消息转入写入阶段。
            assert!(self.account.roster_changes.receiver_count() > watchers);
            assert!(roster_reply(peer, lookup.unwrap(), core::contacts::MEMBERS).await);
            while self.account.roster_changes.receiver_count() > watchers {
                tokio::task::yield_now().await;
            }
        }
        db
    }

    async fn wait_for_store_retry(&self) {
        // 等真实的首次写锁超时，不能靠固定延时放锁而偶然通过。
        timeout(Duration::from_secs(8), async {
            loop {
                assert!(
                    self.notices.is_empty(),
                    "写锁未释放，不应跳过普通消息发布掉线通知"
                );
                let status = self.account.status().await;
                let metrics = self.account.diagnostics(&status);
                if metrics["messageStoreRetries"] == 1 {
                    assert_eq!(metrics["queueDepth"], 1);
                    assert_eq!(status.received_messages, 0);
                    assert_eq!(metrics["messageStoreFailed"], 0);
                    break;
                }
                tokio::time::sleep(Duration::from_millis(10)).await;
            }
        })
        .await
        .unwrap();
    }

    async fn draining(&self) -> Status {
        loop {
            let status = self.account.status().await;
            if !status.registered {
                assert!(!status.online && status.running);
                assert_eq!(self.account.diagnostics(&status)["queueDepth"], 1);
                assert!(self.notices.is_empty(), "掉线通知不能越过待提交的消息");
                return status;
            }
            tokio::task::yield_now().await;
        }
    }

    async fn stopped(&mut self) -> Status {
        (&mut self.result).await.unwrap().unwrap();
        let status = self.account.status().await;
        assert!(!status.online && !status.registered && !status.running);
        assert_eq!(status.generation, 1);
        assert_eq!(status.reconnects, 0);
        assert_eq!(self.account.diagnostics(&status)["queueDepth"], 0);
        status
    }

    async fn check_drained(
        &mut self,
        during: Status,
        window: std::ops::RangeInclusive<u64>,
        code: &str,
    ) {
        let status = self.stopped().await;
        assert_eq!(status.received_messages, 1);
        let message = self.notices.try_recv().unwrap();
        assert_eq!(message["post_type"], "message");
        let id = message["message_id"].as_i64().unwrap();
        assert_eq!(
            crate::messages::get(&self.account.root, id).unwrap()["message"],
            message["message"]
        );
        assert_eq!(
            self.notices.len(),
            1,
            "消息之后必须恰有一次掉线通知，排空时 {:?}，停止后 {:?}",
            during.last_disconnect,
            status.last_disconnect
        );
        let notice = self.notices.try_recv().unwrap();
        assert_eq!(notice["post_type"], "notice");
        assert_eq!(notice["notice_type"], "bot_offline");
        assert_eq!(notice["sub_type"], "");
        assert_eq!(notice["self_id"], self.uin.parse::<u64>().unwrap());
        assert_eq!(notice["tag"], "账号下线");
        assert_eq!(notice["code"], code);
        assert!(notice["message"].as_str().unwrap().contains(code));
        assert!(self.notices.is_empty());
        let last = &self.account.diagnostics(&during)["lastDisconnect"];
        let at = last["at"].as_u64().unwrap();
        assert!(window.contains(&at));
        assert_eq!(last["code"], code);
        assert_eq!(notice["time"], at / 1000);
        assert_eq!(status.last_disconnect, during.last_disconnect);
    }
}

#[tokio::test]
async fn stop_before_tcp_close_is_not_a_disconnect() {
    timeout(Duration::from_secs(5), async {
        let mut h = Harness::start().await;
        let peer = h.online().await;
        let cancel = h.account.cancel.lock().await.clone();
        let (result, ()) = tokio::join!(h.account.stop(), async {
            cancel.cancelled().await;
            drop(peer);
        });
        result.unwrap();
        assert_eq!(h.stopped().await.last_disconnect, None);
        assert!(h.notices.is_empty());
    })
    .await
    .unwrap();
}

async fn stop_during_drain(kick: bool, answer_members: bool) {
    timeout(Duration::from_secs(6), async {
        let mut h = Harness::start().await;
        let mut peer = h.online().await;
        let db = h.block_message(&mut peer, answer_members).await;
        let before = now_ms();
        let code = if kick {
            peer.write_all(&response(KICK, 101, vec![], UIN))
                .await
                .unwrap();
            "ACCOUNT_KICKED"
        } else {
            peer.shutdown().await.unwrap();
            "CONNECTION_CLOSED"
        };
        let during = h.draining().await;
        let window = before..=now_ms();
        let cancel = h.account.cancel.lock().await.clone();
        let (result, ()) = tokio::join!(h.account.stop(), async {
            cancel.cancelled().await;
            if answer_members {
                // 跨过一秒，确保 OneBot 的秒级时间不是取自排空结束时。
                tokio::time::sleep(Duration::from_millis(1050)).await;
            }
            assert!(h.notices.is_empty());
            db.execute_batch("ROLLBACK").unwrap();
        });
        result.unwrap();
        h.check_drained(during, window, code).await;
    })
    .await
    .unwrap();
}

#[tokio::test]
async fn tcp_close_during_sqlite_write_then_stop() {
    stop_during_drain(false, true).await;
}

#[tokio::test]
async fn tcp_close_after_ack_recovers_busy_write_before_reconnect() {
    let _shared = inbox::TEST_DECODED_BUDGET.read().await;
    timeout(Duration::from_secs(16), async {
        let mut h = Harness::start().await;
        let mut peer = h.online().await;
        let db = h.block_message(&mut peer, true).await;
        peer.shutdown().await.unwrap();
        let during = h.draining().await;
        h.wait_for_store_retry().await;
        db.execute_batch("ROLLBACK").unwrap();
        let event = h.notices.recv().await.unwrap();
        assert_eq!(event["post_type"], "message");
        let id = event["message_id"].as_i64().unwrap();
        assert_eq!(
            crate::messages::get(&h.account.root, id).unwrap()["message"],
            event["message"]
        );
        let offline = h.notices.recv().await.unwrap();
        assert_eq!(offline["notice_type"], "bot_offline");
        assert_eq!(offline["code"], "CONNECTION_CLOSED");
        assert_eq!(
            h.account.status().await.last_disconnect,
            during.last_disconnect
        );
        let mut next = h.online().await;
        next.write_all(
            &[
                response(sso::PUSH, 101, message(), UIN),
                response(KICK, 102, vec![], UIN),
            ]
            .concat(),
        )
        .await
        .unwrap();
        assert_eq!(h.result.await.unwrap().unwrap_err().code, "ACCOUNT_KICKED");
        assert_eq!(h.notices.try_recv().unwrap()["code"], "ACCOUNT_KICKED");
        assert!(h.notices.is_empty());
        assert_eq!(
            db.query_row("SELECT count(*) FROM messages", [], |r| r.get::<_, i64>(0))
                .unwrap(),
            1
        );
        let metrics = h.account.diagnostics(&h.account.status().await);
        assert_eq!(metrics["receivedMessages"], 1);
        assert_eq!(metrics["messageStoreRetries"], 1);
        assert_eq!(metrics["messageStoreRecovered"], 1);
        assert_eq!(metrics["messageStoreFailed"], 0);
        assert_eq!(metrics["messageStoreRetryExhausted"], 0);
        assert_eq!(metrics["messageStoreUnknown"], 0);
        h.account.stop().await.unwrap();
    })
    .await
    .unwrap();
}

#[tokio::test]
async fn online_busy_retry_keeps_acks_live_and_stop_drains_duplicate_once() {
    let _shared = inbox::TEST_DECODED_BUDGET.read().await;
    timeout(Duration::from_secs(14), async {
        let mut h = Harness::start().await;
        let mut peer = h.online().await;
        let db = h.block_message(&mut peer, true).await;
        h.wait_for_store_retry().await;
        peer.write_all(&response(sso::PUSH, 101, message(), UIN))
            .await
            .unwrap();
        let (_, cmd) = timeout(Duration::from_secs(2), request(&mut peer))
            .await
            .unwrap();
        assert_eq!(cmd, sso::ACK);
        assert!(h.notices.is_empty());
        let cancel = h.account.cancel.lock().await.clone();
        let (stopped, ()) = tokio::join!(h.account.stop(), async {
            cancel.cancelled().await;
            db.execute_batch("ROLLBACK").unwrap();
        });
        stopped.unwrap();
        let status = h.stopped().await;
        assert_eq!(status.received_messages, 1);
        assert_eq!(status.last_disconnect, None);
        assert_eq!(h.account.diagnostics(&status)["messageStoreRecovered"], 1);
        assert_eq!(h.notices.try_recv().unwrap()["post_type"], "message");
        assert!(h.notices.is_empty());
    })
    .await
    .unwrap();
}

#[tokio::test]
async fn tcp_close_during_member_lookup_then_stop() {
    stop_during_drain(false, false).await;
}

#[tokio::test]
async fn kick_then_stop_while_draining() {
    stop_during_drain(true, false).await;
}

#[tokio::test]
async fn failed_reconnects_keep_first_disconnect_until_verified_again() {
    let mut h = Harness::start().await;
    drop(timeout(Duration::from_secs(3), h.online()).await.unwrap());
    let mut first = None;
    for attempt in 1..=3 {
        let retry = timeout(Duration::from_secs(2), h.state("reconnecting"))
            .await
            .unwrap();
        assert_eq!(retry.data["attempt"], attempt);
        let last = h.account.status().await.last_disconnect.unwrap();
        assert_eq!(last.0, "CONNECTION_CLOSED");
        assert_eq!(*first.get_or_insert(last), last);
        assert_eq!(h.notices.len(), 1);
        tokio::time::pause();
        tokio::time::advance(Duration::from_secs(6)).await;
        tokio::time::resume();
        if attempt < 3 {
            // 前两次只收取探活请求，不完成登录。
            drop(h.awaiting(sso::ALIVE).await);
        }
    }
    let mut peer = timeout(Duration::from_secs(3), h.online()).await.unwrap();
    assert_eq!(h.account.online_generation(), Some(4));
    assert_eq!(h.account.status().await.last_disconnect, first);
    assert_eq!(h.notices.try_recv().unwrap()["code"], "CONNECTION_CLOSED");
    assert!(h.notices.is_empty());
    let before = now_ms();
    peer.write_all(&response(KICK, 101, vec![], UIN))
        .await
        .unwrap();
    peer.shutdown().await.unwrap();
    let error = timeout(Duration::from_secs(3), &mut h.result)
        .await
        .unwrap()
        .unwrap()
        .unwrap_err();
    assert_eq!(error.code, "ACCOUNT_KICKED");
    let (code, at) = h.account.status().await.last_disconnect.unwrap();
    assert_eq!(code, "ACCOUNT_KICKED");
    let at = at.unwrap();
    assert!((before..=now_ms()).contains(&at));
    let notice = h.notices.try_recv().unwrap();
    assert_eq!(notice["notice_type"], "bot_offline");
    assert_eq!(notice["code"], code);
    assert_eq!(notice["time"], at / 1000);
    assert!(h.notices.is_empty());
    h.account.stop().await.unwrap();
}

#[tokio::test]
async fn manager_close_preserves_only_the_already_disconnected_account() {
    timeout(Duration::from_secs(6), async {
        let tmp = tempfile::tempdir().unwrap();
        let events = Events::new();
        let manager = crate::manager::Manager::open(
            &tmp.path().join(".private/accounts"),
            events.clone(),
            false,
        )
        .unwrap();
        let mut first = Harness::start_for(UIN, events.scoped("first")).await;
        let mut peer = first.online().await;
        let mut second = Harness::start_for("87654321", events.scoped("second")).await;
        let _online = second.online().await;
        for (id, h) in [(1, &first), (2, &second)] {
            manager
                .attach_test_account(uuid::Uuid::from_u128(id), h.account.clone())
                .await;
        }
        let db = first.block_message(&mut peer, false).await;
        let before = now_ms();
        peer.shutdown().await.unwrap();
        let during = first.draining().await;
        let window = before..=now_ms();
        assert!(second.account.status().await.online);
        let cancel = second.account.cancel.lock().await.clone();
        let (result, ()) = tokio::join!(manager.close(), async {
            cancel.cancelled().await;
            assert!(first.account.cancel.lock().await.is_cancelled());
            assert!(first.notices.is_empty());
            db.execute_batch("ROLLBACK").unwrap();
        });
        result.unwrap();
        assert_eq!(second.stopped().await.last_disconnect, None);
        assert!(second.notices.is_empty());
        first
            .check_drained(during, window, "CONNECTION_CLOSED")
            .await;
    })
    .await
    .unwrap();
}
