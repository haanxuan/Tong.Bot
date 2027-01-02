use super::*;
use crate::core::{
    codec::{bytes as b, uint as u},
    message::Message,
};
use crate::messages::Database;
use crate::roster::{Kind, Snapshot};
use tokio::io::AsyncWriteExt;

const OWNER: &str = "12345678";
const SENDER: u32 = 3457153885;

#[tokio::test]
async fn image_metadata_is_not_published_as_unparsed_content() {
    let temp = tempfile::tempdir().unwrap();
    let events = Events::new().scoped("image-account");
    let account = Account::new(temp.path().join(".private"), events.clone(), true);
    let message = core::message::decode(
        &[
            b(1, [u(1, SENDER.into()), b(8, u(1, 123456))].concat()),
            b(2, [u(1, 82), u(4, 1), u(5, 1), u(6, 100)].concat()),
            b(
                3,
                b(
                    1,
                    [
                        b(2, b(8, [b(2, "picture.jpg"), b(13, [7; 16])].concat())),
                        b(2, b(16, b(1, "sender info"))),
                        b(2, b(37, u(6, 0))),
                    ]
                    .concat(),
                ),
            ),
        ]
        .concat(),
    )
    .unwrap();
    account
        .publish_received(
            OWNER,
            1,
            &message,
            Ok(Some(json!({"post_type":"message","message_id":1}))),
            &mut RecentIds::default(),
        )
        .await;
    let log = events.recent_logs().pop().unwrap();
    assert_eq!(log.summary, "[图片]");
    assert_eq!(
        log.content.as_deref(),
        Some("{image:07070707070707070707070707070707}")
    );
    assert_eq!(log.details["completeText"], true);
    assert!(!serde_json::to_string(&log).unwrap().contains("未解析"));
}

#[tokio::test]
async fn image_log_reaches_web_and_terminal_projection_and_respects_content_switch() {
    for enabled in [true, false] {
        let temp = tempfile::tempdir().unwrap();
        let events = Events::new().scoped("image-account");
        let account = Account::new(temp.path().join(".private"), events.clone(), enabled);
        let mut message = private_message(1, Some("图片发送人"));
        message.text.clear();
        message.segments = vec![core::message::Segment::Image {
            file: "private-resource".into(),
        }];
        account
            .publish_received(
                OWNER,
                1,
                &message,
                Ok(Some(json!({"post_type":"message","message_id":1}))),
                &mut RecentIds::default(),
            )
            .await;
        let log = events.recent_logs().pop().unwrap();
        assert_eq!(log.account, OWNER.parse::<u64>().unwrap());
        assert_eq!(log.chat_id, SENDER as u64);
        assert_eq!(log.sender_name, "图片发送人");
        if enabled {
            assert_eq!(log.summary, "[图片]");
            assert_eq!(log.content.as_deref(), Some("{image}"));
        } else {
            assert_eq!(log.summary, "收到消息（正文未记录）");
            assert!(log.content.is_none());
            let raw = &events.recent()[0].data;
            assert!(raw["logSummary"].is_null());
            assert!(raw["logContent"].is_null());
            assert!(raw.get("segments").is_none());
        }
        assert!(
            !serde_json::to_string(&log)
                .unwrap()
                .contains("private-resource")
        );
    }
}

async fn mark_online(account: &Account) {
    let mut status = account.status.lock().unwrap();
    status.running = true;
    status.state = "online-verified".into();
    status.registered = true;
    status.verified_at = Some(core::clock_micros().unwrap() / 1000);
}

fn private_message(sequence: u64, name: Option<&str>) -> Message {
    private_with_nt(sequence, name, None)
}

fn private_with_nt(sequence: u64, name: Option<&str>, nt: Option<u64>) -> Message {
    let mut route = [u(1, SENDER.into()), u(5, OWNER.parse().unwrap())].concat();
    if let Some(name) = name {
        route.extend(b(7, b(6, name)));
    }
    let mut head = [u(1, 166), u(4, sequence), u(5, sequence), u(6, 100)].concat();
    if let Some(nt) = nt {
        head.extend(u(11, nt));
    }
    core::message::decode(
        &[
            b(1, route),
            b(2, head),
            b(3, b(1, b(2, b(1, b(1, "测试消息"))))),
        ]
        .concat(),
    )
    .unwrap()
}

#[tokio::test]
async fn private_sender_lookup_uses_sender_identity_and_preserves_packet_names() {
    let temp = tempfile::tempdir().unwrap();
    let account = Account::new(temp.path().join(".private"), Events::new(), true);
    mark_online(&account).await;
    let (tx, mut rx) = tokio::sync::mpsc::channel::<crate::roster::Query>(16);
    *account.roster_queries.lock().await = Some(tx);
    let resolve = account.resolve_message_sender(private_message(1, None), OWNER);
    let respond = async {
        let query = timeout(Duration::from_secs(3), rx.recv())
            .await
            .unwrap()
            .unwrap();
        assert!(query.kind == Kind::Profile(SENDER));
        assert_eq!(query.lookup, Some(SENDER));
        assert!(!query.refresh);
        assert!(
            query
                .reply
                .send(Ok(Arc::new(Snapshot::Detail(json!({
                    "user_id": SENDER, "nickname": "资料昵称", "remark": "好友备注"
                })))))
                .is_ok()
        );
    };
    let (message, ()) = tokio::join!(resolve, respond);
    assert_eq!(message.sender_name.as_deref(), Some("资料昵称"));
    assert_eq!(
        message.log_line(),
        "[Private: 资料昵称(3457153885)] 测试消息"
    );

    let named = account
        .resolve_message_sender(private_message(2, Some("消息昵称")), OWNER)
        .await;
    assert_eq!(named.sender_name.as_deref(), Some("消息昵称"));
    let mut group = private_message(3, None);
    group.kind = "group";
    assert!(
        account
            .resolve_message_sender(group, OWNER)
            .await
            .sender_name
            .is_none()
    );
    account.status.lock().unwrap().login_nickname = Some("本人昵称".into());
    let mut sent = private_message(4, None);
    sent.sender_uin = Some(OWNER.into());
    sent.recipient_uin = Some(SENDER.to_string());
    assert_eq!(
        account
            .resolve_message_sender(sent, OWNER)
            .await
            .sender_name
            .as_deref(),
        Some("本人昵称")
    );
    assert!(
        rx.try_recv().is_err(),
        "known names and group messages need no profile query"
    );
}

#[tokio::test]
async fn failed_empty_or_mismatched_profiles_do_not_drop_or_mislabel_private_messages() {
    let temp = tempfile::tempdir().unwrap();
    let events = Events::new();
    let account = Account::new(temp.path().join(".private"), events.clone(), true);
    mark_online(&account).await;
    let (tx, mut rx) = tokio::sync::mpsc::channel::<crate::roster::Query>(16);
    *account.roster_queries.lock().await = Some(tx);
    let mut output = events.onebot_events(OWNER);
    let mut seen = RecentIds::default();
    for (index, result) in [
        Err(Error {
            code: "REQUEST_TIMEOUT",
        }),
        Ok(json!({"user_id":SENDER,"nickname":""})),
        Ok(json!({"user_id":SENDER})),
        Ok(json!({"user_id":12345678,"nickname":"别人的昵称"})),
    ]
    .into_iter()
    .enumerate()
    {
        let resolve =
            account.resolve_message_sender(private_message(index as u64 + 1, None), OWNER);
        let respond = async {
            let query = timeout(Duration::from_secs(3), rx.recv())
                .await
                .unwrap()
                .unwrap();
            assert!(
                query
                    .reply
                    .send(result.map(|value| Arc::new(Snapshot::Detail(value))))
                    .is_ok()
            );
        };
        let (message, ()) = tokio::join!(resolve, respond);
        assert!(message.sender_name.is_none());
        account
            .receive_message(&account.root, OWNER, 1, message, &mut seen)
            .await;
        let event = output.try_recv().unwrap();
        assert_eq!(event["user_id"], SENDER);
        assert_eq!(event["raw_message"], "测试消息");
    }
}

#[tokio::test]
async fn stalled_profile_lookup_has_a_bounded_wait() {
    let temp = tempfile::tempdir().unwrap();
    let account = Account::new(temp.path().join(".private"), Events::new(), true);
    mark_online(&account).await;
    let (tx, mut rx) = tokio::sync::mpsc::channel::<crate::roster::Query>(16);
    *account.roster_queries.lock().await = Some(tx);
    let message = timeout(
        Duration::from_secs(3),
        account.resolve_message_sender(private_message(1, None), OWNER),
    )
    .await
    .expect("missing profile must not block message delivery indefinitely");
    assert!(message.sender_name.is_none());
    assert!(rx.try_recv().unwrap().reply.is_closed());
}

fn group_message(sequence: u64) -> Message {
    core::message::decode(
        &[
            b(1, [u(1, SENDER.into()), b(8, u(1, 123456))].concat()),
            b(
                2,
                [u(1, 82), u(4, sequence), u(5, sequence), u(6, 100)].concat(),
            ),
            b(3, b(1, b(2, b(1, b(1, "测试消息"))))),
        ]
        .concat(),
    )
    .unwrap()
}

#[tokio::test]
async fn group_sender_fetches_on_cache_miss_and_can_opt_out_of_reuse() {
    let temp = tempfile::tempdir().unwrap();
    let account = Account::new(temp.path().join(".private"), Events::new(), true);
    mark_online(&account).await;
    let (tx, mut rx) = tokio::sync::mpsc::channel::<crate::roster::Query>(16);
    *account.roster_queries.lock().await = Some(tx);
    let resolve = account.resolve_message_sender(group_message(1), OWNER);
    let respond = async {
        let query = timeout(Duration::from_secs(3), rx.recv())
            .await
            .unwrap()
            .unwrap();
        assert!(matches!(query.kind, Kind::Members(123456)));
        assert_eq!(
            query.lookup, None,
            "validate the sender against the full snapshot"
        );
        assert!(
            !query.cache_only,
            "the default must fetch a missing real role"
        );
        assert!(!query.refresh);
        let member = crate::core::contacts::Member {
            user_id: SENDER,
            uid: "u_test".into(),
            nickname: "群昵称".into(),
            card: "群名片".into(),
            title: String::new(),
            title_expire_time: None,
            role: "admin",
            level: 1,
            join_time: 0,
            last_sent_time: 0,
            shut_up_timestamp: 0,
        };
        assert!(
            query
                .reply
                .send(Ok(Arc::new(Snapshot::Members {
                    members: vec![member],
                    robot_ranges: Arc::new([]),
                })))
                .is_ok()
        );
    };
    let (message, ()) = tokio::join!(resolve, respond);
    assert_eq!(message.sender_nickname.as_deref(), Some("群昵称"));
    assert_eq!(message.sender_name.as_deref(), Some("群名片"));
    assert_eq!(message.sender_role, Some("admin"));

    account.set_roster_cache(false);
    let resolve = account.resolve_message_sender(group_message(2), OWNER);
    let respond = async {
        let query = timeout(Duration::from_secs(3), rx.recv())
            .await
            .unwrap()
            .unwrap();
        assert!(!query.cache_only, "opting out allows one live roster read");
        assert!(query.refresh, "opting out must request a fresh snapshot");
        assert!(
            query
                .reply
                .send(Err(Error {
                    code: "REQUEST_TIMEOUT",
                }))
                .is_ok()
        );
    };
    let (message, ()) = tokio::join!(resolve, respond);
    assert!(message.sender_nickname.is_none());
    assert!(message.sender_role.is_none());
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn private_push_resolves_nickname_before_log_storage_and_onebot_without_blocking_ack() {
    use super::synthetic_peer::{request, response};
    let temp = tempfile::tempdir().unwrap();
    let root = temp.path().join(".private/account");
    let store = Store::acquire(&root).unwrap();
    let mut value = super::session_tests::session_fixture();
    value["d2Key"] = hex::encode([9u8; 16]).into();
    value["ticketTlvs"]["773"] = value["d2Key"].clone();
    value["signingMode"] = 0.into();
    let session = Session::parse(&serde_json::to_vec(&value).unwrap()).unwrap();
    let mut device = crate::device::Device::generate("synthetic-kernel").unwrap();
    device.device_id = session.device_id.clone();
    device.device_name = session.device_name.clone();
    store
        .write("device.json", &serde_json::to_vec(&device).unwrap())
        .unwrap();
    drop(store);
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let events = Events::new();
    let mut output = events.onebot_events(OWNER);
    let mut account = Account::new(root.clone(), events.clone(), true);
    Arc::get_mut(&mut account).unwrap().address = listener.local_addr().unwrap().to_string();
    let (next_tx, next_rx) = tokio::sync::oneshot::channel();
    let (done_tx, done_rx) = tokio::sync::oneshot::channel();
    let peer = tokio::spawn(async move {
        let (mut peer, _) = listener.accept().await.unwrap();
        for command in [sso::ALIVE, sso::REGISTER, sso::D2_HEARTBEAT] {
            let (seq, actual) = request(&mut peer).await;
            assert_eq!(actual, command);
            let body = match command {
                sso::ALIVE => 4u32.to_be_bytes().to_vec(),
                sso::REGISTER => [u(1, 0), u(4, 120)].concat(),
                _ => u(3, 120),
            };
            peer.write_all(&response(command, seq, body, OWNER))
                .await
                .unwrap();
        }
        let push = |sequence| {
            let raw = [
                b(
                    1,
                    [u(1, SENDER.into()), u(5, OWNER.parse().unwrap())].concat(),
                ),
                b(
                    2,
                    [u(1, 166), u(4, sequence), u(5, sequence), u(6, 100)].concat(),
                ),
                b(3, b(1, b(2, b(1, b(1, "测试消息"))))),
            ]
            .concat();
            [b(1, raw), u(3, 1), b(4, "synthetic-cookie")].concat()
        };
        // Duplicate delivery still receives an ACK for each push, but only
        // one profile exchange and one stored/published message.
        let first = response(sso::PUSH, 100, push(1), OWNER);
        peer.write_all(&[first.clone(), first].concat())
            .await
            .unwrap();
        let mut lookup = None;
        let mut acks = 0;
        while lookup.is_none() || acks < 2 {
            let (seq, command) = request(&mut peer).await;
            match command.as_str() {
                sso::ACK => {
                    acks += 1;
                    peer.write_all(&response(sso::ACK, seq, vec![], OWNER))
                        .await
                        .unwrap();
                }
                core::contacts::PROFILE => {
                    assert!(
                        lookup.replace(seq).is_none(),
                        "duplicate pushes coalesce their profile lookup"
                    );
                }
                _ => panic!("unexpected request: {command}"),
            }
        }
        // Withhold the profile until both ACKs arrive: an inline await in
        // the push handler would deadlock this exchange.
        let profile = core::oidb::request(
            0xfe1,
            2,
            &b(
                1,
                [
                    u(3, SENDER.into()),
                    b(2, b(2, [u(1, 20002), b(2, "真实昵称")].concat())),
                ]
                .concat(),
            ),
            true,
        );
        peer.write_all(&response(
            core::contacts::PROFILE,
            lookup.unwrap(),
            profile,
            OWNER,
        ))
        .await
        .unwrap();
        next_rx.await.unwrap();
        peer.write_all(&response(sso::PUSH, 101, push(2), OWNER))
            .await
            .unwrap();
        let (seq, command) = request(&mut peer).await;
        assert_eq!(
            command,
            sso::ACK,
            "the second message uses the cached profile"
        );
        peer.write_all(&response(sso::ACK, seq, vec![], OWNER))
            .await
            .unwrap();
        tokio::select! {
            biased;
            _ = done_rx => {},
            (_, command) = request(&mut peer) => panic!("unexpected uncached request: {command}"),
        }
    });
    let stop = CancellationToken::new();
    let cancel = stop.clone();
    let this = account.clone();
    let running = tokio::spawn(async move {
        let store = Store::acquire(&this.root).unwrap();
        this.status.lock().unwrap().running = true;
        this.run(session, &store, &cancel, None, None).await
    });
    let first = timeout(Duration::from_secs(5), output.recv())
        .await
        .unwrap()
        .unwrap();
    assert_eq!(first["sender"]["nickname"], "真实昵称");
    assert_eq!(first["message_seq"], 1);
    next_tx.send(()).unwrap();
    let second = timeout(Duration::from_secs(5), output.recv())
        .await
        .unwrap()
        .unwrap();
    assert_eq!(second["sender"]["nickname"], "真实昵称");
    assert_eq!(second["message_seq"], 2);
    for event in [first, second] {
        let stored = crate::messages::get(&root, event["message_id"].as_i64().unwrap()).unwrap();
        assert_eq!(stored["sender"]["nickname"], "真实昵称");
    }
    assert!(output.try_recv().is_err());
    timeout(Duration::from_secs(1), async {
        loop {
            if events
                .recent()
                .iter()
                .filter(|e| e.kind == "message")
                .count()
                == 2
            {
                break;
            }
            tokio::task::yield_now().await;
        }
    })
    .await
    .unwrap();
    let logs: Vec<_> = events
        .recent()
        .into_iter()
        .filter(|e| e.kind == "message")
        .collect();
    for log in logs {
        assert_eq!(log.data["senderName"], "真实昵称");
        assert_eq!(
            log.data["logLine"],
            "[Private: 真实昵称(3457153885)] 测试消息"
        );
    }
    done_tx.send(()).unwrap();
    stop.cancel();
    running.await.unwrap().unwrap();
    peer.await.unwrap();
}
fn sender_snapshot(user: u32, role: &'static str) -> Arc<Snapshot> {
    Arc::new(Snapshot::Members {
        members: vec![crate::core::contacts::Member {
            user_id: user,
            uid: "u_test".into(),
            nickname: "群昵称".into(),
            card: "群名片".into(),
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

#[tokio::test(start_paused = true)]
async fn failed_or_mismatched_group_lookups_preserve_messages_without_inventing_roles() {
    let temp = tempfile::tempdir().unwrap();
    let events = Events::new();
    let account = Account::new(temp.path().join(".private"), events.clone(), true);
    mark_online(&account).await;
    let (tx, mut rx) = tokio::sync::mpsc::channel::<crate::roster::Query>(16);
    *account.roster_queries.lock().await = Some(tx);
    let mut output = events.onebot_events(OWNER);
    let mut seen = RecentIds::default();
    for (index, result) in [
        Err(Error {
            code: "REQUEST_TIMEOUT",
        }),
        Ok(Arc::new(Snapshot::Detail(
            json!({"user_id": SENDER, "role": "admin"}),
        ))),
        Ok(Arc::new(Snapshot::Members {
            members: vec![],
            robot_ranges: Arc::new([]),
        })),
        Ok(sender_snapshot(SENDER + 1, "admin")),
    ]
    .into_iter()
    .enumerate()
    {
        let mut message = group_message(index as u64 + 1);
        message.sender_name = Some("推送名片".into());
        let resolve = account.resolve_message_sender(message, OWNER);
        let respond = async {
            let query = timeout(Duration::from_secs(3), rx.recv())
                .await
                .unwrap()
                .unwrap();
            assert_eq!(query.lookup, None);
            let missing =
                matches!(&result, Ok(s) if matches!(s.as_ref(), Snapshot::Members { .. }));
            assert!(query.reply.send(result.clone()).is_ok());
            if missing {
                let retry = timeout(Duration::from_secs(1), rx.recv())
                    .await
                    .unwrap()
                    .unwrap();
                assert!(retry.recheck_sender);
                assert_eq!(retry.lookup, Some(SENDER));
                assert!(retry.reply.send(result).is_ok());
            }
        };
        let (message, ()) = tokio::join!(resolve, respond);
        assert!(message.sender_role.is_none());
        account
            .receive_message(&account.root, OWNER, 1, message, &mut seen)
            .await;
        let event = output.try_recv().unwrap();
        assert_eq!(event["raw_message"], "测试消息");
        assert_eq!(event["sender"]["card"], "推送名片");
        assert!(event["sender"].get("role").is_none());
    }
}

#[tokio::test]
async fn group_sender_retries_busy_and_changed_rosters_instead_of_omitting_a_readable_role() {
    let temp = tempfile::tempdir().unwrap();
    let account = Account::new(temp.path().join(".private"), Events::new(), true);
    mark_online(&account).await;
    let (tx, mut rx) = tokio::sync::mpsc::channel::<crate::roster::Query>(16);
    *account.roster_queries.lock().await = Some(tx);
    let resolve = account.resolve_message_sender(group_message(1), OWNER);
    let respond = async {
        for result in [
            Err(Error {
                code: "ROSTER_BUSY",
            }),
            Err(Error {
                code: "ROSTER_CHANGED",
            }),
            Ok(sender_snapshot(SENDER, "admin")),
        ] {
            let query = timeout(Duration::from_secs(3), rx.recv())
                .await
                .unwrap()
                .unwrap();
            assert_eq!(query.lookup, None);
            assert!(!query.cache_only);
            assert!(!query.refresh);
            assert!(query.reply.send(result).is_ok());
        }
    };
    let (message, ()) = tokio::join!(resolve, respond);
    assert_eq!(message.sender_role, Some("admin"));
    assert!(rx.try_recv().is_err());
}

fn join_notice(group: u32) -> core::message::Notification {
    core::message::Notification {
        identity: format!("join:{group}"),
        time: 123,
        group,
        member: "u_new".into(),
        operator: Some("u_self".into()),
        kind: "group_increase",
        subtype: "invite",
    }
}

async fn join_fixture() -> (
    tempfile::TempDir,
    Store,
    Arc<Account>,
    tokio::sync::mpsc::Receiver<crate::business::RawJob>,
) {
    let temp = tempfile::tempdir().unwrap();
    let store = Store::acquire(&temp.path().join(".private/account")).unwrap();
    let account = Account::new(store.root.clone(), Events::new(), false);
    mark_online(&account).await;
    let (tx, rx) = tokio::sync::mpsc::channel(32);
    *account.packets.lock().await = Some(tx);
    (temp, store, account, rx)
}

// 单测逐步驱动收件箱使用的两个阶段，仍检查真实的补查次数、去重及发布结果。
impl group_join::Pending<'_> {
    async fn handle(
        &mut self,
        n: core::message::Notification,
    ) -> Result<Option<serde_json::Value>> {
        self.cancel_departed(&n);
        let prepared = self.prepare(n, None, Default::default()).await?;
        self.accept(prepared)
    }

    async fn finish_next(&mut self) -> Option<()> {
        let (_, commit) = self.next_batch(&Default::default()).await?;
        self.publish(commit.await);
        Some(())
    }
}

async fn answer_join_lookup(rx: &mut tokio::sync::mpsc::Receiver<crate::business::RawJob>) {
    let job = rx.recv().await.unwrap();
    assert_eq!(job.command, core::contacts::PROFILE);
    let body = b(
        4,
        b(1, [b(1, "u_new"), b(2, []), u(3, SENDER.into())].concat()),
    );
    let frame = synthetic_peer::response(&job.command, 1, body, OWNER);
    let reply = sso::decode(&frame, Some(&[9; 16])).unwrap();
    assert!(job.reply.send(Ok(reply)).is_ok());
}

#[tokio::test]
async fn group_join_batch_recovers_after_first_lock_wait_without_requery() {
    timeout(Duration::from_secs(14), async {
        let (_temp, store, account, mut rx) = join_fixture().await;
        let mut joins = group_join::Pending::new(&account, &store, OWNER, "u_self");
        for group in [42, 42, 43] {
            assert!(joins.handle(join_notice(group)).await.unwrap().is_none());
        }
        let deadline = crate::messages::DrainDeadline::default();
        let (batch, ()) = tokio::join!(joins.next_batch(&deadline), answer_join_lookup(&mut rx));
        let (count, commit) = batch.unwrap();
        assert_eq!(count, 2);
        let db = rusqlite::Connection::open(store.root.join("messages.sqlite")).unwrap();
        db.execute_batch("BEGIN IMMEDIATE").unwrap();
        let release = async {
            tokio::time::sleep(Duration::from_secs(6)).await;
            db.execute_batch("ROLLBACK").unwrap();
        };
        let (events, ()) = tokio::join!(commit, release);
        assert_eq!(events.len(), count);
        for (event, group) in events.into_iter().zip([42, 43]) {
            let event = event.unwrap().unwrap();
            assert_eq!(event["notice_type"], "group_increase");
            assert_eq!(event["group_id"], group);
            assert_eq!(event["user_id"], SENDER);
            assert!(joins.handle(join_notice(group)).await.unwrap().is_none());
        }
        assert_eq!(joins.len(), 0);
        assert!(rx.try_recv().is_err());
    })
    .await
    .unwrap();
}

#[tokio::test]
async fn group_join_batch_uses_the_deadline_set_after_lookup() {
    timeout(Duration::from_secs(4), async {
        let (_temp, store, account, mut rx) = join_fixture().await;
        let mut joins = group_join::Pending::new(&account, &store, OWNER, "u_self");
        for group in [42, 43] {
            assert!(joins.handle(join_notice(group)).await.unwrap().is_none());
        }
        let deadline = crate::messages::DrainDeadline::default();
        let (batch, ()) = tokio::join!(joins.next_batch(&deadline), answer_join_lookup(&mut rx));
        let (count, commit) = batch.unwrap();
        assert_eq!(count, 2);
        // 批次已移交，但等到可执行时锁等待预算已经耗尽。
        let db = rusqlite::Connection::open(store.root.join("messages.sqlite")).unwrap();
        db.execute_batch("BEGIN IMMEDIATE").unwrap();
        deadline.set(Instant::now()).unwrap();
        let results = timeout(Duration::from_secs(1), commit).await.unwrap();
        assert_eq!(results.len(), count);
        for result in results {
            assert_eq!(result.unwrap_err().code, "MESSAGE_INDEX_IO");
        }
        assert_eq!(
            crate::messages::uin_for(&store.root, "u_new").unwrap(),
            None
        );
        let own_join = || core::message::Notification {
            member: "u_self".into(),
            ..join_notice(44)
        };
        let locked = joins.prepare(own_join(), None, deadline.clone()).await;
        assert!(matches!(
            locked,
            Err(Error {
                code: "MESSAGE_INDEX_IO"
            })
        ));
        db.execute_batch("ROLLBACK").unwrap();
        // 到期只禁止继续等待锁，不禁止新的无等待写入。
        let ready = joins.prepare(own_join(), None, deadline).await.unwrap();
        assert_eq!(joins.accept(ready).unwrap().unwrap()["group_id"], 44);
        assert!(rx.try_recv().is_err());
    })
    .await
    .unwrap();
}

#[tokio::test(start_paused = true)]
async fn group_join_timeout_is_bounded_and_does_not_claim_notice() {
    let (_temp, store, account, mut rx) = join_fixture().await;
    let mut output = account.events.onebot_events(OWNER);
    let mut joins = group_join::Pending::new(&account, &store, OWNER, "u_self");
    assert!(joins.handle(join_notice(42)).await.unwrap().is_none());
    // 不回复任何请求，用虚拟时钟走完三次超时及两次退避。
    let start = Instant::now();
    let result = timeout(
        Duration::from_secs(11),
        Database::with_isolated_jobs(joins.finish_next()),
    )
    .await;
    assert_eq!(result.unwrap(), Some(()));
    assert!(start.elapsed() >= Duration::from_millis(10250));
    assert_eq!(joins.len(), 0);
    for _ in 0..3 {
        let job = rx.try_recv().unwrap();
        assert_eq!(job.command, core::contacts::PROFILE);
        assert_eq!(
            job.body,
            core::contacts::profile_request_uid("u_new").unwrap()
        );
        assert!(job.cancel.is_cancelled());
    }
    assert!(rx.try_recv().is_err());
    assert!(output.try_recv().is_err());
    let status = account.events.recent();
    assert_eq!(status.len(), 1);
    assert_eq!(status[0].data["code"], "REQUEST_TIMEOUT");
    assert_eq!(status[0].data["messageType"], 33);
    crate::messages::remember_identity(&store.root, "u_new", SENDER).unwrap();
    let event = joins.handle(join_notice(42)).await.unwrap().unwrap();
    assert_eq!(event["user_id"], SENDER);
}

#[tokio::test(start_paused = true)]
async fn group_join_queue_wait_does_not_consume_request_attempts() {
    let (_temp, store, account, mut rx) = join_fixture().await;
    let mut joins = group_join::Pending::new(&account, &store, OWNER, "u_self");
    for id in 1..=9 {
        let mut n = join_notice(id);
        n.member = format!("u_{id}");
        assert!(joins.handle(n).await.unwrap().is_none());
    }
    // 第九人至少等两轮才能发出首个请求，等待时间超过单次请求超时。
    assert!(futures_util::poll!(Box::pin(joins.finish_next())).is_pending());
    assert_eq!(rx.len(), 4);
    timeout(
        Duration::from_secs(30),
        Database::with_isolated_jobs(async { while joins.finish_next().await.is_some() {} }),
    )
    .await
    .unwrap();
    let mut attempts = HashMap::new();
    while let Ok(job) = rx.try_recv() {
        assert!(job.cancel.is_cancelled());
        *attempts.entry(job.body).or_insert(0) += 1;
    }
    for id in 1..=9 {
        let body = core::contacts::profile_request_uid(&format!("u_{id}")).unwrap();
        assert_eq!(attempts.get(&body), Some(&3), "成员 {id} 的请求次数");
    }
    assert_eq!(joins.len(), 0);
}

#[tokio::test(start_paused = true)]
async fn group_join_rechecks_local_identity_and_skips_departed_group() {
    let (_temp, store, account, mut rx) = join_fixture().await;
    let mut output = account.events.onebot_events(OWNER);
    let mut joins = group_join::Pending::new(&account, &store, OWNER, "u_self");
    for group in [42, 42, 43] {
        assert!(joins.handle(join_notice(group)).await.unwrap().is_none());
    }
    assert_eq!(joins.len(), 2);
    let mut leave = join_notice(42);
    leave.kind = "group_decrease";
    leave.subtype = "leave";
    assert_eq!(
        joins.handle(leave).await.unwrap_err().code,
        "ONEBOT_ID_UNRESOLVED"
    );
    let observe = async {
        let job = rx.recv().await.unwrap();
        job.cancel.cancelled().await;
        // 等待期间已从其他消息学到映射，不应再发第二次请求。
        crate::messages::remember_identity(&store.root, "u_new", SENDER).unwrap();
    };
    let (finished, ()) = tokio::join!(joins.finish_next(), observe);
    assert_eq!(finished, Some(()));
    assert_eq!(joins.len(), 0);
    assert!(rx.try_recv().is_err());
    let event = output.try_recv().unwrap();
    assert_eq!(event["group_id"], 43);
    assert_eq!(event["user_id"], SENDER);
    assert_eq!(event["operator_id"], OWNER.parse::<u32>().unwrap());
    assert!(output.try_recv().is_err());
}

#[tokio::test(start_paused = true)]
async fn group_join_last_leave_and_disconnect_cancel_only_their_own_requests() {
    let (_temp, store, account, mut rx) = join_fixture().await;
    let mut output = account.events.onebot_events(OWNER);
    let mut joins = group_join::Pending::new(&account, &store, OWNER, "u_self");
    joins.handle(join_notice(42)).await.unwrap();
    assert!(futures_util::poll!(Box::pin(joins.finish_next())).is_pending());
    let first = rx.try_recv().unwrap();
    let mut leave = join_notice(42);
    leave.kind = "group_decrease";
    leave.subtype = "leave";
    assert_eq!(
        joins.handle(leave).await.unwrap_err().code,
        "ONEBOT_ID_UNRESOLVED"
    );
    // 旧补查尚未回收，同一成员又加入另一个群。
    joins.handle(join_notice(43)).await.unwrap();
    assert_eq!(joins.finish_next().await, Some(()));
    assert!(first.cancel.is_cancelled());
    assert_eq!(joins.len(), 1);
    assert!(futures_util::poll!(Box::pin(joins.finish_next())).is_pending());
    let next = rx.try_recv().unwrap();
    assert!(!next.cancel.is_cancelled());
    drop(joins);
    assert!(next.cancel.is_cancelled());
    assert!(output.try_recv().is_err());
    assert!(account.events.recent().is_empty());
}

#[tokio::test(start_paused = true)]
async fn group_join_rejects_wrong_uid_without_retry_or_cache_write() {
    let (_temp, store, account, mut rx) = join_fixture().await;
    let mut output = account.events.onebot_events(OWNER);
    let mut joins = group_join::Pending::new(&account, &store, OWNER, "u_self");
    assert!(joins.handle(join_notice(42)).await.unwrap().is_none());
    let respond = async {
        let job = rx.recv().await.unwrap();
        let body = b(4, b(1, [b(1, "u_other"), b(2, []), u(3, 999)].concat()));
        let frame = synthetic_peer::response(&job.command, 1, body, OWNER);
        let reply = sso::decode(&frame, Some(&[9; 16])).unwrap();
        assert!(job.reply.send(Ok(reply)).is_ok());
    };
    let (finished, ()) = tokio::join!(joins.finish_next(), respond);
    assert_eq!(finished, Some(()));
    assert!(rx.try_recv().is_err());
    assert!(output.try_recv().is_err());
    assert_eq!(
        crate::messages::uin_for(&store.root, "u_new").unwrap(),
        None
    );
    assert_eq!(
        account.events.recent()[0].data["code"],
        "PROFILE_OWNER_MISMATCH"
    );
}

#[tokio::test]
async fn history_is_silent_and_only_one_real_push_survives_reconnect() {
    let temp = tempfile::tempdir().unwrap();
    let events = Events::new().scoped("history-account");
    let account = Account::new(temp.path().join(".private"), events.clone(), true);
    let mut output = events.onebot_events(OWNER);
    for mut message in [group_message(51), private_message(52, None)] {
        let history = crate::messages::history_message(&account.root, OWNER, &message).unwrap();
        assert!(output.try_recv().is_err());
        for generation in [1, 2] {
            let mut seen = RecentIds::default();
            for _ in 0..2 {
                account
                    .receive_message(&account.root, OWNER, generation, message.clone(), &mut seen)
                    .await;
            }
            if generation == 1 {
                let event = output.try_recv().unwrap();
                assert_eq!(event["post_type"], "message");
                assert_eq!(event["message_id"], history["message_id"]);
            }
            assert!(output.try_recv().is_err());
            message.event_id.push('x');
        }
    }
    assert_eq!(account.status().await.received_messages, 2);
}

#[tokio::test]
async fn private_nt_history_and_live_push_share_one_persistent_publication() {
    use crate::messages;
    use tokio::sync::broadcast::error::TryRecvError;

    for (history_nt, live_nt) in [
        (Some(333), Some(0)),
        (Some(0), Some(333)),
        (Some(333), None),
        (None, Some(333)),
        (Some(333), Some(333)),
        (Some(333), Some(334)),
    ] {
        let temp = tempfile::tempdir().unwrap();
        let root = temp.path().join(".private");
        let account = Account::new(root.clone(), Events::new(), false);
        let mut output = account.events.onebot_events(OWNER);
        let history = private_with_nt(22, None, history_nt);
        let row = messages::history_message(&root, OWNER, &history).unwrap();
        let id = row["message_id"].as_i64().unwrap();
        assert_eq!(row["nt_sequence"], json!(history_nt.filter(|n| *n > 0)));
        assert_eq!(output.try_recv(), Err(TryRecvError::Empty));
        account._database.close_idle();

        let mut live = private_with_nt(22, None, live_nt);
        let mut seen = RecentIds::default();
        if live_nt == Some(334) {
            let conflict = messages::receive(&root, OWNER, &live);
            assert_eq!(
                conflict.as_ref().unwrap_err().code,
                "MESSAGE_IDENTITY_CONFLICT"
            );
            account
                .publish_received(OWNER, 1, &live, conflict, &mut seen)
                .await;
            assert_eq!(output.try_recv(), Err(TryRecvError::Empty));
            assert_eq!(messages::get(&root, id).unwrap(), row);
            // 冲突不能消耗首次发布机会，随后到达的正确消息仍能发布。
            live = history.clone();
        }
        let stored = messages::receive(&root, OWNER, &live);
        assert!(stored.is_ok(), "{history_nt:?} → {live_nt:?}: {stored:?}");
        account
            .publish_received(OWNER, 1, &live, stored, &mut seen)
            .await;
        let event = output.try_recv().unwrap();
        assert_eq!(event["post_type"], "message");
        assert_eq!(event["message_id"], id);
        assert_eq!(event["nt_sequence"], 333);
        assert_eq!(event["message_seq"], 22);
        assert_eq!(event["client_sequence"], 22);
        assert!(messages::receive(&root, OWNER, &live).unwrap().is_none());
        let replay = messages::history_message(&root, OWNER, &history).unwrap();
        assert_eq!(replay["message_id"], id);
        assert_eq!(replay["nt_sequence"], 333);

        // 关库并清空内存去重状态，确保去重来自持久化的发布记录。
        account._database.close_idle();
        account
            .receive_message(&root, OWNER, 2, live, &mut RecentIds::default())
            .await;
        assert_eq!(output.try_recv(), Err(TryRecvError::Empty));
        let saved = messages::history(&root, "private", SENDER.into(), 0, 2, true).unwrap();
        assert_eq!(saved["messages"], json!([replay]));
        assert_eq!(
            messages::private_history_anchor(&root, SENDER, 22, false).unwrap(),
            (id, 333)
        );
        assert_eq!(
            messages::private_history_anchor(&root, SENDER, 333, true).unwrap(),
            (id, 333)
        );
    }
}
