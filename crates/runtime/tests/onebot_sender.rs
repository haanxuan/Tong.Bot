//! OneBot 11 `sender` objects on message events. A group sender carries a
//! nickname, a card and a membership role; a private sender carries the nickname
//! alone. The role is never guessed when the owning connection could not read
//! the member roster.
use serde_json::json;
use tong_runtime::{
    core::{
        codec::{bytes as b, uint as u},
        message::{self, Message},
    },
    messages,
};

const OWNER: &str = "999";
const SENDER: u64 = 3457153885;

fn group_message(sequence: u64, card: &str) -> Message {
    group_with_app(sequence, card, vec![])
}

fn group_with_app(sequence: u64, card: &str, app: Vec<u8>) -> Message {
    let group = [u(1, 123456), b(4, card)].concat();
    message::decode(
        &[
            b(1, [u(1, SENDER), app, b(8, group)].concat()),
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

fn private_message(sequence: u64) -> Message {
    message::decode(
        &[
            b(
                1,
                [u(1, SENDER), u(4, 537403723), u(5, OWNER.parse().unwrap())].concat(),
            ),
            b(
                2,
                [u(1, 166), u(4, sequence), u(5, sequence), u(6, 100)].concat(),
            ),
            b(3, b(1, b(2, b(1, b(1, "测试消息"))))),
        ]
        .concat(),
    )
    .unwrap()
}

#[test]
fn group_message_events_carry_nickname_card_and_the_resolved_role() {
    let temp = tempfile::tempdir().unwrap();
    let root = temp.path().join(".private");
    let mut message = group_message(1, "群名片");
    message.sender_nickname = Some("昵称".into());
    message.sender_role = Some("owner");
    let event = messages::receive(&root, OWNER, &message).unwrap().unwrap();
    assert_eq!(event["message_type"], "group");
    assert_eq!(event["sender"]["user_id"], SENDER);
    assert_eq!(event["sender"]["nickname"], "昵称");
    assert_eq!(event["sender"]["card"], "群名片");
    assert_eq!(event["sender"]["role"], "owner");
    assert_eq!(event["sender"]["is_owner"], true);
    assert_eq!(event["sender"]["is_admin"], true);
    assert!(event["anonymous"].is_null());
    // The index keeps the same sender: `get_msg` and history replay the row.
    let stored = messages::get(&root, event["message_id"].as_i64().unwrap()).unwrap();
    assert_eq!(stored["sender"]["role"], "owner");
    assert_eq!(stored["sender"]["nickname"], "昵称");
}

#[test]
fn an_unresolved_group_role_is_absent_instead_of_guessed() {
    let temp = tempfile::tempdir().unwrap();
    let root = temp.path().join(".private");
    let event = messages::receive(&root, OWNER, &group_message(2, "群名片"))
        .unwrap()
        .unwrap();
    // Without a roster reading the displayed card stands in for the nickname
    // and no membership role is invented.
    assert_eq!(event["sender"]["nickname"], "群名片");
    assert_eq!(event["sender"]["card"], "群名片");
    assert!(event["sender"].get("role").is_none());
    assert!(event["sender"].get("is_owner").is_none());
    assert!(event["sender"].get("is_admin").is_none());
}

#[test]
fn private_message_senders_keep_only_their_nickname() {
    let temp = tempfile::tempdir().unwrap();
    let root = temp.path().join(".private");
    let mut message = private_message(3);
    message.sender_name = Some("好友昵称".into());
    let event = messages::receive(&root, OWNER, &message).unwrap().unwrap();
    assert_eq!(
        event["sender"],
        json!({"user_id": SENDER, "nickname": "好友昵称"})
    );
    assert_eq!(event["sub_appid"], 537403723);
    assert!(event.get("anonymous").is_none());
    assert!(event.get("group_id").is_none());
}

#[test]
fn private_sub_app_id_survives_history_replay() {
    let temp = tempfile::tempdir().unwrap();
    let root = temp.path().join(".private");
    let event = messages::receive(&root, OWNER, &private_message(6))
        .unwrap()
        .unwrap();
    assert_eq!(event["sub_appid"], 537403723);
    let replay = messages::history_message(&root, OWNER, &private_message(6)).unwrap();
    assert_eq!(replay["sub_appid"], 537403723);
    assert_eq!(
        messages::get(&root, event["message_id"].as_i64().unwrap()).unwrap()["sub_appid"],
        537403723
    );
}

#[test]
fn group_sub_app_id_survives_get_msg_and_history_replay() {
    let temp = tempfile::tempdir().unwrap();
    let root = temp.path().join(".private");
    let msg = group_with_app(4, "card", u(4, 537395438));
    let event = messages::receive(&root, OWNER, &msg).unwrap().unwrap();
    assert_eq!(event["sub_appid"], 537395438);
    assert_eq!(event["message_random"], 4);
    let id = event["message_id"].as_i64().unwrap();
    let history = group_message(4, "card");
    let replay = messages::history_message(&root, OWNER, &history).unwrap();
    assert_eq!(replay["sub_appid"], 537395438);
    assert_eq!(messages::get(&root, id).unwrap()["sub_appid"], 537395438);
}

#[test]
fn late_push_enriches_history_and_is_the_first_and_only_live_event() {
    let temp = tempfile::tempdir().unwrap();
    let root = temp.path().join(".private");
    let event = messages::history_message(&root, OWNER, &group_message(5, "card")).unwrap();
    assert!(event.get("sub_appid").is_none());
    let id = event["message_id"].as_i64().unwrap();
    let fixed = [vec![0x25], 537403723u32.to_le_bytes().to_vec()].concat();
    let msg = group_with_app(5, "card", fixed);
    let pushed = messages::receive(&root, OWNER, &msg).unwrap().unwrap();
    assert_eq!(pushed["message_id"], id);
    assert_eq!(pushed["sub_appid"], 537403723);
    assert_eq!(
        messages::history_message(&root, OWNER, &msg).unwrap()["message_id"],
        id
    );
    assert!(messages::receive(&root, OWNER, &msg).unwrap().is_none());
    assert_eq!(messages::get(&root, id).unwrap()["sub_appid"], 537403723);
}

#[test]
fn absent_or_invalid_sub_app_ids_do_not_drop_or_mislabel_messages() {
    for field in [
        vec![],
        u(4, 0),
        u(4, 1 << 32),
        b(4, "unknown"),
        [u(4, 1), u(4, 2)].concat(),
    ] {
        let msg = group_with_app(537403723, "card", field);
        assert_eq!(msg.sub_app_id, None);
        assert_eq!(msg.random, 537403723);
    }
}

#[test]
fn group_role_and_permission_flags_stay_consistent_in_live_and_stored_events() {
    let temp = tempfile::tempdir().unwrap();
    let root = temp.path().join(".private");
    for (index, (role, owner, admin)) in [
        ("owner", true, true),
        ("admin", false, true),
        ("member", false, false),
    ]
    .into_iter()
    .enumerate()
    {
        let mut message = group_message(index as u64 + 10, "名片");
        message.sender_role = Some(role);
        let event = messages::receive(&root, OWNER, &message).unwrap().unwrap();
        assert_eq!(event["sender"]["role"], role);
        assert_eq!(event["sender"]["is_owner"], owner);
        assert_eq!(event["sender"]["is_admin"], admin);
        let stored = messages::get(&root, event["message_id"].as_i64().unwrap()).unwrap();
        assert_eq!(stored["sender"], event["sender"]);
    }
}

#[test]
fn first_live_group_permissions_do_not_depend_on_body_length() {
    let temp = tempfile::tempdir().unwrap();
    let root = temp.path().join(".private");
    let mut seq = 100;
    for (past, now) in [
        (Some("admin"), Some("member")),
        (Some("admin"), None),
        (None, Some("member")),
        (Some("owner"), Some("admin")),
        (Some("owner"), Some("member")),
        (Some("owner"), None),
        (Some("member"), Some("owner")),
    ] {
        for (history_len, live_len) in [(2, 1), (1, 1), (1, 2)] {
            seq += 1;
            let mut old = group_with_app(seq, "名片", u(4, 537395438));
            old.sender_nickname = Some("昵称".into());
            old.sender_role = past;
            let mut live = group_message(seq, "名片");
            live.sender_nickname = Some("昵称".into());
            live.sender_role = now;
            // 较长的正文未必同时携带昵称和名片。
            if history_len > live_len {
                old.sender_name = None;
                old.sender_nickname = None;
            } else if live_len > history_len {
                live.sender_name = None;
                live.sender_nickname = None;
            }
            old.segments.resize(history_len, old.segments[0].clone());
            live.segments.resize(live_len, live.segments[0].clone());
            let history = messages::history_message(&root, OWNER, &old).unwrap();
            let id = history["message_id"].as_i64().unwrap();
            let event = messages::receive(&root, OWNER, &live).unwrap().unwrap();
            let mut expected = json!({"user_id": SENDER, "nickname": "昵称", "card": "名片"});
            if let Some(role) = now {
                expected["role"] = role.into();
                expected["is_owner"] = (role == "owner").into();
                expected["is_admin"] = (role != "member").into();
            }
            assert_eq!(event["sender"], expected, "{past:?} → {now:?}");
            assert_eq!(event["message_id"], id);
            assert_eq!(event["message_seq"], seq);
            assert_eq!(event["sub_appid"], 537395438);
            assert_eq!(
                event["message"].as_array().unwrap().len(),
                history_len.max(live_len)
            );
            assert_eq!(messages::get(&root, id).unwrap()["sender"], expected);

            // 先补更完整的历史，再收到更长的重复推送，都不能改写首次权限。
            old.segments.resize(3, old.segments[0].clone());
            let replay = messages::history_message(&root, OWNER, &old).unwrap();
            assert_eq!(replay["sender"], expected);
            assert_eq!(replay["message"].as_array().unwrap().len(), 3);
            assert_eq!(messages::get(&root, id).unwrap()["sender"], expected);
            old.segments.resize(4, old.segments[0].clone());
            assert!(messages::receive(&root, OWNER, &old).unwrap().is_none());
            let saved = messages::get(&root, id).unwrap();
            assert_eq!(saved["sender"], expected);
            assert_eq!(saved["message"].as_array().unwrap().len(), 4);
        }
    }
}

#[test]
fn confirmed_group_receipt_claims_history_with_its_own_permissions() {
    let temp = tempfile::tempdir().unwrap();
    let root = temp.path().join(".private");
    let mut msg = group_message(22, "本人");
    msg.sender_uin = Some(OWNER.into());
    msg.sender_role = Some("owner");
    let history = messages::history_message(&root, OWNER, &msg).unwrap();
    let id = history["message_id"].as_i64().unwrap();
    let db = rusqlite::Connection::open(root.join("messages.sqlite")).unwrap();
    let pending = || {
        db.query_row("SELECT count(*) FROM history_only WHERE id=?1", [id], |r| {
            r.get::<_, u32>(0)
        })
        .unwrap()
    };
    assert_eq!(pending(), 1);
    let receipt = json!({"post_type":"message_sent", "message_type":"group", "self_id":999,
        "user_id":999, "message_seq":22, "client_sequence":44, "message_random":22,
        "time":100, "message":[], "sender":{"user_id":999, "role":"admin",
        "is_admin":true, "is_owner":false}});
    let (event, publish) = messages::record_sent(&root, "sent", receipt, 123456)
        .unwrap()
        .unwrap();
    assert!(publish);
    assert_eq!(pending(), 0);
    assert_eq!(event["message_id"], id);
    assert_eq!(event["sender"]["role"], "admin");
    assert_eq!(event["sender"]["is_admin"], true);
    assert_eq!(event["sender"]["is_owner"], false);
    assert_eq!(event["sender"]["card"], "本人");
    assert!(messages::receive(&root, OWNER, &msg).unwrap().is_none());
    assert_eq!(messages::get(&root, id).unwrap()["sender"], event["sender"]);
}

#[test]
fn concurrent_history_and_pushes_share_a_single_live_claim() {
    let temp = tempfile::tempdir().unwrap();
    let root = temp.path().join(".private");
    let _owner = messages::Database::new(&root);
    let gate = std::sync::Barrier::new(4);
    let run = |live| {
        let mut msg = group_message(9, "群名片");
        msg.sender_role = Some(if live { "member" } else { "admin" });
        gate.wait();
        if live {
            messages::receive(&root, OWNER, &msg).unwrap()
        } else {
            Some(messages::history_message(&root, OWNER, &msg).unwrap())
        }
    };
    std::thread::scope(|scope| {
        let jobs = [true, false, true, false].map(|live| scope.spawn(move || run(live)));
        let [a, b, c, d] = jobs.map(|job| job.join().unwrap());
        assert_ne!(a.is_some(), c.is_some());
        let event = a.or(c).unwrap();
        assert_eq!(event["sender"]["role"], "member");
        let id = event["message_id"].clone();
        let saved = messages::get(&root, id.as_i64().unwrap()).unwrap();
        assert_eq!(saved["sender"], event["sender"]);
        assert_eq!(b.unwrap()["message_id"], id);
        assert_eq!(d.unwrap()["message_id"], id);
    });
    let db = rusqlite::Connection::open(root.join("messages.sqlite")).unwrap();
    assert_eq!(
        db.query_row("SELECT count(*) FROM history_only", [], |r| r
            .get::<_, u32>(0))
            .unwrap(),
        0
    );
    assert_eq!(
        messages::history(&root, "group", 123456, 0, 20, true).unwrap()["messages"]
            .as_array()
            .unwrap()
            .len(),
        1
    );
}

#[test]
fn sent_receipt_history_and_device_push_publish_only_once_in_any_order() {
    for order in ["shp", "sph", "hsp", "hps", "psh", "phs"] {
        for private in [true, false] {
            let temp = tempfile::tempdir().unwrap();
            let root = temp.path().join(".private");
            let peer = if private { SENDER as i64 } else { 123456 };
            let mut msg = if private {
                private_message(22)
            } else {
                group_message(22, "本人")
            };
            msg.sender_uin = Some(OWNER.into());
            msg.recipient_uin = Some(peer.to_string());
            msg.nt_sequence = private.then_some(333);
            let sent = json!({"post_type":"message_sent","message_type":msg.kind,"self_id":999,"user_id":999,
                "message_seq":22,"client_sequence":if private {22} else {44},"nt_sequence":msg.nt_sequence,
                "message_random":22,"time":100,"message":[]});
            let mut events = Vec::new();
            for source in order.chars() {
                if !private {
                    msg.sender_role = Some(if source == 'h' { "owner" } else { "member" });
                }
                match source {
                    'h' => assert_eq!(
                        messages::history_message(&root, OWNER, &msg).unwrap()["message_id"],
                        1
                    ),
                    'p' => events.extend(messages::receive(&root, OWNER, &msg).unwrap()),
                    _ => {
                        let (row, publish) =
                            messages::record_sent(&root, "sent", sent.clone(), peer)
                                .unwrap()
                                .unwrap();
                        assert_eq!(row["message_id"], 1);
                        if publish {
                            events.push(row);
                        }
                    }
                }
            }
            assert_eq!(events.len(), 1, "{order}");
            assert_eq!(events[0]["post_type"], "message_sent");
            assert_eq!(events[0]["message_id"], 1);
            assert!(messages::receive(&root, OWNER, &msg).unwrap().is_none());
            let saved = messages::get(&root, 1).unwrap();
            assert_eq!(saved["client_sequence"], sent["client_sequence"]);
            assert_eq!(saved["nt_sequence"], sent["nt_sequence"]);
            if private {
                assert_eq!(events[0]["message_seq"], 22, "{order}");
                assert_eq!(saved["message_seq"], 22, "{order}");
                let anchor =
                    |seq, nt| messages::private_history_anchor(&root, SENDER as u32, seq, nt);
                assert_eq!(anchor(22, false).unwrap(), (1, 333), "{order}");
                assert_eq!(anchor(333, true).unwrap(), (1, 333), "{order}");
                assert_eq!(
                    anchor(333, false).unwrap_err().code,
                    "HISTORY_SEQUENCE_NOT_FOUND",
                    "{order}"
                );
            } else {
                // 发送回执没有确认权限；只有设备推送先领取时才有成员身份。
                let pushed = order.find('p').unwrap() < order.find('s').unwrap();
                for row in [&events[0], &saved] {
                    let sender = &row["sender"];
                    if pushed {
                        assert_eq!(sender["role"], "member", "{order}");
                        assert_eq!(sender["is_admin"], false);
                        assert_eq!(sender["is_owner"], false);
                    } else {
                        for key in ["role", "is_admin", "is_owner"] {
                            assert!(sender.get(key).is_none(), "{order}: {key}");
                        }
                    }
                }
            }
        }
    }
}

#[test]
fn private_push_without_nt_keeps_receipt_and_does_not_compare_unrelated_sequences() {
    for push_first in [false, true] {
        let temp = tempfile::tempdir().unwrap();
        let root = temp.path().join(".private");
        let mut msg = private_message(22);
        msg.sender_uin = Some(OWNER.into());
        msg.recipient_uin = Some(SENDER.to_string());
        let sent = json!({"post_type":"message_sent","message_type":"private","self_id":999,"user_id":999,
            "message_seq":22,"client_sequence":22,"nt_sequence":333,"message_random":22,"time":100,"message":[]});
        if push_first {
            let event = messages::receive(&root, OWNER, &msg).unwrap().unwrap();
            assert_eq!(event["post_type"], "message_sent");
            assert_eq!(event["target_id"], SENDER);
        }
        let (saved, publish) = messages::record_sent(&root, "sent", sent, SENDER as i64)
            .unwrap()
            .unwrap();
        assert_eq!(saved["message_id"], 1);
        assert_eq!(publish, !push_first);
        assert!(messages::receive(&root, OWNER, &msg).unwrap().is_none());
        assert_eq!(messages::get(&root, 1).unwrap()["nt_sequence"], 333);
        msg.sequence = "333".into();
        msg.client_sequence = 333;
        assert_eq!(
            messages::receive(&root, OWNER, &msg).unwrap().unwrap()["message_id"],
            2
        );
    }
}

#[test]
fn private_nt_zero_is_unknown_without_changing_group_sequences() {
    for (kind, route, expected) in [
        (166, u(5, OWNER.parse().unwrap()), None),
        (82, b(8, u(1, 123456)), Some(0)),
    ] {
        let msg = message::decode(
            &[
                b(1, [u(1, SENDER), route].concat()),
                b(
                    2,
                    [u(1, kind), u(4, 77), u(5, 22), u(6, 100), u(11, 0)].concat(),
                ),
                b(3, b(1, b(2, b(1, b(1, "测试"))))),
            ]
            .concat(),
        )
        .unwrap();
        assert_eq!(msg.nt_sequence, expected);
        assert_eq!(msg.sequence, "22");
        assert_eq!(msg.client_sequence, 22);
    }
}

#[test]
fn private_nt_zero_in_an_existing_row_can_be_filled_after_reopen() {
    let temp = tempfile::tempdir().unwrap();
    let root = temp.path().join(".private");
    let db = messages::Database::new(&root);
    let mut msg = private_message(22);
    let history = messages::history_message(&root, OWNER, &msg).unwrap();
    let id = history["message_id"].as_i64().unwrap();
    db.close_idle();
    // 模拟当前版本已落库的显式零值，不依赖新版写入时的处理。
    let conn = rusqlite::Connection::open(root.join("messages.sqlite")).unwrap();
    assert_eq!(
        conn.execute(
            "UPDATE messages SET event=json_set(event,'$.nt_sequence',0) WHERE id=?1",
            [id],
        )
        .unwrap(),
        1
    );
    drop(conn);
    assert_eq!(
        messages::private_history_anchor(&root, SENDER as u32, 22, false)
            .unwrap_err()
            .code,
        "HISTORY_NT_SEQUENCE_MISSING"
    );
    msg.nt_sequence = Some(333);
    let live = messages::receive(&root, OWNER, &msg).unwrap().unwrap();
    assert_eq!(live["message_id"], id);
    assert_eq!(live["nt_sequence"], 333);
    db.close_idle();
    assert!(messages::receive(&root, OWNER, &msg).unwrap().is_none());
    assert_eq!(messages::get(&root, id).unwrap()["nt_sequence"], 333);
}

#[test]
fn private_nt_self_push_alias_cannot_erase_a_known_sequence() {
    let temp = tempfile::tempdir().unwrap();
    let root = temp.path().join(".private");
    let mut msg = private_message(22);
    msg.sender_uin = Some(OWNER.into());
    msg.recipient_uin = Some(SENDER.to_string());
    msg.nt_sequence = Some(333);
    let history = messages::history_message(&root, OWNER, &msg).unwrap();
    // 完整消息号不同，但低 32 位随机数及客户端序号一致，走自身消息别名匹配。
    msg.message_id = ((1u64 << 32) | 22).to_string();
    msg.nt_sequence = Some(0);
    let event = messages::receive(&root, OWNER, &msg).unwrap().unwrap();
    assert_eq!(event["post_type"], "message_sent");
    assert_eq!(event["message_id"], history["message_id"]);
    assert_eq!(event["nt_sequence"], 333);
    assert!(messages::receive(&root, OWNER, &msg).unwrap().is_none());
    let id = event["message_id"].as_i64().unwrap();
    assert_eq!(messages::get(&root, id).unwrap()["nt_sequence"], 333);
}

#[test]
fn version_three_rows_are_not_replayed_and_new_history_survives_reopen() {
    let temp = tempfile::tempdir().unwrap();
    let root = temp.path().join(".private");
    let owner = messages::Database::new(&root);
    let old = group_message(20, "旧消息");
    messages::receive(&root, OWNER, &old).unwrap().unwrap();
    owner.close_idle();
    rusqlite::Connection::open(root.join("messages.sqlite")).unwrap().execute_batch(
        "DROP TRIGGER history_only_delete; DROP TABLE history_only; DROP INDEX messages_private_sequence; DROP INDEX messages_private_nt; PRAGMA user_version=3;"
    ).unwrap();
    assert!(messages::receive(&root, OWNER, &old).unwrap().is_none());
    let new = group_message(21, "新消息");
    let history = messages::history_message(&root, OWNER, &new).unwrap();
    owner.close_idle();
    assert_eq!(
        messages::receive(&root, OWNER, &new).unwrap().unwrap()["message_id"],
        history["message_id"]
    );
    owner.close_idle();
    assert!(messages::receive(&root, OWNER, &new).unwrap().is_none());
}
