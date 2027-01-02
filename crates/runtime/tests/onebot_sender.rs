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
fn concurrent_history_and_pushes_share_a_single_live_claim() {
    let temp = tempfile::tempdir().unwrap();
    let root = temp.path().join(".private");
    let _owner = messages::Database::new(&root);
    let gate = std::sync::Barrier::new(4);
    let run = |live| {
        let msg = group_message(9, "群名片");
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
        let id = a.or(c).unwrap()["message_id"].clone();
        assert_eq!(b.unwrap()["message_id"], id);
        assert_eq!(d.unwrap()["message_id"], id);
    });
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
