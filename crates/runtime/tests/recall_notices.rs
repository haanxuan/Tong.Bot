use serde_json::json;
use tong_runtime::{
    core::{
        codec::{bytes as b, uint as u},
        message::recall::{self, Recall},
    },
    messages,
};
fn notice() -> Recall {
    Recall {
        identity: "synthetic".into(),
        time: 200,
        group: Some(77),
        author: "u_author".into(),
        operator: Some("u_owner".into()),
        recipient: None,
        sequence: 33,
        message_time: Some(100),
        random: Some(44),
    }
}
#[test]
fn recalls_reuse_owner_local_message_ids_and_deduplicate_notifications() {
    let temp = tempfile::tempdir().unwrap();
    let root = temp.path().join(".private/owner");
    messages::remember_identity(&root, "u_author", 456).unwrap();
    let event = json!({"message_type":"group","group_id":77,"user_id":456,"self_id":123,"time":100,"message_seq":33,"message_random":44,"message":[]});
    let stored = messages::insert(&root, "original", event.clone(), 77)
        .unwrap()
        .unwrap();
    let mut other = event.clone();
    other["group_id"] = 78.into();
    messages::insert(&root, "other-group", other, 78).unwrap();
    let recall = messages::recall(&root, 123, "u_owner", notice())
        .unwrap()
        .unwrap();
    assert_eq!(recall["message_id"], stored["message_id"]);
    assert_eq!(recall["operator_id"], 123);
    assert_eq!(recall["notice_type"], "group_recall");
    assert!(
        messages::recall(&root, 123, "u_owner", notice())
            .unwrap()
            .is_none()
    );
    let mut absent = notice();
    absent.identity = "absent".into();
    absent.random = Some(45);
    let recall = messages::recall(&root, 123, "u_owner", absent)
        .unwrap()
        .unwrap();
    assert_eq!(recall["message_id_available"], false);
    assert_eq!(recall["message_id"], 0);
    let other_owner = temp.path().join(".private/other");
    assert_eq!(
        messages::recall(&other_owner, 999, "u_other", notice())
            .unwrap_err()
            .code,
        "ONEBOT_ID_UNRESOLVED"
    );
}
#[test]
fn private_recall_uses_nt_sequence_and_rejects_a_different_owner() {
    let temp = tempfile::tempdir().unwrap();
    let root = temp.path().join(".private/owner");
    messages::remember_identity(&root, "u_author", 456).unwrap();
    messages::remember_identity(&root, "u_third", 789).unwrap();
    let event = json!({"message_type":"private","user_id":456,"self_id":123,"time":100,"message_seq":22,"nt_sequence":33,"message_random":44,"message":[]});
    let stored = messages::insert(&root, "private", event, 456)
        .unwrap()
        .unwrap();
    let mut n = notice();
    n.group = None;
    n.recipient = Some("u_owner".into());
    n.operator = Some(n.author.clone());
    let value = messages::recall(&root, 123, "u_owner", n.clone())
        .unwrap()
        .unwrap();
    assert_eq!(value["message_id"], stored["message_id"]);
    assert_eq!(value["notice_type"], "friend_recall");
    n.identity = "other-owner".into();
    n.recipient = Some("u_third".into());
    assert_eq!(
        messages::recall(&root, 123, "u_owner", n).unwrap_err().code,
        "RECALL_OWNER_MISMATCH"
    );
}

fn private_notice(sub: u64, author: &str, recipient: &str) -> Recall {
    let info = [b(1, author), b(2, recipient), u(20, 55)].concat();
    let raw = [
        b(2, [u(1, 0x210), u(2, sub), u(6, 200)].concat()),
        b(3, b(2, b(1, info))),
    ]
    .concat();
    recall::decode(&raw).unwrap().unwrap().pop().unwrap()
}

#[test]
fn private_recall_never_substitutes_the_client_sequence() {
    for nt in [None, Some(0), Some(600)] {
        let temp = tempfile::tempdir().unwrap();
        let root = temp.path().join(".private");
        messages::remember_identity(&root, "u_author", 456).unwrap();
        let mut a = json!({"message_type":"private","self_id":123,"user_id":456,"time":100,
            "message_seq":55,"client_sequence":55,"message":[]});
        if let Some(nt) = nt {
            a["nt_sequence"] = nt.into();
        }
        let first = messages::insert(&root, "a", a, 456).unwrap().unwrap();
        assert_eq!(first["nt_sequence"], json!(nt.filter(|n| *n > 0)));
        let n = private_notice(138, "u_author", "u_owner");
        let absent = messages::recall(&root, 123, "u_owner", n).unwrap().unwrap();
        assert_eq!(absent["message_id"], 0);
        assert_eq!(absent["message_id_available"], false);

        let b = json!({"message_type":"private","self_id":123,"user_id":456,"time":100,
            "message_seq":901,"client_sequence":901,"nt_sequence":55,"message":[]});
        let second = messages::insert(&root, "b", b, 456).unwrap().unwrap();
        let id = second["message_id"].as_i64().unwrap();
        let anchor = messages::private_history_anchor(&root, 456, 55, true).unwrap();
        assert_eq!(anchor, (id, 55));
        let n = private_notice(139, "u_author", "u_owner");
        let found = messages::recall(&root, 123, "u_owner", n.clone())
            .unwrap()
            .unwrap();
        assert_eq!(found["message_id"], id);
        assert_eq!(found["message_id_available"], true);
        assert_eq!(found["message_seq"], 55);
        let repeat = messages::recall(&root, 123, "u_owner", n).unwrap();
        assert!(repeat.is_none());
    }
}

#[test]
fn private_recall_ignores_invalid_nt_in_existing_rows() {
    let temp = tempfile::tempdir().unwrap();
    let root = temp.path().join(".private");
    messages::remember_identity(&root, "u_author", 456).unwrap();
    // 直接写合成旧记录，避免新写入路径把数字零预先转成空值。
    let db = rusqlite::Connection::open(root.join("messages.sqlite")).unwrap();
    for nt in [json!(0), json!(null), json!(55.0)] {
        let row = json!({"message_type":"private","self_id":123,"user_id":456,"time":100,
            "message_seq":55,"nt_sequence":nt,"message":[]});
        db.execute(
            "INSERT INTO messages(identity,kind,peer,timestamp,event) VALUES(?1,'private',456,100,?2)",
            [nt.to_string(), row.to_string()],
        ).unwrap();
    }
    let n = private_notice(138, "u_author", "u_owner");
    let absent = messages::recall(&root, 123, "u_owner", n).unwrap().unwrap();
    assert_eq!(absent["message_id"], 0);
    assert_eq!(absent["message_id_available"], false);
}

#[test]
fn private_recall_requires_one_nt_match_for_the_owner_peer_and_author() {
    let temp = tempfile::tempdir().unwrap();
    let root = temp.path().join(".private");
    messages::remember_identity(&root, "u_author", 456).unwrap();
    let store = |owner, peer, author, seq| {
        let row = json!({"message_type":"private","self_id":owner,"user_id":author,"time":100,
            "message_seq":seq,"nt_sequence":55,"message":[]});
        messages::insert(&root, &format!("msg:{seq}"), row, peer)
            .unwrap()
            .unwrap()
    };
    store(789, 456, 456, 1);
    store(123, 789, 123, 2);
    let incoming = store(123, 456, 456, 3);
    let outgoing = store(123, 456, 123, 4);
    for (author, recipient, expected) in [
        ("u_author", "u_owner", incoming),
        ("u_owner", "u_author", outgoing),
    ] {
        let n = private_notice(138, author, recipient);
        let found = messages::recall(&root, 123, "u_owner", n).unwrap().unwrap();
        assert_eq!(found["message_id"], expected["message_id"]);
    }
    store(123, 456, 456, 5);
    let n = private_notice(139, "u_author", "u_owner");
    assert_eq!(
        messages::recall(&root, 123, "u_owner", n).unwrap_err().code,
        "MESSAGE_IDENTITY_CONFLICT"
    );
}

#[test]
fn group_recall_must_not_infer_a_unique_match_from_truncated_candidates() {
    let temp = tempfile::tempdir().unwrap();
    let root = temp.path().join(".private");
    messages::remember_identity(&root, "u_author", 456).unwrap();
    let db = rusqlite::Connection::open(root.join("messages.sqlite")).unwrap();
    let store = |id, time, random| {
        let row = json!({"message_type":"group","group_id":77,"user_id":456,"self_id":123,
            "time":time,"message_seq":33,"message_random":random,"message":[]});
        db.execute(
            "INSERT INTO messages(id,identity,kind,peer,timestamp,event) VALUES(?1,?1,'group',77,?2,?3)",
            rusqlite::params![id, time, row.to_string()],
        ).unwrap();
    };
    // 16 条以内仍可用时间和随机数排除同号记录。
    store(1, 100, 44);
    store(2, 101, 44);
    for id in 3..=16 {
        store(id, 100, 45);
    }
    let found = messages::recall(&root, 123, "u_owner", notice())
        .unwrap()
        .unwrap();
    assert_eq!(found["message_id"], 1);

    // 首尾两条都匹配，不能因查询顺序不同而只认其中一条。
    store(17, 100, 45);
    store(18, 100, 44);
    let mut n = notice();
    n.identity = "overflow".into();
    assert_eq!(
        messages::recall(&root, 123, "u_owner", n).unwrap_err().code,
        "MESSAGE_IDENTITY_CONFLICT"
    );
}
