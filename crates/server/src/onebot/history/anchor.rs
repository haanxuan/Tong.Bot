use super::*;

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(super) enum Anchor {
    Latest,
    Local(i64),
    Sequence(u32),
    Nt(u32),
}

pub(super) fn parse(p: &Value, kind: &str) -> Result<Anchor, Value> {
    let local = number(p, "message_id", Some(0))?;
    let seq = u32::try_from(number(p, "message_seq", Some(0))?).map_err(|_| bad())?;
    let nt = u32::try_from(number(p, "nt_sequence", Some(0))?).map_err(|_| bad())?;
    if local < 0 || (kind != "private" && p.get("nt_sequence").is_some()) {
        return Err(bad());
    }
    // 各序号空间彼此独立，即使数字相等也不表示同一条消息。
    match (local, seq, nt) {
        (0, 0, 0) => Ok(Anchor::Latest),
        (id, 0, 0) => Ok(Anchor::Local(id)),
        (0, seq, 0) => Ok(Anchor::Sequence(seq)),
        (0, 0, nt) => Ok(Anchor::Nt(nt)),
        _ => Err(failed(1400, "HISTORY_ANCHOR_CONFLICT")),
    }
}

pub(super) fn requested_direction(p: &Value) -> Result<Option<bool>, Value> {
    let read = |key: &str| p.get(key).map(|_| boolean(p, key, true)).transpose();
    match (read("reverse_order")?, read("reverseOrder")?) {
        (Some(a), Some(b)) if a != b => Err(failed(1400, "HISTORY_DIRECTION_CONFLICT")),
        (a, b) => Ok(a.or(b)),
    }
}

// 离线仍使用原有的本地时间线；指定远程序号时必须先找到对应的本地行。
pub(super) async fn offline(
    root: std::path::PathBuf,
    kind: &'static str,
    peer: i64,
    anchor: Anchor,
    count: u32,
    older: bool,
) -> Result<Value, Value> {
    let mut v = messages::run(root, move |root| {
        let local = match anchor {
            Anchor::Latest => 0,
            Anchor::Local(id) => id,
            Anchor::Sequence(seq) if kind == "group" => {
                messages::by_group_sequence(root, peer as u32, seq)?
                    .and_then(|m| m["message_id"].as_i64())
                    .ok_or(Error {
                        code: "HISTORY_SEQUENCE_NOT_FOUND",
                    })?
            }
            Anchor::Sequence(seq) => {
                messages::private_history_anchor(root, peer as u32, seq, false)?.0
            }
            Anchor::Nt(nt) => messages::private_history_anchor(root, peer as u32, nt, true)?.0,
        };
        messages::history(root, kind, peer, local, count, older)
    })
    .await
    .map_err(from_error)?;
    v["source"] = "local_index".into();
    v["partial"] = true.into();
    Ok(v)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn trss_history_uses_typed_anchors_and_checked_direction_aliases() {
        for kind in ["group", "private"] {
            for p in [json!({}), json!({"message_seq":"0","reverseOrder":false})] {
                let a = parse(&p, kind).unwrap();
                assert_eq!(a, Anchor::Latest);
                assert!(direction(&p, a, None).unwrap());
            }
            let p = json!({"message_seq":"4294967295","message_id":0,"reverseOrder":"false","reverse_order":false});
            let a = parse(&p, kind).unwrap();
            assert_eq!(a, Anchor::Sequence(u32::MAX));
            assert!(!direction(&p, a, None).unwrap());
            for invalid in [
                json!({"message_id":12,"message_seq":12}),
                json!({"message_seq":-1}),
                json!({"message_seq":"4294967296"}),
                json!({"message_seq":1.5}),
            ] {
                assert!(parse(&invalid, kind).is_err());
            }
        }
        assert_eq!(
            parse(&json!({"nt_sequence":"92"}), "private").unwrap(),
            Anchor::Nt(92)
        );
        assert!(parse(&json!({"nt_sequence":92}), "group").is_err());
        assert!(parse(&json!({"nt_sequence":92,"message_seq":7}), "private").is_err());
        assert!(requested_direction(&json!({"reverse_order":true,"reverseOrder":false})).is_err());
        assert!(requested_direction(&json!({"reverseOrder":0})).is_err());
    }

    #[tokio::test]
    async fn offline_uses_peer_scoped_sequence_not_equal_local_id() {
        let temp = tempfile::tempdir().unwrap();
        let root = temp.path().join(".private");
        for (kind, peer) in [("group", 42), ("private", 42), ("private", 43)] {
            for (time, seq) in [(1, 99), (2, 1), (3, 2)] {
                messages::insert(&root, &format!("{kind}:{peer}:{seq}"), json!({"message_type":kind,"time":time,"message_seq":seq,"nt_sequence":seq+100}), peer).unwrap();
            }
            for older in [true, false] {
                let v = offline(root.clone(), kind, peer, Anchor::Sequence(1), 2, older)
                    .await
                    .unwrap();
                assert_eq!(v["partial"], true);
                assert_eq!(v["messages"][0]["message_seq"], if older { 99 } else { 1 });
                assert_eq!(v["messages"][1]["message_seq"], if older { 1 } else { 2 });
            }
        }
        let v = offline(root.clone(), "private", 42, Anchor::Nt(101), 1, true)
            .await
            .unwrap();
        assert_eq!(v["messages"][0]["message_seq"], 1);
        assert!(
            offline(root, "group", 42, Anchor::Sequence(55), 1, true)
                .await
                .is_err()
        );
    }
}
