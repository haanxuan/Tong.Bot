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

// 本地 ID 和无锚点保留原时间线；远程序号须定位本地行，并保留同秒排序用的群序号或 NT 序号。
pub(super) async fn offline(
    root: std::path::PathBuf,
    kind: &'static str,
    peer: i64,
    anchor: Anchor,
    count: u32,
    older: bool,
) -> Result<Value, Value> {
    let mut v = messages::run(root, move |root| {
        let resolved = match anchor {
            Anchor::Latest => return messages::history(root, kind, peer, 0, count, older),
            Anchor::Local(id) => return messages::history(root, kind, peer, id, count, older),
            Anchor::Sequence(seq) if kind == "group" => {
                let id = messages::by_group_sequence(root, peer as u32, seq)?
                    .and_then(|m| m["message_id"].as_i64())
                    .ok_or(Error {
                        code: "HISTORY_SEQUENCE_NOT_FOUND",
                    })?;
                (id, seq)
            }
            Anchor::Sequence(seq) => {
                messages::private_history_anchor(root, peer as u32, seq, false)?
            }
            Anchor::Nt(nt) => messages::private_history_anchor(root, peer as u32, nt, true)?,
        };
        messages::history_by_sequence(root, kind, peer, resolved, count, older)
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

    #[tokio::test]
    async fn offline_history_pages_are_inclusive_scoped_and_repeatable_after_reopen() {
        let temp = tempfile::tempdir().unwrap();
        let root = temp.path().join(".private");
        let other = temp.path().join("other/.private");
        let db = messages::Database::new(&root);
        for kind in ["group", "private"] {
            let anchor = |seq| {
                if kind == "group" {
                    Anchor::Sequence(seq)
                } else {
                    Anchor::Nt(seq)
                }
            };
            let insert = |root: &std::path::Path, peer, seq, sender| {
                messages::insert(
                    root,
                    &format!("{kind}:{peer}:{seq}"),
                    json!({
                        "message_type":kind,"time":100 + (seq - 1) / 200,"user_id":sender,
                        "message_seq":seq,"nt_sequence":seq
                    }),
                    peer,
                )
                .unwrap()
                .unwrap()["message_id"]
                    .as_i64()
                    .unwrap()
            };
            insert(&other, 42, 100, 88);
            insert(&root, 43, 100, 77);
            let mut ids = vec![0; 206];
            // 前 200 条同秒乱序，最后 5 条跨秒，翻页要分别经过两个边界。
            for i in 0..205 {
                let seq = i * 73 % 205 + 1;
                ids[seq as usize] = insert(&root, 42, seq, 66);
            }
            for older in [true, false] {
                let start = if older { 205 } else { 1 };
                let page = |seq, count| offline(root.clone(), kind, 42, anchor(seq), count, older);
                let full = page(start, 200).await.unwrap();
                db.close_idle();
                assert_eq!(page(start, 200).await.unwrap(), full);
                let range = if older { 6..=205 } else { 1..=200 };
                let expected: Vec<_> = range.map(|i| ids[i]).collect();
                let actual: Vec<_> = full["messages"]
                    .as_array()
                    .unwrap()
                    .iter()
                    .map(|m| m["message_id"].as_i64().unwrap())
                    .collect();
                assert_eq!(actual, expected);
                // 重用上页边界，只有锚点本身允许重叠。
                for offset in (0..205).step_by(19) {
                    let seq = if older {
                        start - offset
                    } else {
                        start + offset
                    };
                    let v = page(seq, 20).await.unwrap();
                    let rows = v["messages"].as_array().unwrap();
                    let (lo, hi) = if older {
                        (seq.saturating_sub(19).max(1), seq)
                    } else {
                        (seq, (seq + 19).min(205))
                    };
                    assert_eq!(rows.len(), (hi - lo + 1) as usize);
                    for (m, n) in rows.iter().zip(lo..=hi) {
                        assert_eq!(m["message_id"], ids[n as usize]);
                        assert_eq!(m["user_id"], 66);
                    }
                }
            }
            for (path, peer, sender) in [(&other, 42, 88), (&root, 43, 77)] {
                let v = offline(path.clone(), kind, peer, anchor(100), 20, true)
                    .await
                    .unwrap();
                assert_eq!(v["messages"].as_array().unwrap().len(), 1);
                assert_eq!(v["messages"][0]["user_id"], sender);
            }
        }
    }

    #[tokio::test]
    async fn offline_history_missing_and_duplicate_sequences_do_not_guess_boundaries() {
        let temp = tempfile::tempdir().unwrap();
        let root = temp.path().join(".private");
        for kind in ["group", "private"] {
            let key = if kind == "group" {
                "message_seq"
            } else {
                "nt_sequence"
            };
            let anchor = |seq| {
                if kind == "group" {
                    Anchor::Sequence(seq)
                } else {
                    Anchor::Nt(seq)
                }
            };
            let mut ids = vec![];
            for (i, seq) in [
                json!(null),
                json!(0),
                json!(-1),
                json!(10),
                json!(10),
                json!(11),
                json!(4294967296u64),
                json!("12"),
                json!(true),
                json!(10.5),
            ]
            .into_iter()
            .enumerate()
            {
                let mut row = json!({"message_type":kind,"time":100,"user_id":42,
                    "message_seq":20+i,"client_sequence":20+i});
                row[key] = seq;
                let saved = messages::insert(&root, &format!("{kind}:{i}"), row, 42)
                    .unwrap()
                    .unwrap();
                ids.push(saved["message_id"].clone());
            }
            let page = |a, older| offline(root.clone(), kind, 42, a, 20, older);
            for older in [true, false] {
                let v = page(anchor(11), older).await.unwrap();
                let actual: Vec<_> = v["messages"]
                    .as_array()
                    .unwrap()
                    .iter()
                    .map(|m| m["message_id"].clone())
                    .collect();
                assert_eq!(actual, if older { &ids[3..=5] } else { &ids[5..=5] });
            }
            let err = page(anchor(10), true).await.unwrap_err();
            assert_eq!(
                err["wording"],
                if kind == "group" {
                    "MESSAGE_IDENTITY_CONFLICT"
                } else {
                    "HISTORY_SEQUENCE_AMBIGUOUS"
                }
            );
            if kind == "private" {
                let err = page(Anchor::Sequence(20), true).await.unwrap_err();
                assert_eq!(err["wording"], "HISTORY_NT_SEQUENCE_MISSING");
                // 消息头能唯一定位时，重号的 NT 记录用本地 ID 区分边界。
                let first = page(Anchor::Sequence(23), true).await.unwrap();
                assert_eq!(first["messages"].as_array().unwrap().len(), 1);
                assert_eq!(first["messages"][0]["message_id"], ids[3]);
                let second = page(Anchor::Sequence(24), false).await.unwrap();
                assert_eq!(second["messages"].as_array().unwrap().len(), 2);
                assert_eq!(second["messages"][0]["message_id"], ids[4]);
                assert_eq!(second["messages"][1]["message_id"], ids[5]);
            }
            let local = page(Anchor::Latest, true).await.unwrap();
            assert_eq!(local["messages"].as_array().unwrap().len(), ids.len());
            // 不同秒可确定方向，旧消息即使缺少序号也不应丢失。
            for (time, older, pos) in [(99, true, 0), (101, false, 1)] {
                let row = json!({"message_type":kind,"time":time,"user_id":42});
                let old = messages::insert(&root, &format!("{kind}:old:{time}"), row, 42)
                    .unwrap()
                    .unwrap();
                let v = page(anchor(11), older).await.unwrap();
                assert_eq!(v["messages"][pos]["message_id"], old["message_id"]);
            }
        }
    }
}
