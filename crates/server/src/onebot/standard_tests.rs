use super::*;

async fn fixture() -> (tempfile::TempDir, Arc<App>, Record) {
    let temp = tempfile::tempdir().unwrap();
    let app = crate::open_client(crate::Config {
        private_dir: temp.path().join(".private/onebot"),
        ui_dir: temp.path().join("web"),
        log_messages: false,
        max_requests: 32,
    })
    .unwrap();
    let id = app
        .manager()
        .unwrap()
        .add("12345678".into(), "fixture".into(), "test-kernel")
        .await
        .unwrap();
    let record = app.manager().unwrap().record_by_id(id).await.unwrap();
    (temp, app, record)
}

#[tokio::test]
async fn private_nt_receipt_and_incomplete_push_publish_once_before_history_backfill() {
    use tokio::sync::broadcast::error::TryRecvError;
    use tong_runtime::core::codec::{bytes as b, uint as u};

    for nt in [Some(333), None, Some(0)] {
        let (_temp, app, record) = fixture().await;
        let root = app.manager().unwrap().root_for(&record);
        let db = messages::Database::new(&root);
        let mut events = app
            .events
            .scoped(&record.id.to_string())
            .onebot_events(&record.uin);
        // 仅模拟本地索引输入，不改变协议层对缺少有效序号的发送结果判定。
        let sent = json!({"post_type":"message_sent","message_type":"private","target_id":42,
            "self_id":12345678,"user_id":12345678,"time":100,"client_sequence":22,
            "message_random":77,"nt_sequence":nt,"message":[]});
        let id = save_sent(&app, &record, "sent", sent, 42).unwrap();
        let event = events.try_recv().unwrap();
        assert_eq!(event["post_type"], "message_sent");
        assert_eq!(event["message_id"], id);
        assert_eq!(event["nt_sequence"], json!(nt.filter(|n| *n > 0)));
        assert_eq!(event["message_seq"], 22);

        let push = core::message::decode(
            &[
                b(1, [u(1, 12345678), u(5, 42)].concat()),
                b(2, [u(1, 166), u(4, 77), u(5, 22), u(6, 100)].concat()),
                b(3, b(1, b(2, b(1, b(1, "测试"))))),
            ]
            .concat(),
        )
        .unwrap();
        assert!(
            messages::receive(&root, &record.uin, &push)
                .unwrap()
                .is_none()
        );
        let mut history = push.clone();
        history.nt_sequence = Some(333);
        let row = messages::history_message(&root, &record.uin, &history).unwrap();
        assert_eq!(row["message_id"], id);
        assert_eq!(row["nt_sequence"], 333);
        db.close_idle();
        assert!(
            messages::receive(&root, &record.uin, &push)
                .unwrap()
                .is_none()
        );
        let saved = messages::history(&root, "private", 42, 0, 2, true).unwrap();
        assert_eq!(saved["messages"], json!([row]));
        assert_eq!(events.try_recv(), Err(TryRecvError::Empty));
        app.close().await.unwrap();
    }
}

#[tokio::test]
async fn private_reply_mentions_pass_preflight_without_group_uid_resolution() {
    let (_temp, app, record) = fixture().await;
    for (action, route) in [
        ("send_private_msg", json!({"user_id":42})),
        ("send_msg", json!({"user_id":42,"message_type":"private"})),
    ] {
        for message in [
            json!([{"type":"at","data":{"qq":"42"}},{"type":"text","data":{"text":"reply"}}]),
            json!("[CQ:at,qq=42]reply"),
        ] {
            let mut params = route.clone();
            params["message"] = message;
            let result = last(
                app.clone(),
                record.clone(),
                json!({"action":action,"params":params}),
            )
            .await;
            assert_eq!(result["message"], "CONNECTION_NOT_CONFIGURED", "{result}");
            assert_eq!(result["delivery"], "not-sent");
        }
    }
    app.close().await.unwrap();
}

#[tokio::test]
async fn lain_default_forward_news_passes_preflight_for_group_and_private() {
    let (_temp, app, record) = fixture().await;
    for (action, route) in [
        ("send_group_forward_msg", json!({"group_id":42})),
        ("send_private_forward_msg", json!({"user_id":42})),
    ] {
        let mut params = route;
        params["messages"] = json!([{"type":"node","data":{"nickname":"fixture","user_id":12345678,"content":[{"type":"text","data":{"text":"link accepted"}}]}}]);
        params["news"] = false.into();
        for key in ["prompt", "summary", "source"] {
            params[key] = "".into();
        }
        let result = last(
            app.clone(),
            record.clone(),
            json!({"action":action,"params":params}),
        )
        .await;
        assert_eq!(result["message"], "CONNECTION_NOT_CONFIGURED", "{result}");
        assert_eq!(result["delivery"], "not-sent");
    }
    app.close().await.unwrap();
}

#[test]
fn private_mentions_become_wire_encodable_text_without_changing_other_segments() {
    let root = tempfile::tempdir().unwrap();
    for message in [
        json!([{"type":"at","data":{"qq":42}},{"type":"text","data":{"text":"reply"}},{"type":"at","data":{"qq":"all"}}]),
        json!("[CQ:at,qq=42]reply[CQ:at,qq=all]"),
    ] {
        let mut parts = segments(&json!({"message":message})).unwrap();
        normalize_private_mentions(&mut parts).unwrap();
        assert_eq!(
            parts,
            vec![
                json!({"type":"text","data":{"text":"@42 "}}),
                json!({"type":"text","data":{"text":"reply"}}),
                json!({"type":"text","data":{"text":"@全体成员 "}}),
            ]
        );
        let encoded = outgoing(root.path(), 42, &parts, true).unwrap();
        for target in [
            core::message::Target::Private {
                uid: String::new(),
                uin: Some(42),
            },
            core::message::Target::Temporary {
                group_uin: 30,
                uid: "u_peer".into(),
                uin: 42,
            },
        ] {
            core::message::encode_message(&target, &encoded, 1, 1).unwrap();
        }
        assert_eq!(raw_output(&parts), "@42 reply@全体成员 ");
    }
    let mut literal =
        segments(&json!({"message":"[CQ:at,qq=42]reply","auto_escape":true})).unwrap();
    normalize_private_mentions(&mut literal).unwrap();
    assert_eq!(literal[0]["data"]["text"], "[CQ:at,qq=42]reply");
    let group = segments(&json!({"message":"[CQ:at,qq=all]"})).unwrap();
    assert!(matches!(
        outgoing(root.path(), 42, &group, false).unwrap()[0],
        core::message::OutgoingSegment::At { uin: 0, .. }
    ));
    for qq in [Value::Null, json!(0), json!(-1), json!("invalid")] {
        let mut invalid = vec![json!({"type":"at","data":{"qq":qq}})];
        assert_eq!(
            normalize_private_mentions(&mut invalid).unwrap_err()["retcode"],
            1400
        );
    }
}

#[tokio::test]
async fn all_standard_honor_types_pass_validation_but_unknown_types_fail() {
    let (_temp, app, record) = fixture().await;
    for kind in [
        "all",
        "talkative",
        "performer",
        "legend",
        "strong_newbie",
        "emotion",
    ] {
        let result = last(
            app.clone(),
            record.clone(),
            json!({"action":"get_group_honor_info","params":{"group_id":42,"type":kind}}),
        )
        .await;
        assert_eq!(result["status"], "failed");
        assert_ne!(
            result["message"], "INVALID_PARAMS",
            "standard type rejected: {kind}"
        );
    }
    let result = last(
        app.clone(),
        record.clone(),
        json!({"action":"get_group_honor_info","params":{"group_id":42,"type":"wrong"}}),
    )
    .await;
    assert_eq!(result["message"], "INVALID_PARAMS");
    app.close().await.unwrap();
}

#[tokio::test]
async fn group_dismiss_is_never_silently_treated_as_leave() {
    let (_temp, app, record) = fixture().await;
    for (value, expected) in [
        (json!(true), "GROUP_DISMISS_UNSUPPORTED"),
        (Value::Null, "INVALID_PARAMS"),
        (json!(false), "CONNECTION_NOT_CONFIGURED"),
    ] {
        let result = last(
            app.clone(),
            record.clone(),
            json!({"action":"set_group_leave","params":{"group_id":42,"is_dismiss":value}}),
        )
        .await;
        assert_eq!(result["status"], "failed");
        assert_eq!(result["message"], expected);
    }
    app.close().await.unwrap();
}

#[tokio::test]
async fn standard_restart_is_async_echoed_and_does_not_wait_for_delay() {
    let (_temp, app, record) = fixture().await;
    let result = tokio::time::timeout(
        Duration::from_secs(1),
        last(
            app.clone(),
            record,
            json!({"action":"set_restart","params":{"delay":60000},"echo":{"id":7}}),
        ),
    )
    .await
    .unwrap();
    assert_eq!(result["status"], "async");
    assert_eq!(result["retcode"], 1);
    assert_eq!(result["echo"], json!({"id":7}));
    assert_eq!(result["data"], Value::Null);
    assert!(!app.stop.is_cancelled());
    app.close().await.unwrap();
}

#[test]
fn final_member_output_has_standard_fields_without_overwriting_real_data() {
    let row = profile::member_defaults(
        json!({"sex":"female","age":19,"card_changeable":true,"title_expire_time":-1}),
    );
    assert_eq!(row["sex"], "female");
    assert_eq!(row["age"], 19);
    assert_eq!(row["title_expire_time"], -1);
    assert_eq!(row["card_changeable"], true);
    assert_eq!(row["area"], "");
    assert_eq!(row["unfriendly"], false);
    assert_eq!(row["unknown_fields"], json!(["area", "unfriendly"]));
    let row = profile::member_defaults(json!({}));
    assert_eq!(row["sex"], "unknown");
    assert_eq!(row["age"], 0);
    assert_eq!(row["card_changeable"], false);
    assert_eq!(row["title_expire_time"], 0);
}

#[test]
fn cq_raw_output_keeps_all_segments_and_escapes_parameters() {
    let raw = raw_output(&[
        json!({"type":"text","data":{"text":"a&[b]"}}),
        json!({"type":"share","data":{"url":"https://example.test/?a=1&b=2","title":"[x],y"}}),
        json!({"type":"dice","data":{}}),
        json!({"type":"image","data":{"url":"https://example.test/a.png","file":null}}),
    ]);
    assert!(raw.starts_with("a&amp;&#91;b&#93;[CQ:share,"));
    assert!(raw.contains("title=&#91;x&#93;&#44;y"));
    assert!(raw.contains("[CQ:dice]"));
    assert!(raw.contains("[CQ:image,url=https://example.test/a.png]"));
    assert!(!raw.contains("null"));
}

#[tokio::test]
async fn offline_history_same_second_group_backfill() {
    check_offline_history(true).await;
}

#[tokio::test]
async fn offline_history_same_second_private_pushes() {
    check_offline_history(false).await;
}

async fn check_offline_history(group: bool) {
    use tong_runtime::core::codec::{bytes as b, uint as u};

    let (_temp, app, record) = fixture().await;
    let manager = app.manager().unwrap();
    manager
        .set_endpoint(
            tong_runtime::remote::Endpoint::new_tong("http://127.0.0.1:9", "fixture").unwrap(),
        )
        .await
        .unwrap();
    let root = manager.root_for(&record);
    let (action, peer, key) = if group {
        ("get_group_msg_history", "group_id", "message_seq")
    } else {
        ("get_friend_msg_history", "user_id", "nt_sequence")
    };
    let mut ids = HashMap::new();
    for seq in [103, 101, 102] {
        // 102 是自身推送；群消息 101 从历史回填，私聊则全部为实时推送。
        let sender = if seq == 102 { 12345678 } else { 42 };
        let route = if group {
            [u(1, sender), b(8, u(1, 42))].concat()
        } else {
            [u(1, sender), u(5, if seq == 102 { 42 } else { 12345678 })].concat()
        };
        // 让另一种序号逆序，避免误用私聊消息头序号或群消息的 NT 字段。
        let (head, nt) = if group {
            (seq, 1000 - seq)
        } else {
            (1000 - seq, seq)
        };
        let message = core::message::decode(
            &[
                b(1, route),
                b(
                    2,
                    [
                        u(1, if group { 82 } else { 166 }),
                        u(4, seq),
                        u(5, head),
                        u(6, 100),
                        u(11, nt),
                    ]
                    .concat(),
                ),
                b(3, b(1, b(2, b(1, b(1, "同秒"))))),
            ]
            .concat(),
        )
        .unwrap();
        let row = if group && seq == 101 {
            messages::history_message(&root, &record.uin, &message).unwrap()
        } else {
            messages::receive(&root, &record.uin, &message)
                .unwrap()
                .unwrap()
        };
        assert_eq!(row[key], seq);
        ids.insert(seq, row["message_id"].as_u64().unwrap());
    }
    let mut anchors = vec![(key, 102), ("message_id", ids[&102])];
    if !group {
        anchors.push(("message_seq", 898));
    }
    for (field, value) in anchors {
        for older in [true, false] {
            for count in [0, 1, 20, 200] {
                let result = last(
                    app.clone(),
                    record.clone(),
                    json!({"action":action,
                    "params":{(peer):42,(field):value,"count":count,"reverseOrder":older}}),
                )
                .await;
                assert_eq!(result["retcode"], 0, "{result}");
                let data = &result["data"];
                assert_eq!(
                    data["source"],
                    if count == 0 {
                        "not_queried"
                    } else {
                        "local_index"
                    }
                );
                assert_eq!(data["partial"], count != 0);
                let expected: &[u64] = match (count, field, older) {
                    (0, _, _) => &[],
                    (1, _, _) | (_, "message_id", false) => &[102],
                    (_, "message_id", true) => &[103, 101, 102],
                    (_, _, true) => &[101, 102],
                    (_, _, false) => &[102, 103],
                };
                let rows = data["messages"].as_array().unwrap();
                let actual: Vec<_> = rows.iter().map(|m| m[key].as_u64().unwrap()).collect();
                assert_eq!(actual, expected, "{field} {older} {count}");
                for (row, seq) in rows.iter().zip(expected) {
                    assert_eq!(row["message_id"], ids[seq]);
                    assert_eq!(row["real_id"], ids[seq]);
                }
            }
        }
    }
    app.close().await.unwrap();
}

#[tokio::test]
async fn trss_history_and_local_ids_round_trip_without_confusing_sequences() {
    let (_temp, app, record) = fixture().await;
    let manager = app.manager().unwrap();
    // 账号已配置但未登录，走正式离线索引分支，不访问 QQ。
    manager
        .set_endpoint(
            tong_runtime::remote::Endpoint::new_tong("http://127.0.0.1:9", "fixture").unwrap(),
        )
        .await
        .unwrap();
    let root = manager.root_for(&record);
    let event = json!({"post_type":"message","message_type":"private","time":100,"user_id":42,
        "self_id":12345678,"message_seq":71,"nt_sequence":501,"message":[{"type":"text","data":{"text":"测试"}}]});
    let row = messages::insert(&root, "fixture", event, 42)
        .unwrap()
        .unwrap();
    {
        let _blocked = manager.hold_accounts_for_test().await;
        let mut frames = frames_with_budget(
            app.clone(),
            record.clone(),
            json!({"action":"get_friend_msg_history","params":{"user_id":42},"echo":"budget"}),
            Duration::from_millis(10),
        );
        let timeout = frames.next().await.unwrap();
        assert_eq!(timeout["status"], "failed");
        assert_eq!(timeout["wording"], "ACTION_TIMEOUT");
        assert_eq!(timeout["echo"], "budget");
        assert!(frames.next().await.is_none());
    }
    for (key, value) in [
        ("message_seq", "71"),
        ("nt_sequence", "501"),
        ("message_id", "1"),
    ] {
        let result = last(app.clone(),record.clone(),json!({"action":"get_friend_msg_history",
            "params":{"user_id":"42",(key):value,"count":"1","reverseOrder":false},"echo":"history"})).await;
        assert_eq!(result["echo"], "history");
        assert_eq!(result["retcode"], 0, "{result}");
        let m = &result["data"]["messages"][0];
        assert_eq!(m["message_id"], row["message_id"]);
        assert_eq!(m["real_id"], row["message_id"]);
        assert_eq!(m["message"][0]["data"]["text"], "测试");
    }
    for (action, params, reason) in [
        (
            "get_friend_msg_history",
            json!({"user_id":42,"message_seq":"1"}),
            "HISTORY_SEQUENCE_NOT_FOUND",
        ),
        (
            "get_group_msg_history",
            json!({"group_id":"42","message_id":"1","message_seq":71}),
            "HISTORY_ANCHOR_CONFLICT",
        ),
        (
            "get_group_msg_history",
            json!({"group_id":42,"reverseOrder":false,"reverse_order":true}),
            "HISTORY_DIRECTION_CONFLICT",
        ),
        (
            "set_group_special_title",
            json!({"group_id":42,"user_id":9,"duration":0}),
            "GROUP_TITLE_DURATION_UNSUPPORTED",
        ),
    ] {
        let result = last(
            app.clone(),
            record.clone(),
            json!({"action":action,"params":params,"echo":{"seq":0}}),
        )
        .await;
        assert_eq!(result["echo"], json!({"seq":0}));
        assert_eq!(result["status"], "failed");
        assert_eq!(result["wording"], reason);
    }
    for (action, key) in [
        ("get_friend_msg_history", "user_id"),
        ("get_group_msg_history", "group_id"),
    ] {
        let result = last(app.clone(),record.clone(),json!({"action":action,"params":{(key):"42","message_seq":"0","count":"0","reverseOrder":"true"},"echo":0})).await;
        assert_eq!(result["data"]["source"], "not_queried");
        assert_eq!(result["echo"], 0);
    }
    app.close().await.unwrap();
}

#[test]
fn trss_contract_lists_actual_fields_and_aliases() {
    let doc = |name: &str| &REGISTRY.docs[REGISTRY.names[name]];
    for name in ["get_friend_msg_history", "get_group_msg_history"] {
        let properties = &doc(name)["inputSchema"]["properties"];
        for field in [
            "message_id",
            "message_seq",
            "count",
            "reverseOrder",
            "reverse_order",
            "cursor",
        ] {
            assert!(properties.get(field).is_some(), "{name}: {field}");
        }
        assert_eq!(
            properties.get("nt_sequence").is_some(),
            name == "get_friend_msg_history"
        );
        assert_eq!(properties["count"]["default"], 20);
        assert_eq!(properties["reverse_order"]["default"], true);
    }
    assert_eq!(doc("send_group_sign")["name"], "set_group_sign");
    assert_eq!(doc("set_group_special_title")["coverage"], "部分支持");
    for (name, key, default) in [
        ("set_group_special_title", "duration", json!(-1)),
        ("set_friend_add_request", "remark", json!("")),
        ("delete_group_file", "busid", json!(102)),
    ] {
        assert_eq!(
            doc(name)["inputSchema"]["properties"][key]["default"],
            default
        );
    }
    assert_eq!(
        doc("upload_private_file")["returnsSchema"]["properties"]["message_id"]["type"],
        "integer"
    );
    assert!(
        doc("upload_group_file")["returnsSchema"]["properties"]
            .get("message_id")
            .is_none()
    );
}
