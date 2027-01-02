use super::*;
use tokio::net::TcpListener;

struct Preparation {
    _temp: tempfile::TempDir,
    signer: fixture::Fixture,
    account: Arc<Account>,
    events: tokio::sync::broadcast::Receiver<Arc<crate::Event>>,
}

impl Preparation {
    async fn new() -> (Self, TcpListener) {
        let signer = fixture::fixture().await;
        let temp = tempfile::tempdir().unwrap();
        let root = temp.path().join(".private/account");
        let store = Store::acquire(&root).unwrap();
        let value = super::super::session_tests::session_fixture();
        let mut device = crate::device::Device::generate("fixture").unwrap();
        device.device_id = DEVICE.into();
        device.device_name = value["deviceName"].as_str().unwrap().into();
        store
            .write("device.json", &serde_json::to_vec(&device).unwrap())
            .unwrap();
        store
            .write("session-state.json", &serde_json::to_vec(&value).unwrap())
            .unwrap();
        drop(store);
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let endpoint = crate::remote::Endpoint::new_tong(&signer.url, "fixture").unwrap();
        let mut account = Account::with_remote(
            root,
            Events::new(),
            false,
            endpoint,
            fixture::UIN.to_string(),
        );
        Arc::get_mut(&mut account).unwrap().address = listener.local_addr().unwrap().to_string();
        let events = account.events.subscribe();
        (
            Self {
                _temp: temp,
                signer,
                account,
                events,
            },
            listener,
        )
    }

    async fn failure(&mut self, code: &str, stopped: bool) -> serde_json::Value {
        for _ in 0..64 {
            let event = timeout(Duration::from_secs(12), self.events.recv())
                .await
                .unwrap()
                .unwrap();
            if event.kind == "account"
                && (event.data["code"] == code || event.data["state"] == "stopped")
            {
                assert_eq!(event.data["code"], code);
                assert_eq!(
                    event.data["state"],
                    if stopped { "stopped" } else { "restoring" }
                );
                let status = self.account.status().await;
                assert_eq!(status.running, !stopped);
                assert!(!status.online && !status.registered);
                assert_eq!(status.reconnects, 0);
                assert_eq!(status.last_disconnect, None);
                return event.data.clone();
            }
        }
        panic!("未收到预连接失败事件");
    }

    async fn disconnect(listener: &TcpListener) {
        timeout(Duration::from_secs(3), async {
            let (mut peer, _) = listener.accept().await.unwrap();
            assert_eq!(request(&mut peer).await.1, sso::ALIVE);
        })
        .await
        .unwrap();
    }
}

#[tokio::test]
async fn five_signed_preparations_stop_before_register_and_manual_restart_gets_a_new_budget() {
    timeout(Duration::from_secs(5 * 32 + 10), async {
        let (mut p, listener) = Preparation::new().await;
        p.account.start().await.unwrap();
        for n in 1..=5 {
            Preparation::disconnect(&listener).await;
            let event = p.failure("CONNECTION_CLOSED", n == 5).await;
            if n < 5 {
                assert_eq!(event["signingRequired"], true);
                assert_eq!(event["signingFailures"], n);
                assert_eq!(event["signingFailureLimit"], 5);
                let base = 1000 << (n - 1);
                assert!((base..base + 500).contains(&event["retryAfterMs"].as_u64().unwrap()));
            } else {
                assert!(event.get("retryAfterMs").is_none());
                assert!(
                    p.account
                        .events
                        .recent_logs()
                        .iter()
                        .any(|log| log.summary.contains("已失败 5 次，本轮停止"))
                );
            }
            advance_clock(32).await;
        }
        assert!(
            timeout(Duration::from_millis(100), listener.accept())
                .await
                .is_err()
        );
        {
            let state = p.signer.state.lock().unwrap();
            assert_eq!(
                state
                    .calls
                    .iter()
                    .filter(|(path, _, _)| path == "/api/tong/v1/contexts")
                    .count(),
                5
            );
            assert_eq!(
                state
                    .calls
                    .iter()
                    .filter(|(_, action, _)| action["action"]["op"] == "close")
                    .count(),
                5
            );
        }
        p.account.start().await.unwrap();
        Preparation::disconnect(&listener).await;
        let retry = p.failure("CONNECTION_CLOSED", false).await;
        assert_eq!(retry["signingFailures"], 1);
        p.account.stop().await.unwrap();
        assert_eq!(p.account.status().await.code, "ACCOUNT_STOPPED");
    })
    .await
    .unwrap();
}

#[tokio::test]
async fn signer_unavailable_stops_after_five_failures_without_losing_the_reason() {
    // 能力查询失败缓存使用真实时钟，按实际退避观察每次请求。
    timeout(Duration::from_secs(30), async {
        let (mut p, _listener) = Preparation::new().await;
        p.signer.state.lock().unwrap().unavailable = true;
        p.account.start().await.unwrap();
        for n in 1..=5 {
            p.failure("SIGNING_SERVER_DISCONNECTED", n == 5).await;
        }
        assert_eq!(
            p.account.endpoint.as_ref().unwrap().signing_traffic()["capabilities"]["sent"],
            5
        );
        p.account.stop().await.unwrap();
    })
    .await
    .unwrap();
}

#[tokio::test]
async fn qq_only_failures_keep_backing_off_without_more_signing_traffic_and_stop_promptly() {
    timeout(Duration::from_secs(8 * 32 + 65 + 10), async {
        let (mut p, listener) = Preparation::new().await;
        p.account.start().await.unwrap();
        Preparation::disconnect(&listener).await;
        p.failure("CONNECTION_CLOSED", false).await;
        drop(listener);
        let endpoint = p.account.endpoint.as_ref().unwrap().clone();
        let before = endpoint.signing_traffic();
        for _ in 0..8 {
            advance_clock(32).await;
            let event = p.failure("CONNECT_FAILED", false).await;
            assert_eq!(event["signingRequired"], false);
            assert_eq!(event["signingFailures"], 1);
            let traffic = endpoint.signing_traffic();
            assert_eq!(traffic["actions"], before["actions"]);
            assert_eq!(traffic["capabilities"], before["capabilities"]);
        }
        assert!(
            p.account
                .events
                .recent_logs()
                .iter()
                .any(|log| log.summary.contains("本次未请求签名服务"))
        );
        timeout(Duration::from_secs(1), p.account.stop())
            .await
            .unwrap()
            .unwrap();
        advance_clock(65).await;
        assert_eq!(p.account.status().await.code, "ACCOUNT_STOPPED");
    })
    .await
    .unwrap();
}
