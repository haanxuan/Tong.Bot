use super::*;
use tokio::sync::{Semaphore, SemaphorePermit};

// 首次上线不占重连名额。只有重新拨号至首个已验证心跳这一段需要限流。
static HANDSHAKES: Semaphore = Semaphore::const_new(8);
pub(super) const MAX_RETRIES: u32 = 10;
const STABLE: Duration = Duration::from_secs(30);

#[derive(Default)]
pub(super) struct Retries {
    attempt: u32,
    verified: Option<Instant>,
}

impl Retries {
    pub(super) async fn slot(
        &self,
        cancel: &CancellationToken,
    ) -> Result<Option<SemaphorePermit<'static>>> {
        if self.attempt == 0 {
            return Ok(None);
        }
        tokio::select! {
            biased;
            _ = cancel.cancelled() => Err(Error { code: "ABORTED" }),
            slot = HANDSHAKES.acquire() => Ok(Some(slot.expect("重连限流器不会关闭"))),
        }
    }

    pub(super) fn verified(&mut self) {
        self.verified.get_or_insert_with(Instant::now);
    }

    pub(super) fn disconnected(&mut self) {
        // 用单调时钟，从首个已验证心跳开始计时；排空和释放资源不算在线时间。
        if self
            .verified
            .take()
            .is_some_and(|at| at.elapsed() >= STABLE)
        {
            self.attempt = 0;
        }
    }

    pub(super) fn next(&mut self, code: &str) -> Option<(u32, Duration)> {
        if self.attempt >= MAX_RETRIES
            || !matches!(
                code,
                "CONNECTION_CLOSED"
                    | "CONNECT_FAILED"
                    | "CONNECT_TIMEOUT"
                    | "FRAME_TIMEOUT"
                    | "REQUEST_TIMEOUT"
                    | "WRITE_FAILED"
                    | "PUSH_BACKPRESSURE"
                    | "MESSAGE_ACK_LIMIT"
            )
        {
            return None;
        }
        // 保留初始 1、2、4 秒，之后指数增长；即使到达上限仍在 48～60 秒间错峰。
        let base = (1u64 << self.attempt).min(48);
        let delay = Duration::from_secs(base) + crate::remote::jitter(base * 250);
        self.attempt += 1;
        Some((self.attempt, delay))
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[tokio::test(start_paused = true)]
    async fn stable_connections_reset_but_flapping_and_failed_dials_exhaust_the_budget() {
        let mut retries = Retries::default();
        for _ in 0..MAX_RETRIES + 2 {
            retries.verified();
            tokio::time::advance(STABLE).await;
            retries.verified();
            retries.disconnected();
            assert_eq!(retries.next("CONNECTION_CLOSED").unwrap().0, 1);
        }
        for flap in [true, false] {
            let mut retries = Retries::default();
            for n in 1..=MAX_RETRIES {
                if flap {
                    retries.verified();
                }
                tokio::time::advance(STABLE - Duration::from_secs(1)).await;
                retries.disconnected();
                let (attempt, delay) = retries.next("CONNECT_FAILED").unwrap();
                assert_eq!(attempt, n);
                let base = Duration::from_secs((1 << (n - 1)).min(48));
                assert!((base..base + base / 4).contains(&delay));
                assert!(delay <= Duration::from_secs(60));
                tokio::time::advance(delay).await;
            }
            assert!(retries.next("CONNECTION_CLOSED").is_none());
        }
    }

    #[test]
    fn only_network_or_transient_overload_can_retry() {
        for code in [
            "ACCOUNT_KICKED",
            "SAVED_TICKETS_REJECTED",
            "REGISTER_REJECTED",
            "SSO_AUTHENTICATION_MISMATCH",
            "SIGNING_ACCOUNT_REVOKED",
            "ABORTED",
            "FRAME_SIZE_LIMIT",
        ] {
            assert!(Retries::default().next(code).is_none(), "{code}");
        }
        for code in [
            "FRAME_TIMEOUT",
            "WRITE_FAILED",
            "PUSH_BACKPRESSURE",
            "MESSAGE_ACK_LIMIT",
        ] {
            assert!(Retries::default().next(code).is_some(), "{code}");
        }
    }

    #[tokio::test]
    async fn simultaneous_accounts_share_cancellable_handshake_slots() {
        let cancel = CancellationToken::new();
        let mut slots = Vec::new();
        let mut delays = std::collections::HashSet::new();
        for _ in 0..8 {
            let mut retries = Retries::default();
            delays.insert(retries.next("CONNECTION_CLOSED").unwrap().1);
            slots.push(retries.slot(&cancel).await.unwrap().unwrap());
        }
        assert!(delays.len() > 1);
        let mut ninth = Retries::default();
        ninth.next("CONNECTION_CLOSED");
        let waiting = ninth.slot(&cancel);
        tokio::pin!(waiting);
        assert!(futures_util::poll!(&mut waiting).is_pending());
        cancel.cancel();
        assert_eq!(waiting.await.unwrap_err().code, "ABORTED");
        drop(slots);
    }
}
