use super::{Delivery, Duration, Instant, RequestError};
use futures_util::{StreamExt, future::BoxFuture, stream::FuturesUnordered};

const LIMIT: usize = 32;
const STALL: Duration = Duration::from_secs(2);
type Written = Result<u32, RequestError>;

// 确认只属于收到推送的那条连接。排空消息时不会重复写入旧 ACK。
#[derive(Default)]
pub(super) struct Window<'a> {
    writes: FuturesUnordered<BoxFuture<'a, Written>>,
    deadline: Option<Instant>,
}

impl<'a> Window<'a> {
    pub fn full(&self) -> bool {
        self.writes.len() == LIMIT
    }

    pub fn push(
        &mut self,
        sequence: u32,
        write: impl Future<Output = Result<(), RequestError>> + Send + 'a,
    ) {
        debug_assert!(!self.full());
        self.writes
            .push(Box::pin(async move { write.await.map(|()| sequence) }));
        if self.full() {
            self.deadline = Some(Instant::now() + STALL);
        }
    }

    pub async fn next(&mut self) -> Option<Written> {
        // 超时从窗口填满起算，不能因外层 select 处理了别的事件而延长。
        let written = if let Some(deadline) = self.deadline {
            match tokio::time::timeout_at(deadline, self.writes.next()).await {
                Ok(result) => result,
                Err(_) => {
                    return Some(Err(RequestError {
                        code: "MESSAGE_ACK_LIMIT",
                        delivery: Delivery::Unknown,
                    }));
                }
            }
        } else {
            self.writes.next().await
        };
        self.deadline = None;
        written
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[tokio::test(start_paused = true)]
    async fn full_window_resumes_on_progress_and_times_out_only_after_stalling() {
        let mut window = Window::default();
        for seq in 1..LIMIT {
            window.push(seq as u32, std::future::pending());
        }
        let (release, wait) = tokio::sync::oneshot::channel();
        window.push(100, async {
            wait.await.unwrap();
            Ok(())
        });
        assert!(window.full());
        tokio::time::advance(STALL / 2).await;
        release.send(()).unwrap();
        assert_eq!(window.next().await.unwrap().unwrap(), 100);
        assert!(!window.full());
        window.push(101, std::future::pending());
        let start = Instant::now();
        tokio::time::advance(STALL / 2).await;
        assert!(futures_util::poll!(Box::pin(window.next())).is_pending());
        assert_eq!(
            window.next().await.unwrap().unwrap_err().code,
            "MESSAGE_ACK_LIMIT"
        );
        assert_eq!(start.elapsed(), STALL);
    }
}
