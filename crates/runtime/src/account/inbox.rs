//! 同一连接的接收流水线。所有 Future 都由账号任务轮询，不派生跨代消费者。
use super::{incoming_memory::*, *};
use crate::core::message::Message;
use futures_util::{StreamExt, future::BoxFuture, stream::FuturesOrdered};
use std::collections::VecDeque;
use tokio::sync::OwnedSemaphorePermit;

const CAPACITY: usize = 64;
type Admitted = (Message, OwnedSemaphorePermit);
type Stored = (
    Arc<Message>,
    Result<Option<serde_json::Value>>,
    Arc<OwnedSemaphorePermit>,
);

pub(super) struct Inbox<'a> {
    account: &'a Account,
    store: &'a Store,
    owner: &'a str,
    generation: u64,
    draining: CancellationToken,
    lookups: CancellationToken,
    lookup_deadline: Option<Instant>,
    buffer: Option<Buffer>,
    raw_queue: VecDeque<Raw>,
    packing: Option<BoxFuture<'static, Result<(Buffer, Pending)>>>,
    queued: VecDeque<Pending>,
    admitting: Option<BoxFuture<'static, Result<Admitted>>>,
    incoming: FuturesOrdered<BoxFuture<'a, Admitted>>,
    storing: Option<BoxFuture<'static, Stored>>,
}

impl<'a> Inbox<'a> {
    pub fn new(account: &'a Account, store: &'a Store, owner: &'a str, generation: u64) -> Self {
        Self {
            account,
            store,
            owner,
            generation,
            draining: CancellationToken::new(),
            lookups: CancellationToken::new(),
            lookup_deadline: None,
            buffer: Some(Buffer::default()),
            raw_queue: VecDeque::new(),
            packing: None,
            queued: VecDeque::new(),
            admitting: None,
            incoming: FuturesOrdered::new(),
            storing: None,
        }
    }

    pub fn len(&self) -> usize {
        self.raw_queue.len()
            + self.queued.len()
            + self.incoming.len()
            + usize::from(self.packing.is_some())
            + usize::from(self.admitting.is_some())
            + usize::from(self.storing.is_some())
    }

    pub fn full(&self) -> bool {
        self.len() >= CAPACITY
    }

    pub fn push(&mut self, raw: Raw) {
        debug_assert!(!self.full());
        self.raw_queue.push_back(raw);
    }

    fn current(&self) -> bool {
        self.account.status.lock().unwrap().generation == self.generation
            && self.account.expected_uin.read().unwrap().as_deref() == Some(self.owner)
    }

    fn failed(&self, error: Error) {
        self.account.events.publish("message-status", json!({
            "state":"onebot-message-unavailable", "code":error.code, "generation":self.generation
        }));
    }

    // 每步仅转交所有权。外层 select 取消等待时，任务和消息仍在字段中。
    pub async fn advance(&mut self, seen: &mut RecentIds) {
        if self.packing.is_none()
            && let Some(raw) = self.raw_queue.pop_front()
        {
            let buffer = self.buffer.take().unwrap_or_default();
            self.packing = Some(Box::pin(buffer.enqueue(
                raw,
                self.store.clone(),
                self.draining.clone(),
            )));
        }
        // 只让队头申请解码预算，避免后面的消息耗尽队头所需的额度。
        if self.admitting.is_none()
            && let Some(message) = self.queued.pop_front()
        {
            self.admitting = Some(Box::pin(message.admit()));
        }
        // 只有满载且队头正在等名单才降级；不延长已开始的等待期限。
        if self.full()
            && !self.incoming.is_empty()
            && self.storing.is_none()
            && !self.draining.is_cancelled()
        {
            self.lookup_deadline
                .get_or_insert_with(|| Instant::now() + Duration::from_millis(200));
        } else {
            self.lookup_deadline = None;
        }
        tokio::select! {
            _ = async { tokio::time::sleep_until(self.lookup_deadline.unwrap()).await }, if self.lookup_deadline.is_some() => {
                self.lookups.cancel();
                self.lookups = CancellationToken::new();
                self.lookup_deadline = None;
                tracing::warn!(operation="message-enrichment", code="MESSAGE_LOOKUP_BACKPRESSURE",
                    generation=self.generation, pending=self.incoming.len());
            }
            packed = async { self.packing.as_mut().unwrap().await }, if self.packing.is_some() => {
                self.packing = None;
                match packed {
                    Ok((buffer, message)) => {
                        self.buffer = Some(buffer);
                        self.queued.push_back(message);
                    }
                    Err(error) => self.failed(error),
                }
            }
            admitted = async { self.admitting.as_mut().unwrap().await }, if self.admitting.is_some() => {
                self.admitting = None;
                match admitted {
                    Ok((mut message, permit)) => {
                        let (account, owner, drain) = (self.account, self.owner, self.lookups.clone());
                        self.incoming.push_back(Box::pin(async move {
                            // 查询只借用消息。断线时丢弃查询，绝不借下一代的名单补权限。
                            tokio::select! {
                                biased;
                                _ = drain.cancelled() => {},
                                _ = account.enrich_sender(&mut message, owner) => {},
                            }
                            (message, permit)
                        }));
                    }
                    Err(error) => self.failed(error),
                }
            }
            Some((message, permit)) = self.incoming.next(), if !self.incoming.is_empty() && self.storing.is_none() => {
                self.lookup_deadline = None;
                if !self.current() {
                    self.failed(Error { code: "SESSION_OWNER_MISMATCH" });
                } else if !seen.contains(&message.event_id, Instant::now()) {
                    self.storing = Some(Box::pin(commit(self.store.clone(), self.owner.to_owned(), message, permit)));
                }
            }
            (message, stored, _permit) = async { self.storing.as_mut().unwrap().await }, if self.storing.is_some() => {
                self.storing = None;
                if self.current() {
                    self.account.publish_received(self.owner, self.generation, &message, stored, seen).await;
                } else {
                    self.failed(Error { code: "SESSION_OWNER_MISMATCH" });
                }
            }
        }
    }

    pub async fn drain(
        &mut self,
        pending: Vec<crate::transport::Push>,
        seen: &mut RecentIds,
    ) -> Result<()> {
        self.draining.cancel();
        self.lookups.cancel();
        let mut terminal = Ok(());
        // 仅接收已验证连接中的普通消息。旧连接的控制推送、名单变更、ACK 不重放。
        for push in pending {
            let p = push.response;
            if let Err(error) = sso::require_d2(&p, self.owner) {
                terminal = Err(error);
                break;
            }
            if crate::transport::is_kick(&p.command) {
                terminal = Err(Error {
                    code: "ACCOUNT_KICKED",
                });
                break;
            }
            if p.command != sso::PUSH {
                continue;
            }
            let raw = match core::message::envelope(&p.body) {
                Ok((_, Some(raw))) => raw,
                Ok(_) => continue,
                Err(error) => {
                    self.failed(error);
                    continue;
                }
            };
            match core::message::decode(&raw) {
                Ok(message) => {
                    let raw = Raw::new(raw, &message).with_budget(push.budget);
                    drop(message);
                    while self.full() {
                        self.advance(seen).await;
                    }
                    self.push(raw);
                }
                Err(error) if error.code == "MESSAGE_TYPE_UNSUPPORTED" => {}
                Err(error) => self.failed(error),
            }
        }
        while self.len() != 0 {
            self.advance(seen).await;
        }
        terminal
    }
}

async fn commit(
    store: Store,
    owner: String,
    message: Message,
    permit: OwnedSemaphorePermit,
) -> Stored {
    let permit = Arc::new(permit);
    let held_permit = permit.clone();
    let message = Arc::new(message);
    let copy = message.clone();
    let stored = crate::messages::run(store.root.clone(), move |root| {
        // 强制中止也不能提前归还目录锁和内存预算；阻塞任务不持有发布能力。
        let _held_store = store;
        let _held_permit = held_permit;
        crate::messages::receive(root, &owner, &copy)
    })
    .await;
    (message, stored, permit)
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::core::codec::{bytes as b, uint as u};

    const OWNER: &str = "12345678";

    fn private(sequence: u64) -> Raw {
        let raw = [
            b(1, [u(1, 23456789), u(5, 12345678)].concat()),
            b(
                2,
                [u(1, 166), u(4, sequence), u(5, sequence), u(6, 100)].concat(),
            ),
            b(3, b(1, b(2, b(1, b(1, "排空测试"))))),
        ]
        .concat();
        let message = core::message::decode(&raw).unwrap();
        Raw::new(raw, &message)
    }

    #[tokio::test]
    async fn disconnect_during_sqlite_write_waits_for_commit_then_drains_in_order() {
        let tmp = tempfile::tempdir().unwrap();
        let root = tmp.path().join(".private/owner");
        let account = Account::new(root.clone(), Events::new(), false);
        *account.expected_uin.write().unwrap() = Some(OWNER.into());
        let mut events = account.events.onebot_events(OWNER);
        let store = Store::acquire(&root).unwrap();
        let mut inbox = Inbox::new(&account, &store, OWNER, 0);
        let mut seen = RecentIds::default();
        inbox.push(private(1));
        while inbox.storing.is_none() {
            inbox.advance(&mut seen).await;
        }
        // 真实写锁让提交持续挂起。模拟外层断线分支胜出，原来的写入仍属于收件箱。
        let db = rusqlite::Connection::open(root.join("messages.sqlite")).unwrap();
        db.execute_batch("BEGIN IMMEDIATE").unwrap();
        assert!(
            timeout(Duration::from_millis(50), inbox.advance(&mut seen))
                .await
                .is_err()
        );
        inbox.push(private(1));
        inbox.push(private(2));
        {
            let draining = inbox.drain(Vec::new(), &mut seen);
            tokio::pin!(draining);
            assert!(
                timeout(Duration::from_millis(50), &mut draining)
                    .await
                    .is_err()
            );
            assert!(events.is_empty());
            db.execute_batch("ROLLBACK").unwrap();
            timeout(Duration::from_secs(3), draining)
                .await
                .unwrap()
                .unwrap();
        }
        assert_eq!(inbox.len(), 0);
        for sequence in 1..=2 {
            let event = events.try_recv().unwrap();
            assert_eq!(event["message_seq"], sequence);
            let id = event["message_id"].as_i64().unwrap();
            assert_eq!(
                crate::messages::get(&root, id).unwrap()["message_seq"],
                sequence
            );
        }
        // 即使进程内的近期 ID 不再存在，索引冲突也不重发事件。
        let mut fresh = Inbox::new(&account, &store, OWNER, 0);
        fresh.push(private(1));
        fresh
            .drain(vec![], &mut RecentIds::default())
            .await
            .unwrap();
        assert!(events.is_empty());
        assert_eq!(account.status().await.received_messages, 2);
    }

    #[tokio::test]
    async fn stale_generation_and_reassigned_owner_cannot_write_or_publish() {
        let tmp = tempfile::tempdir().unwrap();
        let root = tmp.path().join(".private/owner");
        let account = Account::new(root.clone(), Events::new(), false);
        account.status.lock().unwrap().generation = 2;
        *account.expected_uin.write().unwrap() = Some(OWNER.into());
        let store = Store::acquire(&root).unwrap();
        let events = account.events.onebot_events(OWNER);
        let other = account.events.onebot_events("98765432");
        for (generation, owner) in [(1, OWNER), (2, "98765432")] {
            let mut old = Inbox::new(&account, &store, owner, generation);
            old.push(private(1));
            old.drain(vec![], &mut RecentIds::default()).await.unwrap();
        }
        assert!(!root.join("messages.sqlite").exists());
        assert!(events.is_empty() && other.is_empty());
        assert_eq!(account.status().await.received_messages, 0);
        assert!(!account.status().await.received_this_generation);
    }
}
