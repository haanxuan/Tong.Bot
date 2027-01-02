//! 同一连接的接收流水线。所有 Future 都由账号任务轮询，不派生跨代消费者。
use super::{incoming_memory::*, *};
use crate::core::message::{Message, Notification, recall::Recall};
use futures_util::{StreamExt, future::BoxFuture, stream::FuturesUnordered};
use std::collections::VecDeque;
use tokio::sync::OwnedSemaphorePermit;

const CAPACITY: usize = 64;
type Admitted = (Message, OwnedSemaphorePermit);
type Stored = (
    Arc<Message>,
    Result<Option<serde_json::Value>>,
    Arc<OwnedSemaphorePermit>,
);

// 所有阶段共用同一个有界窗口。只要占位还在，后面的同会话事件就不能越过它。
enum Job {
    Raw(Raw),
    Packing,
    Packed(Pending),
    Running(CancellationToken),
    Notice(Notification, Option<OwnedSemaphorePermit>),
    Recall(Vec<Recall>, Option<OwnedSemaphorePermit>),
}
type Lookup<'a> = BoxFuture<'a, (Chat, Result<Admitted>)>;

pub(super) struct Inbox<'a> {
    account: &'a Account,
    store: &'a Store,
    owner: &'a str,
    generation: u64,
    draining: CancellationToken,
    lookups: CancellationToken,
    lookup_deadline: Option<Instant>,
    buffer: Option<Buffer>,
    uid: &'a str,
    joins: group_join::Pending<'a>,
    queue: VecDeque<(Chat, Job)>,
    packing: Option<BoxFuture<'static, Result<(Buffer, Pending)>>>,
    incoming: FuturesUnordered<Lookup<'a>>,
    storing: Option<BoxFuture<'static, Stored>>,
}

impl Drop for Inbox<'_> {
    fn drop(&mut self) {
        self.account.diagnostics.depth(0);
    }
}
impl<'a> Inbox<'a> {
    pub fn new(
        account: &'a Account,
        store: &'a Store,
        owner: &'a str,
        uid: &'a str,
        generation: u64,
    ) -> Self {
        Self {
            account,
            store,
            owner,
            generation,
            draining: CancellationToken::new(),
            lookups: CancellationToken::new(),
            lookup_deadline: None,
            buffer: Some(Buffer::default()),
            uid,
            joins: group_join::Pending::new(account, store, owner, uid),
            queue: VecDeque::new(),
            packing: None,
            incoming: FuturesUnordered::new(),
            storing: None,
        }
    }

    pub fn len(&self) -> usize {
        self.queue.len() + self.joins.len() + usize::from(self.storing.is_some())
    }

    pub fn full(&self) -> bool {
        self.len() >= CAPACITY
    }

    pub fn push(&mut self, raw: Raw) {
        debug_assert!(!self.full());
        self.queue.push_back((raw.chat, Job::Raw(raw)));
        self.account.diagnostics.depth(self.len());
    }

    pub fn notice(&mut self, n: Notification, budget: Option<OwnedSemaphorePermit>) {
        debug_assert!(!self.full());
        self.joins.cancel_departed(&n);
        let chat = Chat::Group(n.group);
        // 通知前的消息不能借用通知后的权限，尤其不能把新授予的权限倒推给旧消息。
        for (key, job) in &self.queue {
            if *key == chat
                && let Job::Running(cancel) = job
            {
                cancel.cancel();
            }
        }
        self.queue.push_back((chat, Job::Notice(n, budget)));
        self.account.diagnostics.depth(self.len());
    }

    pub fn recall(&mut self, notices: Vec<Recall>, budget: Option<OwnedSemaphorePermit>) {
        debug_assert!(!self.full());
        // 同一帧的撤回共享已校验的群号；私聊只有一条。
        let Some(first) = notices.first() else { return };
        let chat = if let Some(group) = first.group {
            Chat::Group(group)
        } else {
            let peer = if first.author == self.uid {
                first.recipient.as_deref()
            } else {
                Some(first.author.as_str())
            };
            Chat::Private(peer.and_then(|uid| {
                crate::messages::uin_for(&self.store.root, uid)
                    .ok()
                    .flatten()
            }))
        };
        self.queue.push_back((chat, Job::Recall(notices, budget)));
        self.account.diagnostics.depth(self.len());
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

    fn publish_notice(&self, result: Result<Option<serde_json::Value>>) {
        match result {
            Ok(Some(event)) => self.account.events.publish_onebot(self.owner, event),
            Ok(None) => {}
            Err(error) => self.account.events.publish(
                "message-status",
                json!({"state":"message-unsupported","code":error.code}),
            ),
        }
    }

    // 在至多 64 个位置中选择会话队首，不为群号建立常驻队列或任务。
    fn start_ready(&mut self) -> bool {
        let Some(index) = self.queue.iter().enumerate().position(|(i, (chat, job))| {
            matches!(job, Job::Packed(_) | Job::Notice(..) | Job::Recall(..))
                && !self
                    .queue
                    .iter()
                    .take(i)
                    .any(|(other, _)| chat.conflicts(*other))
                && !matches!(chat, Chat::Group(group) if self.joins.pending_for(*group))
        }) else {
            return false;
        };
        let (chat, job) = self.queue.remove(index).unwrap();
        if !self.current() {
            self.failed(Error {
                code: "SESSION_OWNER_MISMATCH",
            });
            return true;
        }
        match job {
            Job::Packed(pending) => {
                let cancel = self.lookups.child_token();
                if self
                    .queue
                    .iter()
                    .skip(index)
                    .any(|(key, job)| *key == chat && matches!(job, Job::Notice(..)))
                {
                    cancel.cancel();
                }
                self.queue
                    .insert(index, (chat, Job::Running(cancel.clone())));
                let (account, owner) = (self.account, self.owner);
                self.incoming.push(Box::pin(async move {
                    // 大消息可能独占全局展开预算，等名单时只保留压缩包或临时文件。
                    let sender = if let (Chat::Group(group), Some(user)) = (chat, pending.sender) {
                        tokio::select! {
                            biased;
                            _ = cancel.cancelled() => None,
                            info = account.group_sender(group, user) => info,
                        }
                    } else {
                        None
                    };
                    let mut result = pending.admit().await;
                    if let Ok((message, _)) = &mut result
                        && !cancel.is_cancelled()
                    {
                        if let Some(sender) = sender {
                            sender.apply(message);
                        } else if matches!(chat, Chat::Private(_)) {
                            tokio::select! {
                                biased;
                                _ = cancel.cancelled() => {},
                                _ = account.enrich_sender(message, owner) => {},
                            }
                        }
                    }
                    (chat, result)
                }));
            }
            Job::Notice(n, _budget) => {
                let result = if self.draining.is_cancelled() {
                    crate::messages::notify(&self.store.root, self.owner, self.uid, n)
                } else {
                    self.joins.handle(n)
                };
                self.publish_notice(result);
            }
            Job::Recall(notices, _budget) => {
                let owner = self.owner.parse().expect("已验证账号");
                for n in notices {
                    self.publish_notice(crate::messages::recall(
                        &self.store.root,
                        owner,
                        self.uid,
                        n,
                    ));
                }
            }
            _ => unreachable!(),
        }
        true
    }

    // 每步仅转交所有权。外层 select 取消等待时，任务和消息仍在字段中。
    pub async fn advance(&mut self, seen: &mut RecentIds) {
        if self.packing.is_none()
            && let Some((_, job)) = self
                .queue
                .iter_mut()
                .find(|(_, job)| matches!(job, Job::Raw(_)))
        {
            let Job::Raw(raw) = std::mem::replace(job, Job::Packing) else {
                unreachable!()
            };
            let buffer = self.buffer.take().unwrap_or_default();
            self.packing = Some(Box::pin(buffer.enqueue(
                raw,
                self.store.clone(),
                self.draining.clone(),
            )));
        }
        // 提交和发布是同一个串行出口。写库期间也不让撤回先查索引。
        if self.storing.is_none() && self.start_ready() {
            self.account.diagnostics.depth(self.len());
            return;
        }
        // 只有满载且没有可提交的消息才降级；不延长已开始的等待期限。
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
            Some(()) = self.joins.finish_next(), if self.joins.len() != 0 => {},
            _ = async { tokio::time::sleep_until(self.lookup_deadline.unwrap()).await }, if self.lookup_deadline.is_some() => {
                self.account.diagnostics.pressure_timeout();
                self.lookups.cancel();
                self.lookups = CancellationToken::new();
                self.lookup_deadline = None;
                tracing::warn!(operation="message-enrichment", code="MESSAGE_LOOKUP_BACKPRESSURE",
                    generation=self.generation, pending=self.incoming.len());
            }
            packed = async { self.packing.as_mut().unwrap().await }, if self.packing.is_some() => {
                self.packing = None;
                let i = self.queue.iter().position(|(_, job)| matches!(job, Job::Packing)).unwrap();
                match packed {
                    Ok((buffer, message)) => {
                        self.buffer = Some(buffer);
                        self.queue[i].1 = Job::Packed(message);
                    }
                    Err(error) => { self.queue.remove(i); self.failed(error); },
                }
            }
            Some((chat, result)) = self.incoming.next(), if !self.incoming.is_empty() && self.storing.is_none() => {
                let i = self.queue.iter().position(|(key, job)| *key == chat && matches!(job, Job::Running(_))).unwrap();
                self.queue.remove(i);
                let (message, permit) = match result {
                    Ok(admitted) => admitted,
                    Err(error) => { self.failed(error); self.account.diagnostics.depth(self.len()); return; }
                };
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
        self.account.diagnostics.depth(self.len());
    }

    pub(super) fn terminal_code(&self, push: &crate::transport::Push) -> Option<&'static str> {
        let p = &push.response;
        if let Err(error) = sso::require_d2(p, self.owner) {
            return Some(error.code);
        }
        crate::transport::is_kick(&p.command).then_some("ACCOUNT_KICKED")
    }

    pub async fn drain(
        &mut self,
        pending: Vec<crate::transport::Push>,
        seen: &mut RecentIds,
    ) -> Result<()> {
        self.draining.cancel();
        self.lookups.cancel();
        // 已断线，不能再等旧连接的 UID 补查，也不能把它转移到新连接。
        self.joins = group_join::Pending::new(self.account, self.store, self.owner, self.uid);
        self.account.diagnostics.depth(self.len());
        let mut terminal = Ok(());
        // 仅接收已验证连接中的普通消息。旧连接的控制推送、名单变更、ACK 不重放。
        for push in pending {
            if let Some(code) = self.terminal_code(&push) {
                terminal = Err(Error { code });
                break;
            }
            let p = push.response;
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
                    let raw = Raw::new(raw, &message, self.owner).with_budget(push.budget);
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
        Raw::new(raw, &message, OWNER)
    }

    #[tokio::test]
    async fn disconnect_during_sqlite_write_waits_for_commit_then_drains_in_order() {
        let tmp = tempfile::tempdir().unwrap();
        let root = tmp.path().join(".private/owner");
        let account = Account::new(root.clone(), Events::new(), false);
        *account.expected_uin.write().unwrap() = Some(OWNER.into());
        let mut events = account.events.onebot_events(OWNER);
        let store = Store::acquire(&root).unwrap();
        let mut inbox = Inbox::new(&account, &store, OWNER, "u_self", 0);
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
        let metrics = account.diagnostics(&account.status().await);
        assert_eq!(metrics["queueDepth"], 0);
        assert_eq!(metrics["queuePeak"], 3);
        assert_eq!(metrics["receivedMessages"], 2);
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
        let mut fresh = Inbox::new(&account, &store, OWNER, "u_self", 0);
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
            let mut old = Inbox::new(&account, &store, owner, "u_self", generation);
            old.push(private(1));
            old.drain(vec![], &mut RecentIds::default()).await.unwrap();
        }
        assert!(!root.join("messages.sqlite").exists());
        assert!(events.is_empty() && other.is_empty());
        assert_eq!(account.status().await.received_messages, 0);
        assert!(!account.status().await.received_this_generation);
    }
}

#[cfg(test)]
#[path = "inbox_tests.rs"]
mod workloads;
