//! 同一连接的接收流水线。所有 Future 都由账号任务轮询，不派生跨代消费者。
use super::{incoming_memory::*, *};
use crate::{
    core::{
        interactions::{Poke, Reaction},
        message::{FriendRequest, Message, Notification, recall::Recall},
    },
    messages,
};
use futures_util::{StreamExt, future::BoxFuture, stream::FuturesUnordered};
use std::collections::VecDeque;
use tokio::sync::OwnedSemaphorePermit;

// 只有测试会主动申请整份展开额度；它不能与持续持有额度的写锁用例同时运行。
#[cfg(test)]
pub(super) static TEST_DECODED_BUDGET: tokio::sync::RwLock<()> = tokio::sync::RwLock::const_new(());

const CAPACITY: usize = 64;
const STORE_BACKOFF: Duration = Duration::from_millis(150);
pub(super) const STORE_BUDGET: Duration = Duration::from_secs(11);
const DRAIN_STORE_BUDGET: Duration = Duration::from_secs(12);
type Admitted = (Message, OwnedSemaphorePermit);
type Outcome = Result<Option<serde_json::Value>>;
enum Stored {
    Message(Arc<Admitted>, Outcome),
    Membership(Result<group_join::Prepared>),
    Joined(group_join::Events),
    Events(Vec<Outcome>, serde_json::Value),
}

struct Commit<'a> {
    count: usize,
    task: BoxFuture<'a, Stored>,
}
impl<'a> Commit<'a> {
    fn one(task: impl Future<Output = Stored> + Send + 'a) -> Self {
        Self {
            count: 1,
            task: Box::pin(task),
        }
    }
}

pub(super) enum Event {
    Poke(Poke),
    Reaction(Reaction),
    Friend(FriendRequest),
    Group(Notification),
    Recall(Vec<Recall>),
}

// 所有阶段共用同一个有界窗口。只要占位还在，后面的同会话事件就不能越过它。
enum Job {
    Raw(Raw),
    Packing,
    Packed(Pending),
    Running(CancellationToken),
    Notice(Notification, Option<OwnedSemaphorePermit>),
    Event(Event, Option<OwnedSemaphorePermit>, serde_json::Value),
}
type Lookup<'a> = BoxFuture<'a, (Chat, Result<Admitted>)>;

pub(super) struct Inbox<'a> {
    account: &'a Account,
    store: &'a Store,
    owner: &'a str,
    generation: u64,
    draining: CancellationToken,
    drain_deadline: messages::DrainDeadline,
    lookups: CancellationToken,
    lookup_deadline: Option<Instant>,
    buffer: Option<Buffer>,
    uid: &'a str,
    joins: group_join::Pending<'a>,
    queue: VecDeque<(Chat, Job)>,
    packing: Option<BoxFuture<'static, Result<(Buffer, Pending)>>>,
    incoming: FuturesUnordered<Lookup<'a>>,
    storing: Option<Commit<'a>>,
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
            drain_deadline: Default::default(),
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
        self.queue.len() + self.joins.len() + self.storing.as_ref().map_or(0, |commit| commit.count)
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

    pub fn event(&mut self, event: Event, budget: Option<OwnedSemaphorePermit>, raw: &[u8]) {
        let chat = match &event {
            Event::Poke(p) if p.group => Chat::Group(p.peer),
            Event::Poke(p) => Chat::Private(Some(p.peer)),
            Event::Reaction(r) => Chat::Group(r.group),
            Event::Friend(r) => Chat::Private(r.source_uin),
            Event::Group(n) => Chat::Group(n.group),
            Event::Recall(items) => {
                // 同帧撤回已校验群号。私聊仅有 UID，沿用未知对端屏障，提交时再解析。
                let Some(first) = items.first() else { return };
                first.group.map_or(Chat::Private(None), Chat::Group)
            }
        };
        debug_assert!(!self.full());
        let detail = if raw.is_empty() {
            json!({})
        } else {
            core::message::push_diagnostics(raw)
        };
        self.queue
            .push_back((chat, Job::Event(event, budget, detail)));
        self.account.diagnostics.depth(self.len());
    }

    pub fn recall(&mut self, notices: Vec<Recall>, budget: Option<OwnedSemaphorePermit>) {
        self.event(Event::Recall(notices), budget, &[]);
    }

    fn current(&self) -> bool {
        Self::owns(self.account, self.owner, self.generation)
    }

    fn owns(account: &Account, owner: &str, generation: u64) -> bool {
        account.status.lock().unwrap().generation == generation
            && account.expected_uin.read().unwrap().as_deref() == Some(owner)
    }

    fn failed(&self, error: Error) {
        self.account.events.publish("message-status", json!({
            "state":"onebot-message-unavailable", "code":error.code, "generation":self.generation
        }));
    }

    fn publish_notice(&self, result: Outcome, detail: &serde_json::Value) {
        match result {
            Ok(Some(event)) => self.account.events.publish_onebot(self.owner, event),
            Ok(None) => {}
            Err(error) => {
                let mut detail = detail.clone();
                detail["state"] = "message-unsupported".into();
                detail["code"] = error.code.into();
                self.account.events.publish("message-status", detail);
            }
        }
    }

    // 在至多 64 个位置中选择会话队首，不为群号建立常驻队列或任务。
    fn ready_index(&self) -> Option<usize> {
        if self.storing.is_some() {
            return None;
        }
        self.queue.iter().enumerate().position(|(i, (chat, job))| {
            matches!(job, Job::Packed(_) | Job::Notice(..) | Job::Event(..))
                && !self
                    .queue
                    .iter()
                    .take(i)
                    .any(|(other, _)| chat.conflicts(*other))
                && !matches!(chat, Chat::Group(group) if self.joins.pending_for(*group))
        })
    }

    fn start_ready(&mut self, index: usize) {
        let (chat, job) = self.queue.remove(index).unwrap();
        if !self.current() {
            self.failed(Error {
                code: "SESSION_OWNER_MISMATCH",
            });
            return;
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
            Job::Notice(n, budget) => {
                let prepared = self.joins.prepare(n, budget, self.drain_deadline.clone());
                self.storing = Some(Commit::one(
                    async move { Stored::Membership(prepared.await) },
                ));
            }
            Job::Event(event, budget, detail) => {
                let (store, owner, uid) = (
                    self.store.clone(),
                    self.owner.to_owned(),
                    self.uid.to_owned(),
                );
                let deadline = self.drain_deadline.clone();
                self.storing = Some(Commit::one(async move {
                    let result = messages::run_inbox(deadline, store.root.clone(), move |root| {
                        let (_store, _budget) = (store, budget);
                        let uin = owner.parse().expect("已验证账号");
                        let single = match event {
                            Event::Poke(p) => messages::poke(root, uin, &uid, p),
                            Event::Reaction(r) => messages::reaction(root, uin, &uid, r),
                            Event::Friend(r) => messages::friend_request(root, uin, &uid, r),
                            Event::Group(n) => messages::notify(root, &owner, &uid, n),
                            // 每条撤回独立报告错误，不能因首条失败而跳过同帧其他撤回。
                            Event::Recall(items) => {
                                return Ok(items
                                    .into_iter()
                                    .map(|n| messages::recall(root, uin, &uid, n))
                                    .collect());
                            }
                        };
                        Ok(vec![single])
                    })
                    .await;
                    Stored::Events(result.unwrap_or_else(|e| vec![Err(e)]), detail)
                }));
            }
            _ => unreachable!(),
        }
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
        let ready = self.ready_index();
        // 只有满载且没有可提交的消息才降级；不延长已开始的等待期限。
        if self.full()
            && !self.incoming.is_empty()
            && self.storing.is_none()
            && ready.is_none()
            && !self.draining.is_cancelled()
        {
            self.lookup_deadline
                .get_or_insert_with(|| Instant::now() + Duration::from_millis(200));
        } else {
            self.lookup_deadline = None;
        }
        tokio::select! {
            // 持续到达的通知不能抢占已完成的普通消息和入群补查。
            Some(index) = std::future::ready(ready), if ready.is_some() => self.start_ready(index),
            Some((count, commit)) = self.joins.next_batch(&self.drain_deadline), if self.joins.len() != 0 && self.storing.is_none() => {
                if !self.current() {
                    self.failed(Error { code: "SESSION_OWNER_MISMATCH" });
                } else if count != 0 {
                    self.storing = Some(Commit { count, task: Box::pin(async move { Stored::Joined(commit.await) }) });
                }
            },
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
                    self.storing = Some(self.commit((message, permit)));
                }
            }
            stored = async { self.storing.as_mut().unwrap().task.as_mut().await }, if self.storing.is_some() => {
                self.storing = None;
                if !self.current() {
                    self.failed(Error { code: "SESSION_OWNER_MISMATCH" });
                } else {
                    match stored {
                        Stored::Message(admitted, result) => {
                            self.account.publish_received(self.owner, self.generation, &admitted.0, result, seen).await;
                        }
                        Stored::Membership(prepared) => {
                            let event = prepared.and_then(|prepared| {
                                // 读取映射时可能已退群或断开，不能再发旧连接的补查。
                                if let group_join::Prepared::Missing(n, _) = &prepared
                                    && (self.draining.is_cancelled() || self.queue.iter().any(|(_, job)| {
                                        matches!(job, Job::Notice(left, _) if left.kind == "group_decrease" && left.group == n.group && left.member == n.member)
                                    })) {
                                    return Ok(None);
                                }
                                self.joins.accept(prepared)
                            });
                            self.publish_notice(event, &json!({}));
                        }
                        Stored::Joined(events) => self.joins.publish(events),
                        Stored::Events(events, detail) => {
                            for result in events { self.publish_notice(result, &detail); }
                        }
                    }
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
        // 同一代普通消息、通知和已在提交的批次共用排空期限，不重置单条预算。
        self.drain_deadline
            .get_or_init(|| Instant::now() + DRAIN_STORE_BUDGET);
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

    fn commit(&self, admitted: Admitted) -> Commit<'a> {
        use messages::ReceiveError;
        let (account, store, owner, generation) =
            (self.account, self.store, self.owner, self.generation);
        let mut deadline = Instant::now() + STORE_BUDGET;
        if let Some(&drain) = self.drain_deadline.get() {
            deadline = deadline.min(drain);
        }
        Commit::one(async move {
            // 重试留在同一提交位置，不重新补查发送者，也不让后续消息、通知或撤回越过。
            let admitted = Arc::new(admitted);
            let attempt = |retry: bool| {
                let held = admitted.clone();
                let store = store.clone();
                let owner = owner.to_owned();
                messages::run(store.root.clone(), move |root| {
                    // 强制中止后阻塞任务仍持有目录锁和内存许可，但没有发布能力。
                    let _held_store = store;
                    let wait = deadline.saturating_duration_since(Instant::now());
                    // 等数据库名额也会消耗预算。到期后只允许首次无等待尝试。
                    if retry && wait.is_zero() {
                        return Ok(Err(ReceiveError::Busy));
                    }
                    Ok(messages::receive_with_timeout(root, &owner, &held.0, wait))
                })
            };
            let mut result = attempt(false)
                .await
                .unwrap_or_else(|e| Err(ReceiveError::Unknown(e)));
            let mut retried = false;
            if matches!(result, Err(ReceiveError::Busy))
                && Instant::now() + STORE_BACKOFF < deadline
            {
                // 首次阻塞工作已经结束，退避期间不占用全局数据库名额。
                tokio::time::sleep(STORE_BACKOFF).await;
                if Instant::now() < deadline && Self::owns(account, owner, generation) {
                    account.diagnostics.store_retry();
                    retried = true;
                    result = attempt(true)
                        .await
                        .unwrap_or_else(|e| Err(ReceiveError::Unknown(e)));
                }
            }
            account.diagnostics.store_result(&result, retried);
            Stored::Message(admitted, result.map_err(ReceiveError::into_error))
        })
    }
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
    async fn cancelled_inbox_keeps_notice_budget_and_store_until_sqlite_exits() {
        let tmp = tempfile::tempdir().unwrap();
        let root = tmp.path().join(".private/owner");
        let account = Account::new(root.clone(), Events::new(), false);
        *account.expected_uin.write().unwrap() = Some(OWNER.into());
        let events = account.events.onebot_events(OWNER);
        let store = Store::acquire(&root).unwrap();
        let mut inbox = Inbox::new(&account, &store, OWNER, "u_self", 0);
        let mut seen = RecentIds::default();
        let db = rusqlite::Connection::open(root.join("messages.sqlite")).unwrap();
        db.execute_batch("BEGIN IMMEDIATE").unwrap();
        let budget = Arc::new(tokio::sync::Semaphore::new(CAPACITY));
        for seq in 0..CAPACITY {
            let raw = group_sender_tests::group_poke(seq as u64 + 1, 123456);
            let Some(core::interactions::Notice::Poke(p)) =
                core::interactions::decode(&raw, 12345678).unwrap()
            else {
                panic!("模拟戳一戳解码失败")
            };
            inbox.event(
                Event::Poke(p),
                Some(budget.clone().try_acquire_owned().unwrap()),
                &raw,
            );
        }
        assert!(inbox.full());
        assert_eq!(budget.available_permits(), 0);
        timeout(Duration::from_secs(2), async {
            while account._database.running_jobs() == 0 {
                tokio::select! {
                    _ = inbox.advance(&mut seen) => {},
                    _ = tokio::task::yield_now() => {},
                }
            }
        })
        .await
        .unwrap();
        assert_eq!(inbox.len(), CAPACITY);
        assert_eq!(budget.available_permits(), 0);
        drop(inbox);
        drop(store);
        assert_eq!(budget.available_permits(), CAPACITY - 1);
        assert_eq!(
            Store::acquire(&root).err().unwrap().code,
            "SESSION_STORE_BUSY"
        );
        db.execute_batch("ROLLBACK").unwrap();
        timeout(Duration::from_secs(2), async {
            while account._database.running_jobs() != 0 {
                tokio::task::yield_now().await;
            }
        })
        .await
        .unwrap();
        assert_eq!(budget.available_permits(), CAPACITY);
        assert!(events.is_empty(), "阻塞任务不能发布旧连接的通知");
        Store::acquire(&root).unwrap();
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
