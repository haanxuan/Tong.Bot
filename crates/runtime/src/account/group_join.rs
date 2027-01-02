//! 入群成员只带 UID 时，在当前连接内补查 QQ 号，不在收包分支等待业务请求。
use super::{Account, Store, inbox::STORE_BUDGET};
use crate::{
    core::{Error, Result, contacts, message::Notification},
    messages,
};
use futures_util::{
    FutureExt, StreamExt,
    future::{AbortHandle, Abortable, BoxFuture, abortable},
    stream::FuturesUnordered,
};
use serde_json::{Value, json};
use std::{collections::HashMap, sync::Arc, time::Duration};
use tokio::{
    sync::{OwnedSemaphorePermit, Semaphore},
    time::{Instant, timeout},
};

const MAX_PENDING: usize = 64;
const MAX_QUERIES: usize = 4;
const QUEUE_TIMEOUT: Duration = Duration::from_secs(12);
const REQUEST_TIMEOUT: Duration = Duration::from_secs(3);

type Budget = Option<OwnedSemaphorePermit>;
type Member = (Notification, Budget);
struct Batch {
    notices: Vec<Member>,
    cancel: AbortHandle,
}

pub(super) enum Prepared {
    Done(Option<Value>),
    Missing(Notification, Budget),
}

type Lookup<'a> = Abortable<BoxFuture<'a, (String, Result<Option<u32>>)>>;
pub(super) type Events = Vec<Result<Option<Value>>>;
pub(super) type Commit = BoxFuture<'static, Events>;

pub(super) struct Pending<'a> {
    account: &'a Account,
    store: &'a Store,
    owner: &'a str,
    own_uid: &'a str,
    waiting: HashMap<String, Batch>,
    lookups: FuturesUnordered<Lookup<'a>>,
    slots: Arc<Semaphore>,
}

impl<'a> Pending<'a> {
    pub(super) fn new(
        account: &'a Account,
        store: &'a Store,
        owner: &'a str,
        own_uid: &'a str,
    ) -> Self {
        Self {
            account,
            store,
            owner,
            own_uid,
            waiting: HashMap::new(),
            lookups: FuturesUnordered::new(),
            slots: Arc::new(Semaphore::new(MAX_QUERIES)),
        }
    }

    pub(super) fn len(&self) -> usize {
        // 每个查询占一格（包括刚取消、尚未回收的查询），跨群通知另计。
        let extra = self.waiting.values().map(|batch| batch.notices.len() - 1);
        self.lookups.len() + extra.sum::<usize>()
    }

    pub(super) fn pending_for(&self, group: u32) -> bool {
        self.waiting
            .values()
            .any(|batch| batch.notices.iter().any(|(n, _)| n.group == group))
    }

    pub(super) fn cancel_departed(&mut self, n: &Notification) {
        if n.kind == "group_decrease"
            && let Some(batch) = self.waiting.get_mut(&n.member)
        {
            batch.notices.retain(|(join, _)| join.group != n.group);
            if batch.notices.is_empty() {
                batch.cancel.abort();
                self.waiting.remove(&n.member);
            }
        }
    }

    // 仅在本地查不到成员时才转交补查；排空旧连接时不再发起请求。
    pub(super) fn prepare(
        &self,
        n: Notification,
        budget: Budget,
        deadline: messages::DrainDeadline,
    ) -> BoxFuture<'static, Result<Prepared>> {
        let (store, owner, own_uid) = (
            self.store.clone(),
            self.owner.to_owned(),
            self.own_uid.to_owned(),
        );
        let draining = deadline.get().is_some();
        let end = Instant::now() + STORE_BUDGET;
        async move {
            let mut member = Some((n, budget));
            messages::MemberStore::before_write(&store, &deadline, end, move |db| {
                let (n, _) = member.as_ref().unwrap();
                if !draining
                    && n.kind == "group_increase"
                    && n.member != own_uid
                    && db.uin_for(&n.member)?.is_none()
                {
                    let (n, budget) = member.take().unwrap();
                    return Ok(Prepared::Missing(n, budget));
                }
                db.notify(&owner, &own_uid, n).map(Prepared::Done)
            })
            .await
        }
        .boxed()
    }

    pub(super) fn accept(&mut self, prepared: Prepared) -> Result<Option<Value>> {
        let (n, budget) = match prepared {
            Prepared::Done(event) => return Ok(event),
            Prepared::Missing(n, budget) => (n, budget),
        };
        if self.waiting.get(&n.member).is_some_and(|batch| {
            batch
                .notices
                .iter()
                .any(|(join, _)| join.identity == n.identity)
        }) {
            return Ok(None);
        }

        // 补查单独限流，突发入群不能堵住后续收包、退群通知和 ACK。
        if self.len() >= MAX_PENDING {
            return Err(Error {
                code: "GROUP_JOIN_QUEUE_FULL",
            });
        }
        if let Some(batch) = self.waiting.get_mut(&n.member) {
            batch.notices.push((n, budget));
            return Ok(None);
        }
        let uid = n.member.clone();
        let (account, store, slots) = (self.account, self.store, self.slots.clone());
        let (lookup, cancel) = abortable(
            async move {
                let result = resolve(account, store, &slots, &uid).await;
                (uid, result)
            }
            .boxed(),
        );
        self.waiting.insert(
            n.member.clone(),
            Batch {
                notices: vec![(n, budget)],
                cancel,
            },
        );
        self.lookups.push(lookup);
        Ok(None)
    }

    // 只在这里移交批次，不在可被外层 select 取消的等待中提交或发布。
    pub(super) async fn next_batch(
        &mut self,
        deadline: &messages::DrainDeadline,
    ) -> Option<(usize, Commit)> {
        let Ok((uid, resolved)) = self.lookups.next().await? else {
            // 取消后可能已有同一 UID 的新入群，不能移除新批次。
            return Some((0, Box::pin(async { Vec::new() })));
        };
        let batch = self.waiting.remove(&uid)?;
        let count = batch.notices.len();
        let (store, owner, own_uid) = (
            self.store.clone(),
            self.owner.to_owned(),
            self.own_uid.to_owned(),
        );
        let deadline = deadline.clone();
        // 身份落库和整批通知只分一份等待预算，重试不回到网络补查阶段。
        let end = Instant::now() + STORE_BUDGET;
        let commit = async move {
            let identity = match resolved {
                Err(error) => Err(error),
                Ok(None) => Ok(()),
                Ok(Some(uin)) => {
                    messages::MemberStore::before_write(&store, &deadline, end, move |db| {
                        db.remember_identity(&uid, uin)
                    })
                    .await
                }
            };
            if let Err(error) = identity {
                return vec![Err(error); count];
            }
            // 重试只针对当前一项，既不重写身份，也不重做已完成的通知。
            let mut events = Vec::with_capacity(count);
            for member in batch.notices {
                let (owner, own_uid) = (owner.clone(), own_uid.clone());
                let result =
                    messages::MemberStore::before_write(&store, &deadline, end, move |db| {
                        let (n, _budget) = &member;
                        db.notify(&owner, &own_uid, n)
                    })
                    .await;
                events.push(result);
            }
            events
        };
        Some((count, commit.boxed()))
    }

    pub(super) fn publish(&self, events: Events) {
        for event in events {
            match event {
                Ok(Some(event)) => self.account.events.publish_onebot(self.owner, event),
                Ok(None) => {}
                Err(error) => self.account.events.publish(
                    "message-status",
                    json!({"state":"message-unsupported","messageType":33,"code":error.code}),
                ),
            }
        }
    }
}

async fn query(account: &Account, uid: &str) -> Result<u32> {
    let body = contacts::profile_request_uid(uid)?;
    let request = account.request(contacts::PROFILE.into(), body);
    let reply = timeout(REQUEST_TIMEOUT, request)
        .await
        .map_err(|_| Error {
            code: "REQUEST_TIMEOUT",
        })?
        .map_err(|e| Error { code: e.code })?;
    // 协议层同时校验回显的 UID 和非零 QQ 号，不能用操作人代替成员。
    let profile = contacts::profile_response_uid(&reply.body, uid)?;
    profile["user_id"]
        .as_u64()
        .and_then(|id| u32::try_from(id).ok())
        .ok_or(Error {
            code: "PROFILE_UIN_MISSING",
        })
}

fn retryable(code: &str) -> bool {
    matches!(
        code,
        "REQUEST_TIMEOUT"
            | "SSO_QUEUE_FULL"
            | "PROFILE_UIN_MISSING"
            | "CONTACT_BODY_MISSING"
            | "OIDB_BODY_MISSING"
    )
}

async fn known(store: &Store, uid: &str) -> Result<bool> {
    let (store, uid) = (store.clone(), uid.to_owned());
    messages::run(store.root.clone(), move |root| {
        let _store = store;
        Ok(messages::uin_for(root, &uid)?.is_some())
    })
    .await
}

async fn resolve(
    account: &Account,
    store: &Store,
    slots: &Semaphore,
    uid: &str,
) -> Result<Option<u32>> {
    let mut backoff = [250, 1000].into_iter();
    loop {
        // 本地排队不消耗请求次数，退避和写缓存也不占并发名额。
        let permit = match slots.try_acquire() {
            Ok(permit) => permit,
            Err(_) => {
                let queued = timeout(QUEUE_TIMEOUT, slots.acquire()).await;
                if known(store, uid).await? {
                    return Ok(None);
                }
                queued
                    .map_err(|_| Error {
                        code: "GROUP_JOIN_QUEUE_TIMEOUT",
                    })?
                    .expect("补查队列不会主动关闭")
            }
        };
        let result = query(account, uid).await;
        drop(permit);
        let error = match result {
            Ok(uin) => return Ok(Some(uin)),
            Err(e) if retryable(e.code) => e,
            Err(e) => return Err(e),
        };
        let delay = backoff.next();
        if let Some(ms) = delay {
            tokio::time::sleep(Duration::from_millis(ms)).await;
        }
        // 等待期间可能已从成员发言学到映射，最后一次失败也要复查。
        if known(store, uid).await? {
            return Ok(None);
        }
        if delay.is_none() {
            return Err(error);
        }
    }
}
