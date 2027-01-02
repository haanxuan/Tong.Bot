//! 连接内合并相同查询。所有等待、分页和重试都在账号任务内，断线直接释放。
use super::*;
use futures_util::future::BoxFuture;
use std::{future::poll_fn, sync::atomic::Ordering, task::Poll};
use tokio::sync::{Semaphore, broadcast};

const MAX_KEYS: usize = 16;
const MAX_READERS: usize = 64;
const ACCOUNT_LOADS: usize = 4;
const PROCESS_LOADS: usize = 16;
static GLOBAL: Semaphore = Semaphore::const_new(PROCESS_LOADS);
static GLOBAL_MEMBERS: Semaphore = Semaphore::const_new(PROCESS_LOADS - ACCOUNT_LOADS);

#[derive(Clone, Copy, Debug)]
pub(crate) enum Change {
    Group(u32),
    GroupInfo(u32),
    Contacts,
    All,
}
impl Change {
    pub(super) fn affects(self, kind: Kind) -> bool {
        match (self, kind) {
            (Self::All, _) => true,
            (Self::Contacts, Kind::Friends | Kind::FriendsProfiles | Kind::Profile(_)) => true,
            (Self::Group(g), Kind::Members(id)) => g == id,
            (Self::Group(g) | Self::GroupInfo(g), Kind::GroupDetail(id)) => g == id,
            (Self::Group(_) | Self::GroupInfo(_), Kind::Groups) => true,
            _ => false,
        }
    }
}

/// OneBot 在名单返回后还会异步读取资料和名片，期间不能沿用旧权限。
pub struct MemberWatch {
    group: u32,
    changes: broadcast::Receiver<Change>,
}
impl MemberWatch {
    pub(crate) fn new(group: u32, changes: broadcast::Receiver<Change>) -> Self {
        Self { group, changes }
    }
    pub fn unchanged(mut self) -> bool {
        loop {
            match self.changes.try_recv() {
                Ok(change) if !change.affects(Kind::Members(self.group)) => continue,
                Err(broadcast::error::TryRecvError::Empty) => return true,
                // 断线或溢出都无法再确认权限。
                _ => return false,
            }
        }
    }
}

struct Limits {
    all: Semaphore,
    members: Semaphore,
}
impl Limits {
    fn new() -> Self {
        Self {
            all: Semaphore::new(ACCOUNT_LOADS),
            members: Semaphore::new(ACCOUNT_LOADS - 1),
        }
    }
    async fn run<T>(&self, kind: Kind, task: impl Future<Output = T>) -> T {
        // 先限制本账号的名单并行度，给资料查询留出空间；排队也计入请求期限。
        let member = matches!(kind, Kind::Members(_));
        let _local_members = if member {
            self.members.acquire().await.ok()
        } else {
            None
        };
        let _local = self.all.acquire().await.unwrap();
        let _global_members = if member {
            GLOBAL_MEMBERS.acquire().await.ok()
        } else {
            None
        };
        let _global = GLOBAL.acquire().await.unwrap();
        task.await
    }
}

struct Waiting<'a> {
    readers: Vec<Reply>,
    load: BoxFuture<'a, Result<Snapshot>>,
    deadline: Instant,
    invalidated: bool,
    restarted: bool,
    recheck: bool,
}
type Pending<'a> = HashMap<Kind, Waiting<'a>>;

async fn next(pending: &mut Pending<'_>) -> (Kind, Result<Snapshot>) {
    poll_fn(|cx| {
        for (&kind, job) in pending.iter_mut() {
            // 注册关闭唤醒，而非只在下一次查询到来时检查。最后一个读者离开就丢弃网络 Future。
            job.readers
                .retain_mut(|reader| reader.poll_closed(cx).is_pending());
            if job.readers.is_empty() || job.invalidated {
                return Poll::Ready((
                    kind,
                    Err(Error {
                        code: "ROSTER_CHANGED",
                    }),
                ));
            }
            if let Poll::Ready(value) = job.load.as_mut().poll(cx) {
                return Poll::Ready((kind, value));
            }
        }
        Poll::Pending
    })
    .await
}

fn invalidate(change: Change, cache: &mut cache::Cache, pending: &mut Pending<'_>) {
    cache.invalidate(change);
    for (&kind, job) in pending {
        job.invalidated |= change.affects(kind);
    }
}

enum Event {
    Completed(Kind, Result<Snapshot>),
    Request(Query),
}

pub(crate) async fn serve(
    channel: Channel<'_>,
    mut queries: mpsc::Receiver<Query>,
    mut changes: broadcast::Receiver<Change>,
    stats: &Arc<MemberStats>,
) {
    let mut cache = cache::Cache::default();
    cache.stats = stats.clone();
    let ranges = OnceCell::new();
    let limits = Limits::new();
    let mut pending = Pending::new();
    let mut epoch = channel.cache_epoch.load(Ordering::SeqCst);
    let fetch = |kind, deadline| -> BoxFuture<'_, Result<Snapshot>> {
        let (channel, ranges, limits) = (&channel, &ranges, &limits);
        Box::pin(async move {
            let operation = async {
                // 获得并发槽后才算真正开始查询。合并的读者不重复计，实际重试另计。
                let read = || {
                    limits.run(kind, async {
                        if matches!(kind, Kind::Members(_)) {
                            stats.queries.fetch_add(1, Ordering::Relaxed);
                        }
                        load(channel, kind, ranges).await
                    })
                };
                let result = read().await;
                // 只对分页冲突和瞬时队列压力重读一次，退避时不占槽位。
                if matches!(kind, Kind::Members(_))
                    && result
                        .as_ref()
                        .is_err_and(|e| matches!(e.code, "SSO_QUEUE_FULL" | "ROSTER_DUPLICATE_ID"))
                {
                    tokio::time::sleep(Duration::from_millis(200)).await;
                    return read().await;
                }
                result
            };
            tokio::time::timeout_at(deadline, operation)
                .await
                .unwrap_or(Err(Error {
                    code: "REQUEST_TIMEOUT",
                }))
        })
    };
    loop {
        let expiry = cache.deadline();
        let event = tokio::select! {
            // 变更和查询都由账号循环投递；先处理已到达的变更，再交付快照。
            biased;
            change = changes.recv() => {
                let change = match change {
                    Ok(change) => change,
                    Err(broadcast::error::RecvError::Lagged(_)) => Change::All,
                    Err(broadcast::error::RecvError::Closed) => return,
                };
                invalidate(change, &mut cache, &mut pending);
                continue;
            }
            _ = async { tokio::time::sleep_until(expiry.unwrap()).await }, if expiry.is_some() => {
                cache.expire(Instant::now());
                continue;
            }
            (kind, result) = next(&mut pending), if !pending.is_empty() => Event::Completed(kind, result),
            query = queries.recv() => match query {
                Some(q) => Event::Request(q),
                None => return,
            },
        };
        let current = channel.cache_epoch.load(Ordering::SeqCst);
        if current != epoch {
            epoch = current;
            invalidate(Change::All, &mut cache, &mut pending);
        }
        let now = Instant::now();
        match event {
            Event::Completed(kind, result) => {
                let mut job = pending.remove(&kind).unwrap();
                if job.readers.is_empty() {
                    // 仅抑制已等待较久、所有读者均超时的隐式补全；显式 API 不受影响。
                    let elapsed =
                        QUERY_TIMEOUT.saturating_sub(job.deadline.saturating_duration_since(now));
                    if !job.invalidated
                        && matches!(kind, Kind::Members(_))
                        && elapsed >= SENDER_TIMEOUT / 2
                    {
                        cache.backoff(kind, now, "REQUEST_TIMEOUT");
                    }
                    continue;
                }
                let result = if job.invalidated {
                    let restart_at = now + Duration::from_millis(50);
                    if !job.restarted && restart_at < job.deadline {
                        job.invalidated = false;
                        job.restarted = true;
                        // 旧分页立即取消，先让通知 ACK 写出，退避期间不占查询许可。
                        let retry = fetch(kind, job.deadline);
                        job.load = Box::pin(async move {
                            tokio::time::sleep_until(restart_at).await;
                            retry.await
                        });
                        pending.insert(kind, job);
                        continue;
                    }
                    Err(Error {
                        code: "ROSTER_CHANGED",
                    })
                } else {
                    match result {
                        Ok(snapshot) => {
                            let snapshot = Arc::new(snapshot);
                            cache.insert(kind, (now, snapshot.clone()));
                            if job.recheck {
                                cache.mark_rechecked(&kind, now);
                            }
                            Ok(snapshot)
                        }
                        Err(error) => {
                            if matches!(kind, Kind::Members(_)) {
                                cache.backoff(kind, now, error.code);
                            }
                            Err(error)
                        }
                    }
                };
                for reader in job.readers {
                    let _ = reader.send(result.clone());
                }
            }
            Event::Request(q) => {
                if q.reply.is_closed() {
                    continue;
                }
                let kind = q.kind;
                if q.cache_only {
                    let result = cache
                        .get(&kind, now)
                        .filter(|s| q.lookup.is_none_or(|id| s.contains(id)))
                        .cloned()
                        .ok_or(Error {
                            code: "ROSTER_CACHE_MISS",
                        });
                    let _ = q.reply.send(result);
                    continue;
                }
                if let Some(job) = pending.get_mut(&kind) {
                    job.readers.retain(|r| !r.is_closed());
                    if job.readers.len() < MAX_READERS {
                        job.recheck |= q.recheck_sender;
                        job.readers.push(q.reply);
                    } else {
                        let _ = q.reply.send(Err(Error {
                            code: "ROSTER_BUSY",
                        }));
                    }
                    continue;
                }
                let mut recheck = q.recheck_sender;
                let cooldown = cache.cooldown(&kind, now);
                if !q.refresh
                    && let Some(snapshot) = cache.get(&kind, now)
                {
                    if let Some(code) = cooldown
                        && q.sender.is_some_and(|id| !snapshot.contains(id))
                    {
                        let _ = q.reply.send(Err(Error { code }));
                        continue;
                    }
                    if q.lookup.is_none_or(|id| snapshot.contains(id)) {
                        let _ = q.reply.send(Ok(snapshot.clone()));
                        continue;
                    }
                    recheck |= matches!(kind, Kind::Members(_));
                }
                if (!q.refresh || q.recheck_sender)
                    && let Some(code) = cooldown
                    && (recheck || (q.sender.is_some() && code != "MEMBER_NOT_IN_ROSTER"))
                {
                    let _ = q.reply.send(Err(Error { code }));
                    continue;
                }
                let max_keys = MAX_KEYS - usize::from(matches!(kind, Kind::Members(_)));
                if pending.len() >= max_keys {
                    let _ = q.reply.send(Err(Error {
                        code: "ROSTER_BUSY",
                    }));
                    continue;
                }
                if q.refresh && matches!(kind, Kind::Members(_)) {
                    cache.remove(&kind);
                }
                let deadline = now
                    + if kind == Kind::FriendsProfiles {
                        Duration::from_secs(240)
                    } else {
                        QUERY_TIMEOUT
                    };
                pending.insert(
                    kind,
                    Waiting {
                        readers: vec![q.reply],
                        load: fetch(kind, deadline),
                        deadline,
                        invalidated: false,
                        restarted: false,
                        recheck,
                    },
                );
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::sync::atomic::AtomicUsize;

    #[tokio::test]
    async fn last_cancelled_reader_releases_unfinished_load() {
        let (a, first) = oneshot::channel();
        let (b, second) = oneshot::channel();
        let slots = Semaphore::new(1);
        let mut pending = Pending::new();
        let kind = Kind::Members(1);
        pending.insert(
            kind,
            Waiting {
                readers: vec![a, b],
                load: Box::pin(async {
                    let _permit = slots.acquire().await.unwrap();
                    std::future::pending().await
                }),
                deadline: Instant::now() + Duration::from_secs(18),
                invalidated: false,
                restarted: false,
                recheck: false,
            },
        );
        drop(first);
        let (closed, _) = tokio::join!(next(&mut pending), async {
            tokio::task::yield_now().await;
            assert_eq!(slots.available_permits(), 0);
            drop(second);
        });
        assert!(closed.0 == kind);
        assert!(pending.remove(&kind).unwrap().readers.is_empty());
        assert_eq!(slots.available_permits(), 1);
    }

    #[tokio::test]
    async fn cold_starts_share_process_slots_and_leave_headroom_for_profiles() {
        use futures_util::future::join_all;
        let active = AtomicUsize::new(0);
        let lists = AtomicUsize::new(0);
        let run_account = || async {
            let limits = Limits::new();
            let local = AtomicUsize::new(0);
            let local_lists = AtomicUsize::new(0);
            join_all((0..16).map(|i| {
                let member = i % 4 != 0;
                let kind = if member {
                    Kind::Members(i)
                } else {
                    Kind::Profile(i)
                };
                let (active, lists, local, local_lists) = (&active, &lists, &local, &local_lists);
                limits.run(kind, async move {
                    assert!(active.fetch_add(1, Ordering::SeqCst) < PROCESS_LOADS);
                    assert!(local.fetch_add(1, Ordering::SeqCst) < ACCOUNT_LOADS);
                    if member {
                        assert!(local_lists.fetch_add(1, Ordering::SeqCst) < ACCOUNT_LOADS - 1);
                        assert!(
                            lists.fetch_add(1, Ordering::SeqCst) < PROCESS_LOADS - ACCOUNT_LOADS
                        );
                    }
                    tokio::task::yield_now().await;
                    if member {
                        lists.fetch_sub(1, Ordering::SeqCst);
                        local_lists.fetch_sub(1, Ordering::SeqCst);
                    }
                    local.fetch_sub(1, Ordering::SeqCst);
                    active.fetch_sub(1, Ordering::SeqCst);
                })
            }))
            .await;
            assert_eq!(limits.all.available_permits(), ACCOUNT_LOADS);
            assert_eq!(limits.members.available_permits(), ACCOUNT_LOADS - 1);
        };
        join_all((0..12).map(|_| run_account())).await;
        assert_eq!(active.into_inner(), 0);
        assert_eq!(lists.into_inner(), 0);
    }

    #[test]
    fn role_watch_rejects_demotion_and_overflow_but_not_other_groups() {
        let (tx, rx) = broadcast::channel(2);
        let same = MemberWatch::new(1, rx);
        let other = MemberWatch::new(2, tx.subscribe());
        let lagged = MemberWatch::new(3, tx.subscribe());
        tx.send(Change::Group(1)).unwrap();
        tx.send(Change::Contacts).unwrap();
        assert!(!same.unchanged());
        assert!(other.unchanged());
        tx.send(Change::GroupInfo(3)).unwrap();
        assert!(!lagged.unchanged());
    }
}
