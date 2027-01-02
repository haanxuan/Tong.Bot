//! Owner-scoped connection reuse. The registry is weak: removing the owner closes
//! idle handles (including on Windows), and synchronous callers need no global cache.
use super::*;
use std::{
    collections::HashMap,
    ops::{Deref, DerefMut},
    path::PathBuf,
    sync::{Arc, LazyLock, Mutex, OnceLock, Weak},
    time::{Duration, Instant},
};

pub(super) const BUSY_TIMEOUT: Duration = Duration::from_secs(5);

// 每代收件箱只设置一次截止时间。在线时就把同一份引用交给阻塞任务，
// 使断线前已启动的撤回、入群批次也能在下一次借用连接时看到剩余时间。
pub(crate) type DrainDeadline = Arc<OnceLock<tokio::time::Instant>>;
tokio::task_local! { static INBOX_DEADLINE: DrainDeadline; }

pub(crate) async fn run_inbox<T: Send + 'static>(
    deadline: DrainDeadline,
    root: PathBuf,
    work: impl FnOnce(&Path) -> Result<T> + Send + 'static,
) -> Result<T> {
    // 仅在实际执行同步工作时生效，退出后不能影响线程池中的其他账号或任务。
    run(root, move |root| {
        INBOX_DEADLINE.sync_scope(deadline, || work(root))
    })
    .await
}

type Pools = Mutex<HashMap<PathBuf, Weak<Pool>>>;
static POOLS: OnceLock<Pools> = OnceLock::new();
const IDLE_LIMIT: usize = 16;
static IDLE_SLOTS: LazyLock<Arc<tokio::sync::Semaphore>> =
    LazyLock::new(|| Arc::new(tokio::sync::Semaphore::new(IDLE_LIMIT)));
struct Idle {
    at: Instant,
    connection: Connection,
    _slot: tokio::sync::OwnedSemaphorePermit,
}
struct Pool {
    idle: Mutex<Option<Idle>>,
    #[cfg(test)]
    running: Arc<()>,
    #[cfg(test)]
    idle_slots: Arc<tokio::sync::Semaphore>,
}

#[derive(Clone)]
pub struct Database {
    pool: Arc<Pool>,
}
impl Database {
    pub fn new(root: &Path) -> Self {
        let key = std::path::absolute(root).unwrap_or_else(|_| root.to_owned());
        let mut pools = POOLS.get_or_init(Default::default).lock().unwrap();
        pools.retain(|_, pool| pool.strong_count() > 0);
        let pool = pools.get(&key).and_then(Weak::upgrade).unwrap_or_else(|| {
            let pool = Arc::new(Pool {
                idle: Mutex::new(None),
                #[cfg(test)]
                running: Arc::new(()),
                // 缓存名额跟随临时目录，阻塞线程归还连接时无需依赖任务局部变量。
                #[cfg(test)]
                idle_slots: TEST_IDLE_SLOTS
                    .try_with(Arc::clone)
                    .unwrap_or_else(|_| IDLE_SLOTS.clone()),
            });
            pools.insert(key, Arc::downgrade(&pool));
            pool
        });
        Self { pool }
    }
    // 只统计本临时目录已进入阻塞线程的任务，避免并行测试干扰。
    #[cfg(test)]
    pub(crate) fn running_jobs(&self) -> usize {
        Arc::strong_count(&self.pool.running) - 1
    }
    pub fn close_idle(&self) {
        self.pool.idle.lock().unwrap().take();
    }
}

/// Called by the service's existing maintenance task. Busy handles are never
/// touched; active workloads retain their small hot page cache.
pub fn reap_idle() {
    let Some(pools) = POOLS.get() else { return };
    let pools: Vec<_> = pools
        .lock()
        .unwrap()
        .values()
        .filter_map(Weak::upgrade)
        .collect();
    let now = Instant::now();
    for pool in pools {
        let mut idle = pool.idle.lock().unwrap();
        if idle
            .as_ref()
            .is_some_and(|entry| now.saturating_duration_since(entry.at) >= Duration::from_secs(60))
        {
            idle.take();
        }
    }
}

pub(super) struct Lease {
    connection: Option<Connection>,
    pool: Arc<Pool>,
    restore_timeout: bool,
}
impl Deref for Lease {
    type Target = Connection;
    fn deref(&self) -> &Connection {
        self.connection.as_ref().unwrap()
    }
}
impl DerefMut for Lease {
    fn deref_mut(&mut self) -> &mut Connection {
        self.connection.as_mut().unwrap()
    }
}
impl Drop for Lease {
    fn drop(&mut self) {
        let connection = self.connection.take().unwrap();
        if !connection.is_autocommit() || std::thread::panicking() {
            return;
        }
        // 排空时缩短的等待时间不能泄漏给下一位借用者。恢复失败就关闭此连接。
        if self.restore_timeout && connection.busy_timeout(BUSY_TIMEOUT).is_err() {
            tracing::warn!(
                operation = "sqlite-timeout-restore",
                code = "MESSAGE_INDEX_IO"
            );
            return;
        }
        let mut idle = self.pool.idle.lock().unwrap();
        #[cfg(not(test))]
        let slots = &*IDLE_SLOTS;
        #[cfg(test)]
        let slots = &self.pool.idle_slots;
        if idle.is_none()
            && let Ok(slot) = slots.clone().try_acquire_owned()
        {
            *idle = Some(Idle {
                at: Instant::now(),
                connection,
                _slot: slot,
            });
        }
    }
}
fn inbox_wait() -> Duration {
    INBOX_DEADLINE
        .try_with(|deadline| deadline.get().copied())
        .ok()
        .flatten()
        .map_or(BUSY_TIMEOUT, |end| {
            end.saturating_duration_since(tokio::time::Instant::now())
        })
        .min(BUSY_TIMEOUT)
}

pub(super) fn open(root: &Path) -> Result<Lease> {
    // 每次打开（含批次中的下一项、嵌套查询）重新计算，过期仍可无等待写入。
    open_with_timeout(root, inbox_wait()).map_err(ReceiveError::into_error)
}

pub(crate) struct MemberStore<'a> {
    root: &'a Path,
    end: tokio::time::Instant,
}

impl MemberStore<'_> {
    fn wait(&self) -> Duration {
        self.end
            .saturating_duration_since(tokio::time::Instant::now())
            .min(inbox_wait())
    }

    // 每次等锁都是独立的阻塞任务。只有写入前的忙锁才交回原任务重新排队，
    // 已执行的业务、提交结果不明和阻塞任务异常均不能重放。
    pub(crate) async fn before_write<T: Send + 'static>(
        store: &store::Store,
        deadline: &DrainDeadline,
        end: tokio::time::Instant,
        mut attempt: impl FnMut(&MemberStore<'_>) -> ReceiveResult<T> + Send + 'static,
    ) -> Result<T> {
        const BACKOFF: Duration = Duration::from_millis(150);
        for i in 0..3 {
            if i != 0 {
                // 不占名额退避，让排队账号有机会连续处理通知和下一条消息。
                let limit = deadline.get().copied().unwrap_or(end).min(end);
                if tokio::time::Instant::now() + BACKOFF < limit {
                    tokio::time::sleep(BACKOFF).await;
                }
                if tokio::time::Instant::now() >= limit {
                    break;
                }
            }
            let held = store.clone();
            let (result, next) = run_inbox(deadline.clone(), store.root.clone(), move |root| {
                let _store = held;
                let db = MemberStore { root, end };
                // 排队也消耗预算。过期时仅首次尝试可以无等待执行。
                if i != 0 && db.wait().is_zero() {
                    return Err(ReceiveError::Busy.into_error());
                }
                Ok((attempt(&db), attempt))
            })
            .await?;
            match result {
                Err(ReceiveError::Busy) => attempt = next,
                result => return result.map_err(ReceiveError::into_error),
            }
        }
        Err(ReceiveError::Busy.into_error())
    }

    fn connect(&self) -> ReceiveResult<Lease> {
        let mut db = open_with_timeout(self.root, self.wait())?;
        db.restore_timeout = true;
        db.busy_timeout(self.wait()).map_err(db_error)?;
        Ok(db)
    }

    pub(crate) fn uin_for(&self, uid: &str) -> ReceiveResult<Option<u32>> {
        let db = self.connect()?;
        uin_for_on(&db, uid).map_err(ReceiveError::before_write)
    }

    pub(super) fn write<T>(&self, work: impl FnOnce(&Connection) -> Result<T>) -> ReceiveResult<T> {
        let db = self.connect()?;
        let tx =
            rusqlite::Transaction::new_unchecked(&db, rusqlite::TransactionBehavior::Immediate)
                .map_err(ReceiveError::before_write)?;
        let value = work(&tx)?;
        tx.busy_timeout(self.wait()).map_err(db_error)?;
        tx.commit()
            .map_err(|e| ReceiveError::Unknown(db_error(e)))?;
        Ok(value)
    }
}

pub(super) fn open_with_timeout(root: &Path, wait: Duration) -> ReceiveResult<Lease> {
    let wait = wait.min(BUSY_TIMEOUT);
    // Retain all path checks on checkout, even when the connection is reused.
    let directory = store::private_directory(root)?;
    let path = store::target(&directory, "messages.sqlite")?;
    let database = Database::new(root);
    let cached = database.pool.idle.lock().unwrap().take();
    let connection = match cached {
        Some(entry) => {
            if wait != BUSY_TIMEOUT {
                entry.connection.busy_timeout(wait).map_err(db_error)?;
            }
            entry.connection
        }
        None => {
            let connection = Connection::open(path).map_err(ReceiveError::before_write)?;
            // SQLite's default lookaside reserves memory for every connection.
            // A small arena still serves common statements; larger allocations
            // fall back to SQLite's normal allocator without changing SQL limits.
            // SAFETY: a fresh, exclusively owned connection has no statements
            // or outstanding lookaside allocations. SQLite owns the null-buffer
            // allocation and frees it with the connection.
            let status = unsafe {
                rusqlite::ffi::sqlite3_db_config(
                    connection.handle(),
                    rusqlite::ffi::SQLITE_DBCONFIG_LOOKASIDE,
                    std::ptr::null_mut::<std::ffi::c_void>(),
                    128i32,
                    64i32,
                )
            };
            if status != rusqlite::ffi::SQLITE_OK {
                return Err(Error {
                    code: "MESSAGE_INDEX_IO",
                }
                .into());
            }
            connection.busy_timeout(wait).map_err(db_error)?;
            connection
                .execute_batch("PRAGMA cache_size=-256; PRAGMA mmap_size=0;")
                .map_err(ReceiveError::before_write)?;
            super::initialize(&connection)?;
            connection
        }
    };
    Ok(Lease {
        connection: Some(connection),
        pool: database.pool,
        restore_timeout: wait != BUSY_TIMEOUT,
    })
}

const JOB_LIMIT: usize = 8;

#[cfg(test)]
tokio::task_local! { static TEST_JOB_SLOTS: Arc<tokio::sync::Semaphore>; }
#[cfg(test)]
tokio::task_local! { static TEST_IDLE_SLOTS: Arc<tokio::sync::Semaphore>; }

#[cfg(test)]
impl Database {
    // 仅为显式选用的测试隔离名额，作用域内的并发、排队和取消仍走同一套限制。
    pub(crate) async fn with_isolated_jobs<F: Future>(work: F) -> F::Output {
        let slots = Arc::new(tokio::sync::Semaphore::new(JOB_LIMIT));
        let idle = Arc::new(tokio::sync::Semaphore::new(IDLE_LIMIT));
        TEST_IDLE_SLOTS
            .scope(idle, TEST_JOB_SLOTS.scope(slots, work))
            .await
    }

    // Tokio 新任务不自动继承任务局部变量，模拟账号启动前先捕获这一组名额。
    pub(crate) fn inherit_jobs<F: Future>(work: F) -> impl Future<Output = F::Output> {
        TEST_JOB_SLOTS.scope(job_slots(), work)
    }

    pub(crate) fn available_jobs() -> usize {
        job_slots().available_permits()
    }
}

fn job_slots() -> Arc<tokio::sync::Semaphore> {
    static SLOTS: OnceLock<Arc<tokio::sync::Semaphore>> = OnceLock::new();
    let slots = SLOTS
        .get_or_init(|| Arc::new(tokio::sync::Semaphore::new(JOB_LIMIT)))
        .clone();
    #[cfg(test)]
    let slots = TEST_JOB_SLOTS.try_with(Arc::clone).unwrap_or(slots);
    slots
}

/// 名额随阻塞任务一起释放，调用方被取消也不能提前归还。
pub async fn run<T: Send + 'static>(
    root: PathBuf,
    work: impl FnOnce(&Path) -> Result<T> + Send + 'static,
) -> Result<T> {
    let permit = job_slots().acquire_owned().await.map_err(|_| Error {
        code: "MESSAGE_INDEX_IO",
    })?;
    tokio::task::spawn_blocking(move || {
        let _permit = permit;
        let _database = Database::new(&root);
        #[cfg(test)]
        let _running = _database.pool.running.clone();
        work(&root)
    })
    .await
    .map_err(|_| Error {
        code: "MESSAGE_INDEX_IO",
    })?
}

#[cfg(test)]
mod tests {
    use super::*;

    #[tokio::test]
    async fn member_store_only_retries_busy_before_writing() {
        use std::sync::atomic::{AtomicUsize, Ordering};

        let tmp = tempfile::tempdir().unwrap();
        let root = store::private_directory(&tmp.path().join(".private")).unwrap();
        let store = store::Store::acquire(&root).unwrap();
        let deadline = DrainDeadline::default();
        let db = MemberStore {
            root: &root,
            end: tokio::time::Instant::now() + BUSY_TIMEOUT,
        };
        for (code, expected) in [
            (rusqlite::ffi::SQLITE_BUSY, 3),
            (rusqlite::ffi::SQLITE_LOCKED, 1),
            (rusqlite::ffi::SQLITE_IOERR, 1),
            (rusqlite::ffi::SQLITE_CORRUPT, 1),
        ] {
            let attempts = Arc::new(AtomicUsize::new(0));
            let count = attempts.clone();
            let result: Result<()> =
                MemberStore::before_write(&store, &deadline, db.end, move |_| {
                    count.fetch_add(1, Ordering::Relaxed);
                    let error =
                        rusqlite::Error::SqliteFailure(rusqlite::ffi::Error::new(code), None);
                    Err(ReceiveError::before_write(error))
                })
                .await;
            assert_eq!(result.unwrap_err().code, "MESSAGE_INDEX_IO");
            assert_eq!(attempts.load(Ordering::Relaxed), expected);
        }
        let attempts = Arc::new(AtomicUsize::new(0));
        let count = attempts.clone();
        let unknown = MemberStore::before_write(&store, &deadline, db.end, move |_| {
            count.fetch_add(1, Ordering::Relaxed);
            Err::<(), _>(ReceiveError::Unknown(Error {
                code: "MESSAGE_INDEX_IO",
            }))
        })
        .await;
        assert_eq!(unknown.unwrap_err().code, "MESSAGE_INDEX_IO");
        assert_eq!(attempts.load(Ordering::Relaxed), 1);
        let path = root.join("messages.sqlite");
        std::fs::write(&path, [0xff; 256]).unwrap();
        let result: ReceiveResult<()> = db.write(|_| panic!("损坏的数据库不能开始写入"));
        assert!(matches!(result, Err(ReceiveError::Failed(_))));
        assert_eq!(std::fs::read(path).unwrap(), [0xff; 256]);
    }

    #[test]
    fn member_store_commit_busy_is_unknown_and_does_not_claim_notice() {
        let tmp = tempfile::tempdir().unwrap();
        let root = tmp.path().join(".private");
        let _pool = Database::new(&root);
        let reader = open(&root).unwrap();
        reader
            .execute_batch("BEGIN; SELECT count(*) FROM notifications")
            .unwrap();
        let db = MemberStore {
            root: &root,
            end: tokio::time::Instant::now() + Duration::from_millis(100),
        };
        let claim = |conn: &Connection| unique_notice(conn, "join:42".into(), json!({}));
        // 读锁不妨碍领取通知，但阻止提交。此时不能交出事件或自动重做。
        assert!(matches!(db.write(claim), Err(ReceiveError::Unknown(_))));
        reader.execute_batch("ROLLBACK").unwrap();
        // 该模拟已确认回滚，解锁后真正重推才可取得一次发布权。
        assert!(db.write(claim).unwrap().is_some());
        assert!(db.write(claim).unwrap().is_none());
        assert_eq!(
            open(&root)
                .unwrap()
                .pragma_query_value(None, "busy_timeout", |r| r.get::<_, u64>(0))
                .unwrap(),
            5000
        );
    }

    #[test]
    fn first_open_busy_is_retryable_and_short_wait_does_not_leak() {
        let tmp = tempfile::tempdir().unwrap();
        let root = store::private_directory(&tmp.path().join(".private")).unwrap();
        let _pool = Database::new(&root);
        let db = Connection::open(root.join("messages.sqlite")).unwrap();
        db.execute_batch("BEGIN IMMEDIATE").unwrap();
        assert!(matches!(
            open_with_timeout(&root, Duration::ZERO),
            Err(ReceiveError::Busy)
        ));
        db.execute_batch("ROLLBACK").unwrap();
        for wait in [Duration::ZERO, Duration::from_millis(37)] {
            let lease = open_with_timeout(&root, wait).unwrap();
            assert_eq!(
                lease
                    .pragma_query_value(None, "busy_timeout", |r| r.get::<_, u64>(0))
                    .unwrap(),
                wait.as_millis() as u64
            );
            drop(lease);
            let normal = open(&root).unwrap();
            assert_eq!(
                normal
                    .pragma_query_value(None, "busy_timeout", |r| r.get::<_, u64>(0))
                    .unwrap(),
                5000
            );
        }
        for code in [
            rusqlite::ffi::SQLITE_FULL,
            rusqlite::ffi::SQLITE_LOCKED,
            rusqlite::ffi::SQLITE_CORRUPT,
            rusqlite::ffi::SQLITE_READONLY,
        ] {
            let error = rusqlite::Error::SqliteFailure(rusqlite::ffi::Error::new(code), None);
            assert!(matches!(
                ReceiveError::before_write(error),
                ReceiveError::Failed(_)
            ));
        }
    }

    #[test]
    fn private_anchors_seek_both_sequence_keys_without_scanning_history() {
        let temp = tempfile::tempdir().unwrap();
        let db = open(&temp.path().join(".private")).unwrap();
        // 在同一会话内放入足够多的记录，避免只查到 peer 前缀也能通过。
        db.execute_batch(
            "WITH RECURSIVE n(i) AS (VALUES(1) UNION ALL SELECT i+1 FROM n WHERE i<512)
             INSERT INTO messages SELECT i,i,'private',42,100,
                 json_object('message_seq',i,'nt_sequence',i+1000) FROM n;
             INSERT INTO legacy_private_receipts SELECT id,peer,id+2000 FROM messages;",
        )
        .unwrap();
        for (sql, index, hit) in [
            (PRIVATE_CLIENT_ANCHOR, "messages_private_sequence", 2512),
            (PRIVATE_NT_ANCHOR, "messages_private_nt", 1512),
        ] {
            let plan = db
                .prepare(&format!("EXPLAIN QUERY PLAN {sql}"))
                .unwrap()
                .query_map([42, hit], |r| r.get::<_, String>(3))
                .unwrap()
                .collect::<rusqlite::Result<Vec<_>>>()
                .unwrap()
                .join("\n");
            assert!(plan.contains(index), "{plan}");
            if sql == PRIVATE_CLIENT_ANCHOR {
                assert!(plan.contains("legacy_private_sequence"), "{plan}");
            }
            assert!(
                !plan.contains("SCAN") && !plan.contains("TEMP B-TREE"),
                "{plan}"
            );
            for (key, expected) in [(hit, Some(512)), (512, None)] {
                let mut stmt = db.prepare(sql).unwrap();
                let id = stmt
                    .query_row([42, key], |r| r.get::<_, i64>(0))
                    .optional()
                    .unwrap();
                assert_eq!(id, expected);
                assert_eq!(stmt.get_status(rusqlite::StatementStatus::FullscanStep), 0);
                assert!(
                    stmt.get_status(rusqlite::StatementStatus::VmStep) < 100,
                    "{plan}"
                );
            }
        }
    }

    #[test]
    fn idle_pool_is_small_and_expiry_preserves_committed_data() {
        let temp = tempfile::tempdir().unwrap();
        let root = temp.path().join(".private");
        let db = Database::new(&root);
        let first = open(&root).unwrap();
        let second = open(&root).unwrap();
        assert_eq!(
            first
                .pragma_query_value(None, "cache_size", |r| r.get::<_, i32>(0))
                .unwrap(),
            -256
        );
        first
            .execute("INSERT INTO identities VALUES('fixture',42)", [])
            .unwrap();
        drop(first);
        drop(second);
        {
            let mut idle = db.pool.idle.lock().unwrap();
            idle.as_mut().unwrap().at = Instant::now() - Duration::from_secs(61);
        }
        reap_idle();
        assert!(db.pool.idle.lock().unwrap().is_none());
        assert_eq!(
            open(&root)
                .unwrap()
                .query_row("SELECT uin FROM identities WHERE uid='fixture'", [], |r| {
                    r.get::<_, i64>(0)
                })
                .unwrap(),
            42
        );
    }
}
