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
static IDLE_SLOTS: LazyLock<Arc<tokio::sync::Semaphore>> =
    LazyLock::new(|| Arc::new(tokio::sync::Semaphore::new(16)));
struct Idle {
    at: Instant,
    connection: Connection,
    _slot: tokio::sync::OwnedSemaphorePermit,
}
struct Pool {
    idle: Mutex<Option<Idle>>,
    #[cfg(test)]
    running: Arc<()>,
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
        if idle.is_none()
            && let Ok(slot) = IDLE_SLOTS.clone().try_acquire_owned()
        {
            *idle = Some(Idle {
                at: Instant::now(),
                connection,
                _slot: slot,
            });
        }
    }
}
pub(super) fn open(root: &Path) -> Result<Lease> {
    // 每次打开（含批次中的下一项、嵌套查询）重新计算，过期仍可无等待写入。
    let wait = INBOX_DEADLINE
        .try_with(|deadline| deadline.get().copied())
        .ok()
        .flatten()
        .map_or(BUSY_TIMEOUT, |end| {
            end.saturating_duration_since(tokio::time::Instant::now())
        });
    open_with_timeout(root, wait).map_err(ReceiveError::into_error)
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

/// Bound queued/running blocking work, not just the number of SQLite handles.
/// The permit lives inside the job so caller cancellation cannot release it early.
pub async fn run<T: Send + 'static>(
    root: PathBuf,
    work: impl FnOnce(&Path) -> Result<T> + Send + 'static,
) -> Result<T> {
    static SLOTS: OnceLock<Arc<tokio::sync::Semaphore>> = OnceLock::new();
    let permit = SLOTS
        .get_or_init(|| Arc::new(tokio::sync::Semaphore::new(8)))
        .clone()
        .acquire_owned()
        .await
        .map_err(|_| Error {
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
