//! 管理端专用的只读采样。不经过 open/initialize，不建库、不迁移、不持有空闲句柄。
use super::*;
use rusqlite::OpenFlags;
use std::{
    collections::BTreeMap,
    path::PathBuf,
    sync::Arc,
    time::{Duration, Instant, SystemTime},
};
use tokio::sync::Mutex;
use uuid::Uuid;

const BATCH: i64 = 512;
const REFRESH: Duration = Duration::from_secs(60);

#[derive(Default)]
pub(crate) struct Monitor(Arc<Mutex<BTreeMap<Uuid, Sample>>>);
struct Sample {
    next: Instant,
    created: Option<SystemTime>,
    bytes: u64,
    scan: Scan,
    view: Value,
}
#[derive(Default)]
struct Scan {
    last_id: i64,
    count: u64,
    first: Option<i64>,
    last: Option<i64>,
}

impl Monitor {
    pub async fn remove(&self, id: Uuid) {
        self.0.lock().await.remove(&id);
    }

    pub async fn snapshot(&self, root: PathBuf, mut ids: Vec<Uuid>) -> BTreeMap<Uuid, Value> {
        let mut cache = self.0.clone().lock_owned().await;
        // 锁仅用于合并管理请求，与账号表、消息连接池无关。删除实例也会等待只读句柄关闭。
        tokio::task::spawn_blocking(move || {
            let start = Instant::now();
            ids.sort_by_key(|id| cache.get(id).map(|s| s.next));
            for &id in &ids {
                if start.elapsed() >= Duration::from_millis(30)
                    || cache.get(&id).is_some_and(|s| s.next > start)
                {
                    break;
                }
                let entry = cache.entry(id).or_insert_with(|| Sample {
                    next: start,
                    created: None,
                    bytes: 0,
                    scan: Scan::default(),
                    view: Value::Null,
                });
                entry.refresh(&root.join(id.to_string()));
            }
            ids.into_iter()
                .filter_map(|id| cache.get(&id).map(|s| (id, s.view.clone())))
                .collect()
        })
        .await
        .unwrap_or_default()
    }
}

impl Sample {
    fn refresh(&mut self, root: &Path) {
        self.next = Instant::now() + REFRESH;
        self.view = Value::Null;
        // root 是已校验管理目录的 UUID 直属子目录，拒绝目录重定向及符号链接。
        if !std::fs::symlink_metadata(root).is_ok_and(|m| m.is_dir() && !m.is_symlink()) {
            return;
        }
        let Ok(path) = store::target(root, "messages.sqlite") else {
            return;
        };
        let Ok(meta) = path.metadata() else {
            self.scan = Scan::default();
            return;
        };
        let created = meta.created().ok();
        if self.created != created || meta.len() < self.bytes {
            self.scan = Scan::default();
        }
        self.created = created;
        self.bytes = meta.len();
        self.view = json!({"bytes": self.bytes, "sampledAt": crate::core::clock_micros().ok().map(|t| t/1000)});
        let deadline = Instant::now() + Duration::from_millis(6);
        match self.scan.advance(&path, deadline) {
            Ok(None) => {
                self.view["messageCount"] = json!(self.scan.count);
                self.view["earliestTime"] = json!(self.scan.first);
                self.view["latestTime"] = json!(self.scan.last);
            }
            Ok(Some(upper)) => {
                self.view["countUpperBound"] = json!(upper);
                self.next = Instant::now() + Duration::from_secs(5);
            }
            Err(_) => {} // 锁忙、未初始化或无法读取时，仅报告文件大小。
        }
    }
}

impl Scan {
    // 当前消息表只追加，既有记录只更新 event；若将来支持删除/改时间，必须同时失效此水位。
    // 每条语句独立结束读事务，不按 ID 推断时间先后，也不读取 event 列。
    fn advance(&mut self, path: &Path, deadline: Instant) -> rusqlite::Result<Option<i64>> {
        let conn = Connection::open_with_flags(
            path,
            OpenFlags::SQLITE_OPEN_READ_ONLY | OpenFlags::SQLITE_OPEN_NO_MUTEX,
        )?;
        conn.busy_timeout(Duration::ZERO)?;
        let upper: i64 =
            conn.query_row("SELECT coalesce(max(id),0) FROM messages", [], |r| r.get(0))?;
        if self.last_id > upper {
            *self = Self::default();
        }
        let mut query = conn.prepare(
            "SELECT max(id), count(*), min(timestamp), max(timestamp) FROM (
                SELECT id,timestamp FROM messages NOT INDEXED WHERE id>?1 AND id<=?2 ORDER BY id LIMIT ?3
            )",
        )?;
        while self.last_id < upper {
            let (id, count, first, last): (i64, u64, i64, i64) = query
                .query_row(params![self.last_id, upper, BATCH], |row| {
                    Ok((row.get(0)?, row.get(1)?, row.get(2)?, row.get(3)?))
                })?;
            self.last_id = id;
            self.count += count;
            self.first = Some(self.first.map_or(first, |t| t.min(first)));
            self.last = Some(self.last.map_or(last, |t| t.max(last)));
            if id < upper && Instant::now() >= deadline {
                return Ok(Some(upper));
            }
        }
        Ok(None)
    }
}

#[cfg(test)]
mod tests;
