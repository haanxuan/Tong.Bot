//! 仅保存本账号的标量；连接代次切换不重置累计量。
use super::*;
use std::sync::atomic::{AtomicU64, AtomicUsize, Ordering::Relaxed};

#[derive(Default)]
pub(super) struct Counters {
    depth: AtomicUsize,
    peak: AtomicUsize,
    timeouts: AtomicU64,
    pressure_timeouts: AtomicU64,
    store_retries: AtomicU64,
    store_recovered: AtomicU64,
    store_failed: AtomicU64,
    store_exhausted: AtomicU64,
    store_unknown: AtomicU64,
    pub(super) members: Arc<crate::roster::MemberStats>,
}
impl Counters {
    pub(super) fn depth(&self, depth: usize) {
        self.depth.store(depth, Relaxed);
        if depth > self.peak.load(Relaxed) {
            self.peak.fetch_max(depth, Relaxed);
        }
    }
    pub(super) fn timeout(&self) {
        self.timeouts.fetch_add(1, Relaxed);
    }
    pub(super) fn pressure_timeout(&self) {
        self.pressure_timeouts.fetch_add(1, Relaxed);
    }
    pub(super) fn store_retry(&self) {
        self.store_retries.fetch_add(1, Relaxed);
    }
    pub(super) fn store_result(
        &self,
        result: &std::result::Result<Option<serde_json::Value>, crate::messages::ReceiveError>,
        retried: bool,
    ) {
        use crate::messages::ReceiveError;
        match result {
            Ok(Some(_)) if retried => {
                self.store_recovered.fetch_add(1, Relaxed);
            }
            Ok(_) => {}
            Err(error) => {
                self.store_failed.fetch_add(1, Relaxed);
                match error {
                    ReceiveError::Busy => {
                        self.store_exhausted.fetch_add(1, Relaxed);
                    }
                    ReceiveError::Unknown(_) => {
                        self.store_unknown.fetch_add(1, Relaxed);
                    }
                    ReceiveError::Failed(_) => {}
                }
            }
        }
    }
}
impl Account {
    pub(crate) fn diagnostics(&self, status: &Status) -> serde_json::Value {
        let counters = &self.diagnostics;
        let members = &counters.members;
        json!({
            "onlineSeconds": status.online_since.filter(|_| status.online).map(|start| start.elapsed().as_secs()),
            "reconnects": status.reconnects,
            "lastDisconnect": status.last_disconnect.map(|(code, at)| json!({"code":code,"at":at})),
            "receivedMessages": status.received_messages,
            "queueDepth": counters.depth.load(Relaxed), "queuePeak": counters.peak.load(Relaxed),
            "messageTimeouts": counters.timeouts.load(Relaxed),
            "pressureTimeouts": counters.pressure_timeouts.load(Relaxed),
            "messageStoreRetries": counters.store_retries.load(Relaxed),
            "messageStoreRecovered": counters.store_recovered.load(Relaxed),
            "messageStoreFailed": counters.store_failed.load(Relaxed),
            "messageStoreRetryExhausted": counters.store_exhausted.load(Relaxed),
            "messageStoreUnknown": counters.store_unknown.load(Relaxed),
            "memberHits": members.hits.load(Relaxed), "memberMisses": members.misses.load(Relaxed),
            "memberEvictions": members.evictions.load(Relaxed), "memberQueries": members.queries.load(Relaxed)
        })
    }
}
