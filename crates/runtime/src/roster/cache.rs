use super::{Kind, Snapshot};
use crate::memory::{json_heap, json_map_heap};
use std::{
    collections::HashMap,
    mem::size_of,
    sync::{Arc, LazyLock},
    time::Duration,
};
use tokio::sync::{OwnedSemaphorePermit, Semaphore};
use tokio::time::Instant;

const TTL: Duration = Duration::from_secs(60);
const MAX_BYTES: usize = 4 * 1024 * 1024;
const MAX_ENTRIES: usize = 16;
// 实测百人群约 24 KiB。允许 100 个活跃小群共存，实际容量仍由字节预算决定。
const MAX_GROUPS: usize = 128;
const RECHECK: Duration = Duration::from_secs(5);
static PROCESS_BUDGET: LazyLock<Arc<Semaphore>> =
    LazyLock::new(|| Arc::new(Semaphore::new(32 * 1024 * 1024)));

impl Snapshot {
    fn retained_bytes(&self) -> usize {
        size_of::<Self>()
            + match self {
                Self::Groups(rows) => {
                    rows.capacity() * size_of::<crate::core::contacts::JoinedGroup>()
                        + rows
                            .iter()
                            .map(|r| {
                                r.group_name.capacity()
                                    + r.group_remark.capacity()
                                    + r.group_memo.capacity()
                                    + r.group_description.capacity()
                            })
                            .sum::<usize>()
                }
                Self::Friends(roster) => {
                    roster.friends.capacity() * size_of::<crate::core::contacts::Friend>()
                        + roster.categories.capacity()
                            * size_of::<crate::core::contacts::FriendCategory>()
                        + roster
                            .friends
                            .iter()
                            .map(|f| {
                                f.uid.capacity()
                                    + f.nickname.capacity()
                                    + f.remark.capacity()
                                    + json_map_heap(&f.profile)
                            })
                            .sum::<usize>()
                        + roster
                            .categories
                            .iter()
                            .map(|c| c.name.capacity())
                            .sum::<usize>()
                }
                Self::Members {
                    members,
                    robot_ranges,
                } => {
                    members.capacity() * size_of::<crate::core::contacts::Member>()
                        + members
                            .iter()
                            .map(|m| {
                                m.uid.capacity()
                                    + m.nickname.capacity()
                                    + m.card.capacity()
                                    + m.title.capacity()
                            })
                            .sum::<usize>()
                        + std::mem::size_of_val(robot_ranges.as_ref())
                }
                Self::Detail(value) => json_heap(value),
            }
    }
}

struct Entry {
    expires: Instant,
    used: u64,
    reused: bool,
    bytes: usize,
    snapshot: Arc<Snapshot>,
    _budget: OwnedSemaphorePermit,
}
pub(super) struct Cache {
    pub(super) stats: Arc<super::MemberStats>,
    entries: HashMap<Kind, Entry>,
    bytes: usize,
    budget: Arc<Semaphore>,
    clock: u64,
    expiry: Option<Instant>,
    // 超预算的名单不持有快照，但仍需限制缺人补查和失败风暴。
    cooldowns: HashMap<Kind, (Instant, &'static str)>,
}
impl Default for Cache {
    fn default() -> Self {
        Self {
            entries: HashMap::new(),
            stats: Default::default(),
            bytes: 0,
            budget: PROCESS_BUDGET.clone(),
            clock: 0,
            expiry: None,
            cooldowns: HashMap::new(),
        }
    }
}
impl Cache {
    pub fn invalidate(&mut self, change: super::Change) {
        match change {
            super::Change::All => self.clear(),
            super::Change::Group(group) | super::Change::GroupInfo(group) => {
                if change.affects(Kind::Members(group)) {
                    self.remove(&Kind::Members(group));
                }
                self.remove(&Kind::GroupDetail(group));
                self.remove(&Kind::Groups);
            }
            super::Change::Contacts => {
                self.entries.retain(|&kind, entry| {
                    if change.affects(kind) {
                        self.bytes -= entry.bytes;
                        return false;
                    }
                    true
                });
            }
        }
    }
    pub fn clear(&mut self) {
        self.entries.clear();
        self.bytes = 0;
        self.cooldowns.clear();
        self.expiry = None;
    }
    pub fn remove(&mut self, kind: &Kind) {
        self.cooldowns.remove(kind);
        if let Some(old) = self.entries.remove(kind) {
            self.bytes -= old.bytes;
        }
    }
    pub fn deadline(&self) -> Option<Instant> {
        self.expiry
    }
    pub fn expire(&mut self, now: Instant) {
        if self.expiry.is_none_or(|at| at > now) {
            return;
        }
        self.cooldowns.retain(|_, (until, _)| *until > now);
        self.entries.retain(|kind, entry| {
            if entry.expires <= now {
                if matches!(kind, Kind::Members(_)) {
                    self.stats
                        .evictions
                        .fetch_add(1, std::sync::atomic::Ordering::Relaxed);
                }
                self.bytes -= entry.bytes;
                false
            } else {
                true
            }
        });
        self.expiry = self
            .entries
            .values()
            .map(|e| e.expires)
            .chain(self.cooldowns.values().map(|(at, _)| *at))
            .min();
    }
    pub fn get(&mut self, kind: &Kind, now: Instant) -> Option<&Arc<Snapshot>> {
        self.expire(now);
        let entry = self.entries.get_mut(kind);
        if matches!(kind, Kind::Members(_)) {
            let counter = if entry.is_some() {
                &self.stats.hits
            } else {
                &self.stats.misses
            };
            counter.fetch_add(1, std::sync::atomic::Ordering::Relaxed);
        }
        let entry = entry?;
        self.clock += 1;
        entry.used = self.clock;
        entry.reused = true;
        Some(&entry.snapshot)
    }
    pub fn cooldown(&self, kind: &Kind, now: Instant) -> Option<&'static str> {
        self.cooldowns
            .get(kind)
            .filter(|(until, _)| *until > now)
            .map(|(_, code)| *code)
    }
    pub fn backoff(&mut self, kind: Kind, now: Instant, code: &'static str) {
        if self.cooldowns.len() >= MAX_GROUPS
            && !self.cooldowns.contains_key(&kind)
            && let Some((&first, _)) = self.cooldowns.iter().min_by_key(|(_, (until, _))| *until)
        {
            self.cooldowns.remove(&first);
        }
        let until = now + RECHECK;
        self.cooldowns.insert(kind, (until, code));
        self.expiry = Some(self.expiry.map_or(until, |old| old.min(until)));
    }
    #[cfg(test)]
    fn recently_rechecked(&self, kind: &Kind, now: Instant) -> bool {
        self.cooldown(kind, now).is_some()
    }
    pub fn mark_rechecked(&mut self, kind: &Kind, now: Instant) {
        self.backoff(*kind, now, "MEMBER_NOT_IN_ROSTER");
    }
    pub fn insert(&mut self, kind: Kind, (now, snapshot): (Instant, Arc<Snapshot>)) {
        self.expire(now);
        self.remove(&kind);
        let bytes = snapshot.retained_bytes() + size_of::<(Kind, Entry)>() + 2 * size_of::<usize>();
        // 资料和名单各有独立条数。允许借用空闲空间；双方都有负载时按 1:3 保护。
        let member = matches!(kind, Kind::Members(_));
        let same = |k: &Kind| matches!(k, Kind::Members(_)) == member;
        let limit = if member { MAX_GROUPS } else { MAX_ENTRIES };
        let reserved = if member {
            MAX_BYTES / 4
        } else {
            MAX_BYTES * 3 / 4
        };
        let available = MAX_BYTES.min(self.bytes + self.budget.available_permits());
        let mut other_bytes: usize = self
            .entries
            .iter()
            .filter(|(k, _)| !same(k))
            .map(|(_, e)| e.bytes)
            .sum();
        if bytes + other_bytes.min(reserved) > available {
            return;
        }
        let mut count = self.entries.keys().filter(|k| same(k)).count();
        while count >= limit || self.bytes + bytes > available {
            // 初始化逐群遍历只写一次；二次命中的热点优先保留，命中不延长 TTL。
            let victim = self
                .entries
                .iter()
                .filter(|(k, e)| {
                    same(k) || (count < limit && other_bytes.saturating_sub(e.bytes) >= reserved)
                })
                .min_by_key(|(k, e)| (same(k), e.reused, e.used))
                .map(|(&k, e)| (k, e.bytes));
            let Some((old, size)) = victim else { return };
            if same(&old) {
                count -= 1;
            } else {
                other_bytes -= size;
            }
            if matches!(old, Kind::Members(_)) {
                self.stats
                    .evictions
                    .fetch_add(1, std::sync::atomic::Ordering::Relaxed);
            }
            self.remove(&old);
        }
        let Ok(budget) = self.budget.clone().try_acquire_many_owned(bytes as u32) else {
            return;
        };
        self.bytes += bytes;
        self.clock += 1;
        self.expiry = Some(self.expiry.map_or(now + TTL, |old| old.min(now + TTL)));
        self.entries.insert(
            kind,
            Entry {
                expires: now + TTL,
                used: self.clock,
                reused: false,
                bytes,
                snapshot,
                _budget: budget,
            },
        );
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    fn detail(bytes: usize) -> Arc<Snapshot> {
        Arc::new(Snapshot::Detail(serde_json::Value::String(
            "x".repeat(bytes),
        )))
    }
    fn members(count: u32) -> Arc<Snapshot> {
        let mut rows = Vec::new();
        for user_id in 1..=count {
            rows.push(crate::core::contacts::Member {
                user_id,
                uid: "u_0123456789012345678901".into(),
                nickname: "用户昵称".into(),
                card: "群名片".into(),
                title: String::new(),
                title_expire_time: None,
                role: "member",
                level: 1,
                join_time: 0,
                last_sent_time: 0,
                shut_up_timestamp: 0,
            });
        }
        Arc::new(Snapshot::Members {
            members: rows,
            robot_ranges: Arc::new([]),
        })
    }

    #[test]
    fn scan_keeps_hot_members_and_separates_profiles_without_renewing_permissions() {
        let now = Instant::now();
        let mut cache = Cache::default();
        for group in 0..500 {
            cache.insert(Kind::Members(group), (now, members(100)));
            if group < 10 {
                assert!(cache.get(&Kind::Members(group), now).is_some());
            }
        }
        assert_eq!(cache.entries.len(), MAX_GROUPS);
        assert!(cache.get(&Kind::Members(10), now).is_none());
        for i in 0..100 {
            cache.insert(Kind::Profile(i), (now, detail(100)));
        }
        assert_eq!(cache.entries.len(), MAX_GROUPS + MAX_ENTRIES);
        cache.invalidate(super::super::Change::Contacts);
        assert_eq!(cache.entries.len(), MAX_GROUPS);
        for group in 0..10 {
            assert!(
                cache
                    .get(&Kind::Members(group), now + TTL - Duration::from_secs(1))
                    .is_some()
            );
        }
        cache.expire(now + TTL);
        use std::sync::atomic::Ordering::Relaxed;
        assert!(cache.stats.hits.load(Relaxed) > 0);
        assert!(cache.stats.misses.load(Relaxed) > 0);
        assert!(cache.stats.evictions.load(Relaxed) > MAX_GROUPS as u64);
        assert!(cache.entries.is_empty());
        assert_eq!(cache.bytes, 0);
    }

    #[test]
    fn mixed_rosters_respect_shared_and_per_account_bytes_and_drop_cleanly() {
        let now = Instant::now();
        let cap = 32 * 1024 * 1024;
        let budget = Arc::new(Semaphore::new(cap));
        let mut accounts = Vec::new();
        for _ in 0..12 {
            let mut cache = Cache {
                budget: budget.clone(),
                ..Cache::default()
            };
            for group in 0..100 {
                let snapshot = members(if group % 2 == 0 { 100 } else { 500 });
                cache.insert(Kind::Members(group), (now, snapshot));
                assert!(cache.bytes <= MAX_BYTES);
            }
            assert!(cache.entries.len() < 100);
            accounts.push(cache);
        }
        let charged = accounts.iter().map(|c| c.bytes).sum::<usize>();
        assert_eq!(charged + budget.available_permits(), cap);
        assert!(charged > 7 * MAX_BYTES);
        let huge = members(30000);
        accounts[0].insert(Kind::Members(101), (now, huge.clone()));
        assert_eq!(Arc::strong_count(&huge), 1);
        assert_eq!(
            accounts[0].bytes,
            accounts[0].entries.values().map(|e| e.bytes).sum::<usize>()
        );
        drop(accounts);
        assert_eq!(budget.available_permits(), cap);
    }

    #[test]
    #[ignore = "手动测量：固定名单大小，三轮顺序访问，均处于同一有效期内"]
    fn simulate_roster_workload() {
        for (groups, count) in [(10, 100), (50, 100), (100, 100), (100, 500), (500, 100)] {
            let mut cache = Cache::default();
            let mut misses = 0;
            let mut peak = 0;
            let start = Instant::now();
            for i in 0..3 * groups {
                let now = start + Duration::from_millis(i.into());
                let kind = Kind::Members(i % groups);
                if cache.get(&kind, now).is_none() {
                    misses += 1;
                    cache.insert(kind, (now, members(count)));
                }
                peak = peak.max(cache.bytes);
            }
            println!(
                "群={groups} 每群={count} 访问={} 未命中={misses} 保留={} 峰值计费字节={peak}",
                3 * groups,
                cache.entries.len()
            );
        }
    }
    #[test]
    fn sender_recheck_cooldown_is_scoped_to_the_current_group_snapshot() {
        let mut cache = Cache::default();
        let now = Instant::now();
        let kind = Kind::Members(1);
        cache.insert(kind, (now, detail(10)));
        cache.insert(Kind::Members(2), (now, detail(10)));
        assert!(!cache.recently_rechecked(&kind, now));
        cache.mark_rechecked(&kind, now);
        assert!(cache.recently_rechecked(&kind, now + Duration::from_secs(4)));
        assert!(!cache.recently_rechecked(&kind, now + Duration::from_secs(5)));
        assert!(!cache.recently_rechecked(&Kind::Members(2), now));
        cache.remove(&kind);
        assert!(cache.get(&kind, now).is_none());
        assert!(cache.get(&Kind::Members(2), now).is_some());
        cache.insert(kind, (now, detail(10)));
        assert!(!cache.recently_rechecked(&kind, now));
    }

    #[test]
    fn process_budget_is_shared_and_returned_on_eviction_and_drop() {
        let budget = Arc::new(Semaphore::new(8192));
        let mut first = Cache {
            budget: budget.clone(),
            ..Cache::default()
        };
        let mut second = Cache {
            budget: budget.clone(),
            ..Cache::default()
        };
        let now = Instant::now();
        first.insert(Kind::Profile(1), (now, detail(4096)));
        second.insert(Kind::Profile(2), (now, detail(4096)));
        assert!(second.entries.is_empty());
        first.clear();
        assert_eq!(budget.available_permits(), 8192);
        second.insert(Kind::Profile(2), (now, detail(4096)));
        assert_eq!(second.entries.len(), 1);
        drop(second);
        assert_eq!(budget.available_permits(), 8192);
    }
    #[test]
    fn expiry_releases_the_last_snapshot_without_another_query() {
        let mut cache = Cache::default();
        let now = Instant::now();
        let snapshot = detail(4096);
        let weak = Arc::downgrade(&snapshot);
        cache.insert(Kind::Profile(1), (now, snapshot));
        assert_eq!(cache.deadline(), Some(now + TTL));
        cache.expire(now + TTL);
        assert!(weak.upgrade().is_none());
        assert_eq!(cache.bytes, 0);
        assert_eq!(cache.deadline(), None);
    }
    #[test]
    fn budget_evicts_oldest_and_oversize_results_are_not_retained() {
        let now = Instant::now();
        let mut cache = Cache::default();
        for id in 0..6 {
            cache.insert(
                Kind::Profile(id),
                (now + Duration::from_millis(id.into()), detail(1024 * 1024)),
            );
        }
        assert!(cache.bytes <= MAX_BYTES);
        assert!(cache.get(&Kind::Profile(0), now).is_none());
        assert!(cache.get(&Kind::Profile(5), now).is_some());
        let large = detail(MAX_BYTES);
        cache.insert(Kind::Profile(5), (now, large.clone()));
        assert!(cache.get(&Kind::Profile(5), now).is_none());
        assert_eq!(Arc::strong_count(&large), 1);
        cache.clear();
        assert_eq!(cache.bytes, 0);
    }
    #[test]
    fn entry_limit_and_replacement_accounting_stay_bounded() {
        let now = Instant::now();
        let mut cache = Cache::default();
        for id in 0..100 {
            cache.insert(
                Kind::Profile(id),
                (now + Duration::from_millis(id.into()), detail(10)),
            );
        }
        assert_eq!(cache.entries.len(), MAX_ENTRIES);
        cache.insert(Kind::Profile(99), (now, detail(20)));
        assert_eq!(
            cache.bytes,
            cache.entries.values().map(|e| e.bytes).sum::<usize>()
        );
    }
}
