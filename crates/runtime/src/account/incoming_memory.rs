//! Separate process budgets for expanded messages and their queued wire data.
//! Excess wire data spills to private temporary files, removed on drop. Queue
//! depth, acknowledgement, full content and delivery ordering stay unchanged.
use super::*;
use std::{
    io::{Read, Write},
    path::Path,
    sync::LazyLock,
};
use tokio::sync::{OwnedSemaphorePermit, Semaphore};
mod estimate;
mod spool;

const BUDGET: usize = 8 * 1024 * 1024;
static DECODED: LazyLock<Arc<Semaphore>> = LazyLock::new(|| Arc::new(Semaphore::new(BUDGET)));
static QUEUED: LazyLock<Arc<Semaphore>> = LazyLock::new(|| Arc::new(Semaphore::new(BUDGET)));
static IO_JOBS: LazyLock<Arc<Semaphore>> = LazyLock::new(|| Arc::new(Semaphore::new(4)));

#[cfg(test)]
pub(super) async fn hold_io() -> OwnedSemaphorePermit {
    IO_JOBS.clone().acquire_many_owned(4).await.unwrap()
}

/// 在第一次解码时只保留路由，等到会话队首再申请展开预算。
#[derive(Clone, Copy, PartialEq, Eq)]
pub(super) enum Chat {
    Group(u32),
    Private(Option<u32>),
}
impl Chat {
    fn of(message: &core::message::Message, owner: &str) -> Self {
        if message.kind == "group" {
            return Self::Group(
                message
                    .group_uin
                    .as_deref()
                    .and_then(|v| v.parse().ok())
                    .unwrap_or_default(),
            );
        }
        let peer = if message.sender_uin.as_deref() == Some(owner) {
            message.recipient_uin.as_deref()
        } else {
            message.sender_uin.as_deref()
        };
        Self::Private(peer.and_then(|v| v.parse().ok()))
    }

    pub fn conflicts(self, other: Self) -> bool {
        // 撤回可能只有尚未入库的 UID。此时只在私聊之间建立临时屏障。
        match (self, other) {
            (Self::Private(a), Self::Private(b)) => a.is_none() || b.is_none() || a == b,
            _ => self == other,
        }
    }
}

pub(super) struct Raw {
    pub chat: Chat,
    sender: Option<u32>,
    bytes: Vec<u8>,
    charge: u32,
    budget: Option<OwnedSemaphorePermit>,
}
impl Raw {
    pub fn new(bytes: Vec<u8>, message: &core::message::Message, owner: &str) -> Self {
        let charge = estimate::estimate(message, bytes.len()) as u32;
        Self {
            chat: Chat::of(message, owner),
            sender: message.sender_uin.as_deref().and_then(|n| n.parse().ok()),
            bytes,
            charge,
            budget: None,
        }
    }
    #[cfg(test)]
    pub fn with_max_charge(mut self) -> Self {
        self.charge = BUDGET as u32;
        self
    }
    pub fn with_budget(mut self, budget: Option<OwnedSemaphorePermit>) -> Self {
        self.budget = budget;
        self
    }
    fn unpacked(self) -> Pending {
        Pending {
            sender: self.sender,
            wire: Wire::Plain(self.bytes),
            charge: self.charge,
            _queued: self.budget,
        }
    }
}

async fn blocking<T: Send + 'static>(
    work: impl FnOnce() -> Result<T> + Send + 'static,
) -> Result<T> {
    blocking_with(IO_JOBS.clone(), work).await
}
async fn blocking_with<T: Send + 'static>(
    slots: Arc<Semaphore>,
    work: impl FnOnce() -> Result<T> + Send + 'static,
) -> Result<T> {
    let permit = slots.acquire_owned().await.map_err(|_| Error {
        code: "MESSAGE_BUFFER_CLOSED",
    })?;
    blocking_started(permit, work).await
}
async fn blocking_started<T: Send + 'static>(
    permit: OwnedSemaphorePermit,
    work: impl FnOnce() -> Result<T> + Send + 'static,
) -> Result<T> {
    tokio::task::spawn_blocking(move || {
        // Cancellation must not release this slot while blocking I/O still runs.
        let _permit = permit;
        work()
    })
    .await
    .map_err(|_| Error {
        code: "MESSAGE_BUFFER_IO",
    })?
}

enum Wire {
    Plain(Vec<u8>),
    Deflated {
        bytes: Vec<u8>,
        len: usize,
    },
    Spilled {
        slot: spool::Slot,
        decoded: Option<usize>,
    },
}
impl Wire {
    fn pack(raw: Vec<u8>) -> Self {
        if raw.len() >= 4096 && Self::compressible(&raw) {
            let mut encoder =
                flate2::write::DeflateEncoder::new(Vec::new(), flate2::Compression::fast());
            if encoder.write_all(&raw).is_ok()
                && let Ok(mut bytes) = encoder.finish()
                && bytes.len() < raw.len() * 7 / 8
            {
                bytes.shrink_to_fit();
                return Self::Deflated {
                    bytes,
                    len: raw.len(),
                };
            }
        }
        Self::Plain(raw)
    }
    fn compressible(raw: &[u8]) -> bool {
        // A small trial avoids spending CPU compressing random/media payloads
        // while the transport queue waits. Skipping compression is lossless.
        let sample = &raw[..raw.len().min(2048)];
        let mut encoder =
            flate2::write::DeflateEncoder::new(Vec::new(), flate2::Compression::fast());
        encoder.write_all(sample).is_ok()
            && encoder
                .finish()
                .is_ok_and(|packed| packed.len() < sample.len() / 2)
    }
    fn retained_bytes(&self) -> usize {
        match self {
            Self::Plain(bytes) | Self::Deflated { bytes, .. } => bytes.capacity(),
            Self::Spilled { .. } => 0,
        }
    }
    fn spill(&mut self, root: &Path, spool: &mut spool::Spool) -> std::io::Result<()> {
        let (bytes, decoded) = match self {
            Self::Plain(bytes) => (bytes.as_slice(), None),
            Self::Deflated { bytes, len } => (bytes.as_slice(), Some(*len)),
            Self::Spilled { .. } => return Ok(()),
        };
        // The account already owns this validated private directory. tempfile
        // uses anonymous/unlinked files when supported and closes on every drop.
        let slot = spool.write(root, bytes)?;
        *self = Self::Spilled { slot, decoded };
        Ok(())
    }
    fn unpack(self) -> Result<Vec<u8>> {
        match self {
            Self::Plain(raw) => Ok(raw),
            Self::Spilled { slot, decoded } => {
                let raw = slot.read().map_err(|_| Error {
                    code: "MESSAGE_BUFFER_IO",
                })?;
                drop(slot);
                match decoded {
                    Some(len) => Self::Deflated { bytes: raw, len }.unpack(),
                    None => Ok(raw),
                }
            }
            Self::Deflated { bytes, len } => {
                let mut raw = Vec::with_capacity(len);
                flate2::read::DeflateDecoder::new(bytes.as_slice())
                    .take(len as u64 + 1)
                    .read_to_end(&mut raw)
                    .map_err(|_| Error {
                        code: "MESSAGE_BUFFER_INVALID",
                    })?;
                check(raw.len() == len, "MESSAGE_BUFFER_INVALID")?;
                Ok(raw)
            }
        }
    }
}

/// 补全成功后只保留目标成员，不把整个群的快照带入解码等待队列。
pub(super) fn name_budget(bytes: usize) -> Option<OwnedSemaphorePermit> {
    QUEUED
        .clone()
        .try_acquire_many_owned(bytes.try_into().ok()?)
        .ok()
}

pub(super) struct Pending {
    pub sender: Option<u32>,
    wire: Wire,
    charge: u32,
    _queued: Option<OwnedSemaphorePermit>,
}
#[derive(Default)]
pub(super) struct Buffer {
    spool: spool::Spool,
}
impl Buffer {
    pub async fn enqueue(
        mut self,
        raw: Raw,
        store: Store,
        draining: CancellationToken,
    ) -> Result<(Self, Pending)> {
        // 已开始的文件操作必须等完。尚在排队时改走原始字节路径，既不丢消息，
        // 也不为即将排空的数据再等压缩或临时文件写入名额。
        let permit = tokio::select! {
            biased;
            _ = draining.cancelled() => return Ok((self, raw.unpacked())),
            permit = IO_JOBS.clone().acquire_owned() => {
                permit.map_err(|_| Error { code: "MESSAGE_BUFFER_CLOSED" })?
            },
        };
        blocking_started(permit, move || {
            // Keep the account directory owned until the disk operation finishes.
            let store_owner = store;
            let pending = self.pack(raw, &store_owner.root);
            Ok((self, pending))
        })
        .await
    }
    fn pack(&mut self, raw: Raw, root: &Path) -> Pending {
        let charge = raw.charge;
        let mut wire = Wire::pack(raw.bytes);
        let mut queued = QUEUED
            .clone()
            .try_acquire_many_owned(wire.retained_bytes().min(u32::MAX as usize) as u32)
            .ok();
        if queued.is_none() && wire.spill(root, &mut self.spool).is_err() {
            // 落临时文件失败时仍保留传输字节额度，防止多账号同时退化为无限制缓冲。
            queued = raw.budget;
            // Preserve delivery if the disk is full or unavailable. The existing
            // per-account queue length still bounds retention; don't drop data.
            tracing::warn!(
                code = "MESSAGE_BUFFER_SPILL_FAILED",
                operation = "message-buffer"
            );
        }
        Pending {
            sender: raw.sender,
            wire,
            charge,
            _queued: queued,
        }
    }
}
impl Pending {
    pub async fn admit(self) -> Result<(core::message::Message, OwnedSemaphorePermit)> {
        self.admit_with(DECODED.clone()).await
    }
    async fn admit_with(
        self,
        budget: Arc<Semaphore>,
    ) -> Result<(core::message::Message, OwnedSemaphorePermit)> {
        let permit = budget
            .acquire_many_owned(self.charge)
            .await
            .map_err(|_| Error {
                code: "MESSAGE_BUFFER_CLOSED",
            })?;
        // 小包不再为第二次解码占一个阻塞任务；解压和文件读取仍由全局限流。
        if let Wire::Plain(bytes) = &self.wire
            && bytes.len() < 4096
        {
            return Ok((core::message::decode(bytes)?, permit));
        }
        blocking(move || {
            let raw = self.wire.unpack()?;
            drop(self._queued);
            let message = core::message::decode(&raw)?;
            drop(raw);
            Ok((message, permit))
        })
        .await
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    #[tokio::test]
    async fn cancelled_blocking_work_keeps_its_slot_until_it_exits() {
        let slots = Arc::new(Semaphore::new(1));
        let (started, wait_started) = tokio::sync::oneshot::channel();
        let (finish, wait_finish) = std::sync::mpsc::channel();
        let job_slots = slots.clone();
        let job = tokio::spawn(async move {
            blocking_with(job_slots, move || {
                started.send(()).unwrap();
                wait_finish.recv().unwrap();
                Ok(())
            })
            .await
        });
        wait_started.await.unwrap();
        job.abort();
        assert!(job.await.unwrap_err().is_cancelled());
        assert_eq!(slots.available_permits(), 0);
        finish.send(()).unwrap();
        let permit = tokio::time::timeout(Duration::from_secs(2), slots.clone().acquire_owned())
            .await
            .unwrap()
            .unwrap();
        drop(permit);
        assert_eq!(slots.available_permits(), 1);
    }
    #[tokio::test]
    async fn budget_wait_cancel_and_decode_failure_release_all_permits() {
        use crate::core::codec::{bytes as b, uint as u};
        let raw = [
            b(1, [u(1, 23456789), u(5, 12345678)].concat()),
            b(2, [u(1, 166), u(4, 1), u(5, 1), u(6, 100)].concat()),
            b(3, b(1, b(2, b(1, b(1, "x".repeat(65536)))))),
        ]
        .concat();
        let root = tempfile::tempdir().unwrap();
        let mut buffer = Buffer::default();
        let message = core::message::decode(&raw).unwrap();
        let pending = buffer.pack(Raw::new(raw.clone(), &message, "12345678"), root.path());
        let charge = pending.charge as usize;
        let budget = Arc::new(Semaphore::new(charge));
        let held = budget
            .clone()
            .acquire_many_owned(charge as u32)
            .await
            .unwrap();
        let mut wait = Box::pin(pending.admit_with(budget.clone()));
        assert!(futures_util::poll!(&mut wait).is_pending());
        drop(wait);
        drop(held);
        assert_eq!(budget.available_permits(), charge);
        let (message, held) = buffer
            .pack(Raw::new(raw, &message, "12345678"), root.path())
            .admit_with(budget.clone())
            .await
            .unwrap();
        assert_eq!(message.text, "x".repeat(65536));
        assert_eq!(budget.available_permits(), 0);
        drop(held);
        assert!(
            Pending {
                sender: None,
                wire: Wire::Plain(vec![255]),
                charge: charge as u32,
                _queued: None
            }
            .admit_with(budget.clone())
            .await
            .is_err()
        );
        assert_eq!(budget.available_permits(), charge);
    }
    #[test]
    fn pressure_buffer_is_lossless_for_text_binary_and_small_packets() {
        let root = tempfile::tempdir().unwrap();
        let mut binary = Vec::new();
        let mut random = 123456789u32;
        for _ in 0..65536 {
            random ^= random << 13;
            random ^= random >> 17;
            random ^= random << 5;
            binary.push(random as u8);
        }
        for original in [
            vec![],
            vec![7; 37],
            "中文消息".repeat(10000).into_bytes(),
            binary,
        ] {
            let packed = Wire::pack(original.clone());
            assert_eq!(packed.unpack().unwrap(), original);
            let mut spilled = Wire::pack(original.clone());
            spilled
                .spill(root.path(), &mut spool::Spool::default())
                .unwrap();
            assert_eq!(spilled.retained_bytes(), 0);
            assert_eq!(spilled.unpack().unwrap(), original);
            assert_eq!(std::fs::read_dir(root.path()).unwrap().count(), 0);
            let mut failed = Wire::pack(original.clone());
            assert!(
                failed
                    .spill(&root.path().join("missing"), &mut spool::Spool::default())
                    .is_err()
            );
            assert_eq!(failed.unpack().unwrap(), original);
        }
        let packed = Wire::pack(vec![b'x'; 65536]);
        assert!(matches!(&packed, Wire::Deflated { bytes, .. } if bytes.len() < 1024));
        assert_eq!(packed.unpack().unwrap(), vec![b'x'; 65536]);
    }
}
