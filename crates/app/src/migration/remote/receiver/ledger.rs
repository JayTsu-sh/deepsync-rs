use std::collections::{HashMap, HashSet};

use super::{Arc, ObservedEntry, Result, StorageError, TransferDecision, protocol};

const MAX_LINK_BYTES: usize = 48 * 1024 * 1024;
const MAX_PENDING_LINKS: usize = 65_536;

#[derive(Debug)]
struct PendingLink {
    decision: TransferDecision,
    observed: Arc<ObservedEntry>,
    bytes: usize,
}

/// 一次会话的请求与终态账本。
///
/// 所有结束判断都通过该类型完成，避免消息分支各自复制计数与 `TransferDone` 条件。
#[derive(Debug, Default)]
pub(super) struct TransferLedger {
    links: HashMap<i32, PendingLink>,
    link_bytes: usize,
    requested: u64,
    completed: u64,
    transfer_done_seen: bool,
    failed: bool,
    // 请求按清单编号递增注册，只有仍在途的编号可以在较大编号结束后继续完成。
    pending: HashSet<i32>,
    awaiting_disk: HashSet<i32>,
    highest_settled: Option<i32>,
}

impl TransferLedger {
    pub(super) fn receiving(&self) -> bool {
        self.pending.len() > self.awaiting_disk.len()
    }

    pub(super) fn pending(&self, ndx: i32) -> bool {
        self.pending.contains(&ndx)
    }

    pub(super) fn submitted(&mut self, ndx: i32) {
        self.awaiting_disk.insert(ndx);
    }

    pub(super) fn disk_finished(&mut self, ndx: i32) {
        self.awaiting_disk.remove(&ndx);
    }

    pub(super) fn check_payload(&mut self, ndx: i32) -> Result<()> {
        if self.awaiting_disk.contains(&ndx) {
            self.fail();
            return Err(protocol("Payload after commit before disk acknowledgement"));
        }
        Ok(())
    }

    pub(super) fn terminated(&self, ndx: i32) -> bool {
        self.highest_settled.is_some_and(|last| ndx <= last) && !self.pending(ndx)
    }

    pub(super) fn record_request(&mut self, ndx: i32) {
        self.pending.insert(ndx);
        self.requested += 1;
    }

    pub(super) fn request_link(
        &mut self, ndx: i32, decision: TransferDecision, observed: &Arc<ObservedEntry>,
    ) -> Result<()> {
        if self.links.len() >= MAX_PENDING_LINKS || self.pending(ndx) || self.terminated(ndx) {
            return Err(protocol("Pending link limit exceeded or duplicate request"));
        }
        // 目录页内不等待回包，避免和发送端互相阻塞。按目标观察快照计费，超限终止会话。
        let bytes = observed
            .try_encode_snapshot()
            .map_err(StorageError::ModelValue)?
            .as_bytes()
            .len();
        if bytes > MAX_LINK_BYTES - self.link_bytes {
            return Err(protocol("Pending link byte limit exceeded"));
        }
        self.link_bytes += bytes;
        self.links.insert(
            ndx,
            PendingLink {
                decision,
                observed: observed.clone(),
                bytes,
            },
        );
        self.record_request(ndx);
        Ok(())
    }

    pub(super) fn take_link(&mut self, ndx: i32) -> Option<(TransferDecision, Arc<ObservedEntry>)> {
        let link = self.links.remove(&ndx)?;
        self.link_bytes -= link.bytes;
        Some((link.decision, link.observed))
    }

    /// 记录带 ndx 的首次终态；重复终态不改变完成计数。
    pub(super) fn record_terminal(&mut self, ndx: i32) -> bool {
        if self.terminated(ndx) {
            return false;
        }
        self.disk_finished(ndx);
        self.take_link(ndx);
        if !self.pending.remove(&ndx) {
            self.failed = true;
            if self.requested != 0 {
                return false;
            }
        }
        self.highest_settled = Some(self.highest_settled.map_or(ndx, |last| last.max(ndx)));
        self.completed += 1;
        true
    }

    pub(super) fn fail(&mut self) {
        self.failed = true;
    }

    pub(super) fn successful(&self) -> bool {
        !self.failed && self.transfer_done_seen && self.completed == self.requested
    }

    pub(super) fn record_unindexed_terminal(&mut self) {
        self.fail();
        self.completed += 1;
    }

    pub(super) fn observe_transfer_done(&mut self) -> Result<bool> {
        if self.transfer_done_seen {
            return Err(protocol("Duplicate transfer terminal"));
        }
        self.transfer_done_seen = true;
        Ok(self.is_complete())
    }

    pub(super) fn is_complete(&self) -> bool {
        self.transfer_done_seen && self.completed >= self.requested
    }

    pub(super) fn counts(&self) -> (u64, u64) {
        (self.completed, self.requested)
    }
}
