use std::collections::HashSet;

/// 一次会话的请求与终态账本。
///
/// 所有结束判断都通过该类型完成，避免消息分支各自复制计数与 `TransferDone` 条件。
#[derive(Debug, Default)]
pub(super) struct TransferLedger {
    requested: u64,
    completed: u64,
    transfer_done_seen: bool,
    terminated_ndx: HashSet<i32>,
}

impl TransferLedger {
    pub(super) fn terminated(&self, ndx: i32) -> bool {
        self.terminated_ndx.contains(&ndx)
    }

    pub(super) fn record_request(&mut self) {
        self.requested += 1;
    }

    /// 记录带 ndx 的首次终态；重复终态不改变完成计数。
    pub(super) fn record_terminal(&mut self, ndx: i32) -> bool {
        if !self.terminated_ndx.insert(ndx) {
            return false;
        }
        self.completed += 1;
        true
    }

    /// 记录协议中不携带 ndx 的 entry 终态（例如符号链接）。
    pub(super) fn record_unindexed_terminal(&mut self) {
        self.completed += 1;
    }

    pub(super) fn observe_transfer_done(&mut self) {
        self.transfer_done_seen = true;
    }

    pub(super) fn is_complete(&self) -> bool {
        self.transfer_done_seen && self.completed >= self.requested
    }

    pub(super) fn counts(&self) -> (u64, u64) {
        (self.completed, self.requested)
    }
}
