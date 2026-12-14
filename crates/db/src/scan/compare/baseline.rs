//! 按观察位置保存比较结论，不保留响应中的路径、版本和元数据。
use super::{Baseline, ChangeKind, ObservedItem};
use crate::Result;
use crate::execution::queries::check_scan_cancellation;
use crate::execution::read::read_quorum;
use clickhouse::query::Query;
use std::borrow::Cow;
use tokio::task::yield_now;

#[derive(Clone, Copy)]
pub(super) enum Comparison {
    Missing,
    Matched(Option<ChangeKind>),
    IdentityChanged { previous_generation: bool },
}

fn key(item: &ObservedItem) -> (Cow<'_, str>, &str) {
    let view = item.view();
    (view.path_key(), view.version_id())
}

pub(super) async fn compare_rows(query: Query, items: &[ObservedItem], by_handle: bool) -> Result<Vec<Comparison>> {
    // 同一路径的多个版本可能乱序。只排序下标，事件仍按源交付顺序生成。
    let mut order: Vec<_> = (0..items.len()).collect();
    order.sort_unstable_by(|&a, &b| key(&items[a]).cmp(&key(&items[b])));
    let order = order.as_slice();
    read_quorum(query, |query| async move {
        let mut results = vec![Comparison::Missing; items.len()];
        let mut cursor = query.fetch::<Baseline>()?;
        let mut next = 0;
        let mut count = 0usize;
        while let Some(row) = cursor.next().await? {
            if count.is_multiple_of(1024) {
                yield_now().await;
                check_scan_cancellation()?;
            }
            count += 1;
            let target = (Cow::Borrowed(row.relative_path.as_str()), row.version_id.as_str());
            // 有序响应沿用游标。跳行、乱序或重复时回到首个匹配位置，最后一行生效。
            if order.get(next).is_none_or(|&i| key(&items[i]) != target) {
                next = order.partition_point(|&i| key(&items[i]) < target);
            }
            while let Some(&i) = order.get(next) {
                if key(&items[i]) != target {
                    break;
                }
                results[i] = if by_handle && row.identity_changed {
                    Comparison::IdentityChanged {
                        previous_generation: row.previous_generation,
                    }
                } else {
                    Comparison::Matched(row.change(&items[i]))
                };
                next += 1;
            }
        }
        check_scan_cancellation()?;
        Ok(results)
    })
    .await
}
