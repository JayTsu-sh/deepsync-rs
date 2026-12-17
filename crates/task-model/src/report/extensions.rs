//! 消费历史报告时逐项归并，避免在 Web 或检查点中重新展开全部扩展名。

use serde::{
    Deserialize, Deserializer,
    de::{Error, SeqAccess, Visitor},
};
use std::{cmp::Ordering, fmt};

// 父级普通文件总量可能排在数组之后，先有界读取，再补齐历史报告未记录的空后缀。
use super::{
    EXTENSION_TOP_N, ErrorStats, ExtensionStatEntry, FileSizeRangeStatEntry, FinalStats, IncrementalDeltaStats,
    IntegritySummary, MAX_EXTENSION_KEY_BYTES, TimeRangeStatEntry,
};

#[derive(Deserialize)]
struct Input {
    integrity: Option<IntegritySummary>,
    #[serde(default)]
    skipped_count: u64,
    dirs: usize,
    dir_size: Option<i64>,
    regular_files: usize,
    regular_file_size: i64,
    symlinks: usize,
    symlink_size: Option<i64>,
    errors: ErrorStats,
    extension_stats: Option<Distribution>,
    time_range_stats: Option<Vec<TimeRangeStatEntry>>,
    file_size_range_stats: Option<Vec<FileSizeRangeStatEntry>>,
    incremental: Option<IncrementalDeltaStats>,
}

impl<'de> Deserialize<'de> for FinalStats {
    fn deserialize<D: Deserializer<'de>>(d: D) -> Result<Self, D::Error> {
        let input = Input::deserialize(d)?;
        let extension_stats = input
            .extension_stats
            .map(|value| value.finish(input.regular_files, input.regular_file_size))
            .transpose()
            .map_err(D::Error::custom)?;
        Ok(Self {
            integrity: input.integrity,
            skipped_count: input.skipped_count,
            dirs: input.dirs,
            dir_size: input.dir_size,
            regular_files: input.regular_files,
            regular_file_size: input.regular_file_size,
            symlinks: input.symlinks,
            symlink_size: input.symlink_size,
            errors: input.errors,
            extension_stats,
            time_range_stats: input.time_range_stats,
            file_size_range_stats: input.file_size_range_stats,
            incremental: input.incremental,
        })
    }
}

// 只有旧查询遗漏 NULL 后缀。标记字段在旧报告中均不存在。
#[derive(Deserialize)]
struct InputEntry {
    extension: String,
    count: usize,
    total_size: i64,
    is_other: Option<bool>,
    approximate: Option<bool>,
}

struct Distribution {
    legacy: bool,
    top: Vec<ExtensionStatEntry>,
    other: ExtensionStatEntry,
    empty: Option<ExtensionStatEntry>,
    sorted: bool,
}

impl Distribution {
    fn finish(mut self, count: usize, bytes: i64) -> Result<Vec<ExtensionStatEntry>, &'static str> {
        let mut missing = (count, bytes);
        for entry in self.top.iter().chain(self.empty.iter()).chain([&self.other]) {
            missing.0 = missing
                .0
                .checked_sub(entry.count)
                .ok_or("extension count exceeds file count")?;
            missing.1 = missing
                .1
                .checked_sub(entry.total_size)
                .ok_or("extension byte overflow")?;
        }
        if self.legacy && missing.0 > 0 && missing.1 >= 0 {
            let empty = if let Some(entry) = self.top.iter_mut().find(|entry| entry.extension.is_empty()) {
                entry
            } else {
                self.empty.get_or_insert_with(|| ExtensionStatEntry {
                    extension: String::new(),
                    is_other: false,
                    approximate: false,
                    count: 0,
                    total_size: 0,
                })
            };
            empty.count += missing.0;
            empty.total_size = empty
                .total_size
                .checked_add(missing.1)
                .ok_or("extension byte overflow")?;
        }
        if let Some(empty) = self.empty {
            self.top.push(empty);
        }
        // 旧报告只按字节排序，即使未截断也要统一并列顺序。新报告保留估算权重排名。
        if self.legacy || self.sorted {
            self.top.sort_unstable_by(rank);
            if self.top.len() > EXTENSION_TOP_N {
                let last = self.top.remove(EXTENSION_TOP_N);
                self.other.count += last.count;
                self.other.total_size = self
                    .other
                    .total_size
                    .checked_add(last.total_size)
                    .ok_or("extension byte overflow")?;
            }
        }
        if self.other.approximate {
            for entry in &mut self.top {
                entry.approximate = true;
            }
        }
        if self.other.count > 0 || self.other.total_size != 0 {
            self.top.push(self.other);
        }
        Ok(self.top)
    }
}

impl<'de> Deserialize<'de> for Distribution {
    fn deserialize<D: Deserializer<'de>>(d: D) -> Result<Self, D::Error> {
        d.deserialize_seq(DistributionVisitor)
    }
}

struct DistributionVisitor;

fn rank(a: &ExtensionStatEntry, b: &ExtensionStatEntry) -> Ordering {
    b.total_size
        .cmp(&a.total_size)
        .then_with(|| a.extension.cmp(&b.extension))
}

impl<'de> Visitor<'de> for DistributionVisitor {
    type Value = Distribution;

    fn expecting(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str("an extension distribution")
    }

    fn visit_seq<A: SeqAccess<'de>>(self, mut seq: A) -> Result<Distribution, A::Error> {
        let mut top = Vec::with_capacity(EXTENSION_TOP_N + 1);
        let mut other = ExtensionStatEntry {
            extension: "(others)".into(),
            count: 0,
            total_size: 0,
            approximate: false,
            is_other: true,
        };
        let mut sorted = false;
        let mut empty = None;
        let mut legacy = true;
        while let Some(raw) = seq.next_element::<InputEntry>()? {
            legacy &= raw.is_other.is_none() && raw.approximate.is_none();
            let entry = ExtensionStatEntry {
                extension: raw.extension,
                count: raw.count,
                total_size: raw.total_size,
                is_other: raw.is_other.unwrap_or_default(),
                approximate: raw.approximate.unwrap_or_default(),
            };
            let oversized = entry.extension.len() > MAX_EXTENSION_KEY_BYTES;
            other.approximate |= entry.approximate || oversized;
            let remainder = if entry.is_other || oversized {
                entry
            } else if top.len() < EXTENSION_TOP_N {
                // 有界报告已经按权重排序。近似排名不能用观测字节数重排。
                top.push(entry);
                continue;
            } else {
                if !sorted {
                    top.sort_unstable_by(rank);
                    sorted = true;
                }
                let index = top.partition_point(|v| rank(v, &entry).is_le());
                top.insert(index, entry);
                top.remove(EXTENSION_TOP_N)
            };
            if !remainder.is_other && remainder.extension.is_empty() {
                empty = Some(remainder);
                continue;
            }
            other.count = other
                .count
                .checked_add(remainder.count)
                .ok_or_else(|| A::Error::custom("extension count overflow"))?;
            other.total_size = other
                .total_size
                .checked_add(remainder.total_size)
                .ok_or_else(|| A::Error::custom("extension size overflow"))?;
        }
        Ok(Distribution {
            legacy,
            top,
            other,
            empty,
            sorted,
        })
    }
}
