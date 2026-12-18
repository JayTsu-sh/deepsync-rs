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
    // 只有超出候选容量后才维护有序 Top N。
    truncated: bool,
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
        // 旧版增量复制按段计字节，末段才计文件。中途退出可能只缺无后缀的字节数。
        if self.legacy && missing.1 >= 0 && (missing.0 > 0 || missing.1 > 0) {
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
        if self.legacy || self.truncated {
            self.top.sort_unstable_by(rank);
            if self.top.len() > EXTENSION_TOP_N {
                let last = self.top.remove(EXTENSION_TOP_N);
                add_totals(&mut self.other, &last)?;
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

fn add_totals(target: &mut ExtensionStatEntry, entry: &ExtensionStatEntry) -> Result<(), &'static str> {
    target.count = target
        .count
        .checked_add(entry.count)
        .ok_or("extension count overflow")?;
    target.total_size = target
        .total_size
        .checked_add(entry.total_size)
        .ok_or("extension size overflow")?;
    Ok(())
}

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
        let mut top: Vec<ExtensionStatEntry> = Vec::with_capacity(EXTENSION_TOP_N + 1);
        let mut other = ExtensionStatEntry {
            extension: "(others)".into(),
            count: 0,
            total_size: 0,
            approximate: false,
            is_other: true,
        };
        let mut truncated = false;
        let mut empty = None;
        let mut legacy = true;
        let mut folded = false;
        while let Some(raw) = seq.next_element::<InputEntry>()? {
            legacy &= raw.is_other.is_none() && raw.approximate.is_none();
            let mut entry = ExtensionStatEntry {
                extension: raw.extension,
                count: raw.count,
                total_size: raw.total_size,
                is_other: raw.is_other.unwrap_or_default(),
                approximate: raw.approximate.unwrap_or_default(),
            };
            // 旧库的 lower 只转换 ASCII。归并仍在候选集内的同名项，不展开历史数组。
            if legacy && entry.extension.len() <= MAX_EXTENSION_KEY_BYTES {
                if entry.extension.is_ascii() {
                    if entry.extension.bytes().any(|byte| byte.is_ascii_uppercase()) {
                        folded = true;
                        entry.extension.make_ascii_lowercase();
                    }
                } else {
                    let key = entry.extension.to_lowercase();
                    folded |= key != entry.extension;
                    entry.extension = key;
                }
                if folded && let Some(previous) = top.iter_mut().find(|e| e.extension == entry.extension) {
                    add_totals(previous, &entry).map_err(A::Error::custom)?;
                    if truncated {
                        top.sort_unstable_by(rank);
                    }
                    continue;
                }
            }
            let oversized = entry.extension.len() > MAX_EXTENSION_KEY_BYTES;
            other.approximate |= entry.approximate || oversized;
            let remainder = if entry.is_other || oversized {
                entry
            } else if top.len() < EXTENSION_TOP_N {
                // 有界报告已经按权重排序。近似排名不能用观测字节数重排。
                top.push(entry);
                continue;
            } else {
                if !truncated {
                    top.sort_unstable_by(rank);
                    truncated = true;
                }
                let index = top.partition_point(|v| rank(v, &entry).is_le());
                top.insert(index, entry);
                top.remove(EXTENSION_TOP_N)
            };
            if !remainder.is_other && remainder.extension.is_empty() {
                empty = Some(remainder);
                continue;
            }
            add_totals(&mut other, &remainder).map_err(A::Error::custom)?;
        }
        // 截断后已进入 Others 的大小写变体不能再准确拆回。
        other.approximate |= folded && truncated;
        Ok(Distribution {
            legacy,
            top,
            other,
            empty,
            truncated,
        })
    }
}
