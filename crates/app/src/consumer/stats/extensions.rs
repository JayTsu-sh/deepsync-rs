//! 加权 Space-Saving。估计权重只用于排名和淘汰，报告只计当前候选实际观测量。
use db::scan::ExtensionSummary;
use serde::{
    Deserialize, Deserializer, Serialize,
    de::{Error as DeError, MapAccess, Visitor, value::MapAccessDeserializer},
    ser::SerializeStruct,
};
use std::cmp::Reverse;
use std::collections::{BTreeSet, HashMap};
use std::fmt;
use task_model::report::{EXTENSION_TOP_N, ExtensionStatEntry, MAX_EXTENSION_KEY_BYTES as MAX_KEY_BYTES};

const CAPACITY: usize = 256;

#[derive(Debug, Clone, Default)]
pub struct ExtensionStats {
    totals: (i64, usize),
    candidates: HashMap<String, Candidate>,
    approximate: bool,
    legacy: bool,
    // 派生索引，恢复后首次需要淘汰时重建。
    weights: BTreeSet<(i64, String)>,
    // 仅用于更新索引，不写入检查点。
    lookup: (i64, String),
}

#[derive(Debug, Clone, Default, Serialize, Deserialize)]
struct Candidate {
    weight: i64,
    observed: (i64, usize),
}

struct BoundedKey(Option<String>);
impl<'de> Deserialize<'de> for BoundedKey {
    fn deserialize<D: Deserializer<'de>>(d: D) -> Result<Self, D::Error> {
        struct KeyVisitor;
        impl<'de> Visitor<'de> for KeyVisitor {
            type Value = BoundedKey;
            fn expecting(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
                f.write_str("an extension name of at most 1024 bytes")
            }
            fn visit_str<E: DeError>(self, value: &str) -> Result<Self::Value, E> {
                Ok(BoundedKey((value.len() <= MAX_KEY_BYTES).then(|| value.to_owned())))
            }
            fn visit_borrowed_str<E: DeError>(self, value: &'de str) -> Result<Self::Value, E> {
                self.visit_str(value)
            }
            fn visit_string<E: DeError>(self, value: String) -> Result<Self::Value, E> {
                if value.len() > MAX_KEY_BYTES {
                    return Ok(BoundedKey(None));
                }
                Ok(BoundedKey(Some(value)))
            }
        }
        d.deserialize_identifier(KeyVisitor)
    }
}

struct BoundedCandidates(HashMap<String, Candidate>);
impl<'de> Deserialize<'de> for BoundedCandidates {
    fn deserialize<D: Deserializer<'de>>(d: D) -> Result<Self, D::Error> {
        struct CandidatesVisitor;
        impl<'de> Visitor<'de> for CandidatesVisitor {
            type Value = BoundedCandidates;
            fn expecting(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
                write!(f, "at most {CAPACITY} extension candidates")
            }
            fn visit_map<A: MapAccess<'de>>(self, mut map: A) -> Result<Self::Value, A::Error> {
                let mut candidates = HashMap::with_capacity(CAPACITY);
                while let Some(BoundedKey(key)) = map.next_key()? {
                    let Some(key) = key else {
                        return Err(A::Error::custom("candidate key exceeds extension key limit"));
                    };
                    if candidates.len() == CAPACITY {
                        return Err(A::Error::custom("extension statistics checkpoint exceeds capacity"));
                    }
                    let value = map.next_value()?;
                    candidates.insert(key, value);
                }
                Ok(BoundedCandidates(candidates))
            }
        }
        d.deserialize_map(CandidatesVisitor)
    }
}

// 版本标记与旧映射的值类型不同。逐项读取，避免先物化所有后缀。
const CHECKPOINT_MARKER: &str = "$extension_stats";
impl Serialize for ExtensionStats {
    fn serialize<S: serde::Serializer>(&self, serializer: S) -> Result<S::Ok, S::Error> {
        let mut state = serializer.serialize_struct("ExtensionStats", 4)?;
        state.serialize_field(CHECKPOINT_MARKER, &1u8)?;
        state.serialize_field("totals", &self.totals)?;
        state.serialize_field("candidates", &self.candidates)?;
        state.serialize_field("approximate", &self.approximate)?;
        state.end()
    }
}

#[derive(Deserialize)]
#[serde(untagged)]
enum FirstValue {
    Marker(u8),
    Legacy((i64, usize)),
}

impl<'de> Deserialize<'de> for ExtensionStats {
    fn deserialize<D: Deserializer<'de>>(deserializer: D) -> Result<Self, D::Error> {
        struct StatsVisitor;
        impl<'de> Visitor<'de> for StatsVisitor {
            type Value = ExtensionStats;
            fn expecting(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
                f.write_str("a bounded extension checkpoint or a legacy extension map")
            }
            fn visit_map<A: MapAccess<'de>>(self, mut map: A) -> Result<Self::Value, A::Error> {
                let Some(BoundedKey(first)) = map.next_key()? else {
                    return Ok(ExtensionStats {
                        legacy: true,
                        ..ExtensionStats::default()
                    });
                };
                let value: FirstValue = map.next_value()?;
                if first.as_deref() == Some(CHECKPOINT_MARKER) && matches!(&value, FirstValue::Marker(1)) {
                    #[derive(Deserialize)]
                    #[serde(deny_unknown_fields)]
                    struct Fields {
                        totals: (i64, usize),
                        candidates: BoundedCandidates,
                        approximate: bool,
                    }
                    let fields = Fields::deserialize(MapAccessDeserializer::new(map))?;
                    let stats = ExtensionStats {
                        totals: fields.totals,
                        candidates: fields.candidates.0,
                        approximate: fields.approximate,
                        ..ExtensionStats::default()
                    };
                    let mut remaining = stats.totals;
                    for candidate in stats.candidates.values() {
                        let (size, count) = candidate.observed;
                        if size < 0 || size > remaining.0 || count > remaining.1 || candidate.weight < size {
                            return Err(A::Error::custom("invalid extension checkpoint totals"));
                        }
                        remaining.0 -= size;
                        remaining.1 -= count;
                    }
                    if remaining.0 < 0 || (remaining.1 == 0 && remaining.0 != 0) {
                        return Err(A::Error::custom("inconsistent extension checkpoint remainder"));
                    }
                    return Ok(stats);
                }
                let mut stats = ExtensionStats {
                    legacy: true,
                    ..ExtensionStats::default()
                };
                let (size, count) = match value {
                    FirstValue::Legacy(pair) => pair,
                    FirstValue::Marker(_) => {
                        return Err(A::Error::custom("unsupported extension statistics checkpoint"));
                    }
                };
                let mut ranking = BTreeSet::new();
                stats.record_legacy(&mut ranking, first, size, count);
                while let Some(BoundedKey(key)) = map.next_key()? {
                    let (size, count): (i64, usize) = map.next_value()?;
                    stats.record_legacy(&mut ranking, key, size, count);
                }
                Ok(stats)
            }
        }
        deserializer.deserialize_map(StatsVisitor)
    }
}

impl From<ExtensionSummary> for ExtensionStats {
    fn from(summary: ExtensionSummary) -> Self {
        Self::exact_with_precision(
            summary.top_extensions,
            (summary.total_bytes, summary.total_files),
            summary.approximate,
        )
    }
}

impl Candidate {
    fn add(&mut self, size: i64, count: usize) {
        self.weight += size;
        self.observed.0 += size;
        self.observed.1 += count;
    }
}

impl ExtensionStats {
    /// 旧查询排除了 NULL 后缀。只在确认过的普通文件快照上补齐缺失量。
    pub(super) fn restore_empty_suffix(&mut self, bytes: i64, count: usize) {
        if self.legacy && bytes >= self.totals.0 && self.totals.0 >= 0 && count > self.totals.1 {
            let mut ranking = self
                .candidates
                .iter()
                .filter(|(key, _)| !key.is_empty())
                .map(|(key, value)| (Reverse(value.weight), key.clone()))
                .collect();
            self.record_legacy(
                &mut ranking,
                Some(String::new()),
                bytes - self.totals.0,
                count - self.totals.1,
            );
        }
    }

    // 旧映射的值已按后缀汇总。只按实际字节排名，不能继承被淘汰项的估计权重。
    // 空后缀还需合并旧查询遗漏的 NULL，保留它直到对账结束。
    fn record_legacy(
        &mut self, ranking: &mut BTreeSet<(Reverse<i64>, String)>, key: Option<String>, size: i64, count: usize,
    ) {
        self.totals.0 += size;
        self.totals.1 += count;
        let Some(key) = key
            .map(|key| key.to_lowercase())
            .filter(|key| key.len() <= MAX_KEY_BYTES)
        else {
            self.approximate = true;
            return;
        };
        if let Some(value) = self.candidates.get_mut(&key) {
            ranking.remove(&(Reverse(value.weight), key.clone()));
            value.add(size, count);
            if !key.is_empty() {
                ranking.insert((Reverse(value.weight), key));
            }
            return;
        }
        if self.candidates.len() == CAPACITY {
            self.approximate = true;
            let Some((Reverse(bytes), suffix)) = ranking.last() else {
                return;
            };
            if !key.is_empty() && (size < *bytes || (size == *bytes && key >= *suffix)) {
                return;
            }
            self.candidates.remove(suffix);
            ranking.pop_last();
        }
        if !key.is_empty() {
            ranking.insert((Reverse(size), key.clone()));
        }
        self.candidates.insert(
            key,
            Candidate {
                weight: size,
                observed: (size, count),
            },
        );
    }

    pub(super) fn record(&mut self, ext: &str, size: i64, count: usize) {
        self.totals.0 += size;
        self.totals.1 += count;
        if ext.len() > MAX_KEY_BYTES {
            self.approximate = true;
            return;
        }
        let key = &mut self.lookup.1;
        if ext.is_ascii() {
            key.clear();
            key.push_str(ext);
            key.make_ascii_lowercase();
        } else {
            *key = ext.to_lowercase();
        }
        if key.len() > MAX_KEY_BYTES {
            self.approximate = true;
            return;
        }
        if let Some(value) = self.candidates.get_mut(key.as_str()) {
            self.lookup.0 = value.weight;
            value.add(size, count);
            // 取出索引原有的字符串，更新权重后原样放回。
            if !self.weights.is_empty()
                && size != 0
                && let Some((_, indexed)) = self.weights.take(&self.lookup)
            {
                self.weights.insert((value.weight, indexed));
            }
            return;
        }
        if self.candidates.len() < CAPACITY {
            self.candidates.insert(
                key.clone(),
                Candidate {
                    weight: size,
                    observed: (size, count),
                },
            );
            return;
        }
        self.approximate = true;
        if size == 0 {
            return;
        }
        // 恢复后首次需要淘汰时才重建索引。
        if self.weights.is_empty() {
            self.weights
                .extend(self.candidates.iter().map(|(key, value)| (value.weight, key.clone())));
        }
        let Some((weight, mut indexed)) = self.weights.pop_first() else {
            return;
        };
        let Some((mut stored, _)) = self.candidates.remove_entry(&indexed) else {
            return;
        };
        stored.clone_from(key);
        indexed.clone_from(key);
        let weight = weight + size;
        self.candidates.insert(
            stored,
            Candidate {
                weight,
                observed: (size, count),
            },
        );
        self.weights.insert((weight, indexed));
    }

    fn exact_with_precision(top: Vec<(String, i64, u64)>, totals: (i64, u64), approximate: bool) -> Self {
        let mut stats = Self {
            totals: (totals.0, totals.1 as usize),
            approximate,
            ..Self::default()
        };
        for (key, size, count) in top {
            if key.len() > MAX_KEY_BYTES {
                stats.approximate = true;
                continue;
            }
            stats.candidates.insert(
                key,
                Candidate {
                    weight: size,
                    observed: (size, count as usize),
                },
            );
        }
        stats
    }

    pub(super) fn approximate(&self) -> bool {
        self.approximate
    }

    pub(super) fn top(&self, limit: usize) -> Vec<(&String, &(i64, usize))> {
        let mut entries: Vec<_> = self.candidates.iter().map(|(k, v)| (k, &v.observed)).collect();
        entries.sort_unstable_by(|(a, _), (b, _)| {
            self.candidates[*b]
                .weight
                .cmp(&self.candidates[*a].weight)
                .then_with(|| a.cmp(b))
        });
        entries.truncate(limit);
        entries
    }

    pub(super) fn report(&self) -> Vec<ExtensionStatEntry> {
        let (mut total_size, mut count) = self.totals;
        let mut entries = Vec::new();
        for (key, &(bytes, files)) in self.top(EXTENSION_TOP_N) {
            total_size -= bytes;
            count -= files;
            entries.push(ExtensionStatEntry {
                extension: key.clone(),
                total_size: bytes,
                count: files,
                is_other: false,
                approximate: self.approximate,
            });
        }
        if count > 0 || total_size != 0 {
            entries.push(ExtensionStatEntry::other(total_size, count, self.approximate));
        }
        entries
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn interrupted_version_segment_keeps_unfinished_bytes_in_remainder() {
        let mut stats = ExtensionStats::default();
        for i in 0..EXTENSION_TOP_N {
            stats.record(&format!("ext{i}"), 10, 1);
        }
        stats.record("partial", 3, 0);
        let report = stats.report();
        assert_eq!(report.len(), EXTENSION_TOP_N + 1);
        let rest = &report[EXTENSION_TOP_N];
        assert_eq!((rest.is_other, rest.total_size, rest.count), (true, 3, 0));
    }

    #[test]
    fn repeated_ascii_hits_reuse_the_index_key_and_update_eviction_order() {
        let mut stats = ExtensionStats::default();
        for i in 0..=CAPACITY {
            stats.record(&format!("x{i:03}"), 1, 1);
        }
        let key = (1, String::from("x001"));
        let original = stats.weights.get(&key).map(|(_, k)| k.as_ptr());
        assert!(original.is_some());
        stats.record("X001", 10, 1);
        stats.record("x001", 0, 1);
        stats.record("another", 1, 1);
        assert_eq!(stats.weights.get(&(11, key.1)).map(|(_, k)| k.as_ptr()), original);
        assert!(!stats.candidates.contains_key("x002"));
        assert_eq!(stats.candidates["x001"].observed, (11, 3));
        assert_eq!(stats.weights.len(), CAPACITY);
    }

    #[test]
    fn eviction_and_restore_preserve_totals_and_late_heavy_hitters() -> serde_json::Result<()> {
        let mut stats = ExtensionStats::default();
        for i in 0..4096 {
            stats.record(&format!("bmp{i}"), 1, 1);
        }
        let mut restored: ExtensionStats = serde_json::from_str(&serde_json::to_string(&stats)?)?;
        restored.record("JPG", 10000, 1);
        restored.record("jpg", 0, 1);
        let report = restored.report();
        assert_eq!(report.len(), EXTENSION_TOP_N + 1);
        assert_eq!(
            (&*report[0].extension, report[0].total_size, report[0].count),
            ("jpg", 10000, 2)
        );
        assert!(report.iter().all(|e| e.approximate));
        assert_eq!(report.iter().map(|e| e.count).sum::<usize>(), 4098);
        assert_eq!(report.iter().map(|e| e.total_size).sum::<i64>(), 14096);
        Ok(())
    }

    #[test]
    fn legacy_totals_rank_by_bytes_and_suffix_in_either_input_order() -> serde_json::Result<()> {
        let mut pairs = (0..CAPACITY).map(|i| format!(r#""k{i:03}":[2,1]"#)).collect::<Vec<_>>();
        pairs.push(r#""z":[1,1]"#.into());
        for _ in 0..2 {
            let mut stats: ExtensionStats = serde_json::from_str(&format!("{{{}}}", pairs.join(",")))?;
            assert_eq!(stats.totals, (513, 257));
            for (i, (key, value)) in stats.top(EXTENSION_TOP_N).into_iter().enumerate() {
                assert_eq!(key, &format!("k{i:03}"));
                assert_eq!(value, &(2, 1));
            }
            stats.restore_empty_suffix(514, 258);
            assert_eq!(stats.report()[0].extension, "k000");
            assert_eq!(stats.totals, (514, 258));
            assert_eq!(stats.candidates.len(), CAPACITY);
            pairs.reverse();
        }
        Ok(())
    }

    #[test]
    fn legacy_restore_keeps_empty_suffix_and_merges_case_variants() -> serde_json::Result<()> {
        let mut pairs = vec![r#""":[1,1],"Ä":[7,1],"ä":[3,2]"#.to_owned()];
        pairs.extend((0..512).map(|i| format!(r#""k{i:03}":[2,1]"#)));
        let mut stats: ExtensionStats = serde_json::from_str(&format!("{{{}}}", pairs.join(",")))?;
        stats.restore_empty_suffix(1045, 517);
        let report = stats.report();
        assert_eq!(report[0].extension, "");
        assert_eq!((report[0].total_size, report[0].count), (11, 2));
        assert_eq!(report[1].extension, "ä");
        assert_eq!((report[1].total_size, report[1].count), (10, 3));
        assert_eq!(report.iter().map(|e| e.total_size).sum::<i64>(), 1045);
        assert_eq!(report.iter().map(|e| e.count).sum::<usize>(), 517);
        Ok(())
    }

    #[test]
    fn legacy_checkpoint_is_read_entry_by_entry_into_bounded_state() -> serde_json::Result<()> {
        let mut legacy = vec![format!(r#""{CHECKPOINT_MARKER}":[9,2]"#)];
        legacy.extend((0..4096).map(|i| format!(r#""bmp{i}":[1,1]"#)));
        let legacy = legacy.join(",");
        let json = format!("{{{legacy}}}");
        let stats: ExtensionStats = serde_json::from_str(&json)?;
        assert_eq!(stats.candidates.len(), CAPACITY);
        assert_eq!(stats.report().iter().map(|entry| entry.count).sum::<usize>(), 4098);
        assert!(stats.approximate());
        Ok(())
    }

    #[test]
    fn ties_are_stable_and_oversized_keys_only_contribute_to_totals() {
        let mut stats = ExtensionStats::default();
        for i in (0..21).rev() {
            stats.record(&format!("x{i:02}"), 1, 1);
        }
        let report = stats.report();
        assert_eq!(report[0].extension, "x00");
        assert_eq!(report[19].extension, "x19");
        assert!(!report[0].approximate);
        stats.record(&"z".repeat(MAX_KEY_BYTES + 1), 9, 2);
        let report = stats.report();
        assert!(report[20].is_other && report[20].approximate);
        assert_eq!((report[20].total_size, report[20].count), (10, 3));
    }

    #[test]
    fn exact_ranking_keeps_global_totals_and_omits_overlong_candidates() {
        let stats = ExtensionStats::exact_with_precision(
            vec![(String::new(), 1000, 1), ("jpg".into(), 15, 2)],
            (3335, 36),
            true,
        );
        let report = stats.report();
        assert_eq!(report[0].extension, "");
        assert_eq!(report[1].extension, "jpg");
        assert_eq!(report[2].total_size, 2320);
        assert_eq!(report[2].count, 33);
        assert_eq!(report.iter().map(|entry| entry.total_size).sum::<i64>(), 3335);
        assert_eq!(report.iter().map(|entry| entry.count).sum::<usize>(), 36);
        assert!(report.iter().all(|entry| entry.approximate));
    }

    #[test]
    fn exact_remainder_is_distinct_from_real_suffix_and_includes_empty_files() {
        let stats = ExtensionStats::exact_with_precision(vec![("(others)".into(), 3, 1)], (3, 5), false);
        let report = stats.report();
        assert_eq!(report.len(), 2);
        assert!(!report[0].is_other && report[1].is_other);
        assert_eq!((report[1].total_size, report[1].count), (0, 4));
        assert!(!report[1].approximate);
    }

    #[test]
    fn extension_limits_apply_before_and_after_case_conversion() {
        let mut stats = ExtensionStats::default();
        stats.record(&"K".repeat(342), 2, 1);
        stats.record(&"İ".repeat(342), 3, 1);
        stats.record(&"Z".repeat(1024), 4, 1);
        let entries = stats.report();
        assert_eq!(entries.len(), 2);
        assert_eq!(entries[0].extension, "z".repeat(1024));
        assert!(entries[1].is_other && entries[1].approximate);
        assert_eq!((entries[1].count, entries[1].total_size), (2, 5));
    }

    #[test]
    fn extension_checkpoint_rejects_invalid_capacity_keys_and_totals() {
        for (keys, totals) in [
            ((0..257).map(|i| i.to_string()).collect::<Vec<_>>(), (257, 257)),
            (vec!["x".repeat(1025)], (1, 1)),
            (vec!["jpg".to_owned()], (0, 0)),
        ] {
            let entries = keys
                .into_iter()
                .map(|key| (key, serde_json::json!({"observed":[1,1],"weight":1})))
                .collect::<HashMap<_, _>>();
            let json =
                serde_json::json!({"$extension_stats":1,"candidates":entries,"approximate":false,"totals":totals});
            assert!(serde_json::from_str::<ExtensionStats>(&json.to_string()).is_err());
        }
    }

    #[test]
    fn zero_size_overflow_preserves_the_file_count_across_resume() -> serde_json::Result<()> {
        let mut stats = ExtensionStats::default();
        for i in 0..257 {
            stats.record(&i.to_string(), 0, 1);
        }
        let restored: ExtensionStats = serde_json::from_str(&serde_json::to_string(&stats)?)?;
        let entries = restored.report();
        assert_eq!(entries.len(), 21);
        assert!(entries[20].is_other && entries[20].approximate);
        assert_eq!((entries[20].count, entries[20].total_size), (237, 0));
        Ok(())
    }
}
