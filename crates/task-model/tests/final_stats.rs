//! 持久化终态报告的 JSON 契约。Web 对 `SQLite` 历史记录的读取另作集成验证。
#![allow(clippy::unwrap_used)]

use serde_json::{Result, json};
use task_model::integrity::IntegritySummary;
use task_model::report::{DeltaCounts, ErrorStats, FinalStats};

#[test]
fn legacy_extension_ties_follow_suffix_order_even_without_truncation() -> Result<()> {
    for size in [0, 5] {
        let stats: FinalStats = serde_json::from_value(json!({
            "dirs":0, "regular_files":2, "regular_file_size":size * 2, "symlinks":0,
            "errors":ErrorStats::default(),
            "extension_stats":[
                {"extension":"z","total_size":size,"count":1},
                {"extension":"a","total_size":size,"count":1}
            ]
        }))?;
        let entries = stats.extension_stats.unwrap();
        assert_eq!(
            entries.iter().map(|e| e.extension.as_str()).collect::<Vec<_>>(),
            ["a", "z"]
        );
    }
    Ok(())
}

#[test]
fn final_stats_round_trip_preserves_all_fields_and_estimated_order() -> Result<()> {
    let delta = |regular_file_count| DeltaCounts {
        regular_file_count,
        ..Default::default()
    };
    let report = json!({
        "integrity":IntegritySummary { passed: 2, ..Default::default() }, "skipped_count":8,
        "dirs":2, "dir_size":21, "regular_files":3, "regular_file_size":20, "symlinks":1, "symlink_size":4,
        "errors":ErrorStats { scan: 3, ..Default::default() },
        "time_range_stats":[{"range":"today","total_size":20,"count":3}],
        "file_size_range_stats":[{"range":"small","total_size":20,"count":3}],
        "incremental":{"new":delta(1),"changed":delta(2),"deleted":delta(3),"renamed":delta(4)},
        "extension_stats":[
            {"extension":"late","total_size":1,"count":1,"approximate":true,"is_other":false},
            {"extension":"early","total_size":12,"count":1,"approximate":true,"is_other":false},
            {"extension":"(others)","total_size":7,"count":1,"approximate":true,"is_other":true}
        ]
    });
    let read = |value| serde_json::from_value::<FinalStats>(value);
    let stats = read(report.clone())?;
    assert_eq!(serde_json::to_value(&stats)?, report);
    let entries = stats.extension_stats.unwrap();
    assert_eq!(entries[0].extension, "late");
    assert_eq!(entries[1].extension, "early");
    assert!(entries[2].is_other && entries.iter().all(|e| e.approximate));
    // 新格式即使收到不完整的输入，也不能按旧查询的 NULL 规则凭空补出无后缀类别。
    let mut partial = report;
    partial["extension_stats"].as_array_mut().unwrap().pop();
    let entries = read(partial)?.extension_stats.unwrap();
    assert_eq!(entries.len(), 2);
    assert_eq!(entries[0].extension, "late");
    Ok(())
}

#[test]
fn legacy_reports_distinguish_missing_empty_and_oversized_extensions() -> Result<()> {
    let mut report = json!({
        "dirs":0, "regular_files":1, "regular_file_size":8, "symlinks":0,
        "errors":ErrorStats::default()
    });
    let read = |value| serde_json::from_value::<FinalStats>(value);
    assert!(read(report.clone())?.extension_stats.is_none());
    report["extension_stats"] = json!([]);
    let entries = read(report.clone())?.extension_stats.unwrap();
    assert_eq!((entries[0].extension.as_str(), entries[0].total_size), ("", 8));
    report["extension_stats"] = json!([{"extension":"x".repeat(1025),"count":1,"total_size":8}]);
    let entries = read(report)?.extension_stats.unwrap();
    assert_eq!(entries.len(), 1);
    assert!(entries[0].is_other && entries[0].approximate);
    assert_eq!((entries[0].count, entries[0].total_size), (1, 8));
    Ok(())
}

#[test]
fn legacy_extension_keys_merge_before_ranking_and_obey_the_lowercase_byte_limit() -> Result<()> {
    let mut report = json!({
        "dirs":0, "regular_files":3, "regular_file_size":18, "symlinks":0,
        "errors":ErrorStats::default(),
        "extension_stats":[
            {"extension":"b","total_size":8,"count":1},
            {"extension":"Ä","total_size":5,"count":1},
            {"extension":"ä","total_size":5,"count":1}
        ]
    });
    let read = |value| serde_json::from_value::<FinalStats>(value);
    let entries = read(report.clone())?.extension_stats.unwrap();
    assert_eq!(entries.len(), 2);
    assert_eq!(
        (entries[0].extension.as_str(), entries[0].count, entries[0].total_size),
        ("ä", 2, 10)
    );
    assert!(!entries[0].approximate);

    let mut ascii = report.clone();
    ascii["extension_stats"][1]["extension"] = json!("txt");
    ascii["extension_stats"][2]["extension"] = json!("TXT");
    let entries = read(ascii)?.extension_stats.unwrap();
    assert_eq!(entries.len(), 2);
    assert_eq!(
        (entries[0].extension.as_str(), entries[0].count, entries[0].total_size),
        ("txt", 2, 10)
    );

    report["extension_stats"][0]["extension"] = json!("İ".repeat(342));
    let entries = read(report)?.extension_stats.unwrap();
    assert_eq!(entries.len(), 2);
    assert!(entries[1].is_other && entries.iter().all(|entry| entry.approximate));
    assert_eq!((entries[1].count, entries[1].total_size), (1, 8));
    Ok(())
}

#[test]
fn legacy_case_fold_after_eviction_keeps_totals_and_marks_uncertainty() -> Result<()> {
    let mut entries: Vec<_> = (0..20)
        .map(|i| json!({"extension":format!("x{i}"),"count":1,"total_size":5}))
        .collect();
    entries.push(json!({"extension":"ä","count":1,"total_size":4}));
    entries.push(json!({"extension":"Ä","count":1,"total_size":4}));
    let stats: FinalStats = serde_json::from_value(json!({
        "dirs":0, "regular_files":22, "regular_file_size":108, "symlinks":0,
        "errors":ErrorStats::default(), "extension_stats":entries
    }))?;
    let items = stats.extension_stats.unwrap();
    assert_eq!(items.len(), 21);
    assert!(items[20].is_other && items.iter().all(|item| item.approximate));
    assert_eq!(items.iter().map(|item| item.count).sum::<usize>(), 22);
    assert_eq!(items.iter().map(|item| item.total_size).sum::<i64>(), 108);
    Ok(())
}

#[test]
fn legacy_partial_history_keeps_bytes_before_the_file_is_counted() -> Result<()> {
    // 旧版增量复制按段累计字节，末段才计一个文件，无后缀分段不会进入旧分布。
    let delta = DeltaCounts::default();
    let report = json!({
        "dirs":0, "regular_files":1, "regular_file_size":12, "symlinks":0,
        "errors":ErrorStats::default(),
        "incremental":{"new":delta,"changed":delta,"deleted":delta,"renamed":delta},
        "extension_stats":[{"extension":"txt","total_size":5,"count":1}]
    });
    let stats: FinalStats = serde_json::from_value(report)?;
    let entries = stats.extension_stats.as_ref().unwrap();
    assert_eq!(entries.iter().map(|e| e.total_size).sum::<i64>(), 12);
    assert_eq!(entries.iter().map(|e| e.count).sum::<usize>(), 1);
    assert_eq!(
        (entries[0].extension.as_str(), entries[0].count, entries[0].total_size),
        ("", 0, 7)
    );
    let restored: FinalStats = serde_json::from_value(serde_json::to_value(&stats)?)?;
    assert_eq!(serde_json::to_value(restored)?, serde_json::to_value(stats)?);
    Ok(())
}
