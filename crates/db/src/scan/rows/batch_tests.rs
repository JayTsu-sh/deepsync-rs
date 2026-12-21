use super::*;
use data_mover::model::{BackendIdentity, IdentityStrength, SourceIdentity, StoragePath};

fn entry(facts: usize) -> Result<Arc<ObservedEntry>> {
    let backend = BackendIdentity::new(BackendKind::Nfs, "request-packing")?;
    Ok(Arc::new(
        ObservedEntry::new(
            StoragePath::new("file")?,
            EntryKind::File,
            Some(1),
            None,
            SourceIdentity::new(backend, IdentityStrength::StableWithinBackend, b"identity")?,
        )?
        .with_backend_fact_bytes(vec![17; facts])?,
    ))
}

#[test]
fn a_typical_worker_batch_fits_one_insert_request() -> Result<()> {
    let observation = entry(256)?;
    let input = vec![observation; 25_000];
    let mut views = native_views(&input);
    let rows = native_request(&mut views, 1).try_fold(0, |n, row| row.map(|_| n + 1))?;
    assert_eq!(rows, input.len());
    assert!(views.next().is_none());
    Ok(())
}

#[test]
fn large_facts_still_split_without_losing_rows_or_changing_snapshot_bytes() -> Result<()> {
    let observation = entry(64 * 1024)?;
    let expected = observation.try_encode_snapshot()?;
    let input = vec![observation; 300];
    let mut views = native_views(&input).peekable();
    let mut requests = 0;
    let mut total = 0;
    while views.peek().is_some() {
        let mut attempt = views.clone();
        let mut rows = 0;
        for row in native_request(&mut attempt, 1) {
            let row = row?;
            assert_eq!(row.entry_snapshot.as_bytes(), expected.as_bytes());
            assert_eq!(row.relative_path, "file");
            rows += 1;
        }
        assert!(rows > 0);
        // 模拟丢失确认，从同一位置重放，之后才能开始下一次请求。
        let replayed = native_request(&mut views, 1).try_fold(0, |n, row| row.map(|_| n + 1))?;
        assert_eq!(replayed, rows);
        requests += 1;
        total += rows;
    }
    assert!(requests > 1, "字节预算仍需约束大事实载荷");
    assert_eq!(total, input.len());
    Ok(())
}

#[test]
fn long_paths_count_both_row_columns_and_the_snapshot_in_request_bytes() -> Result<()> {
    let backend = BackendIdentity::new(BackendKind::Nfs, "long-paths")?;
    let path = "🦀".repeat(4096);
    let observation = Arc::new(ObservedEntry::new(
        StoragePath::new(&path)?,
        EntryKind::File,
        Some(1),
        None,
        SourceIdentity::new(backend, IdentityStrength::StableWithinBackend, b"stable")?,
    )?);
    let input = vec![observation; 512];
    let mut views = native_views(&input);
    let mut bytes = 0;
    for row in native_request(&mut views, 1) {
        assert!(
            bytes < RequestLimits::STANDARD.bytes,
            "超过预算后不可继续加入下一条路径"
        );
        let row = row?;
        assert_eq!(row.relative_path, path);
        bytes += row.relative_path.len() + row.name.len() + row.entry_snapshot.as_bytes().len();
    }
    assert!(views.next().is_some());
    Ok(())
}

#[test]
fn cluster_full_batch_fits_one_request_but_large_snapshots_still_split() -> Result<()> {
    let limits = RequestLimits::CLUSTER_FULL;
    for (facts, count, split) in [
        (128, 100_000, false),
        (0, limits.rows + 1, true),
        (64 * 1024, 1100, true),
    ] {
        let input = vec![entry(facts)?; count];
        let mut views = native_views(&input);
        let mut attempt = views.clone();
        let rows = native_request_with_limits(&mut attempt, 1, limits).try_fold(0, |n, row| row.map(|_| n + 1))?;
        assert_eq!(rows < count, split);
        if facts == 0 {
            assert_eq!(rows, limits.rows);
        }
        // 模拟确认丢失。重放不消耗下一请求的首行。
        let replayed = native_request_with_limits(&mut views, 1, limits).try_fold(0, |n, row| row.map(|_| n + 1))?;
        assert_eq!(rows, replayed);
        assert_eq!(rows + views.count(), count);
    }
    Ok(())
}
