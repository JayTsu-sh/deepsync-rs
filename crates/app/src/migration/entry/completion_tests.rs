#![allow(clippy::unwrap_used)]
use super::*;
use crate::config::JobType;
use crate::consumer::stats::FullStats;
use crate::migration::file_copy::selected_copy_items;
use crate::observed_fixtures::observation;
use data_mover::model::{BackendKind, EntryKind, HistoryOrder, ObjectHistory};

fn history(latest_is_delete: bool) -> Arc<ObservedEntry> {
    let observations: Vec<_> = [
        ("old", 7, false, false),
        ("null", 11, false, false),
        ("latest", 19, true, latest_is_delete),
    ]
    .into_iter()
    .map(|(id, size, latest, deleted)| {
        observation(
            BackendKind::S3,
            "object".into(),
            EntryKind::File,
            size,
            [0, 1, 0],
            None,
            None,
            None,
            Some((if id == "null" { None } else { Some(id.into()) }, latest, deleted)),
        )
    })
    .collect();
    let versions = observations
        .iter()
        .flat_map(|entry| entry.history().unwrap().records().to_vec())
        .collect();
    let current = observations.into_iter().last().unwrap();
    Arc::new(
        current
            .with_history(Some(Box::new(
                ObjectHistory::whole(versions, HistoryOrder::Server).unwrap(),
            )))
            .unwrap(),
    )
}

#[test]
fn completion_shares_version_facts_and_counts_the_whole_entry_once() {
    let entry = history(false);
    let mut stats = FullStats::new(JobType::Copy, "selected".into(), String::new(), String::new());
    let completed: Vec<_> = selected_copy_items(&entry, true).collect();
    assert_eq!(completed.len(), 3);
    let mut ids = Vec::new();
    for item in completed {
        assert!(Arc::ptr_eq(&item.entry, &entry));
        ids.push(item.view().version_id().to_owned());
        let event = StorageEntryMessage::New(item);
        stats.update_from_message(&event);
    }
    assert_eq!(stats.regular_file_count, 0);
    stats.update_from_message(&StorageEntryMessage::CopyEntryCompleted {
        entry: Arc::clone(&entry),
        logical_bytes: 37,
    });
    assert_eq!(stats.regular_file_count, 1);
    assert_eq!(stats.regular_file_size, 37);
    assert_eq!(ids, ["old", "null", "latest"]);

    let selected: Vec<_> = selected_copy_items(&entry, false).collect();
    assert_eq!(selected.len(), 1);
    assert_eq!(selected[0].view().version_id(), "latest");
}

#[test]
fn a_latest_delete_marker_has_no_file_completion_on_a_nonversioned_target() {
    let entry = history(true);
    assert_eq!(selected_copy_items(&entry, false).count(), 0);
    assert_eq!(selected_copy_items(&entry, true).count(), 3);
}
