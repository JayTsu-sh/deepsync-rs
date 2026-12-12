//! 将遍历统计和存储能力转换为任务报告中的值。
use crate::storage_factory::StorageContext;
use data_mover::{
    model::{BackendKind, MetadataFamily, ObservationSupport},
    traversal::{DirectoryStatistics, EntryKindCounts as TraversalCounts, ListingOutcome},
};
use task_model::report::{
    EntryKindCounts, MetadataStatisticCapability, ScanCapabilities, ScanCounts, StatisticSupport,
};

fn entry_counts(value: TraversalCounts) -> EntryKindCounts {
    let TraversalCounts {
        directories,
        regular_files,
        symlinks,
        block_devices,
        character_devices,
        fifos,
        sockets,
        unknown,
    } = value;
    EntryKindCounts {
        directories,
        regular_files,
        symlinks,
        block_devices,
        character_devices,
        fifos,
        sockets,
        unknown,
    }
}

pub(super) fn directory_counts(value: &DirectoryStatistics) -> ScanCounts {
    ScanCounts {
        scanned: entry_counts(value.scanned),
        filtered: entry_counts(value.filtered),
        retained: entry_counts(value.retained),
        failed: entry_counts(value.failed),
        vanished: entry_counts(value.vanished),
        pruned_directories: value.pruned_dirs,
        truncated_directories: value.truncated_dirs,
        regular_file_bytes: value.regular_file_bytes,
        unknown_file_sizes: value.unknown_file_sizes,
        versions: value.versions,
        delete_markers: value.delete_markers,
        all_versions_bytes: value.all_versions_bytes,
        completed_listings: u64::from(value.outcome == Some(ListingOutcome::Complete)),
        interrupted_listings: u64::from(value.outcome == Some(ListingOutcome::Interrupted)),
        unreadable_listings: u64::from(value.outcome == Some(ListingOutcome::Unreadable)),
        vanished_listings: u64::from(value.vanished_listing),
    }
}

pub(crate) fn scan_capabilities(storage: &StorageContext, tags: bool) -> ScanCapabilities {
    let roles = storage.storage();
    let namespace = roles.namespace().ok().map(|role| role.capabilities());
    let metadata = roles.metadata().ok().map(|role| role.observation_capabilities());
    ScanCapabilities {
        backend: roles.kind().as_str().into(),
        symlinks: if namespace.is_some_and(|value| value.symlinks) {
            StatisticSupport::Supported
        } else if roles.kind() == BackendKind::S3 {
            StatisticSupport::NotApplicable
        } else {
            StatisticSupport::Unsupported
        },
        special_files: match roles.kind() {
            BackendKind::Local | BackendKind::Nfs => StatisticSupport::Supported,
            BackendKind::S3 => StatisticSupport::NotApplicable,
            _ => StatisticSupport::Unsupported,
        },
        directory_objects: namespace.is_some_and(|value| value.directory_objects),
        metadata: MetadataFamily::ALL
            .into_iter()
            .map(|family| MetadataStatisticCapability {
                family: match family {
                    MetadataFamily::Acl => "acl",
                    MetadataFamily::Xattrs => "xattrs",
                    MetadataFamily::Tags => "tags",
                    MetadataFamily::OwnershipMode => "ownership_mode",
                    MetadataFamily::Timestamps => "timestamps",
                }
                .into(),
                support: metadata
                    .map_or(ObservationSupport::Unsupported, |value| value.support(family))
                    .into(),
                requested: match family {
                    MetadataFamily::Tags => tags,
                    MetadataFamily::Timestamps | MetadataFamily::OwnershipMode => true,
                    _ => false,
                },
            })
            .collect(),
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::to_value;
    use task_model::report::ScanSnapshot;

    #[test]
    fn traversal_kinds_keep_their_wire_shape_and_replay_once() -> Result<(), serde_json::Error> {
        let raw = TraversalCounts {
            directories: 1,
            regular_files: 2,
            symlinks: 3,
            block_devices: 4,
            character_devices: 5,
            fifos: 6,
            sockets: 7,
            unknown: 8,
        };
        let kinds = entry_counts(raw);
        assert_eq!(to_value(kinds)?, to_value(raw)?);
        assert_eq!(kinds.total(), raw.total());
        let contribution = ScanCounts {
            scanned: kinds,
            retained: kinds,
            regular_file_bytes: 72,
            ..Default::default()
        };
        let mut snapshot = ScanSnapshot::new(ScanCapabilities {
            backend: "local".into(),
            symlinks: StatisticSupport::Supported,
            special_files: StatisticSupport::Supported,
            directory_objects: false,
            metadata: Vec::new(),
        });
        snapshot.replace(&ScanCounts::default(), &contribution);
        snapshot.replace(&contribution, &contribution);
        assert!(snapshot.valid_checkpoint(raw.total()));
        assert_eq!(snapshot.counts, contribution);

        let mut invalid = contribution.clone();
        invalid.retained.directories -= 1;
        invalid.retained.regular_files += 1;
        snapshot.set_prefix(invalid);
        assert!(!snapshot.valid_checkpoint(raw.total()));
        snapshot.restart_from(contribution);
        assert!(snapshot.valid_checkpoint(raw.total()));
        assert_eq!(snapshot.restarts, 1);
        assert!(!snapshot.distributions_complete);
        Ok(())
    }
}
