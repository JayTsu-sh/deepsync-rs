//! Independent HDFS fixture I/O for a single lab lease. Never accept a remotely supplied root.
use futures::{StreamExt, TryStreamExt, stream};
use hdfs_native::{ClientBuilder, WriteOptions};
use std::{env, error::Error, path::Path};

type Result<T> = std::result::Result<T, Box<dyn Error + Send + Sync>>;

fn check_name(name: &str) -> Result<()> {
    if name.split('/').any(|s| matches!(s, "" | "." | "..")) {
        return Err("unsafe relative path".into());
    }
    Ok(())
}

#[tokio::main]
async fn main() -> Result<()> {
    let mut args = env::args().skip(1);
    let mode = args.next().ok_or("operation")?;
    let id = args.next().ok_or("lease")?;
    if !id
        .strip_prefix("fi8_")
        .is_some_and(|s| s.len() == 12 && s.bytes().all(|b| b.is_ascii_hexdigit()))
    {
        return Err("bad lease".into());
    }
    let base = env::var("LAB_HDFS_BASE_PATH")?;
    let principal = env::var("LAB_HDFS_ADMIN_USER")?;
    let allowed = matches!(
        (base.as_str(), principal.as_str()),
        (
            "/tmp/terrasync-nightly/terrasync-lab-ci",
            "terrasync-lab-ci@HDFS.INTERNAL"
        ) | (
            "/tmp/terrasync-nightly/deepsync-fi-lisa",
            "deepsync-fi-lisa@HDFS.INTERNAL"
        )
    );
    if !allowed || env::var_os("LAB_HDFS_NAMESPACE_ANCHOR").is_some() || env::var_os("LAB_HDFS_BLOCK_POOL_ID").is_some()
    {
        return Err("unexpected HDFS namespace".into());
    }
    let root = format!("{base}/{id}/hdfs");
    let client = ClientBuilder::new()
        .with_url("hdfs://hdfscluster")
        .with_config_dir(env::var("LAB_HDFS_CONFIG_DIR")?)
        .with_kerberos_principal(principal)
        .with_kerberos_keytab(env::var("LAB_HDFS_KEYTAB")?)
        .with_kerberos_cache(env::var("FI_HDFS_CACHE")?)
        .build_async()
        .await?;
    let receipt = env::var("FI_HDFS_RECEIPT")?;
    if receipt.len() != 32 || !receipt.bytes().all(|b| b.is_ascii_hexdigit()) {
        return Err("invalid HDFS receipt".into());
    }
    let lease = format!("{base}/{id}");
    let owner = format!("{lease}/.owner-{receipt}");
    let pending = format!("{base}/.claim-{id}-{receipt}");
    // Publish the empty tree and its receipt together. A competing mkdir must
    // never turn a failed claim into ownership of an existing directory.
    if mode == "claim-v2" {
        match client.get_file_info(&lease).await {
            Err(hdfs_native::HdfsError::FileNotFound(_)) => (),
            _ => return Err("HDFS lease not confirmed absent".into()),
        }
        client
            .mkdirs(&format!("{pending}/.owner-{receipt}"), 0o700, true)
            .await?;
        client.mkdirs(&format!("{pending}/hdfs"), 0o700, false).await?;
        client.rename(&pending, &lease, false).await?;
        client.get_file_info(&owner).await?;
        return Ok(());
    }
    if matches!(mode.as_str(), "rollback-v2" | "remove-owned") {
        return cleanup(&client, &lease, &pending, &receipt, mode == "remove-owned").await;
    }
    client.get_file_info(&owner).await?;
    match mode.as_str() {
        "stage" => {
            let (put, delete): (Vec<String>, Vec<String>) = serde_json::from_reader(std::io::stdin())?;
            for name in delete {
                check_name(&name)?;
                if !client.delete(&format!("{root}/{name}"), false).await? {
                    return Err("missing delta file".into());
                }
            }
            stream::iter(put)
                .map(Ok)
                .try_for_each_concurrent(12, |name| {
                    let client = &client;
                    let root = &root;
                    async move {
                        check_name(&name)?;
                        let content = tokio::fs::read(&name).await?;
                        let mut writer = client
                            .create(
                                &format!("{root}/{name}"),
                                WriteOptions::default().overwrite(true).create_parent(true),
                            )
                            .await?;
                        writer.write_bytes(content.into()).await?;
                        writer.close().await?;
                        Ok::<_, Box<dyn Error + Send + Sync>>(())
                    }
                })
                .await?;
        }
        "mtime" => {
            let name: String = serde_json::from_reader(std::io::stdin())?;
            check_name(&name)?;
            let info = client.get_file_info(&format!("{root}/{name}")).await?;
            println!("{}", info.modification_time / 1000);
        }
        "pointer" => {
            let name: String = serde_json::from_reader(std::io::stdin())?;
            check_name(&name)?;
            if name.contains('/') || !name.starts_with(".data-mover-") || !name.ends_with(".pointer") {
                return Err("unexpected pointer".into());
            }
            let path = format!("{root}/transfer/{name}");
            match client.get_file_info(&path).await {
                Ok(info) if info.length <= 1024 * 1024 => {
                    let bytes = client.read(&path).await?.read_range(0, info.length).await?;
                    tokio::fs::write(name, bytes).await?;
                }
                Err(hdfs_native::HdfsError::FileNotFound(_)) => (),
                _ => return Err("pointer unavailable".into()),
            }
        }
        "read" => {
            let entries = client.list_status(&root, true).await?;
            let prefix = format!("{root}/");
            stream::iter(entries)
                .map(Ok)
                .try_for_each_concurrent(12, |entry| {
                    let client = &client;
                    let prefix = &prefix;
                    async move {
                        let name = entry.path.strip_prefix(prefix).ok_or("foreign HDFS path")?;
                        check_name(name)?;
                        let path = Path::new(name);
                        if entry.isdir {
                            tokio::fs::create_dir_all(path).await?;
                        } else {
                            if entry.length > 100 * 1024 * 1024 {
                                return Err("oversized test object".into());
                            }
                            tokio::fs::create_dir_all(path.parent().ok_or("parent")?).await?;
                            let data = client.read(&entry.path).await?.read_range(0, entry.length).await?;
                            tokio::fs::write(path, data).await?;
                        }
                        Ok::<_, Box<dyn Error + Send + Sync>>(())
                    }
                })
                .await?;
        }
        _ => return Err("unknown operation".into()),
    }
    Ok(())
}

trait LeaseFs {
    async fn exists(&self, path: &str) -> Result<bool>;
    async fn retire(&self, path: &str, private: &str) -> Result<()>;
    async fn remove(&self, path: &str, recursive: bool) -> Result<()>;
}

impl LeaseFs for hdfs_native::Client {
    async fn exists(&self, path: &str) -> Result<bool> {
        match self.get_file_info(path).await {
            Ok(_) => Ok(true),
            Err(hdfs_native::HdfsError::FileNotFound(_)) => Ok(false),
            Err(err) => Err(err.into()),
        }
    }

    async fn retire(&self, path: &str, private: &str) -> Result<()> {
        self.rename(path, private, false).await?;
        Ok(())
    }

    async fn remove(&self, path: &str, recursive: bool) -> Result<()> {
        if !self.delete(path, recursive).await? && self.exists(path).await? {
            return Err("HDFS delete unconfirmed".into());
        }
        Ok(())
    }
}

// Move the lease back to its unique claim name before removing anything.
// A retry after losing any RPC reply can finish without touching a new lease.
async fn cleanup(fs: &impl LeaseFs, lease: &str, private: &str, token: &str, committed: bool) -> Result<()> {
    let proof = format!("/.owner-{token}");
    if fs.exists(&format!("{lease}{proof}")).await? {
        fs.retire(lease, private).await?;
    } else if committed && fs.exists(lease).await? && !fs.exists(private).await? {
        return Err("HDFS owner mismatch".into());
    }
    let owner = format!("{private}{proof}");
    let data = format!("{private}/hdfs");
    if fs.exists(&owner).await? {
        if fs.exists(&data).await? {
            fs.remove(&data, committed).await?;
        }
        fs.remove(&owner, false).await?;
    }
    if fs.exists(private).await? {
        fs.remove(private, false).await?;
    }
    if fs.exists(private).await? || fs.exists(&format!("{lease}{proof}")).await? {
        return Err("HDFS cleanup unconfirmed".into());
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::cell::{Cell, RefCell};
    use std::collections::BTreeSet;

    struct Fake {
        paths: RefCell<BTreeSet<String>>,
        fail_after: Cell<usize>,
    }
    impl Fake {
        fn reply(&self) -> Result<()> {
            let n = self.fail_after.get();
            self.fail_after.set(n.saturating_sub(1));
            if n == 1 {
                return Err("lost reply".into());
            }
            Ok(())
        }
    }
    impl LeaseFs for Fake {
        async fn exists(&self, path: &str) -> Result<bool> {
            Ok(self.paths.borrow().contains(path))
        }
        async fn retire(&self, path: &str, private: &str) -> Result<()> {
            let paths = self.paths.take();
            self.paths
                .replace(paths.into_iter().map(|p| p.replacen(path, private, 1)).collect());
            self.reply()
        }
        async fn remove(&self, path: &str, recursive: bool) -> Result<()> {
            assert!(!recursive || path == "/private/hdfs");
            let mut paths = self.paths.borrow_mut();
            assert!(!paths.iter().any(|p| p.starts_with(&format!("{path}/"))));
            assert!(paths.remove(path));
            self.reply()
        }
    }
    #[tokio::test]
    async fn retry_every_lost_reply() {
        for committed in [false, true] {
            for step in 1..=4 {
                let fs = Fake {
                    paths: RefCell::new(["/lease", "/lease/.owner-tag", "/lease/hdfs"].map(String::from).into()),
                    fail_after: Cell::new(step),
                };
                assert!(cleanup(&fs, "/lease", "/private", "tag", committed).await.is_err());
                for _ in 0..2 {
                    cleanup(&fs, "/lease", "/private", "tag", committed).await.unwrap();
                }
                assert!(fs.paths.borrow().is_empty());
            }
        }
    }
}
