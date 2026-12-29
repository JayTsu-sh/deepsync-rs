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
    match mode.as_str() {
        "init" => match client.get_file_info(&root).await {
            Err(hdfs_native::HdfsError::FileNotFound(_)) => client.mkdirs(&root, 0o700, true).await?,
            _ => return Err("HDFS prefix not confirmed absent".into()),
        },
        "remove" => {
            if !client.delete(&root, true).await? {
                return Err("HDFS cleanup unconfirmed".into());
            }
            client.delete(&format!("{base}/{id}"), false).await?;
        }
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
