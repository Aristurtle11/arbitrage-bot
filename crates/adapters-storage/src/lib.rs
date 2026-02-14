// @Input 依赖: [domain EventStore trait, tokio fs/io]
// @Output 提供: [JSONL 事件持久化实现]
// @Pos 【身份】 存储适配层 MVP 实现。
//      【权力】 持久化事件、按区间回放、执行 flush。
//      【约束】 当前为单进程本地文件实现，不含分布式一致性保证。

use async_trait::async_trait;
use domain::{EventStore, ReplayQuery, StorageError, StoredEvent};
use std::collections::HashSet;
use std::path::{Path, PathBuf};
use tokio::fs::OpenOptions;
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::sync::Mutex;
use tracing::debug;

pub struct JsonlEventStore {
    path: PathBuf,
    file: Mutex<tokio::fs::File>,
    seen_keys: Mutex<HashSet<String>>,
}

impl JsonlEventStore {
    pub async fn new(path: impl AsRef<Path>) -> Result<Self, StorageError> {
        let path = path.as_ref().to_path_buf();
        if let Some(parent) = path.parent() {
            tokio::fs::create_dir_all(parent)
                .await
                .map_err(|e| StorageError::Io(e.to_string()))?;
        }

        let file = OpenOptions::new()
            .create(true)
            .append(true)
            .read(true)
            .open(&path)
            .await
            .map_err(|e| StorageError::Io(e.to_string()))?;

        Ok(Self {
            path,
            file: Mutex::new(file),
            seen_keys: Mutex::new(HashSet::new()),
        })
    }
}

#[async_trait]
impl EventStore for JsonlEventStore {
    async fn append(&self, event: &StoredEvent) -> Result<(), StorageError> {
        {
            let mut seen = self.seen_keys.lock().await;
            if !seen.insert(event.idempotency_key.clone()) {
                debug!(
                    idempotency_key = %event.idempotency_key,
                    "duplicate stored event skipped"
                );
                return Ok(());
            }
        }

        let mut line =
            serde_json::to_string(event).map_err(|e| StorageError::Serialization(e.to_string()))?;
        line.push('\n');

        let mut file = self.file.lock().await;
        file.write_all(line.as_bytes())
            .await
            .map_err(|e| StorageError::Io(e.to_string()))?;

        Ok(())
    }

    async fn load_range(&self, query: ReplayQuery) -> Result<Vec<StoredEvent>, StorageError> {
        let mut file = OpenOptions::new()
            .read(true)
            .open(&self.path)
            .await
            .map_err(|e| StorageError::Io(e.to_string()))?;

        let mut content = String::new();
        file.read_to_string(&mut content)
            .await
            .map_err(|e| StorageError::Io(e.to_string()))?;

        let mut out = Vec::new();
        for line in content.lines() {
            if line.trim().is_empty() {
                continue;
            }

            let event: StoredEvent =
                serde_json::from_str(line).map_err(|e| StorageError::Query(e.to_string()))?;

            if event.run_id != query.run_id {
                continue;
            }
            if let Some(start) = query.start_ts_ms {
                if event.ts_persist_ms < start {
                    continue;
                }
            }
            if let Some(end) = query.end_ts_ms {
                if event.ts_persist_ms > end {
                    continue;
                }
            }
            out.push(event);
        }

        Ok(out)
    }

    async fn flush(&self, _deadline_ms: u64) -> Result<(), StorageError> {
        let mut file = self.file.lock().await;
        file.flush()
            .await
            .map_err(|e| StorageError::Flush(e.to_string()))
    }
}
