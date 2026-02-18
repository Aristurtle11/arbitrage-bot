// @Input 依赖: [domain EventStore trait, tokio fs/io]
// @Output 提供: [JSONL 事件持久化实现]
// @Pos 【身份】 存储适配层 MVP 实现。
//      【权力】 持久化事件、按区间回放、执行 flush。
//      【约束】 当前为单进程本地文件实现，不含分布式一致性保证。

use async_trait::async_trait;
use domain::{EventStore, ReplayQuery, StorageError, StoredEvent};
use std::collections::{HashSet, VecDeque};
use std::path::{Path, PathBuf};
use tokio::fs::OpenOptions;
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::sync::Mutex;
use tracing::debug;

const DEFAULT_IDEMPOTENCY_CACHE_CAPACITY: usize = 200_000;

struct IdempotencyCache {
    seen: HashSet<String>,
    order: VecDeque<String>,
    max_entries: usize,
}

impl IdempotencyCache {
    fn new(max_entries: usize) -> Self {
        Self {
            seen: HashSet::new(),
            order: VecDeque::new(),
            max_entries: max_entries.max(1),
        }
    }

    fn insert(&mut self, key: &str) -> (bool, Option<String>) {
        if !self.seen.insert(key.to_string()) {
            return (false, None);
        }
        self.order.push_back(key.to_string());
        let mut evicted_key = None;
        if self.order.len() > self.max_entries {
            if let Some(removed_key) = self.order.pop_front() {
                self.seen.remove(&removed_key);
                evicted_key = Some(removed_key);
            }
        }
        (true, evicted_key)
    }

    fn len(&self) -> usize {
        self.order.len()
    }

    fn capacity(&self) -> usize {
        self.max_entries
    }
}

pub struct JsonlEventStore {
    path: PathBuf,
    file: Mutex<tokio::fs::File>,
    idempotency_cache: Mutex<IdempotencyCache>,
}

impl JsonlEventStore {
    pub async fn new(path: impl AsRef<Path>) -> Result<Self, StorageError> {
        Self::with_idempotency_cache_capacity(path, DEFAULT_IDEMPOTENCY_CACHE_CAPACITY).await
    }

    pub async fn with_idempotency_cache_capacity(
        path: impl AsRef<Path>,
        max_entries: usize,
    ) -> Result<Self, StorageError> {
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
            idempotency_cache: Mutex::new(IdempotencyCache::new(max_entries)),
        })
    }
}

#[async_trait]
impl EventStore for JsonlEventStore {
    async fn append(&self, event: &StoredEvent) -> Result<(), StorageError> {
        {
            let mut cache = self.idempotency_cache.lock().await;
            let (inserted, evicted_key) = cache.insert(&event.idempotency_key);
            if !inserted {
                debug!(
                    idempotency_key = %event.idempotency_key,
                    "duplicate stored event skipped"
                );
                return Ok(());
            }
            if let Some(evicted_key) = evicted_key {
                debug!(
                    event_name = "storage_dedup_cache_evicted",
                    evicted_idempotency_key = %evicted_key,
                    dedup_cache_size = cache.len(),
                    dedup_cache_capacity = cache.capacity(),
                    "storage_dedup_cache_evicted"
                );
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

#[cfg(test)]
mod tests {
    use super::*;
    use domain::EventType;
    use std::path::PathBuf;
    use std::time::{SystemTime, UNIX_EPOCH};

    fn build_event(run_id: &str, key: &str, ts_persist_ms: i64) -> StoredEvent {
        StoredEvent {
            stored_event_id: format!("stored-{key}-{ts_persist_ms}"),
            run_id: run_id.to_string(),
            event_type: EventType::System,
            idempotency_key: key.to_string(),
            payload: serde_json::json!({
                "key": key,
                "ts": ts_persist_ms
            }),
            ts_persist_ms,
        }
    }

    fn temp_store_path(test_name: &str) -> PathBuf {
        let nanos = SystemTime::now()
            .duration_since(UNIX_EPOCH)
            .map(|d| d.as_nanos())
            .unwrap_or(0);
        std::env::temp_dir().join(format!(
            "arb-bot-{test_name}-{}-{nanos}.jsonl",
            std::process::id()
        ))
    }

    #[tokio::test]
    async fn append_and_load_range_filters_by_run_and_time() {
        let path = temp_store_path("append_and_load_range");
        let store = JsonlEventStore::new(&path).await.expect("store must init");

        store
            .append(&build_event("run-a", "k1", 100))
            .await
            .expect("append k1");
        store
            .append(&build_event("run-a", "k2", 200))
            .await
            .expect("append k2");
        store
            .append(&build_event("run-b", "k3", 300))
            .await
            .expect("append k3");
        store.flush(1_000).await.expect("flush must succeed");

        let loaded = store
            .load_range(ReplayQuery {
                run_id: "run-a".to_string(),
                start_ts_ms: Some(150),
                end_ts_ms: Some(250),
            })
            .await
            .expect("load_range should succeed");
        assert_eq!(loaded.len(), 1);
        assert_eq!(loaded[0].idempotency_key, "k2");

        drop(store);
        let _ = tokio::fs::remove_file(path).await;
    }

    #[tokio::test]
    async fn append_skips_duplicate_idempotency_key() {
        let path = temp_store_path("append_skips_duplicate");
        let store = JsonlEventStore::new(&path).await.expect("store must init");

        store
            .append(&build_event("run-a", "dup-key", 100))
            .await
            .expect("append first");
        store
            .append(&build_event("run-a", "dup-key", 200))
            .await
            .expect("append duplicate");

        let loaded = store
            .load_range(ReplayQuery {
                run_id: "run-a".to_string(),
                start_ts_ms: None,
                end_ts_ms: None,
            })
            .await
            .expect("load_range should succeed");
        assert_eq!(loaded.len(), 1);
        assert_eq!(loaded[0].ts_persist_ms, 100);

        drop(store);
        let _ = tokio::fs::remove_file(path).await;
    }

    #[tokio::test]
    async fn bounded_idempotency_cache_allows_reinsert_after_eviction() {
        let path = temp_store_path("bounded_idempotency_cache");
        let store = JsonlEventStore::with_idempotency_cache_capacity(&path, 2)
            .await
            .expect("store must init");

        store
            .append(&build_event("run-a", "k1", 100))
            .await
            .expect("append k1 first");
        store
            .append(&build_event("run-a", "k2", 101))
            .await
            .expect("append k2");
        store
            .append(&build_event("run-a", "k1", 102))
            .await
            .expect("append k1 duplicate in-window");
        store
            .append(&build_event("run-a", "k3", 103))
            .await
            .expect("append k3");
        store
            .append(&build_event("run-a", "k1", 104))
            .await
            .expect("append k1 after eviction");

        let loaded = store
            .load_range(ReplayQuery {
                run_id: "run-a".to_string(),
                start_ts_ms: None,
                end_ts_ms: None,
            })
            .await
            .expect("load_range should succeed");
        assert_eq!(loaded.len(), 4);
        assert_eq!(
            loaded
                .iter()
                .map(|item| item.idempotency_key.as_str())
                .collect::<Vec<_>>(),
            vec!["k1", "k2", "k3", "k1"]
        );

        drop(store);
        let _ = tokio::fs::remove_file(path).await;
    }
}
