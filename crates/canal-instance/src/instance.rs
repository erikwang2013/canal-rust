use std::sync::atomic::Ordering;
use std::sync::Arc;

use canal_common::{
    lifecycle::CanalLifecycle, CanalError, CanalEvent, CanalResult, FilterPattern, LogPosition,
};
use canal_filter::EventFilter;
use canal_sink::connector::SinkConnector;
use canal_sink::sink::{DefaultEventSink, EventSink};
use canal_store::memory::MemoryEventStore;
use dashmap::DashMap;
use tracing::info;

#[derive(Clone)]
pub struct InstanceConfig {
    pub destination: String,
    pub mysql_host: String,
    pub mysql_port: u16,
    pub mysql_username: String,
    pub mysql_password: String,
    pub mysql_server_id: u64,
    pub start_position: LogPosition,
    pub filter: FilterPattern,
    pub store_buffer_size: usize,
}

impl std::fmt::Debug for InstanceConfig {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("InstanceConfig")
            .field("destination", &self.destination)
            .field("mysql_host", &self.mysql_host)
            .field("mysql_port", &self.mysql_port)
            .field("mysql_username", &self.mysql_username)
            .field("mysql_password", &"<redacted>")
            .field("mysql_server_id", &self.mysql_server_id)
            .finish()
    }
}

// Clone is derived. Password is cloned; Debug impl masks it, and fields are crate-private.

pub struct CanalInstance {
    config: InstanceConfig,
    sink: Arc<DefaultEventSink>,
    store: Arc<MemoryEventStore>,
    running: std::sync::atomic::AtomicBool,
}

impl CanalInstance {
    pub fn new(
        config: InstanceConfig,
        connectors: Vec<Arc<dyn SinkConnector>>,
    ) -> CanalResult<Self> {
        if config.store_buffer_size == 0 {
            return Err(CanalError::Config(
                "store_buffer_size must be greater than 0".into(),
            ));
        }
        let store = Arc::new(MemoryEventStore::new(config.store_buffer_size));
        let filter = EventFilter::with_blacklist(&config.filter.pattern, &config.filter.black_list)
            .map_err(|e| {
                CanalError::Config(format!(
                    "Invalid filter pattern '{}': {}",
                    config.filter.pattern, e
                ))
            })?;

        let sink = Arc::new(DefaultEventSink::new(store.clone(), filter, connectors));

        Ok(Self {
            config,
            sink,
            store,
            running: std::sync::atomic::AtomicBool::new(false),
        })
    }

    pub fn destination(&self) -> &str {
        &self.config.destination
    }

    pub fn store(&self) -> Arc<MemoryEventStore> {
        self.store.clone()
    }

    pub async fn feed(&self, events: Vec<CanalEvent>) -> CanalResult<()> {
        if !self.running.load(Ordering::SeqCst) {
            return Err(CanalError::Internal(format!(
                "instance '{}' is not running — cannot feed events",
                self.config.destination
            )));
        }
        self.sink.sink(events).await?;
        Ok(())
    }
}

#[async_trait::async_trait]
impl CanalLifecycle for CanalInstance {
    async fn start(&self) -> CanalResult<()> {
        self.running.store(true, Ordering::SeqCst);
        info!("CanalInstance '{}' started", self.config.destination);
        Ok(())
    }

    async fn stop(&self) -> CanalResult<()> {
        self.running.store(false, Ordering::SeqCst);
        info!("CanalInstance '{}' stopped", self.config.destination);
        Ok(())
    }

    fn is_running(&self) -> bool {
        self.running.load(Ordering::SeqCst)
    }
}

/// Manages Canal instances with lock-free DashMap (L3 fix).
pub struct InstanceManager {
    instances: DashMap<String, Arc<CanalInstance>>,
}

impl InstanceManager {
    pub fn new() -> Self {
        Self {
            instances: DashMap::new(),
        }
    }
}

impl Default for InstanceManager {
    fn default() -> Self {
        Self::new()
    }
}

impl InstanceManager {
    pub fn register(&self, instance: CanalInstance) {
        let dest = instance.destination().to_string();
        self.instances.insert(dest.clone(), Arc::new(instance));
        info!("Registered instance '{}'", dest);
    }

    pub fn get(&self, destination: &str) -> Option<Arc<CanalInstance>> {
        self.instances.get(destination).map(|r| r.clone())
    }

    pub fn remove(&self, destination: &str) -> Option<Arc<CanalInstance>> {
        let removed = self.instances.remove(destination).map(|(_, v)| v);
        if removed.is_some() {
            info!("Removed instance '{}'", destination);
        }
        removed
    }

    pub fn list(&self) -> Vec<String> {
        self.instances.iter().map(|r| r.key().clone()).collect()
    }

    pub fn running_count(&self) -> usize {
        self.instances
            .iter()
            .filter(|r| r.value().is_running())
            .count()
    }

    /// Start all instances via CanalLifecycle trait methods.
    pub async fn start_all(&self) -> CanalResult<()> {
        for entry in self.instances.iter() {
            info!("Starting instance '{}'", entry.key());
            entry.value().start().await?;
        }
        Ok(())
    }

    /// Stop all instances via CanalLifecycle trait methods.
    pub async fn stop_all(&self) -> CanalResult<()> {
        for entry in self.instances.iter() {
            info!("Stopping instance '{}'", entry.key());
            entry.value().stop().await?;
        }
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use canal_common::FilterPattern;

    fn make_config(destination: &str) -> InstanceConfig {
        InstanceConfig {
            destination: destination.to_string(),
            mysql_host: "localhost".into(),
            mysql_port: 3306,
            mysql_username: "root".into(),
            mysql_password: "pass".into(),
            mysql_server_id: 1001,
            start_position: LogPosition::new("mysql-bin.000001", 4),
            filter: FilterPattern::default(),
            store_buffer_size: 1024,
        }
    }

    #[tokio::test]
    async fn test_instance_creation_and_lifecycle() {
        let config = make_config("test-dest");
        let instance = CanalInstance::new(config, vec![]).unwrap();
        assert_eq!(instance.destination(), "test-dest");
        assert!(!instance.is_running());
    }

    #[tokio::test]
    async fn test_invalid_filter_returns_error() {
        let mut config = make_config("bad-filter");
        config.filter.pattern = "[invalid".to_string();
        let result = CanalInstance::new(config, vec![]);
        assert!(result.is_err());
    }

    #[tokio::test]
    async fn test_manager_register_and_lookup() {
        let manager = InstanceManager::new();
        let instance = CanalInstance::new(make_config("my-dest"), vec![]).unwrap();
        manager.register(instance);
        let found = manager.get("my-dest");
        assert!(found.is_some());
    }

    #[tokio::test]
    async fn test_manager_list_instances() {
        let manager = InstanceManager::new();
        manager.register(CanalInstance::new(make_config("a"), vec![]).unwrap());
        manager.register(CanalInstance::new(make_config("b"), vec![]).unwrap());
        manager.register(CanalInstance::new(make_config("c"), vec![]).unwrap());
        assert_eq!(manager.list().len(), 3);
    }

    #[tokio::test]
    async fn test_manager_remove() {
        let manager = InstanceManager::new();
        manager.register(CanalInstance::new(make_config("x"), vec![]).unwrap());
        assert!(manager.remove("x").is_some());
        assert!(manager.get("x").is_none());
    }

    #[tokio::test]
    async fn test_feed_events_to_instance() {
        let config = make_config("feed-test");
        let instance = CanalInstance::new(config, vec![]).unwrap();
        instance.start().await.unwrap();
        instance
            .feed(vec![CanalEvent {
                journal_name: "mysql-bin.000001".into(),
                position: 100,
                server_id: 1,
                execute_time: 0,
                entry_type: canal_common::EventType::Insert,
                schema_name: "db".into(),
                table_name: "t".into(),
                row_change: None,
                ddl_sql: None,
                gtid: None,
                raw_bytes: vec![],
            }])
            .await
            .unwrap();
        assert!(instance.store().latest_position().is_some());
    }

    #[test]
    fn test_config_clone() {
        let config = make_config("clone-test");
        let cloned = config.clone();
        assert_eq!(config.destination, cloned.destination);
    }

    #[test]
    fn test_config_debug_redacts_password() {
        let mut config = make_config("dbg-test");
        config.mysql_password = "sup3rsecret".into();
        let dbg = format!("{:?}", config);
        assert!(dbg.contains("destination"));
        assert!(dbg.contains("<redacted>"));
        assert!(!dbg.contains("sup3rsecret"));
    }

    #[tokio::test]
    async fn test_feed_before_start_errors() {
        let instance = CanalInstance::new(make_config("not-started"), vec![]).unwrap();
        let err = instance.feed(vec![]).await.unwrap_err();
        assert!(matches!(err, CanalError::Internal(_)));
    }

    #[tokio::test]
    async fn test_feed_after_stop_errors() {
        let instance = CanalInstance::new(make_config("stopped"), vec![]).unwrap();
        instance.start().await.unwrap();
        instance.stop().await.unwrap();
        assert!(instance.feed(vec![]).await.is_err());
    }

    #[tokio::test]
    async fn test_lifecycle_transitions_idempotent() {
        let instance = CanalInstance::new(make_config("life"), vec![]).unwrap();
        assert!(!instance.is_running());
        instance.start().await.unwrap();
        assert!(instance.is_running());
        instance.start().await.unwrap(); // double start is harmless
        assert!(instance.is_running());
        instance.stop().await.unwrap();
        assert!(!instance.is_running());
        instance.stop().await.unwrap(); // double stop is harmless
        assert!(!instance.is_running());
    }

    #[tokio::test]
    async fn test_feed_empty_events_after_start() {
        let instance = CanalInstance::new(make_config("empty-feed"), vec![]).unwrap();
        instance.start().await.unwrap();
        assert!(instance.feed(vec![]).await.is_ok());
        assert!(instance.store().latest_position().is_none());
    }

    #[tokio::test]
    async fn test_invalid_blacklist_returns_config_error() {
        let mut config = make_config("bad-blacklist");
        config.filter.black_list = "[bad".to_string();
        let result = CanalInstance::new(config, vec![]);
        assert!(matches!(result, Err(CanalError::Config(_))));
    }

    #[tokio::test]
    async fn test_manager_get_and_remove_missing() {
        let manager = InstanceManager::default();
        assert!(manager.get("nope").is_none());
        assert!(manager.remove("nope").is_none());
        assert!(manager.list().is_empty());
    }

    #[tokio::test]
    async fn test_manager_start_stop_all_and_running_count() {
        let manager = InstanceManager::new();
        manager.register(CanalInstance::new(make_config("a"), vec![]).unwrap());
        manager.register(CanalInstance::new(make_config("b"), vec![]).unwrap());
        assert_eq!(manager.running_count(), 0);

        manager.start_all().await.unwrap();
        assert_eq!(manager.running_count(), 2);

        manager.stop_all().await.unwrap();
        assert_eq!(manager.running_count(), 0);
    }

    #[tokio::test]
    async fn test_manager_register_overwrites_same_destination() {
        let manager = InstanceManager::new();
        manager.register(CanalInstance::new(make_config("dup"), vec![]).unwrap());
        manager.register(CanalInstance::new(make_config("dup"), vec![]).unwrap());
        assert_eq!(manager.list().len(), 1);
    }

    #[test]
    fn test_zero_store_buffer_size_returns_config_error() {
        let mut config = make_config("zero-buffer");
        config.store_buffer_size = 0;
        let result = CanalInstance::new(config, vec![]);
        assert!(matches!(result, Err(CanalError::Config(_))));
    }

    #[tokio::test]
    async fn test_instance_with_blacklist_filter_builds() {
        let mut config = make_config("blacklisted");
        config.filter.black_list = "logs".to_string();
        let instance = CanalInstance::new(config, vec![]).unwrap();
        assert_eq!(instance.destination(), "blacklisted");
        assert!(instance.store().latest_position().is_none());
    }
}
