/*
 * Copyright 2026-present ScyllaDB
 * SPDX-License-Identifier: LicenseRef-ScyllaDB-Source-Available-1.1
 */

use crate::Config;
use std::collections::hash_map::DefaultHasher;
use std::hash::Hash;
use std::hash::Hasher;
use std::path::Path;
use std::time::Duration;
use tokio::time::Interval;
use tokio::time::MissedTickBehavior;

/// Monitors one file and detects content changes with a stable in-memory hash.
pub(crate) struct FileMonitor {
    last_content_hash: Option<u64>,
}

impl FileMonitor {
    pub(crate) async fn new(path: Option<&Path>) -> Self {
        let last_content_hash = Self::read_content_hash(path).await;
        Self { last_content_hash }
    }

    pub(crate) async fn update(&mut self, path: Option<&Path>) {
        self.last_content_hash = Self::read_content_hash(path).await;
    }

    pub(crate) async fn has_changes(&self, path: Option<&Path>) -> bool {
        let current_hash = Self::read_content_hash(path).await;
        current_hash != self.last_content_hash
    }

    async fn read_content_hash(path: Option<&Path>) -> Option<u64> {
        let path = path?;
        let content = tokio::fs::read(path).await.ok()?;
        let mut hasher = DefaultHasher::new();
        content.hash(&mut hasher);
        Some(hasher.finish())
    }
}

/// Tracks TLS files to detect in-place content changes on a fixed interval.
pub(crate) struct TlsFilesMonitor {
    cert: FileMonitor,
    key: FileMonitor,
    ca_cert: FileMonitor,
    check_interval: Interval,
}

impl TlsFilesMonitor {
    pub(crate) async fn new(config: &Config, check_interval: Duration) -> Self {
        let mut check_interval = tokio::time::interval(check_interval);
        check_interval.set_missed_tick_behavior(MissedTickBehavior::Skip);
        // Skip the first immediate tick so the first check happens after the interval.
        check_interval.tick().await;
        Self {
            cert: FileMonitor::new(config.tls_cert_path.as_deref()).await,
            key: FileMonitor::new(config.tls_key_path.as_deref()).await,
            ca_cert: FileMonitor::new(config.mtls_ca_cert_path.as_deref()).await,
            check_interval,
        }
    }

    /// Update content hashes of the TLS files in `config`.
    pub(crate) async fn update(&mut self, config: &Config) {
        self.cert.update(config.tls_cert_path.as_deref()).await;
        self.key.update(config.tls_key_path.as_deref()).await;
        self.ca_cert
            .update(config.mtls_ca_cert_path.as_deref())
            .await;
    }

    /// Wait for the next scheduled check tick. Cancel-safe for use in `tokio::select!`.
    pub(crate) async fn tick(&mut self) {
        self.check_interval.tick().await;
    }

    /// Check if any TLS file in `config` has changed content since the last check.
    pub(crate) async fn has_changes(&self, config: &Config) -> bool {
        self.cert.has_changes(config.tls_cert_path.as_deref()).await
            || self.key.has_changes(config.tls_key_path.as_deref()).await
            || self
                .ca_cert
                .has_changes(config.mtls_ca_cert_path.as_deref())
                .await
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::io::Write;
    use tempfile::NamedTempFile;

    #[tokio::test]
    async fn tls_file_monitor_no_paths_no_changes() {
        let config = Config::default();
        let monitor = TlsFilesMonitor::new(&config, Duration::from_secs(30)).await;
        assert!(!monitor.has_changes(&config).await);
    }

    #[tokio::test]
    async fn tls_file_monitor_detects_content_change() {
        let mut cert_file = NamedTempFile::new().unwrap();
        writeln!(cert_file, "old cert content").unwrap();

        let config = Config {
            tls_cert_path: Some(cert_file.path().to_path_buf()),
            ..Default::default()
        };

        let monitor = TlsFilesMonitor::new(&config, Duration::from_secs(30)).await;
        assert!(!monitor.has_changes(&config).await);

        tokio::fs::write(cert_file.path(), "new cert content")
            .await
            .unwrap();

        assert!(monitor.has_changes(&config).await);
    }

    #[tokio::test]
    async fn tls_file_monitor_update_resets_state() {
        let mut cert_file = NamedTempFile::new().unwrap();
        writeln!(cert_file, "cert content").unwrap();

        let config = Config {
            tls_cert_path: Some(cert_file.path().to_path_buf()),
            ..Default::default()
        };

        let mut monitor = TlsFilesMonitor::new(&config, Duration::from_secs(30)).await;

        tokio::fs::write(cert_file.path(), "new cert content")
            .await
            .unwrap();
        assert!(monitor.has_changes(&config).await);

        // Update should reset tracking
        monitor.update(&config).await;
        assert!(!monitor.has_changes(&config).await);
    }
}
