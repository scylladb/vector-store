/*
 * Copyright 2025-present ScyllaDB
 * SPDX-License-Identifier: LicenseRef-ScyllaDB-Source-Available-1.1
 */

use crate::Config;
use crate::Credentials;
use crate::DiskannAlpha;
use crate::file_monitor::TlsFilesMonitor;
use crate::tls;
use crate::tls::TlsServerConfig;
use anyhow::anyhow;
use anyhow::bail;
use human_duration::ParseDuration;
use secrecy::ExposeSecret;
use std::net::SocketAddr;
use std::net::ToSocketAddrs;
use std::num::NonZeroUsize;
use std::path::Path;
use std::path::PathBuf;
use std::sync::Arc;
use std::time::Duration;
use tokio::sync::watch;

const DEFAULT_TLS_FILE_CHECK_INTERVAL: Duration = Duration::from_secs(30);
const TLS_FILE_CHECK_INTERVAL_ENV: &str = "VECTOR_STORE_TLS_FILE_CHECK_INTERVAL";

/// Which value wins when the `.env` file sets a variable that is already set in the process
/// environment.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum DotenvPrecedence {
    /// The process environment wins: the `.env` file only fills in unset variables. Used at
    /// startup.
    ProcessEnvironment,
    /// The `.env` file wins over the process environment. Used on a SIGHUP reload, so that
    /// edits to the file take effect.
    DotenvFile,
}

/// What loading the `.env` file came to. It is a value, not a log line written right away, because
/// at startup the file is loaded before logging is set up: the file can configure logging itself.
#[must_use = "the outcome of loading the .env file should be logged"]
#[derive(Debug)]
pub struct DotenvLoad(DotenvOutcome);

#[derive(Debug)]
enum DotenvOutcome {
    NoWorkingDirectory(std::io::Error),
    NotFound {
        dir: PathBuf,
    },
    SearchFailed {
        path: PathBuf,
        error: std::io::Error,
    },
    Found {
        path: PathBuf,
        precedence: DotenvPrecedence,
        result: dotenvy::Result<()>,
    },
}

/// Loads the `.env` file from the working directory or the nearest of its parents. Logs nothing:
/// call [`DotenvLoad::log`] on the result once logging is set up.
pub fn load_dotenv(precedence: DotenvPrecedence) -> DotenvLoad {
    match std::env::current_dir() {
        Ok(dir) => load_dotenv_from(&dir, precedence),
        Err(error) => DotenvLoad(DotenvOutcome::NoWorkingDirectory(error)),
    }
}

fn load_dotenv_from(dir: &Path, precedence: DotenvPrecedence) -> DotenvLoad {
    let path = match find_dotenv_file(dir) {
        Ok(Some(path)) => path,
        Ok(None) => {
            return DotenvLoad(DotenvOutcome::NotFound {
                dir: dir.to_path_buf(),
            });
        }
        Err((path, error)) => return DotenvLoad(DotenvOutcome::SearchFailed { path, error }),
    };
    let result = match precedence {
        DotenvPrecedence::ProcessEnvironment => dotenvy::from_path(&path),
        DotenvPrecedence::DotenvFile => dotenvy::from_path_override(&path),
    };
    DotenvLoad(DotenvOutcome::Found {
        path,
        precedence,
        result,
    })
}

/// Finds the `.env` file the way dotenvy does: in `dir` or the nearest of its parents, skipping
/// entries that are not files. The file is resolved here, not by dotenvy, because dotenvy does
/// not return its path when loading it fails part way, after some variables were already set.
/// An error comes with the path that could not be read.
fn find_dotenv_file(dir: &Path) -> Result<Option<PathBuf>, (PathBuf, std::io::Error)> {
    for dir in dir.ancestors() {
        let candidate = dir.join(".env");
        match std::fs::metadata(&candidate) {
            Ok(metadata) if metadata.is_file() => return Ok(Some(candidate)),
            Ok(_) => {}
            Err(err) if err.kind() == std::io::ErrorKind::NotFound => {}
            Err(err) => return Err((candidate, err)),
        }
    }
    Ok(None)
}

impl DotenvLoad {
    /// Logs which `.env` file was loaded, or why none was.
    ///
    /// Variables loaded from the `.env` file are set after exec, so they do not show up in
    /// `/proc/<pid>/environ`; this log is the only record of where the configuration came from.
    pub fn log(&self) {
        match &self.0 {
            DotenvOutcome::NoWorkingDirectory(error) => tracing::warn!(
                "Failed to look for a .env file, cannot read the working directory: {error}"
            ),
            DotenvOutcome::NotFound { dir } => {
                tracing::info!("No .env file found in {dir:?} or its parent directories")
            }
            DotenvOutcome::SearchFailed { path, error } => {
                tracing::warn!("Failed to look for a .env file, cannot read {path:?}: {error}")
            }
            DotenvOutcome::Found {
                path,
                precedence,
                result: Ok(()),
            } => match precedence {
                DotenvPrecedence::ProcessEnvironment => tracing::info!(
                    "Loaded .env file {path:?}; variables already set in the process environment \
                     take precedence over it"
                ),
                // Loading the file only sets variables, it never unsets one.
                DotenvPrecedence::DotenvFile => tracing::info!(
                    "Loaded .env file {path:?}; the variables it sets override the process \
                     environment, and a variable removed from the file keeps its previous value"
                ),
            },
            // The error's own message quotes the offending line, which may hold a secret.
            DotenvOutcome::Found {
                path,
                result: Err(dotenvy::Error::LineParse(_, index)),
                ..
            } => tracing::warn!(
                "Failed to parse .env file {path:?} at byte offset {index} of a line; variables \
                 set before that line were loaded"
            ),
            DotenvOutcome::Found {
                path,
                result: Err(error),
                ..
            } => tracing::warn!("Failed to load .env file {path:?}: {error}"),
        }
    }
}

fn tls_file_check_interval(env: &impl Fn(&str) -> anyhow::Result<String>) -> Duration {
    match env(TLS_FILE_CHECK_INTERVAL_ENV) {
        Ok(interval_str) => match interval_str.parse_duration() {
            Ok(interval) => interval,
            Err(err) => {
                tracing::warn!(
                    "Failed to parse {TLS_FILE_CHECK_INTERVAL_ENV}={interval_str:?}: {err}. Using default {:?}",
                    DEFAULT_TLS_FILE_CHECK_INTERVAL
                );
                DEFAULT_TLS_FILE_CHECK_INTERVAL
            }
        },
        Err(_) => DEFAULT_TLS_FILE_CHECK_INTERVAL,
    }
}

#[derive(Clone, PartialEq)]
pub struct HttpServerConfig {
    pub addr: SocketAddr,
    pub tls: Option<TlsServerConfig>,
}

impl HttpServerConfig {
    pub(crate) fn protocol_label(&self) -> &'static str {
        match &self.tls {
            None => "HTTP",
            Some(_) => "HTTPS",
        }
    }
}

pub struct ConfigReceivers {
    pub config: watch::Receiver<Arc<Config>>,
    pub http: watch::Receiver<Option<Arc<HttpServerConfig>>>,
    pub mtls_http: watch::Receiver<Option<Arc<HttpServerConfig>>>,
}

async fn derive_http_config(config: &Config) -> anyhow::Result<HttpServerConfig> {
    let tls = match load_server_identity(config).await? {
        Some(identity) => Some(TlsServerConfig::new(&identity)?),
        None => None,
    };
    Ok(HttpServerConfig {
        addr: config.vector_store_addr,
        tls,
    })
}

async fn load_server_identity(config: &Config) -> anyhow::Result<Option<tls::ServerIdentity>> {
    let cert = config.tls_cert_path.as_ref();
    let key = config.tls_key_path.as_ref();
    match (cert, key) {
        (Some(cert), Some(key)) => Ok(Some(tls::ServerIdentity::new(cert, key).await?)),
        (None, None) => Ok(None),
        (Some(_), None) => bail!("TLS cert path is set but key path is missing"),
        (None, Some(_)) => bail!("TLS key path is set but cert path is missing"),
    }
}

async fn load_ca_bundle(config: &Config) -> anyhow::Result<Option<tls::CaBundle>> {
    match config.mtls_ca_cert_path.as_ref() {
        Some(path) => Ok(Some(tls::CaBundle::new(path).await?)),
        None => Ok(None),
    }
}

async fn derive_mtls_http_config(config: &Config) -> anyhow::Result<Option<HttpServerConfig>> {
    let ca_bundle = match load_ca_bundle(config).await? {
        Some(bundle) => bundle,
        None => return Ok(None),
    };
    let identity = match load_server_identity(config).await? {
        Some(id) => id,
        None => {
            bail!(
                "mTLS CA certificate path is configured, but TLS certificate or key path is missing"
            );
        }
    };
    let tls = Some(TlsServerConfig::new_mtls(&identity, &ca_bundle)?);
    Ok(Some(HttpServerConfig {
        addr: config.mtls_addr,
        tls,
    }))
}

pub struct ConfigManager {
    config_tx: watch::Sender<Arc<Config>>,
    http_config_tx: watch::Sender<Option<Arc<HttpServerConfig>>>,
    mtls_http_config_tx: watch::Sender<Option<Arc<HttpServerConfig>>>,
}

impl ConfigManager {
    /// Create a new ConfigManager and return both the manager and receivers for configuration
    /// change notifications. The receivers can be cloned to share with multiple consumers.
    ///
    /// After creating the ConfigManager, call `start()` from within a Tokio runtime context
    /// to begin listening for SIGHUP signals.
    ///
    /// # Arguments
    /// * `config` - Initial configuration
    ///
    /// # Returns
    /// A tuple of (ConfigManager, config receivers)
    pub async fn new(config: Config) -> anyhow::Result<(Self, ConfigReceivers)> {
        let http = derive_http_config(&config).await?;
        let mtls_http = derive_mtls_http_config(&config).await?;
        let (config_tx, config_rx) = watch::channel(Arc::new(config));
        let (http_config_tx, http_config_rx) = watch::channel(Some(Arc::new(http)));
        let (mtls_http_config_tx, mtls_http_config_rx) = watch::channel(mtls_http.map(Arc::new));
        Ok((
            Self {
                config_tx,
                http_config_tx,
                mtls_http_config_tx,
            },
            ConfigReceivers {
                config: config_rx,
                http: http_config_rx,
                mtls_http: mtls_http_config_rx,
            },
        ))
    }

    /// Start listening for SIGHUP signals in a background task.
    /// Must be called from within a Tokio runtime context (e.g., inside vector_store::block_on).
    ///
    /// # Arguments
    /// * `env` - Function to read environment variables
    pub fn start(self, env: impl Fn(&str) -> anyhow::Result<String> + Send + Sync + 'static) {
        tokio::spawn(async move {
            self.handle_sighup(env).await;
        });
    }

    /// Reload configuration from environment variables.
    /// This will notify all watchers of the configuration change.
    /// Also checks for changes that require a server restart and logs warnings.
    pub async fn reload_config(
        &self,
        env: impl Fn(&str) -> anyhow::Result<String>,
    ) -> anyhow::Result<()> {
        // Get old config before reload
        let old_config = self.config_tx.borrow().clone();

        // Load new configuration
        let new_config = load_config(env).await?;

        // Check for restart-required changes
        self.check_restart_required_changes(&old_config, &new_config);

        log_credentials_changes(
            old_config.credentials.as_ref(),
            new_config.credentials.as_ref(),
        );

        self.send_config(new_config).await;

        Ok(())
    }

    async fn send_config(&self, config: Config) {
        match derive_http_config(&config).await {
            Ok(http) => {
                self.http_config_tx.send(Some(Arc::new(http))).ok();
            }
            Err(e) => {
                tracing::error!(
                    "Failed to derive HTTP server config: {e}. \
                     Keeping previous HTTP server config to avoid TLS downgrade"
                );
            }
        }
        match derive_mtls_http_config(&config).await {
            Ok(mtls_http) => {
                self.mtls_http_config_tx.send(mtls_http.map(Arc::new)).ok();
            }
            Err(e) => {
                tracing::error!(
                    "Failed to derive mTLS HTTP server config: {e}. \
                     Keeping previous mTLS HTTP server config"
                );
            }
        }
        self.config_tx.send(Arc::new(config)).ok();
    }

    /// Check for configuration changes that require a server restart and log warnings.
    fn check_restart_required_changes(&self, old_config: &Config, new_config: &Config) {
        let mut changes = Vec::new();

        // Check disable_colors
        if old_config.disable_colors != new_config.disable_colors {
            changes.push(format!(
                "Log coloring disabled: {} -> {}",
                old_config.disable_colors, new_config.disable_colors
            ));
        }

        // Check threads
        if old_config.threads != new_config.threads {
            changes.push(format!(
                "Thread count: {:?} -> {:?}",
                old_config.threads, new_config.threads
            ));
        }

        // Log all changes if any were detected
        if !changes.is_empty() {
            tracing::warn!(
                "Configuration changes detected that require server restart:\n  {}",
                changes.join("\n  ")
            );
            tracing::warn!(
                "These changes have been stored but will not take effect until the server is restarted."
            );
        }
    }

    fn all_receivers_dropped(&self) -> bool {
        self.config_tx.receiver_count() == 0
            && self.http_config_tx.receiver_count() == 0
            && self.mtls_http_config_tx.receiver_count() == 0
    }

    /// Start listening for SIGHUP signals and reload configuration when received.
    /// This function runs in a loop and should be spawned in a separate task.
    /// The loop will exit when there are no more configuration receivers.
    ///
    /// Note: This is called automatically by ConfigManager::start(), so you typically
    /// don't need to call this manually.
    ///
    /// # Arguments
    /// * `env` - Function to read environment variables
    pub async fn handle_sighup(self, env: impl Fn(&str) -> anyhow::Result<String>) {
        let mut sighup = tokio::signal::unix::signal(tokio::signal::unix::SignalKind::hangup())
            .expect("failed to install SIGHUP handler");

        // Check receiver count periodically to allow loop exit even without SIGHUP
        let mut check_interval = tokio::time::interval(Duration::from_secs(1));
        check_interval.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Skip);

        // Monitor TLS certificate files for in-place content changes.
        let initial_config = self.config_tx.borrow().as_ref().clone();
        let mut tls_monitor =
            TlsFilesMonitor::new(&initial_config, tls_file_check_interval(&env)).await;

        loop {
            tokio::select! {
                _ = sighup.recv() => {
                    tracing::info!("Received SIGHUP signal, reloading configuration...");

                    // Re-read the .env file to pick up any changes
                    load_dotenv(DotenvPrecedence::DotenvFile).log();

                    match self.reload_config(&env).await {
                        Ok(()) => {
                            tracing::info!("Configuration reloaded successfully");
                        }
                        Err(e) => {
                            tracing::error!(
                                "Failed to reload configuration, the previous configuration \
                                 and ScyllaDB credentials stay in effect: {e:#}"
                            );
                        }
                    }
                    let updated_config = self.config_tx.borrow().as_ref().clone();
                    tls_monitor.update(&updated_config).await;
                }
                _ = tls_monitor.tick() => {
                    if tls_monitor.has_changes().await {
                        tracing::info!("TLS certificate file change detected, reloading...");
                        let config = self.config_tx.borrow().as_ref().clone();
                        self.send_config(config.clone()).await;
                        tls_monitor.update(&config).await;
                    }
                }
                _ = check_interval.tick() => {
                    if self.all_receivers_dropped() {
                        tracing::debug!("No more configuration receivers, stopping SIGHUP handler");
                        break;
                    }
                }
            }
        }
    }
}

async fn credentials<F>(env: &F) -> anyhow::Result<Option<Credentials>>
where
    F: Fn(&'static str) -> anyhow::Result<String>,
{
    const USERNAME_ENV: &str = "VECTOR_STORE_SCYLLADB_USERNAME";
    const PASS_FILE_ENV: &str = "VECTOR_STORE_SCYLLADB_PASSWORD_FILE";
    const CERT_FILE_ENV: &str = "VECTOR_STORE_SCYLLADB_CERTIFICATE_FILE";
    let certificate_path = env(CERT_FILE_ENV).ok().map(PathBuf::from);
    let username = env(USERNAME_ENV).ok();

    // If neither certificate nor username is provided, return None
    if certificate_path.is_none() && username.is_none() {
        tracing::info!(
            "No ScyllaDB credentials or certificate configured, connecting without authentication"
        );
        return Ok(None);
    }

    // The password file is only used together with a username.
    let password_file = match &username {
        Some(_) => env(PASS_FILE_ENV).ok().map(PathBuf::from),
        None => None,
    };

    // Logged before the settings are checked and the password file is read, so that a rejected
    // configuration or a failed read still shows what was configured.
    log_credentials(
        username.as_deref(),
        password_file.as_deref(),
        certificate_path.as_deref(),
    );

    let password = match (&username, password_file) {
        (Some(username), _) if username.is_empty() => {
            bail!("credentials: {USERNAME_ENV} must not be empty");
        }
        (Some(_), None) => {
            bail!("credentials: {PASS_FILE_ENV} env required when {USERNAME_ENV} is set")
        }
        (Some(_), Some(password_file)) => Some(read_password(&password_file).await?),
        (None, _) => None,
    };
    Ok(Some(Credentials {
        username,
        password,
        certificate_path,
    }))
}

/// Logs the configured ScyllaDB credentials. The username is masked, also where a file path
/// contains it, for example a password file named after the user. The password itself, or
/// anything derived from it, must never be logged.
fn log_credentials(
    username: Option<&str>,
    password_file: Option<&Path>,
    certificate_path: Option<&Path>,
) {
    let masked_path =
        |path: Option<&Path>| path.map(|path| mask_username_in(&path.to_string_lossy(), username));
    tracing::info!(
        "ScyllaDB credentials: username {}, password file {}, certificate file {}",
        debug_or_none(username.map(mask_username).as_ref()),
        debug_or_none(masked_path(password_file).as_ref()),
        debug_or_none(masked_path(certificate_path).as_ref()),
    );
}

async fn read_password(password_file: &Path) -> anyhow::Result<secrecy::SecretString> {
    let password = secrecy::SecretString::new(
        tokio::fs::read_to_string(password_file)
            .await
            .map_err(|e| anyhow!("credentials: failed to read password file: {e}"))?
            .into(),
    );
    Ok(secrecy::SecretString::new(
        password.expose_secret().trim().into(),
    ))
}

fn debug_or_none(value: Option<&impl std::fmt::Debug>) -> String {
    value.map_or_else(|| "none".to_string(), |value| format!("{value:?}"))
}

/// How many leading characters of the ScyllaDB username are written to the logs.
const VISIBLE_USERNAME_CHARS: usize = 2;

/// Masks a ScyllaDB username for log messages: keeps its first characters and replaces each of
/// the others with `*`. That is enough to tell which user is configured, without writing the
/// full name to the logs. A name no longer than the visible part is not masked.
pub(crate) fn mask_username(username: &str) -> String {
    username
        .chars()
        .enumerate()
        .map(|(index, character)| {
            if index < VISIBLE_USERNAME_CHARS {
                character
            } else {
                '*'
            }
        })
        .collect()
}

/// Masks the ScyllaDB username wherever it occurs in `text`, a file path or the text of an error
/// that may contain it. The match is a plain substring, so the same letters in another word are
/// masked too.
pub(crate) fn mask_username_in(text: &str, username: Option<&str>) -> String {
    match username.map(|username| (username, mask_username(username))) {
        // A name that masking leaves as it is, the empty one included, has nothing to replace.
        Some((username, masked)) if masked != username => {
            // An error may quote a path with `{:?}`, which escapes some characters of the name.
            let escaped = |name: &str| {
                let quoted = format!("{name:?}");
                quoted[1..quoted.len() - 1].to_string()
            };
            text.replace(username, &masked)
                .replace(&escaped(username), &escaped(&masked))
        }
        _ => text.to_string(),
    }
}

/// Names the parts of the ScyllaDB credentials that differ between `old` and `new`; empty when
/// they are the same. No credentials compare equal to credentials with every part unset. The
/// certificate file is compared by its path, the password by its value.
pub(crate) fn credentials_changes(
    old: Option<&Credentials>,
    new: Option<&Credentials>,
) -> Vec<&'static str> {
    fn parts(creds: Option<&Credentials>) -> (Option<&str>, Option<&str>, Option<&Path>) {
        (
            creds.and_then(|c| c.username.as_deref()),
            creds
                .and_then(|c| c.password.as_ref())
                .map(|password| password.expose_secret()),
            creds.and_then(|c| c.certificate_path.as_deref()),
        )
    }
    let (old_username, old_password, old_certificate) = parts(old);
    let (new_username, new_password, new_certificate) = parts(new);
    [
        ("username", old_username != new_username),
        ("password", old_password != new_password),
        ("certificate file path", old_certificate != new_certificate),
    ]
    .into_iter()
    .filter_map(|(part, changed)| changed.then_some(part))
    .collect()
}

fn log_credentials_changes(old: Option<&Credentials>, new: Option<&Credentials>) {
    let changes = credentials_changes(old, new);
    if changes.is_empty() {
        tracing::info!(
            "ScyllaDB credentials unchanged: same username, password and certificate file path"
        );
    } else {
        tracing::info!("ScyllaDB credentials changed: {}", changes.join(", "));
    }
}

pub async fn load_config(env: impl Fn(&str) -> anyhow::Result<String>) -> anyhow::Result<Config> {
    let mut config = Config::default();

    if let Some(disable_colors) = env("VECTOR_STORE_DISABLE_COLORS")
        .ok()
        .map(|v| {
            v.trim().parse().or(Err(anyhow!(
                "Unable to parse VECTOR_STORE_DISABLE_COLORS env (true/false)"
            )))
        })
        .transpose()?
    {
        config.disable_colors = disable_colors;
    }

    if let Some(vector_store_addr) = env("VECTOR_STORE_URI")
        .ok()
        .map(|v| {
            v.to_socket_addrs()
                .map_err(|_| anyhow!("Unable to parse VECTOR_STORE_URI env (host:port)"))?
                .next()
                .ok_or(anyhow!("Unable to parse VECTOR_STORE_URI env (host:port)"))
        })
        .transpose()?
    {
        config.vector_store_addr = vector_store_addr;
    }

    if let Ok(scylladb_uri) = env("VECTOR_STORE_SCYLLADB_URI") {
        config.scylladb_uri = scylladb_uri;
    }

    if let Some(threads) = env("VECTOR_STORE_THREADS")
        .ok()
        .map(|v| v.parse())
        .transpose()?
    {
        config.threads = Some(threads);
    }

    if let Some(memory_limit) = env("VECTOR_STORE_MEMORY_LIMIT")
        .ok()
        .map(|v| v.parse())
        .transpose()?
    {
        config.memory_limit = Some(memory_limit);
    }

    if let Some(memory_usage_check_interval) = env("VECTOR_STORE_MEMORY_USAGE_CHECK_INTERVAL")
        .ok()
        .map(|v| v.parse_duration())
        .transpose()?
    {
        config.memory_usage_check_interval = Some(memory_usage_check_interval);
    }

    if let Ok(opensearch_addr) = env("VECTOR_STORE_OPENSEARCH_URI") {
        config.opensearch_addr = Some(opensearch_addr);
    }

    config.usearch_simulator = env("VECTOR_STORE_USEARCH_SIMULATOR")
        .ok()
        .map(|v| v.split(':').map(ParseDuration::parse_duration).collect::<Result<Vec<_>, _>>().map_err(|err| {
            anyhow!("Unable to parse VECTOR_STORE_USEARCH_SIMULATOR env (search_us:add_us:delete_us:...): {err}")
        })).transpose()?;

    if let Ok(diskann_alpha) = env("VECTOR_STORE_DISKANN_ALPHA") {
        let alpha = diskann_alpha
            .trim()
            .parse::<f32>()
            .map_err(|_| anyhow!("Unable to parse VECTOR_STORE_DISKANN_ALPHA env (float)"))?;
        config.diskann_alpha = Some(
            DiskannAlpha::new(alpha)
                .map_err(|e| anyhow!("Invalid VECTOR_STORE_DISKANN_ALPHA: {e}"))?,
        );
    }

    if let Ok(diskann_max_points) = env("VECTOR_STORE_DISKANN_MAX_POINTS") {
        let max_points = diskann_max_points
            .trim()
            .parse::<NonZeroUsize>()
            .map_err(|_| {
                anyhow!("Unable to parse VECTOR_STORE_DISKANN_MAX_POINTS env (positive integer)")
            })?;
        config.diskann_max_points = Some(max_points);
    }

    if let Ok(diskann_backend) = env("VECTOR_STORE_DISKANN_BACKEND") {
        config.diskann_backend = Some(diskann_backend.trim().parse().map_err(|_| {
            anyhow!("Unable to parse VECTOR_STORE_DISKANN_BACKEND env (inmem/scylla)")
        })?);
    }

    if let Ok(fts_max_query_length) = env("VECTOR_STORE_FTS_MAX_QUERY_LENGTH") {
        let max_query_length = fts_max_query_length
            .trim()
            .parse::<NonZeroUsize>()
            .map_err(|_| {
                anyhow!("Unable to parse VECTOR_STORE_FTS_MAX_QUERY_LENGTH env (positive integer)")
            })?;
        config.fts_max_query_length = Some(max_query_length);
    }

    config.alter_index_simulator = env("VECTOR_STORE_ALTER_INDEX_SIMULATOR")
        .unwrap_or("false".into())
        .trim()
        .parse()
        .or(Err(anyhow!(
            "Unable to parse VECTOR_STORE_ALTER_INDEX_SIMULATOR env (true/false)"
        )))?;

    config.credentials = credentials(&env).await?;

    // Load TLS configuration
    let tls_cert_path = env("VECTOR_STORE_TLS_CERT_PATH")
        .ok()
        .map(std::path::PathBuf::from);
    let tls_key_path = env("VECTOR_STORE_TLS_KEY_PATH")
        .ok()
        .map(std::path::PathBuf::from);

    config.mtls_addr = env("VECTOR_STORE_MTLS_URI")
        .ok()
        .map(|v| {
            v.to_socket_addrs()
                .map_err(|err| anyhow!("Unable to parse VECTOR_STORE_MTLS_URI env (host:port): {err}"))?
                .next()
                .ok_or_else(|| {
                    anyhow!("Unable to parse VECTOR_STORE_MTLS_URI env (host:port): no addresses resolved")
                })
        })
        .transpose()?
        .unwrap_or(config.mtls_addr);

    config.mtls_ca_cert_path = env("VECTOR_STORE_MTLS_CA_CERT_PATH")
        .ok()
        .map(std::path::PathBuf::from);

    config.cql_connection_timeout = env("VECTOR_STORE_CQL_CONNECTION_TIMEOUT")
        .ok()
        .map(|v| v.parse_duration())
        .transpose()?;

    config.cql_keepalive_interval = env("VECTOR_STORE_CQL_KEEPALIVE_INTERVAL")
        .ok()
        .map(|v| v.parse_duration())
        .transpose()?;

    config.cql_keepalive_timeout = env("VECTOR_STORE_CQL_KEEPALIVE_TIMEOUT")
        .ok()
        .map(|v| v.parse_duration())
        .transpose()?;

    config.cql_tcp_keepalive_interval = env("VECTOR_STORE_CQL_TCP_KEEPALIVE_INTERVAL")
        .ok()
        .map(|v| v.parse_duration())
        .transpose()?;

    config.cdc_safety_interval = env("VECTOR_STORE_CDC_SAFETY_INTERVAL")
        .ok()
        .map(|v| v.parse_duration())
        .transpose()?;

    config.cdc_sleep_interval = env("VECTOR_STORE_CDC_SLEEP_INTERVAL")
        .ok()
        .map(|v| v.parse_duration())
        .transpose()?;

    config.cdc_fine_safety_interval = env("VECTOR_STORE_CDC_FINE_SAFETY_INTERVAL")
        .ok()
        .map(|v| v.parse_duration())
        .transpose()?;

    config.cdc_fine_sleep_interval = env("VECTOR_STORE_CDC_FINE_SLEEP_INTERVAL")
        .ok()
        .map(|v| v.parse_duration())
        .transpose()?;

    config.monitor_indexes_interval = env("VECTOR_STORE_MONITOR_INDEXES_INTERVAL")
        .ok()
        .map(|v| v.parse_duration())
        .transpose()?;

    config.engine_status_update_interval = env("VECTOR_STORE_INDEX_STATUS_UPDATE_INTERVAL")
        .ok()
        .map(|v| v.parse_duration())
        .transpose()?;

    config.cql_uri_translation_map = env("VECTOR_STORE_CQL_URI_TRANSLATION_MAP")
        .ok()
        .map(|v| serde_json::from_str(&v))
        .transpose()?;

    config.cql_preferred_datacenter = env("VECTOR_STORE_CQL_PREFERRED_DATACENTER").ok();
    config.cql_preferred_rack = env("VECTOR_STORE_CQL_PREFERRED_RACK").ok();

    // Rack preference only makes sense together with a datacenter preference.
    if config.cql_preferred_rack.is_some() && config.cql_preferred_datacenter.is_none() {
        bail!(
            "VECTOR_STORE_CQL_PREFERRED_RACK requires VECTOR_STORE_CQL_PREFERRED_DATACENTER to also be set"
        );
    }

    // Validate that both cert and key are provided together, or neither
    match (&tls_cert_path, &tls_key_path) {
        (Some(_), Some(_)) | (None, None) => {
            config.tls_cert_path = tls_cert_path;
            config.tls_key_path = tls_key_path;
        }
        _ => {
            bail!(
                "Both VECTOR_STORE_TLS_CERT_PATH and VECTOR_STORE_TLS_KEY_PATH must be set together"
            )
        }
    }

    Ok(config)
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::DiskannBackendKind;
    use secrecy::ExposeSecret;
    use std::collections::HashMap;
    use std::io::Write;
    use tempfile::NamedTempFile;

    const USERNAME: &str = "test_user";
    const PASSWORD: &str = "test_pass";

    fn mock_env(vars: HashMap<&'static str, String>) -> impl Fn(&str) -> anyhow::Result<String> {
        move |key| {
            vars.get(key)
                .cloned()
                .ok_or(anyhow!("env var {} not found", key))
        }
    }

    fn pass_file(pass: &str) -> NamedTempFile {
        let mut file = NamedTempFile::new().unwrap();
        writeln!(file, "{pass}").unwrap();
        file
    }

    fn path(file: &NamedTempFile) -> String {
        file.path().to_str().unwrap().into()
    }

    fn found(precedence: DotenvPrecedence, result: dotenvy::Result<()>) -> DotenvLoad {
        DotenvLoad(DotenvOutcome::Found {
            path: "/opt/vector-store/.env".into(),
            precedence,
            result,
        })
    }

    #[test]
    #[tracing_test::traced_test]
    fn dotenv_logs_loaded_file_at_startup() {
        found(DotenvPrecedence::ProcessEnvironment, Ok(())).log();

        assert!(logs_contain(
            "Loaded .env file \"/opt/vector-store/.env\"; variables already set in the process \
             environment take precedence over it"
        ));
    }

    #[test]
    #[tracing_test::traced_test]
    fn dotenv_logs_loaded_file_on_reload() {
        found(DotenvPrecedence::DotenvFile, Ok(())).log();

        assert!(logs_contain(
            "Loaded .env file \"/opt/vector-store/.env\"; the variables it sets override the \
             process environment, and a variable removed from the file keeps its previous value"
        ));
    }

    #[test]
    #[tracing_test::traced_test]
    fn dotenv_parse_error_names_the_file_but_not_the_line() {
        let line = "VECTOR_STORE_SECRET='leaked-secret".to_string();

        found(
            DotenvPrecedence::DotenvFile,
            Err(dotenvy::Error::LineParse(line, 20)),
        )
        .log();

        assert!(logs_contain(
            "Failed to parse .env file \"/opt/vector-store/.env\" at byte offset 20 of a line"
        ));
        assert!(!logs_contain("leaked-secret"));
    }

    #[test]
    #[tracing_test::traced_test]
    fn dotenv_logs_other_errors_with_the_file() {
        let denied = dotenvy::Error::Io(std::io::ErrorKind::PermissionDenied.into());

        found(DotenvPrecedence::ProcessEnvironment, Err(denied)).log();

        assert!(logs_contain(
            "Failed to load .env file \"/opt/vector-store/.env\": permission denied"
        ));
    }

    #[test]
    #[tracing_test::traced_test]
    fn dotenv_logs_the_directory_searched_when_no_file_is_found() {
        DotenvLoad(DotenvOutcome::NotFound {
            dir: "/opt/vector-store".into(),
        })
        .log();

        assert!(logs_contain(
            "No .env file found in \"/opt/vector-store\" or its parent directories"
        ));
    }

    #[test]
    #[tracing_test::traced_test]
    fn dotenv_logs_the_path_that_could_not_be_read() {
        DotenvLoad(DotenvOutcome::SearchFailed {
            path: "/opt/.env".into(),
            error: std::io::ErrorKind::PermissionDenied.into(),
        })
        .log();

        assert!(logs_contain(
            "Failed to look for a .env file, cannot read \"/opt/.env\": permission denied"
        ));
    }

    /// Writes a `.env` file that sets `variable` to `value`, in a new directory.
    fn dotenv_dir(variable: &str, value: &str) -> tempfile::TempDir {
        let dir = tempfile::tempdir().unwrap();
        std::fs::write(dir.path().join(".env"), format!("{variable}={value}\n")).unwrap();
        dir
    }

    fn loaded(load: DotenvLoad) -> bool {
        matches!(load.0, DotenvOutcome::Found { result: Ok(()), .. })
    }

    #[test]
    fn load_dotenv_keeps_a_variable_that_is_already_set_at_startup() {
        // Tests share the process environment, so this variable belongs to this test alone.
        const VARIABLE: &str = "VECTOR_STORE_TEST_DOTENV_AT_STARTUP";
        let first = dotenv_dir(VARIABLE, "first");
        let second = dotenv_dir(VARIABLE, "second");
        assert!(loaded(load_dotenv_from(
            first.path(),
            DotenvPrecedence::ProcessEnvironment
        )));

        let load = load_dotenv_from(second.path(), DotenvPrecedence::ProcessEnvironment);

        assert!(loaded(load));
        assert_eq!(std::env::var(VARIABLE).unwrap(), "first");
    }

    #[test]
    fn load_dotenv_overrides_a_variable_that_is_already_set_on_reload() {
        // Tests share the process environment, so this variable belongs to this test alone.
        const VARIABLE: &str = "VECTOR_STORE_TEST_DOTENV_ON_RELOAD";
        let first = dotenv_dir(VARIABLE, "first");
        let second = dotenv_dir(VARIABLE, "second");
        assert!(loaded(load_dotenv_from(
            first.path(),
            DotenvPrecedence::ProcessEnvironment
        )));

        let load = load_dotenv_from(second.path(), DotenvPrecedence::DotenvFile);

        assert!(loaded(load));
        assert_eq!(std::env::var(VARIABLE).unwrap(), "second");
    }

    #[test]
    fn load_dotenv_reports_the_file_it_failed_to_parse() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join(".env");
        std::fs::write(&path, "not a variable assignment\n").unwrap();

        let load = load_dotenv_from(dir.path(), DotenvPrecedence::DotenvFile);

        assert!(matches!(
            load.0,
            DotenvOutcome::Found {
                path: found,
                result: Err(dotenvy::Error::LineParse(..)),
                ..
            } if found == path
        ));
    }

    #[test]
    fn find_dotenv_file_takes_the_nearest_file_in_a_parent_directory() {
        let root = tempfile::tempdir().unwrap();
        let parent = root.path().join("parent");
        let cwd = parent.join("cwd");
        std::fs::create_dir_all(&cwd).unwrap();
        std::fs::write(root.path().join(".env"), "").unwrap();
        std::fs::write(parent.join(".env"), "").unwrap();

        assert_eq!(find_dotenv_file(&cwd).unwrap(), Some(parent.join(".env")));
    }

    #[test]
    fn find_dotenv_file_skips_a_directory_named_dotenv() {
        let root = tempfile::tempdir().unwrap();
        let cwd = root.path().join("cwd");
        std::fs::create_dir_all(cwd.join(".env")).unwrap();
        std::fs::write(root.path().join(".env"), "").unwrap();

        assert_eq!(
            find_dotenv_file(&cwd).unwrap(),
            Some(root.path().join(".env"))
        );
    }

    #[test]
    fn find_dotenv_file_names_the_path_it_could_not_read() {
        let root = tempfile::tempdir().unwrap();
        let not_a_directory = root.path().join("file");
        std::fs::write(&not_a_directory, "").unwrap();

        let (path, _error) = find_dotenv_file(&not_a_directory).unwrap_err();

        assert_eq!(path, not_a_directory.join(".env"));
    }

    #[tokio::test]
    async fn credentials_none_when_no_username() {
        let env = mock_env(HashMap::new());

        let creds = credentials(&env).await.unwrap();

        assert!(creds.is_none());
    }

    #[tokio::test]
    async fn credentials_error_when_username_empty() {
        let file = pass_file(PASSWORD);
        let env = mock_env(HashMap::from([
            ("VECTOR_STORE_SCYLLADB_USERNAME", "".into()),
            ("VECTOR_STORE_SCYLLADB_PASSWORD_FILE", path(&file)),
        ]));

        let result = credentials(&env).await;

        assert!(result.is_err());
    }

    #[tokio::test]
    async fn credentials_error_when_no_password_file_env() {
        let env = mock_env(HashMap::from([(
            "VECTOR_STORE_SCYLLADB_USERNAME",
            USERNAME.into(),
        )]));

        let result = credentials(&env).await;

        assert!(result.is_err());
        assert_eq!(
            result.unwrap_err().to_string(),
            "credentials: VECTOR_STORE_SCYLLADB_PASSWORD_FILE env required when VECTOR_STORE_SCYLLADB_USERNAME is set"
        );
    }

    #[tokio::test]
    async fn credentials_error_when_password_file_not_found() {
        let env = mock_env(HashMap::from([
            ("VECTOR_STORE_SCYLLADB_USERNAME", USERNAME.into()),
            (
                "VECTOR_STORE_SCYLLADB_PASSWORD_FILE",
                "/no/such/file/exists".into(),
            ),
        ]));

        let result = credentials(&env).await;

        assert!(result.is_err());
        let err = result.unwrap_err().to_string();
        assert!(
            !err.contains("/no/such/file/exists"),
            "error message should not leak filename: {err}"
        );
    }

    #[tokio::test]
    async fn credentials_success() {
        let file = pass_file(PASSWORD);
        let env = mock_env(HashMap::from([
            ("VECTOR_STORE_SCYLLADB_USERNAME", USERNAME.into()),
            ("VECTOR_STORE_SCYLLADB_PASSWORD_FILE", path(&file)),
        ]));

        let creds = credentials(&env).await.unwrap().unwrap();

        assert_eq!(creds.username, Some(USERNAME.to_string()));
        assert_eq!(creds.password.as_ref().unwrap().expose_secret(), PASSWORD);
        assert_eq!(creds.certificate_path, None);
    }

    #[tokio::test]
    async fn credentials_success_with_trimmed_password() {
        let file = pass_file("  \n my_trimmed_pass \t\n");
        let env = mock_env(HashMap::from([
            ("VECTOR_STORE_SCYLLADB_USERNAME", USERNAME.into()),
            ("VECTOR_STORE_SCYLLADB_PASSWORD_FILE", path(&file)),
        ]));

        let creds = credentials(&env).await.unwrap().unwrap();

        assert_eq!(creds.username, Some(USERNAME.to_string()));
        assert_eq!(
            creds.password.as_ref().unwrap().expose_secret(),
            "my_trimmed_pass"
        );
    }

    #[tokio::test]
    async fn credentials_with_certificate_only() {
        let env = mock_env(HashMap::from([(
            "VECTOR_STORE_SCYLLADB_CERTIFICATE_FILE",
            "/path/to/cert.pem".into(),
        )]));

        let creds = credentials(&env).await.unwrap().unwrap();

        assert_eq!(creds.username, None);
        assert!(creds.password.is_none());
        assert_eq!(
            creds.certificate_path,
            Some(std::path::PathBuf::from("/path/to/cert.pem"))
        );
    }

    #[tokio::test]
    async fn credentials_with_both_username_and_certificate() {
        let file = pass_file(PASSWORD);
        let env = mock_env(HashMap::from([
            ("VECTOR_STORE_SCYLLADB_USERNAME", USERNAME.into()),
            ("VECTOR_STORE_SCYLLADB_PASSWORD_FILE", path(&file)),
            (
                "VECTOR_STORE_SCYLLADB_CERTIFICATE_FILE",
                "/path/to/cert.pem".into(),
            ),
        ]));

        let creds = credentials(&env).await.unwrap().unwrap();

        assert_eq!(creds.username, Some(USERNAME.to_string()));
        assert_eq!(creds.password.as_ref().unwrap().expose_secret(), PASSWORD);
        assert_eq!(
            creds.certificate_path,
            Some(std::path::PathBuf::from("/path/to/cert.pem"))
        );
    }

    const SENTINEL_PASSWORD: &str = "s3ntinel-pa55word";

    fn creds(
        username: Option<&str>,
        password: Option<&str>,
        certificate: Option<&str>,
    ) -> Credentials {
        Credentials {
            username: username.map(String::from),
            password: password.map(|password| secrecy::SecretString::new(password.into())),
            certificate_path: certificate.map(PathBuf::from),
        }
    }

    #[test]
    fn mask_username_keeps_the_first_two_characters() {
        assert_eq!(mask_username("vector_store"), "ve**********");
        assert_eq!(mask_username("abc"), "ab*");
    }

    #[test]
    fn mask_username_leaves_short_names_unmasked() {
        assert_eq!(mask_username("ab"), "ab");
        assert_eq!(mask_username("a"), "a");
        assert_eq!(mask_username(""), "");
    }

    #[test]
    fn mask_username_counts_characters_not_bytes() {
        assert_eq!(mask_username("żółw"), "żó**");
    }

    #[tokio::test]
    #[tracing_test::traced_test]
    async fn credentials_logs_masked_username_and_password_file_but_not_password() {
        let file = pass_file(SENTINEL_PASSWORD);
        let env = mock_env(HashMap::from([
            ("VECTOR_STORE_SCYLLADB_USERNAME", USERNAME.into()),
            ("VECTOR_STORE_SCYLLADB_PASSWORD_FILE", path(&file)),
        ]));

        credentials(&env).await.unwrap();

        assert!(logs_contain(&format!(
            "ScyllaDB credentials: username \"te*******\", password file {:?}, \
             certificate file none",
            file.path()
        )));
        assert!(!logs_contain(USERNAME));
        assert!(!logs_contain(SENTINEL_PASSWORD));
    }

    #[test]
    fn mask_username_in_masks_every_occurrence() {
        assert_eq!(
            mask_username_in("admin is not permitted to log in as admin", Some("admin")),
            "ad*** is not permitted to log in as ad***"
        );
    }

    #[test]
    fn mask_username_in_masks_a_name_escaped_by_debug_formatting() {
        let error = |file: &str| {
            format!(
                "Failed to read certificate file at {:?}",
                Path::new("/certs").join(file)
            )
        };

        assert_eq!(
            mask_username_in(&error("vs\"user.pem"), Some("vs\"user")),
            "Failed to read certificate file at \"/certs/vs*****.pem\""
        );
        // An escaped character that stays visible stays escaped.
        assert_eq!(
            mask_username_in(&error("v\"suser.pem"), Some("v\"suser")),
            "Failed to read certificate file at \"/certs/v\\\"*****.pem\""
        );
    }

    #[test]
    fn mask_username_in_leaves_text_unchanged_when_there_is_nothing_to_mask() {
        assert_eq!(
            mask_username_in("connection refused", None),
            "connection refused"
        );
        assert_eq!(
            mask_username_in("connection refused", Some("")),
            "connection refused"
        );
        assert_eq!(
            mask_username_in("connection refused", Some("on")),
            "connection refused"
        );
    }

    #[tokio::test]
    #[tracing_test::traced_test]
    async fn credentials_logs_masked_username_in_file_paths() {
        let dir = tempfile::tempdir().unwrap();
        let password_file = dir.path().join(format!("{USERNAME}.password"));
        std::fs::write(&password_file, SENTINEL_PASSWORD).unwrap();
        let env = mock_env(HashMap::from([
            ("VECTOR_STORE_SCYLLADB_USERNAME", USERNAME.into()),
            (
                "VECTOR_STORE_SCYLLADB_PASSWORD_FILE",
                password_file.to_str().unwrap().into(),
            ),
            (
                "VECTOR_STORE_SCYLLADB_CERTIFICATE_FILE",
                format!("/certs/{USERNAME}/ca.pem"),
            ),
        ]));

        credentials(&env).await.unwrap();

        assert!(logs_contain(&format!(
            "password file {:?}, certificate file \"/certs/te*******/ca.pem\"",
            dir.path().join("te*******.password")
        )));
        assert!(!logs_contain(USERNAME));
    }

    #[tokio::test]
    #[tracing_test::traced_test]
    async fn credentials_logs_empty_username_before_rejecting_it() {
        let file = pass_file(PASSWORD);
        let env = mock_env(HashMap::from([
            ("VECTOR_STORE_SCYLLADB_USERNAME", "".into()),
            ("VECTOR_STORE_SCYLLADB_PASSWORD_FILE", path(&file)),
        ]));

        let result = credentials(&env).await;

        assert_eq!(
            result.unwrap_err().to_string(),
            "credentials: VECTOR_STORE_SCYLLADB_USERNAME must not be empty"
        );
        assert!(logs_contain(&format!(
            "ScyllaDB credentials: username \"\", password file {:?}, certificate file none",
            file.path()
        )));
    }

    #[tokio::test]
    #[tracing_test::traced_test]
    async fn credentials_logs_username_when_password_file_is_not_configured() {
        let env = mock_env(HashMap::from([(
            "VECTOR_STORE_SCYLLADB_USERNAME",
            USERNAME.into(),
        )]));

        let result = credentials(&env).await;

        assert!(result.is_err());
        assert!(logs_contain(
            "ScyllaDB credentials: username \"te*******\", password file none, \
             certificate file none"
        ));
    }

    #[tokio::test]
    #[tracing_test::traced_test]
    async fn credentials_logs_password_file_when_reading_it_fails() {
        let env = mock_env(HashMap::from([
            ("VECTOR_STORE_SCYLLADB_USERNAME", USERNAME.into()),
            (
                "VECTOR_STORE_SCYLLADB_PASSWORD_FILE",
                "/no/such/file/exists".into(),
            ),
        ]));

        let result = credentials(&env).await;

        assert!(result.is_err());
        assert!(logs_contain(
            "password file \"/no/such/file/exists\", certificate file none"
        ));
    }

    #[tokio::test]
    #[tracing_test::traced_test]
    async fn credentials_logs_certificate_only() {
        let env = mock_env(HashMap::from([(
            "VECTOR_STORE_SCYLLADB_CERTIFICATE_FILE",
            "/path/to/cert.pem".into(),
        )]));

        credentials(&env).await.unwrap();

        assert!(logs_contain(
            "ScyllaDB credentials: username none, password file none, \
             certificate file \"/path/to/cert.pem\""
        ));
    }

    #[tokio::test]
    #[tracing_test::traced_test]
    async fn credentials_logs_when_none_configured() {
        credentials(&mock_env(HashMap::new())).await.unwrap();

        assert!(logs_contain(
            "No ScyllaDB credentials or certificate configured, connecting without authentication"
        ));
    }

    #[test]
    fn credentials_changes_empty_when_same() {
        let old = creds(Some(USERNAME), Some(PASSWORD), Some("/path/to/cert.pem"));
        let new = creds(Some(USERNAME), Some(PASSWORD), Some("/path/to/cert.pem"));

        assert!(credentials_changes(Some(&old), Some(&new)).is_empty());
        assert!(credentials_changes(None, None).is_empty());
    }

    #[test]
    fn credentials_changes_names_changed_parts() {
        let old = creds(Some(USERNAME), Some(PASSWORD), None);
        let new = creds(Some(USERNAME), Some("new_pass"), Some("/path/to/cert.pem"));

        assert_eq!(
            credentials_changes(Some(&old), Some(&new)),
            vec!["password", "certificate file path"]
        );
    }

    #[test]
    fn credentials_changes_when_authentication_added_or_removed() {
        let creds = creds(Some(USERNAME), Some(PASSWORD), None);

        assert_eq!(
            credentials_changes(None, Some(&creds)),
            vec!["username", "password"]
        );
        assert_eq!(
            credentials_changes(Some(&creds), None),
            vec!["username", "password"]
        );
    }

    #[tokio::test]
    #[tracing_test::traced_test]
    async fn reload_logs_unchanged_credentials() {
        let file = pass_file(SENTINEL_PASSWORD);
        let vars = HashMap::from([
            ("VECTOR_STORE_SCYLLADB_USERNAME", USERNAME.into()),
            ("VECTOR_STORE_SCYLLADB_PASSWORD_FILE", path(&file)),
        ]);
        let config = load_config(mock_env(vars.clone())).await.unwrap();
        let (config_manager, _receivers) = ConfigManager::new(config).await.unwrap();

        config_manager.reload_config(mock_env(vars)).await.unwrap();

        assert!(logs_contain(
            "ScyllaDB credentials unchanged: same username, password and certificate file path"
        ));
        assert!(!logs_contain(SENTINEL_PASSWORD));
    }

    #[tokio::test]
    #[tracing_test::traced_test]
    async fn reload_logs_changed_password_without_logging_it() {
        const OLD_PASSWORD: &str = "old-pa55word";
        let old_file = pass_file(OLD_PASSWORD);
        let new_file = pass_file(SENTINEL_PASSWORD);
        let old_env = mock_env(HashMap::from([
            ("VECTOR_STORE_SCYLLADB_USERNAME", USERNAME.into()),
            ("VECTOR_STORE_SCYLLADB_PASSWORD_FILE", path(&old_file)),
        ]));
        let new_env = mock_env(HashMap::from([
            ("VECTOR_STORE_SCYLLADB_USERNAME", USERNAME.into()),
            ("VECTOR_STORE_SCYLLADB_PASSWORD_FILE", path(&new_file)),
        ]));
        let config = load_config(old_env).await.unwrap();
        let (config_manager, _receivers) = ConfigManager::new(config).await.unwrap();

        config_manager.reload_config(new_env).await.unwrap();

        assert!(logs_contain(&format!(
            "password file {:?}",
            new_file.path()
        )));
        assert!(logs_contain("ScyllaDB credentials changed: password"));
        assert!(!logs_contain(OLD_PASSWORD));
        assert!(!logs_contain(SENTINEL_PASSWORD));
    }

    #[tokio::test]
    async fn config_manager_reload_notifies_watchers() {
        let (config_manager, receivers) = ConfigManager::new(Config::default()).await.unwrap();

        let mut config_rx = receivers.config;
        let mut http_rx = receivers.http;
        // Get initial config
        let initial = config_rx.borrow().clone();
        assert_eq!(initial.vector_store_addr.to_string(), "127.0.0.1:6080");
        assert_eq!(initial.scylladb_uri, "127.0.0.1:9042");
        assert_eq!(
            http_rx.borrow().as_ref().unwrap().addr.to_string(),
            "127.0.0.1:6080"
        );

        // Reload config with different environment values
        let env = mock_env(HashMap::from([
            ("VECTOR_STORE_URI", "192.168.1.100:7070".into()),
            ("VECTOR_STORE_SCYLLADB_URI", "192.168.1.200:9043".into()),
        ]));
        config_manager.reload_config(env).await.unwrap();

        // Wait for change notification
        config_rx.changed().await.unwrap();
        http_rx.changed().await.unwrap();

        // Verify new config values
        let updated = config_rx.borrow();
        assert_eq!(updated.vector_store_addr.to_string(), "192.168.1.100:7070");
        assert_eq!(updated.scylladb_uri, "192.168.1.200:9043");
        assert_eq!(
            http_rx.borrow().as_ref().unwrap().addr.to_string(),
            "192.168.1.100:7070"
        );
    }

    #[tokio::test]
    async fn config_manager_multiple_watchers() {
        let initial_config = Config::default();
        let (config_manager, receivers) = ConfigManager::new(initial_config).await.unwrap();

        // Clone receivers for multiple watchers
        let mut rx1 = receivers.config.clone();
        let mut rx2 = receivers.config.clone();
        let mut rx3 = receivers.config;

        // Spawn tasks to wait for changes
        let task1 = tokio::spawn(async move {
            rx1.changed().await.unwrap();
            rx1.borrow().vector_store_addr.to_string()
        });
        let task2 = tokio::spawn(async move {
            rx2.changed().await.unwrap();
            rx2.borrow().vector_store_addr.to_string()
        });
        let task3 = tokio::spawn(async move {
            rx3.changed().await.unwrap();
            rx3.borrow().vector_store_addr.to_string()
        });

        // Give tasks time to start waiting
        tokio::time::sleep(Duration::from_millis(10)).await;

        // Reload config
        let env = mock_env(HashMap::from([(
            "VECTOR_STORE_URI",
            "192.168.1.100:8080".into(),
        )]));
        config_manager.reload_config(env).await.unwrap();

        // Verify all watchers received the update
        let addr1 = task1.await.unwrap();
        let addr2 = task2.await.unwrap();
        let addr3 = task3.await.unwrap();

        assert_eq!(addr1, "192.168.1.100:8080");
        assert_eq!(addr2, "192.168.1.100:8080");
        assert_eq!(addr3, "192.168.1.100:8080");
    }

    #[tokio::test]
    async fn load_config_memory_limit() {
        let env = mock_env(HashMap::new());
        let config = load_config(env).await.unwrap();
        assert_eq!(config.memory_limit, None);

        let env = mock_env(HashMap::from([(
            "VECTOR_STORE_MEMORY_LIMIT",
            "104857600".into(),
        )]));
        let config = load_config(env).await.unwrap();
        assert_eq!(config.memory_limit, Some(104857600));
    }

    #[tokio::test]
    async fn load_config_memory_usage_check_interval() {
        let env = mock_env(HashMap::new());
        let config = load_config(env).await.unwrap();
        assert_eq!(config.memory_usage_check_interval, None);

        let env = mock_env(HashMap::from([(
            "VECTOR_STORE_MEMORY_USAGE_CHECK_INTERVAL",
            "100ms".into(),
        )]));
        let config = load_config(env).await.unwrap();
        assert_eq!(
            config.memory_usage_check_interval,
            Some(Duration::from_millis(100))
        );
    }

    #[tokio::test]
    async fn load_config_cql_connection_timeout() {
        let env = mock_env(HashMap::new());
        let config = load_config(env).await.unwrap();
        assert_eq!(config.cql_connection_timeout, None);

        let env = mock_env(HashMap::from([(
            "VECTOR_STORE_CQL_CONNECTION_TIMEOUT",
            "30s".into(),
        )]));
        let config = load_config(env).await.unwrap();
        assert_eq!(config.cql_connection_timeout, Some(Duration::from_secs(30)));
    }

    #[tokio::test]
    async fn load_config_cql_preferred_datacenter() {
        let env = mock_env(HashMap::new());
        let config = load_config(env).await.unwrap();
        assert_eq!(config.cql_preferred_datacenter, None);

        let env = mock_env(HashMap::from([(
            "VECTOR_STORE_CQL_PREFERRED_DATACENTER",
            "dc1".into(),
        )]));
        let config = load_config(env).await.unwrap();
        assert_eq!(config.cql_preferred_datacenter, Some("dc1".to_string()));
    }

    #[tokio::test]
    async fn load_config_cql_preferred_datacenter_and_rack() {
        let env = mock_env(HashMap::from([
            ("VECTOR_STORE_CQL_PREFERRED_DATACENTER", "dc1".into()),
            ("VECTOR_STORE_CQL_PREFERRED_RACK", "rack1".into()),
        ]));
        let config = load_config(env).await.unwrap();
        assert_eq!(config.cql_preferred_datacenter, Some("dc1".to_string()));
        assert_eq!(config.cql_preferred_rack, Some("rack1".to_string()));
    }

    #[tokio::test]
    async fn load_config_cql_preferred_rack_without_datacenter_errors() {
        let env = mock_env(HashMap::from([(
            "VECTOR_STORE_CQL_PREFERRED_RACK",
            "rack1".into(),
        )]));
        let result = load_config(env).await;
        assert!(result.is_err());
        assert!(result.unwrap_err().to_string().contains(
            "VECTOR_STORE_CQL_PREFERRED_RACK requires VECTOR_STORE_CQL_PREFERRED_DATACENTER"
        ));
    }

    #[tokio::test]
    async fn load_config_diskann() {
        let env = mock_env(HashMap::new());
        let config = load_config(env).await.unwrap();
        assert!(config.diskann_alpha.is_none());
        assert!(config.diskann_max_points.is_none());
        assert_eq!(config.diskann_backend, None);

        let env = mock_env(HashMap::from([
            ("VECTOR_STORE_DISKANN_ALPHA", "1.2".into()),
            ("VECTOR_STORE_DISKANN_MAX_POINTS", "500000".into()),
            ("VECTOR_STORE_DISKANN_BACKEND", "scylla".into()),
        ]));
        let config = load_config(env).await.unwrap();
        assert_eq!(config.diskann_alpha, Some(DiskannAlpha::new(1.2).unwrap()));
        assert_eq!(
            config.diskann_max_points,
            Some(NonZeroUsize::new(500_000).unwrap())
        );
        assert_eq!(config.diskann_backend, Some(DiskannBackendKind::Scylla));
    }

    #[tokio::test]
    async fn load_config_diskann_backend_unknown_errors() {
        let env = mock_env(HashMap::from([(
            "VECTOR_STORE_DISKANN_BACKEND",
            "nvme".into(),
        )]));
        let result = load_config(env).await;
        assert!(result.is_err());
        assert!(
            result
                .unwrap_err()
                .to_string()
                .contains("Unable to parse VECTOR_STORE_DISKANN_BACKEND")
        );
    }

    #[tokio::test]
    async fn load_config_diskann_max_points_zero_errors() {
        let env = mock_env(HashMap::from([(
            "VECTOR_STORE_DISKANN_MAX_POINTS",
            "0".into(),
        )]));
        let result = load_config(env).await;
        assert!(result.is_err());
        assert!(
            result
                .unwrap_err()
                .to_string()
                .contains("Unable to parse VECTOR_STORE_DISKANN_MAX_POINTS")
        );
    }

    #[tokio::test]
    async fn load_config_fts_max_query_length() {
        let config = load_config(mock_env(HashMap::new())).await.unwrap();
        assert_eq!(config.fts_max_query_length, None);

        let env = mock_env(HashMap::from([(
            "VECTOR_STORE_FTS_MAX_QUERY_LENGTH",
            "1000".into(),
        )]));
        let config = load_config(env).await.unwrap();
        assert_eq!(config.fts_max_query_length, NonZeroUsize::new(1000));
    }

    #[tokio::test]
    async fn load_config_fts_max_query_length_zero_errors() {
        let env = mock_env(HashMap::from([(
            "VECTOR_STORE_FTS_MAX_QUERY_LENGTH",
            "0".into(),
        )]));

        let err = load_config(env).await.unwrap_err();

        assert!(
            err.to_string()
                .contains("Unable to parse VECTOR_STORE_FTS_MAX_QUERY_LENGTH")
        );
    }

    #[test]
    fn tls_file_check_interval_default_when_missing() {
        let env = mock_env(HashMap::new());
        assert_eq!(
            tls_file_check_interval(&env),
            DEFAULT_TLS_FILE_CHECK_INTERVAL
        );
    }

    #[test]
    fn tls_file_check_interval_default_when_invalid() {
        let env = mock_env(HashMap::from([(
            TLS_FILE_CHECK_INTERVAL_ENV,
            "not-a-duration".into(),
        )]));
        assert_eq!(
            tls_file_check_interval(&env),
            DEFAULT_TLS_FILE_CHECK_INTERVAL
        );
    }
}
