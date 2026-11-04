/*
 * Copyright 2025-present ScyllaDB
 * SPDX-License-Identifier: LicenseRef-ScyllaDB-Source-Available-1.1
 */

mod alternator;
mod ann;
mod auth;
mod cdc;
mod coexisting_indexes;
mod common;
mod connection_timeout;
mod crud;
mod db_timeout;
mod filtering;
mod fts;
mod full_scan;
mod high_availability;
mod hybrid;
mod index_create;
mod index_modify;
mod index_status;
mod pattern;
mod quantization_and_rescoring;
mod reconnect;
mod routing;
mod serde;
mod similarity_functions;
mod tls_reload;

use clap::Parser;
use clap::Subcommand;
use e2etest::Config;
use e2etest::ConfigInUnshare;
use e2etest::UnshareInfo;
use e2etest_dns::Dns;
use e2etest_dns::DnsExt;
use e2etest_firewall::Firewall;
use e2etest_scylla_cluster::ScyllaCluster;
use e2etest_scylla_cluster::ScyllaClusterExt;
use e2etest_scylla_proxy_cluster::ScyllaProxyCluster;
use e2etest_tls::Tls;
use e2etest_vector_store_cluster::VectorStoreCluster;
use e2etest_vector_store_cluster::VectorStoreClusterExt;
use std::env;
use std::net::Ipv4Addr;
use std::path::PathBuf;
use std::process::ExitCode;
use std::sync::Arc;
use sysinfo::System;
use tokio::sync::mpsc;
use tracing::error;
use tracing::info;
use tracing::level_filters::LevelFilter;
use tracing_subscriber::EnvFilter;
use tracing_subscriber::filter;
use tracing_subscriber::fmt;
use tracing_subscriber::prelude::*;

#[derive(Parser)]
#[clap(version)]
struct Args {
    #[command(subcommand)]
    command: Command,
}

#[derive(Subcommand)]
enum Command {
    /// Print the list of available tests and exit.
    List,

    /// Run the E2E tests.
    Run(RunArgs),
}

#[derive(clap::Args)]
struct RunArgs {
    /// IP address for the DNS server to bind to. Must be a loopback address.
    #[arg(short, long, default_value = "127.0.1.1", value_name = "IP")]
    dns_ip: Ipv4Addr,

    /// IP address for the base services to bind to. Must be a loopback address.
    #[arg(short, long, default_value = "127.0.2.1", value_name = "IP")]
    base_ip: Ipv4Addr,

    /// Path to the ScyllaDB configuration file.
    #[arg(short, long, value_name = "PATH")]
    scylla_default_conf: Option<PathBuf>,

    /// Path to the base tmp directory.
    #[arg(short, long, default_value = "/tmp", value_name = "PATH")]
    tmpdir: PathBuf,

    /// Enable verbose logging for Scylla and vector-store.
    #[arg(short, long, default_value = "false")]
    verbose: bool,

    /// Disable ansi colors in the log output.
    #[arg(long, default_value = "false")]
    disable_colors: bool,

    /// Enable duplicating errors information into the stderr stream.
    #[arg(long, default_value = "false")]
    duplicate_errors: bool,

    /// ScyllaDB docker tag or path to the ScyllaDB executable.
    #[arg(value_name = "SCYLLA-DOCKER-TAG-OR-PATH")]
    scylla: String,

    /// Path to the Vector Store executable.
    #[arg(value_name = "VECTOR-STORE-PATH")]
    vector_store: PathBuf,

    /// Filters to select specific tests to run.
    ///
    /// The syntax is as follows: `<module_path::test_name>`. You can use `*` and `?` as wildcards
    /// to match sequence of characters or a single one.
    #[arg(value_name = "FILTER")]
    filters: Vec<String>,
}

fn init(args: &RunArgs) {
    let ansi = !args.disable_colors;
    let rust_log = if args.verbose {
        "info"
    } else {
        "info,hickory_server=warn"
    };
    rustls::crypto::aws_lc_rs::default_provider()
        .install_default()
        .expect("install aws-lc-rs crypto provider");

    tracing_subscriber::registry()
        .with(
            args.duplicate_errors.then_some(
                fmt::layer()
                    .with_writer(std::io::stderr)
                    .with_target(false)
                    .with_ansi(ansi)
                    .with_filter(LevelFilter::ERROR)
                    .with_filter(filter::filter_fn(|metadata| {
                        metadata.target().starts_with("e2etest")
                    })),
            ),
        )
        .with(
            EnvFilter::try_from_default_env()
                .or_else(|_| EnvFilter::try_new(rust_log))
                .expect("Failed to create EnvFilter"),
        )
        .with(
            fmt::layer()
                .with_target(false)
                .with_ansi(ansi)
                .with_writer(std::io::stdout),
        )
        .init();
}

fn available_memory() -> u64 {
    let system_info = System::new_all();
    let cgroup = system_info.cgroup_limits();

    if let Some(cgroup) = cgroup {
        cgroup.total_memory
    } else {
        system_info.total_memory()
    }
}

fn available_cpu_cores() -> usize {
    let system_info = System::new_all();
    system_info.cpus().len()
}

fn config(args: RunArgs) -> Config {
    const MEMORY_NEEDED: usize = 3 * 1024 * 1024 * 1024; // 3 GiB
    args.filters
        .into_iter()
        .fold(Config::default(), |acc, filter| acc.with_filter(filter))
        .with_concurrency(available_memory() as usize / MEMORY_NEEDED)
}

fn config_in_unshare(args: RunArgs, unshare_info: UnshareInfo) -> ConfigInUnshare {
    ConfigInUnshare::new(unshare_info)
        .with_permanent_fixture(args)
        .with_default_timeout(common::DEFAULT_TEST_TIMEOUT)
        .with_concurrency(available_cpu_cores())
}

fn validate_different_subnet(dns_ip: Ipv4Addr, base_ip: Ipv4Addr) {
    let dns_octets = dns_ip.octets();
    let base_octets = base_ip.octets();
    assert!(
        dns_octets[1] != base_octets[1] || dns_octets[2] != base_octets[2],
        "DNS server should serve addresses from a different subnet than its own"
    );
}

pub fn run() -> ExitCode {
    let args = Args::parse();
    let args = match args.command {
        Command::List => {
            e2etest::test_names().into_iter().for_each(|name| {
                println!("{name}");
            });
            return ExitCode::SUCCESS;
        }
        Command::Run(args) => args,
    };

    init(&args);

    if let Some(unshare_info) = e2etest::unshare_info() {
        e2etest::run_in_unshare(config_in_unshare(args, unshare_info));
        return ExitCode::SUCCESS;
    };

    let stats = e2etest::run(config(args));

    if !stats.is_success() {
        error!(
            "Tests skipped by fixture errors:\n{list}",
            list = format_test_names(&stats.tests_skipped_by_fixture_err_names())
        );
        error!(
            "Tests failed:\n{list}",
            list = format_test_names(&stats.failed_names())
        );
        return ExitCode::FAILURE;
    }

    ExitCode::SUCCESS
}

pub(crate) fn format_test_names(names: &[String]) -> String {
    names
        .iter()
        .map(|name| format!("- {name}"))
        .collect::<Vec<_>>()
        .join("\n")
}

/// Represents a subnet for services, derived from a base IP address.
pub struct ServicesSubnet([u8; 3]);

impl ServicesSubnet {
    pub fn new(ip: Ipv4Addr) -> Self {
        assert!(
            ip.is_loopback(),
            "Base IP for services must be a loopback address"
        );

        let octets = ip.octets();
        assert!(
            octets[3] == 1,
            "Base IP for services must have the last octet set to 1"
        );

        Self([octets[0], octets[1], octets[2]])
    }

    /// Returns an IP address in the subnet with the specified last octet.
    pub fn ip(&self, octet: u8) -> Ipv4Addr {
        [self.0[0], self.0[1], self.0[2], octet].into()
    }
}

#[derive(Clone)]
struct TestActors {
    pub(crate) services_subnet: Arc<ServicesSubnet>,
    pub(crate) tls: mpsc::Sender<Tls>,
    pub(crate) dns: mpsc::Sender<Dns>,
    pub(crate) firewall: mpsc::Sender<Firewall>,
    pub(crate) db: mpsc::Sender<ScyllaCluster>,
    pub(crate) vs: mpsc::Sender<VectorStoreCluster>,
    pub(crate) db_proxy: mpsc::Sender<ScyllaProxyCluster>,
}

impl e2etest::Fixture for TestActors {
    async fn setup(setup: &mut impl e2etest::Setup) -> Option<Self> {
        let args = setup.get::<RunArgs>().await.unwrap();

        validate_different_subnet(args.dns_ip, args.base_ip);

        let services_subnet = Arc::new(ServicesSubnet::new(args.base_ip));
        let tls = e2etest_tls::new(&common::get_default_db_ips_for_subnet(&services_subnet)).await;
        let dns = e2etest_dns::new(args.dns_ip, true).await;
        let firewall = e2etest_firewall::new().await;
        let db = e2etest_scylla_cluster::new(
            args.scylla.clone(),
            args.scylla_default_conf.clone(),
            args.tmpdir.clone(),
            args.verbose,
        )
        .await;
        let vs = e2etest_vector_store_cluster::new(
            args.vector_store.clone(),
            args.verbose,
            args.disable_colors,
            args.tmpdir.clone(),
        )
        .await;
        let db_proxy = e2etest_scylla_proxy_cluster::new().await;

        info!(
            "{} version: {}",
            env!("CARGO_PKG_NAME"),
            env!("CARGO_PKG_VERSION")
        );
        let version = db.version().await;
        info!("scylla version: {}", version);
        info!("dns version: {}", dns.version().await);
        info!("vector-store version: {}", vs.version().await);

        Some(Self {
            services_subnet,
            tls,
            dns,
            firewall,
            db,
            vs,
            db_proxy,
        })
    }
    async fn teardown(self) {}
}
