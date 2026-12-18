/*
 * Copyright 2025-present ScyllaDB
 * SPDX-License-Identifier: LicenseRef-ScyllaDB-Source-Available-1.1
 */

#[global_allocator]
static GLOBAL: mimalloc::MiMalloc = mimalloc::MiMalloc;

use anyhow::anyhow;
use clap::Parser;
use rustls::crypto::aws_lc_rs;
use tracing_subscriber::EnvFilter;
use tracing_subscriber::fmt;
use tracing_subscriber::prelude::*;
use vector_store::ConfigManager;
use vector_store::DotenvPrecedence;
use vector_store::HttpServerExt;
use vector_store::Info;
use vector_store::TracingOutput;

#[derive(Parser)]
#[clap(version)]
struct Args {}

fn env_var(key: &str) -> anyhow::Result<String> {
    Ok(std::env::var(key)?)
}

fn main() -> anyhow::Result<()> {
    // Load the .env file first, because it can set the variables that configure logging. This is
    // the only place it is loaded at startup; what happened is logged once logging is set up.
    let dotenv = vector_store::load_dotenv(DotenvPrecedence::ProcessEnvironment);

    // Initialize logging early, before loading configuration, disable colors will be read twice.
    // An invalid value counts as unset here: load_config below rejects it, after the .env file
    // it may have come from is logged.
    let disable_colors: bool = env_var("VECTOR_STORE_DISABLE_COLORS")
        .ok()
        .and_then(|value| value.trim().parse().ok())
        .unwrap_or(false);

    // When stdout is connected to the journal (e.g. running as a systemd service), prefix each
    // line with the syslog priority of its level, so that journald stores it at that priority.
    // Disable ANSI colors when explicitly requested or when stdout is not a terminal
    // (e.g. output is redirected to a file)
    let output = if vector_store::stdout_is_journal() {
        TracingOutput::Journald
    } else if !disable_colors && vector_store::stdout_is_terminal() {
        TracingOutput::StdOutWithAnsi
    } else {
        TracingOutput::StdOut
    };

    tracing_subscriber::registry()
        .with(EnvFilter::try_from_default_env().or_else(|_| EnvFilter::try_new("info"))?)
        .with(vector_store::tracing_layer(
            output,
            fmt::format().with_target(false),
        ))
        .init();

    aws_lc_rs::default_provider()
        .install_default()
        .expect("install aws-lc-rs crypto provider");

    dotenv.log();

    // Load configuration early to get disable_colors for logging setup
    let config_future = vector_store::load_config(env_var);
    let loaded_config = tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .build()
        .unwrap()
        .block_on(config_future)?;

    _ = Args::parse();

    tracing::info!("Starting {} version {}", Info::name(), Info::version());

    // Create ConfigManager with initial configuration
    let threads = loaded_config.threads;

    vector_store::block_on(threads, async move || {
        let (config_manager, config_receivers) = ConfigManager::new(loaded_config).await?;
        // Start SIGHUP handler now that we're in the Tokio runtime
        config_manager.start(env_var);

        let db_driver = vector_store::new_db_driver();
        let (server, _mtls) = vector_store::run(db_driver, config_receivers).await?;
        let addr = (*server.address().await.borrow())
            .ok_or_else(|| anyhow!("failed to get server address"))?;
        tracing::info!("listening on {addr}");

        vector_store::wait_for_shutdown().await;

        anyhow::Ok(())
    })?;

    Ok(())
}
