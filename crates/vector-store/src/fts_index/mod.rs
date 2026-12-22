/*
 * Copyright 2026-present ScyllaDB
 * SPDX-License-Identifier: LicenseRef-ScyllaDB-Source-Available-1.1
 */

mod actor;
mod factory;
mod nesting;
mod regex;
mod tantivy;

use crate::Config;
use crate::memory::Memory;
use crate::worker::Worker;
pub(crate) use actor::FtsIndex;
pub(crate) use actor::FtsIndexExt;
pub(crate) use factory::FtsIndexConfiguration;
pub(crate) use factory::FtsIndexFactory;
use std::sync::Arc;
use tantivy::TantivyIndexFactory;
use tokio::sync::mpsc;
use tokio::sync::watch;

pub(crate) fn new_fts_index_factory_tantivy(
    config_rx: watch::Receiver<Arc<Config>>,
    worker: async_channel::Sender<Worker>,
    memory: mpsc::Sender<Memory>,
) -> Box<dyn FtsIndexFactory + Send + Sync> {
    Box::new(TantivyIndexFactory::new(config_rx, worker, memory))
}
