/*
 * Copyright 2026-present ScyllaDB
 * SPDX-License-Identifier: LicenseRef-ScyllaDB-Source-Available-1.1
 */

use std::num::NonZeroUsize;
use tokio::runtime::Handle;
use tokio::task::coop;
use tokio::task::coop::Coop;
use tokio::task::coop::Unconstrained;

pub(crate) fn hotpath_async<F>(inner: F) -> Unconstrained<F> {
    coop::unconstrained(inner)
}

pub(crate) fn normalpath_async<F: Future>(inner: F) -> Coop<F> {
    coop::cooperative(inner)
}

pub(crate) fn num_workers() -> NonZeroUsize {
    NonZeroUsize::new(Handle::current().metrics().num_workers())
        .unwrap_or_else(|| NonZeroUsize::new(1).unwrap())
}

pub(crate) fn channel_size() -> NonZeroUsize {
    const CHANNEL_SIZE_PER_WORKER: NonZeroUsize = NonZeroUsize::new(3).unwrap();
    num_workers()
        .checked_mul(CHANNEL_SIZE_PER_WORKER)
        .unwrap_or_else(|| NonZeroUsize::new(1).unwrap())
}

pub(crate) fn rows_in_flow() -> NonZeroUsize {
    const FACTOR: NonZeroUsize = NonZeroUsize::new(3).unwrap();
    // count actors: monitor_items + index + worker
    const NR_OF_CHANNELS: NonZeroUsize = NonZeroUsize::new(3).unwrap();
    num_workers()
        .checked_mul(NR_OF_CHANNELS)
        .unwrap_or_else(|| NonZeroUsize::new(1).unwrap())
        .checked_mul(FACTOR)
        .unwrap_or_else(|| NonZeroUsize::new(1).unwrap())
}
