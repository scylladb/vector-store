/*
 * Copyright 2026-present ScyllaDB
 * SPDX-License-Identifier: LicenseRef-ScyllaDB-Source-Available-1.1
 */

use crate::Timestamped;
use crate::table::Idx;
use anyhow::anyhow;

/// ColumnVec is a wrapper around Vec and generic index type. It is used to safely access columns by specific index types.
#[derive(Debug)]
pub(super) struct ColumnVec<I, T> {
    vec: Vec<T>,
    _index: std::marker::PhantomData<I>,
}

impl<I: Idx, T> ColumnVec<I, T> {
    pub(super) fn new() -> Self {
        Self {
            vec: Vec::new(),
            _index: std::marker::PhantomData,
        }
    }

    pub(super) fn resize_with(&mut self, size: usize, f: impl FnMut() -> T) {
        self.vec.resize_with(size, f);
    }

    pub(super) fn get(&self, idx: I) -> Option<&T> {
        self.vec.get(idx.idx())
    }

    pub(super) fn get_mut(&mut self, idx: I) -> Option<&mut T> {
        self.vec.get_mut(idx.idx())
    }
}

impl<I: Idx, T> ColumnVec<I, Timestamped<T>> {
    pub(super) fn update(&mut self, idx: I, value: Timestamped<T>) -> anyhow::Result<()> {
        let it = self
            .get_mut(idx)
            .ok_or_else(|| anyhow!("Index out of ColumnVec bounds"))?;
        // At a tie ScyllaDB lets a removed value win over a written one.
        let wins_tie = value.timestamp() == it.timestamp() && value.is_tombstone() && it.is_valid();
        if value.timestamp() > it.timestamp() || wins_tie {
            *it = value;
        }
        Ok(())
    }
}
