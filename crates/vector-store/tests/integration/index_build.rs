/*
 * Copyright 2026-present ScyllaDB
 * SPDX-License-Identifier: LicenseRef-ScyllaDB-Source-Available-1.1
 */

use crate::common;
use crate::db_basic;
use crate::db_basic::CdcRow;
use crate::db_basic::DbBasic;
use crate::db_basic::Index;
use crate::db_basic::TOKEN_MAX;
use crate::db_basic::TOKEN_MIN;
use crate::vs_index;
use crate::wait_for;
use anyhow::anyhow;
use anyhow::bail;
use httpapi::IndexStatus;
use httpclient::HttpClient;
use rstest::rstest;
use scylla::cluster::metadata::NativeType;
use scylla::routing::Token;
use scylla::value::CqlValue;
use scylla_cdc::consumer::OperationType;
use std::collections::HashMap;
use std::num::NonZeroUsize;
use std::sync::Arc;
use std::sync::Mutex;
use std::sync::atomic::AtomicUsize;
use std::sync::atomic::Ordering;
use std::time::Duration;
use tokio::sync::mpsc;
use vector_store::Config;
use vector_store::DbIndexPartitioning;
use vector_store::DbRow;
use vector_store::DbValue;
use vector_store::HttpServerExt;

const CDC_WIDE_SAFETY_INTERVAL: Duration = Duration::from_millis(10);
const CDC_FINE_SAFETY_INTERVAL: Duration = Duration::from_millis(1);

fn test_config() -> Config {
    Config {
        cdc_safety_interval: Some(CDC_WIDE_SAFETY_INTERVAL),
        cdc_fine_safety_interval: Some(CDC_FINE_SAFETY_INTERVAL),
        ..vs_index::usearch_test_config()
    }
}

async fn setup() -> (HttpClient, DbBasic, impl Sized) {
    setup_with_config(test_config()).await
}

async fn setup_with_config(config: Config) -> (HttpClient, DbBasic, impl Sized) {
    let db = db_basic::new();
    let (receivers, senders) = crate::create_config_channels(config).await;
    let (server, _mtls) = vector_store::run(db.clone(), receivers).await.unwrap();
    let addr = (*server.address().await.borrow()).unwrap();
    (HttpClient::new(addr), db, (server, senders))
}

#[rstest]
#[timeout(Duration::from_secs(10))]
#[tokio::test]
async fn fullscan_and_cdc() {
    crate::enable_tracing();
    let (client, db, _keep) = setup().await;

    db.set_nr_shards(NonZeroUsize::new(4).unwrap());
    db.set_token_ring(vec![
        Token::new(TOKEN_MIN / 2),
        Token::new(0),
        Token::new(TOKEN_MAX / 2),
    ]);

    common::add_table(
        &db,
        ["pk".into()],
        1,
        [("pk".into(), NativeType::Int)],
        ["embedding".into()],
    );

    let index = common::make_vs_index(
        "building",
        &["pk"],
        1,
        "embedding",
        DbIndexPartitioning::Global,
        &[],
        common::ordered_timeuuid(1),
    );
    let column_specs = db_basic::cdc_column_specs_vector(
        &index.keyspace_name,
        &index.table_name,
        [("pk", NativeType::Int)],
        "embedding",
        NonZeroUsize::new(3).unwrap(),
    );
    db.add_index(
        Index::new(index.clone())
            .with_range_scan(
                Token::new(TOKEN_MIN),
                db_basic::range_scan_fn_vectors([
                    ([CqlValue::Int(1)], Some(vec![1., 1., 1.].into()), [], 1),
                    ([CqlValue::Int(2)], Some(vec![2., 2., 2.].into()), [], 1),
                ]),
            )
            .with_range_scan(
                Token::new(TOKEN_MIN / 2),
                db_basic::range_scan_fn_vectors([
                    ([CqlValue::Int(3)], Some(vec![3., 3., 3.].into()), [], 1),
                    ([CqlValue::Int(4)], Some(vec![4., 4., 4.].into()), [], 1),
                ]),
            )
            .with_range_scan(
                Token::new(0),
                db_basic::range_scan_fn_vectors([
                    ([CqlValue::Int(5)], Some(vec![5., 5., 5.].into()), [], 1),
                    ([CqlValue::Int(6)], Some(vec![6., 6., 6.].into()), [], 1),
                ]),
            )
            .with_range_scan(
                Token::new(TOKEN_MAX / 2),
                db_basic::range_scan_fn_vectors([
                    ([CqlValue::Int(7)], Some(vec![7., 7., 7.].into()), [], 1),
                    ([CqlValue::Int(8)], Some(vec![8., 8., 8.].into()), [], 1),
                ]),
            )
            .with_cdc_scan(
                CDC_WIDE_SAFETY_INTERVAL,
                db_basic::cdc_scan_fn([
                    ([CqlValue::Int(9)], OperationType::RowUpdate, 1),
                    ([CqlValue::Int(10)], OperationType::RowUpdate, 1),
                ]),
                column_specs.clone(),
            )
            .with_cdc_scan(
                CDC_FINE_SAFETY_INTERVAL,
                db_basic::cdc_scan_fn([
                    ([CqlValue::Int(11)], OperationType::RowUpdate, 1),
                    ([CqlValue::Int(12)], OperationType::RowUpdate, 1),
                ]),
                column_specs,
            )
            .with_fetch_row(db_basic::fetch_row(|pk| match pk.get(0).unwrap() {
                CqlValue::Int(9) => Ok(Some(DbRow {
                    columns: vec![
                        Some(DbValue::Vector(vec![9., 9., 9.].into())),
                        Some(DbValue::Value(CqlValue::BigInt(1))),
                    ],
                })),
                CqlValue::Int(10) => Ok(Some(DbRow {
                    columns: vec![
                        Some(DbValue::Vector(vec![10., 10., 10.].into())),
                        Some(DbValue::Value(CqlValue::BigInt(1))),
                    ],
                })),
                CqlValue::Int(11) => Ok(Some(DbRow {
                    columns: vec![
                        Some(DbValue::Vector(vec![11., 11., 11.].into())),
                        Some(DbValue::Value(CqlValue::BigInt(1))),
                    ],
                })),
                CqlValue::Int(12) => Ok(Some(DbRow {
                    columns: vec![
                        Some(DbValue::Vector(vec![12., 12., 12.].into())),
                        Some(DbValue::Value(CqlValue::BigInt(1))),
                    ],
                })),
                _ => panic!("Unexpected primary key: {:?}", pk),
            })),
    )
    .unwrap();

    let ks = index.keyspace_name.as_ref().into();
    let idx = index.index_name.as_ref().into();
    wait_for(
        || async {
            client
                .index_status(&ks, &idx)
                .await
                .is_ok_and(|s| s.status == IndexStatus::Serving && s.count == 12)
        },
        "index to be serving with count == 12",
    )
    .await;
}

#[rstest]
#[timeout(Duration::from_secs(10))]
#[tokio::test]
/// A failed fetch of a row changed by CDC is retried until it succeeds, and the row is indexed.
async fn cdc_retries_failed_fetch_row() {
    crate::enable_tracing();
    let (client, db, _keep) = setup().await;

    common::add_table(
        &db,
        ["pk".into()],
        1,
        [("pk".into(), NativeType::Int)],
        ["embedding".into()],
    );

    let index = common::make_vs_index(
        "retrying",
        &["pk"],
        1,
        "embedding",
        DbIndexPartitioning::Global,
        &[],
        common::ordered_timeuuid(1),
    );
    let column_specs = db_basic::cdc_column_specs_vector(
        &index.keyspace_name,
        &index.table_name,
        [("pk", NativeType::Int)],
        "embedding",
        NonZeroUsize::new(3).unwrap(),
    );

    // Every fetch of a row fails this many times before it succeeds.
    const FAILURES: usize = 3;
    let fetches = Arc::new(Mutex::new(HashMap::<i32, usize>::new()));
    db.add_index(
        Index::new(index.clone())
            .with_cdc_scan(
                CDC_WIDE_SAFETY_INTERVAL,
                db_basic::cdc_scan_fn([([CqlValue::Int(2)], OperationType::RowUpdate, 1)]),
                column_specs.clone(),
            )
            .with_cdc_scan(
                CDC_FINE_SAFETY_INTERVAL,
                db_basic::cdc_scan_fn([([CqlValue::Int(3)], OperationType::RowUpdate, 1)]),
                column_specs,
            )
            .with_fetch_row(db_basic::fetch_row({
                let fetches = Arc::clone(&fetches);
                move |pk| {
                    let CqlValue::Int(pk) = pk.get(0).unwrap() else {
                        panic!("Unexpected primary key: {pk:?}");
                    };
                    let mut fetches = fetches.lock().unwrap();
                    let count = fetches.entry(pk).or_default();
                    *count += 1;
                    if *count <= FAILURES {
                        bail!("simulated failure {count} of fetch row {pk}");
                    }
                    let value = pk as f32;
                    Ok(Some(DbRow {
                        columns: vec![
                            Some(DbValue::Vector(vec![value, value, value].into())),
                            Some(DbValue::Value(CqlValue::BigInt(1))),
                        ],
                    }))
                }
            })),
    )
    .unwrap();

    let ks = index.keyspace_name.as_ref().into();
    let idx = index.index_name.as_ref().into();
    wait_for(
        || async {
            client
                .index_status(&ks, &idx)
                .await
                .is_ok_and(|s| s.status == IndexStatus::Serving && s.count == 2)
        },
        "index to be serving with count == 2",
    )
    .await;

    let fetches = fetches.lock().unwrap();
    for pk in [2, 3] {
        assert!(
            fetches.get(&pk).is_some_and(|count| *count > FAILURES),
            "row {pk} should be fetched again after {FAILURES} failures: {fetches:?}"
        );
    }
}

#[rstest]
#[timeout(Duration::from_secs(10))]
#[tokio::test]
/// A failed range scan of the full scan is retried until it succeeds, and its rows are indexed.
async fn fullscan_retries_failed_range_scan() {
    crate::enable_tracing();
    let (client, db, _keep) = setup().await;

    common::add_table(
        &db,
        ["pk".into()],
        1,
        [("pk".into(), NativeType::Int)],
        ["embedding".into()],
    );

    let index = common::make_vs_index(
        "retrying",
        &["pk"],
        1,
        "embedding",
        DbIndexPartitioning::Global,
        &[],
        common::ordered_timeuuid(1),
    );

    // The range scan fails this many times before it succeeds.
    const FAILURES: usize = 3;
    let scans = Arc::new(AtomicUsize::new(0));
    db.add_index(Index::new(index.clone()).with_range_scan(
        Token::new(TOKEN_MIN),
        Box::new({
            let scans = Arc::clone(&scans);
            move || {
                let scan = scans.fetch_add(1, Ordering::Relaxed);
                if scan < FAILURES {
                    bail!("simulated failure {scan} of range scan");
                }
                db_basic::range_scan_fn_vectors([
                    ([CqlValue::Int(1)], Some(vec![1., 1., 1.].into()), [], 1),
                    ([CqlValue::Int(2)], Some(vec![2., 2., 2.].into()), [], 1),
                    ([CqlValue::Int(3)], Some(vec![3., 3., 3.].into()), [], 1),
                ])()
            }
        }),
    ))
    .unwrap();

    let ks = index.keyspace_name.as_ref().into();
    let idx = index.index_name.as_ref().into();
    wait_for(
        || async {
            client
                .index_status(&ks, &idx)
                .await
                .is_ok_and(|s| s.status == IndexStatus::Serving && s.count == 3)
        },
        "index to be serving with count == 3",
    )
    .await;

    assert_eq!(scans.load(Ordering::Relaxed), FAILURES + 1);
}

#[rstest]
#[timeout(Duration::from_secs(10))]
#[tokio::test]
/// A range scan that fails on a row is scanned again until it succeeds, and all its rows are
/// indexed.
async fn fullscan_retries_range_scan_with_failed_row() {
    crate::enable_tracing();
    let (client, db, _keep) = setup().await;

    common::add_table(
        &db,
        ["pk".into()],
        1,
        [("pk".into(), NativeType::Int)],
        ["embedding".into()],
    );

    let index = common::make_vs_index(
        "retrying",
        &["pk"],
        1,
        "embedding",
        DbIndexPartitioning::Global,
        &[],
        common::ordered_timeuuid(1),
    );

    // The range scan fails on a row this many times before it succeeds.
    const FAILURES: usize = 3;
    let scans = Arc::new(AtomicUsize::new(0));
    db.add_index(Index::new(index.clone()).with_range_scan(
        Token::new(TOKEN_MIN),
        Box::new({
            let scans = Arc::clone(&scans);
            move || {
                let scan = scans.fetch_add(1, Ordering::Relaxed);
                let row = |pk: i32| {
                    let value = pk as f32;
                    Ok(DbRow {
                        columns: vec![
                            Some(DbValue::Value(CqlValue::Int(pk))),
                            Some(DbValue::Vector(vec![value, value, value].into())),
                            Some(DbValue::Value(CqlValue::BigInt(1))),
                        ],
                    })
                };
                let (tx, rx) = mpsc::channel(3);
                tx.try_send(row(1)).unwrap();
                if scan < FAILURES {
                    // The scan breaks on the second row and returns no more rows.
                    tx.try_send(Err(anyhow!("simulated failure {scan} of row 2")))
                        .unwrap();
                } else {
                    tx.try_send(row(2)).unwrap();
                    tx.try_send(row(3)).unwrap();
                }
                Ok(rx)
            }
        }),
    ))
    .unwrap();

    let ks = index.keyspace_name.as_ref().into();
    let idx = index.index_name.as_ref().into();
    wait_for(
        || async {
            client
                .index_status(&ks, &idx)
                .await
                .is_ok_and(|s| s.status == IndexStatus::Serving && s.count == 3)
        },
        "index to be serving with count == 3",
    )
    .await;

    assert_eq!(scans.load(Ordering::Relaxed), FAILURES + 1);
}

#[rstest]
#[timeout(Duration::from_secs(10))]
#[tokio::test]
/// Adds and removes the index fails to apply are retried until the index applies them.
async fn index_retries_failed_add_and_remove() {
    crate::enable_tracing();
    // Every second add and every second remove of the usearch simulator fails, starting with the
    // first one.
    const FAILED_ATTEMPTS_PERIOD: Duration = Duration::from_secs(2);
    let (client, db, _keep) = setup_with_config(Config {
        usearch_simulator: Some(vec![
            Duration::ZERO,
            Duration::ZERO,
            Duration::ZERO,
            FAILED_ATTEMPTS_PERIOD,
        ]),
        ..test_config()
    })
    .await;

    common::add_table(
        &db,
        ["pk".into()],
        1,
        [("pk".into(), NativeType::Int)],
        ["embedding".into()],
    );

    let index = common::make_vs_index(
        "retrying",
        &["pk"],
        1,
        "embedding",
        DbIndexPartitioning::Global,
        &[],
        common::ordered_timeuuid(1),
    );
    let column_specs = db_basic::cdc_column_specs_vector(
        &index.keyspace_name,
        &index.table_name,
        [("pk", NativeType::Int)],
        "embedding",
        NonZeroUsize::new(3).unwrap(),
    );
    // The deletes go to CDC only once the full scan has indexed the rows, so that the index
    // removes them.
    let (tx_cdc, rx_cdc) = mpsc::channel(2);
    db.add_index(
        Index::new(index.clone())
            .with_range_scan(
                Token::new(TOKEN_MIN),
                db_basic::range_scan_fn_vectors([
                    ([CqlValue::Int(1)], Some(vec![1., 1., 1.].into()), [], 1),
                    ([CqlValue::Int(2)], Some(vec![2., 2., 2.].into()), [], 1),
                    ([CqlValue::Int(3)], Some(vec![3., 3., 3.].into()), [], 1),
                    ([CqlValue::Int(4)], Some(vec![4., 4., 4.].into()), [], 1),
                ]),
            )
            .with_cdc_scan(
                CDC_WIDE_SAFETY_INTERVAL,
                Box::new({
                    let mut rx_cdc = Some(rx_cdc);
                    move || rx_cdc.take().unwrap_or_else(|| mpsc::channel(1).1)
                }),
                column_specs,
            ),
    )
    .unwrap();

    let ks = index.keyspace_name.as_ref().into();
    let idx = index.index_name.as_ref().into();
    wait_for(
        || async {
            client
                .index_status(&ks, &idx)
                .await
                .is_ok_and(|s| s.status == IndexStatus::Serving && s.count == 4)
        },
        "index to be serving with count == 4",
    )
    .await;

    for pk in [1, 2] {
        tx_cdc
            .send(CdcRow {
                primary_key: vec![CqlValue::Int(pk)],
                operation: OperationType::RowDelete,
                timestamp_us: 2,
            })
            .await
            .unwrap();
    }
    wait_for(
        || async {
            client
                .index_status(&ks, &idx)
                .await
                .is_ok_and(|s| s.status == IndexStatus::Serving && s.count == 2)
        },
        "index to be serving with count == 2",
    )
    .await;
}
