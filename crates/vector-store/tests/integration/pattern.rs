/*
 * Copyright 2026-present ScyllaDB
 * SPDX-License-Identifier: LicenseRef-ScyllaDB-Source-Available-1.1
 */

use crate::create_config_channels;
use crate::db_basic;
use crate::db_basic::DbBasic;
use crate::db_basic::Index;
use crate::db_basic::RangeScanFn;
use crate::db_basic::TOKEN_MIN;
use crate::db_basic::Table;
use crate::wait_for;
use httpapi::IndexOptions;
use httpapi::IndexStatus;
use httpapi::MAX_LIKE_LIMIT;
use httpapi::PatternIndexOptions;
use httpapi::PostIndexLikeResponse;
use httpclient::HttpClient;
use reqwest::StatusCode;
use scylla::cluster::metadata::ColumnType;
use scylla::cluster::metadata::NativeType;
use scylla::routing::Token;
use scylla::value::CqlValue;
use std::collections::HashMap;
use std::net::SocketAddr;
use std::num::NonZeroUsize;
use std::sync::Arc;
use uuid::Uuid;
use vector_store::ColumnName;
use vector_store::Config;
use vector_store::DbIndexPartitioning;
use vector_store::HttpServerExt;
use vector_store::IndexKind;
use vector_store::IndexMetadata;
use vector_store::IndexOptionsPattern;
use vector_store::NonemptyArc;
use vector_store::NonemptyIteratorExt;

fn pattern_index_metadata(
    primary_key_columns: impl IntoIterator<Item = ColumnName>,
    options: IndexOptionsPattern,
) -> IndexMetadata {
    let primary_key_columns = primary_key_columns
        .into_iter()
        .collect_nonempty_arc()
        .unwrap();
    IndexMetadata {
        keyspace_name: "pattern_ks".into(),
        table_name: "documents".into(),
        index_name: "pattern_idx".into(),
        partition_key_count: primary_key_columns.len(),
        primary_key_columns,
        target_columns: NonemptyArc::new(["content"]).unwrap(),
        partitioning: DbIndexPartitioning::Global,
        filtering_columns: Arc::new([]),
        alternator_attribute_types: Default::default(),
        version: Uuid::new_v4().into(),
        kind: IndexKind::Pattern(options),
    }
}

async fn setup_pattern_store(
    primary_keys: impl IntoIterator<Item = ColumnName>,
    partition_key_count: usize,
    columns: impl IntoIterator<Item = (ColumnName, NativeType)>,
    range_scan_fn: RangeScanFn,
    options: IndexOptionsPattern,
) -> (
    impl std::future::Future<Output = (HttpClient, impl Sized, impl Sized)>,
    IndexMetadata,
    DbBasic,
) {
    let config = Config {
        vector_store_addr: SocketAddr::from(([127, 0, 0, 1], 0)),
        ..Default::default()
    };

    let db = db_basic::new();

    let columns: Arc<HashMap<_, _>> = Arc::new(
        columns
            .into_iter()
            .map(|(name, column)| (name, ColumnType::Native(column)))
            .collect(),
    );
    let index = pattern_index_metadata(primary_keys, options);

    db.add_table(
        index.keyspace_name.clone(),
        index.table_name.clone(),
        Table {
            primary_keys: index.primary_key_columns.clone(),
            partition_key_count,
            columns,
            dimensions: HashMap::new(),
        },
    )
    .unwrap();

    db.add_index(Index::new(index.clone()).with_range_scan(Token::new(TOKEN_MIN), range_scan_fn))
        .unwrap();

    let (receivers, senders) = create_config_channels(config).await;

    let run = {
        let db = db.clone();
        async move {
            let (server, _mtls) = vector_store::run(db, receivers).await.unwrap();
            let addr = (*server.address().await.borrow()).unwrap();

            (HttpClient::new(addr), server, senders)
        }
    };

    (run, index, db)
}

pub(crate) async fn setup_pattern_and_wait(
    documents: impl IntoIterator<Item = (Vec<CqlValue>, &str, i64)>,
    expected_count: usize,
    options: IndexOptionsPattern,
) -> (
    HttpClient,
    httpapi::KeyspaceName,
    httpapi::IndexName,
    DbBasic,
    impl Sized,
) {
    let docs: Vec<_> = documents
        .into_iter()
        .map(|(pk, doc, ts)| (pk, Some(doc.to_string()), ts))
        .collect();

    let (run, index, db) = setup_pattern_store(
        ["pk".into()],
        1,
        [
            ("pk".to_string().into(), NativeType::Int),
            ("content".to_string().into(), NativeType::Text),
        ],
        db_basic::range_scan_fn_documents(docs),
        options,
    )
    .await;

    let (client, server, config_tx) = run.await;
    let keyspace_name = index.keyspace_name.clone().into();
    let index_name = index.index_name.clone().into();

    wait_for(
        || async {
            client
                .index_status(&keyspace_name, &index_name)
                .await
                .is_ok_and(|status| {
                    status.status == IndexStatus::Serving && status.count == expected_count
                })
        },
        "Waiting for pattern index to be serving",
    )
    .await;

    (client, keyspace_name, index_name, db, (server, config_tx))
}

#[tokio::test]
async fn pattern_index_visible_in_indexes() {
    crate::enable_tracing();

    let (client, keyspace_name, index_name, _db, _hold) = setup_pattern_and_wait(
        [
            (vec![CqlValue::Int(1)], "the quick brown fox", 10),
            (vec![CqlValue::Int(2)], "lazy dog sleeps all day", 20),
        ],
        2,
        IndexOptionsPattern {
            case_sensitive: false.into(),
        },
    )
    .await;

    let indexes = client.indexes().await;
    assert_eq!(indexes.len(), 1);
    assert_eq!(indexes[0].keyspace, keyspace_name);
    assert_eq!(indexes[0].index, index_name);
    assert_eq!(
        indexes[0].options,
        IndexOptions::Pattern(PatternIndexOptions {
            case_sensitive: false
        })
    );
}

#[tokio::test]
async fn pattern_index_returns_proper_count() {
    crate::enable_tracing();

    let (run, index, _db) = setup_pattern_store(
        ["pk".into(), "ck".into()],
        1,
        [
            ("pk".to_string().into(), NativeType::Int),
            ("ck".to_string().into(), NativeType::Text),
            ("content".to_string().into(), NativeType::Text),
        ],
        db_basic::range_scan_fn_documents([
            (
                [CqlValue::Int(1), CqlValue::Text("one".to_string())],
                Some("hello world".to_string()),
                10,
            ),
            (
                [CqlValue::Int(2), CqlValue::Text("two".to_string())],
                Some("foo bar".to_string()),
                20,
            ),
        ]),
        IndexOptionsPattern::default(),
    )
    .await;

    let (client, _server, _config_tx) = run.await;

    let keyspace_name = index.keyspace_name.clone().into();
    let index_name = index.index_name.clone().into();

    wait_for(
        || async {
            client
                .index_status(&keyspace_name, &index_name)
                .await
                .is_ok_and(|status| status.status == IndexStatus::Serving && status.count == 2)
        },
        "Waiting for pattern index to be serving with count == 2",
    )
    .await;
}

#[tokio::test]
async fn pattern_like_search_returns_matching_keys() {
    crate::enable_tracing();

    let (client, keyspace_name, index_name, _db, _hold) = setup_pattern_and_wait(
        [
            (vec![CqlValue::Int(1)], "the quick brown fox", 10),
            (vec![CqlValue::Int(2)], "lazy dog sleeps all day", 20),
        ],
        2,
        IndexOptionsPattern::default(),
    )
    .await;

    let response = client
        .post_like(
            &keyspace_name,
            &index_name,
            "%fox%".into(),
            NonZeroUsize::new(10).unwrap().into(),
        )
        .await;

    assert_eq!(response.status(), StatusCode::OK);
    let response: PostIndexLikeResponse = response.json().await.unwrap();
    assert_eq!(response.primary_keys.get(&"pk".into()).unwrap(), &[1]);
}

#[tokio::test]
async fn pattern_like_search_rejects_limit_over_the_maximum() {
    crate::enable_tracing();

    let (client, keyspace_name, index_name, _db, _hold) = setup_pattern_and_wait(
        [(vec![CqlValue::Int(1)], "the quick brown fox", 10)],
        1,
        IndexOptionsPattern::default(),
    )
    .await;

    for (limit, expected) in [
        (MAX_LIKE_LIMIT, StatusCode::OK),
        (MAX_LIKE_LIMIT + 1, StatusCode::UNPROCESSABLE_ENTITY),
        (usize::MAX, StatusCode::UNPROCESSABLE_ENTITY),
    ] {
        let response = client
            .post_like(
                &keyspace_name,
                &index_name,
                "%fox%".into(),
                NonZeroUsize::new(limit).unwrap().into(),
            )
            .await;
        assert_eq!(response.status(), expected, "limit {limit}");
    }
}

#[tokio::test]
async fn pattern_like_search_ignores_letter_case_when_not_case_sensitive() {
    crate::enable_tracing();

    let (client, keyspace_name, index_name, _db, _hold) = setup_pattern_and_wait(
        [
            (vec![CqlValue::Int(1)], "the quick brown fox", 10),
            (vec![CqlValue::Int(2)], "lazy dog sleeps all day", 20),
        ],
        2,
        IndexOptionsPattern {
            case_sensitive: false.into(),
        },
    )
    .await;

    let response = client
        .post_like(
            &keyspace_name,
            &index_name,
            "%FOX%".into(),
            NonZeroUsize::new(10).unwrap().into(),
        )
        .await;

    // The upper-case pattern matches the lower-case value of row 1.
    assert_eq!(response.status(), StatusCode::OK);
    let response: PostIndexLikeResponse = response.json().await.unwrap();
    assert_eq!(response.primary_keys.get(&"pk".into()).unwrap(), &[1]);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 8)]
async fn pattern_back_to_back_updates_keep_one_latest_document_per_row() {
    crate::enable_tracing();

    const ROWS: i32 = 300;
    const VERSIONS: i64 = 3;
    let rows = (0..ROWS).flat_map(|row| {
        (0..VERSIONS).map(move |version| {
            (
                [CqlValue::Int(row)],
                Some(format!("r{row}v{version}")),
                10 + version,
            )
        })
    });
    let scan = db_basic::range_scan_fn_documents(rows);

    let (run, index, _db) = setup_pattern_store(
        ["pk".into()],
        1,
        [
            ("pk".to_string().into(), NativeType::Int),
            ("content".to_string().into(), NativeType::Text),
        ],
        scan,
        IndexOptionsPattern::default(),
    )
    .await;
    let (client, _server, _config_tx) = run.await;
    let keyspace_name = index.keyspace_name.clone().into();
    let index_name = index.index_name.clone().into();

    wait_for(
        || async {
            client
                .index_status(&keyspace_name, &index_name)
                .await
                .is_ok_and(|status| status.status == IndexStatus::Serving)
        },
        "Waiting for pattern index to be serving",
    )
    .await;

    let like = async |pattern: String| {
        let response = client
            .post_like(
                &keyspace_name,
                &index_name,
                pattern,
                NonZeroUsize::new(10).unwrap().into(),
            )
            .await;
        assert_eq!(response.status(), StatusCode::OK);
        let response: PostIndexLikeResponse = response.json().await.unwrap();
        response
            .primary_keys
            .get(&"pk".into())
            .unwrap()
            .iter()
            .map(|pk| pk.as_i64().unwrap())
            .collect::<Vec<_>>()
    };

    let status = client
        .index_status(&keyspace_name, &index_name)
        .await
        .unwrap();
    assert_eq!(status.count, ROWS as usize);
    for row in 0..ROWS as i64 {
        assert_eq!(like(format!("r{row}v{}", VERSIONS - 1)).await, [row]);
        for version in 0..VERSIONS - 1 {
            assert!(like(format!("r{row}v{version}")).await.is_empty());
        }
    }
}
