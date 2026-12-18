/*
 * Copyright 2026-present ScyllaDB
 * SPDX-License-Identifier: LicenseRef-ScyllaDB-Source-Available-1.1
 */

use crate::common;
use crate::common::add_table;
use crate::common::make_index_with_kind;
use crate::common::make_vs_index;
use crate::common::ordered_timeuuid;
use crate::common::setup;
use crate::db_basic;
use crate::db_basic::Index;
use crate::db_basic::TOKEN_MIN;
use crate::wait_for;
use httpapi::IndexStatus;
use httpapi::PostIndexAnnFilter;
use httpapi::PostIndexAnnRequest;
use httpapi::PostIndexAnnRestriction;
use httpapi::PostIndexBm25Request;
use httpapi::PostIndexLikeRequest;
use httpclient::HttpClient;
use reqwest::StatusCode;
use rstest::rstest;
use scylla::cluster::metadata::NativeType;
use scylla::routing::Token;
use scylla::value::CqlValue;
use std::num::NonZeroUsize;
use std::time::Duration;
use vector_store::DbIndexPartitioning;
use vector_store::DbRow;
use vector_store::DbValue;
use vector_store::IndexKind;
use vector_store::IndexMetadata;
use vector_store::IndexOptionsFts;
use vector_store::IndexOptionsPattern;
use vector_store::NonemptyArc;

const ANN_LIMIT: usize = 5;

async fn wait_for_serving(client: &HttpClient, index: &IndexMetadata) {
    let ks = index.keyspace_name.as_ref().into();
    let idx = index.index_name.as_ref().into();
    wait_for(
        || async {
            client
                .index_status(&ks, &idx)
                .await
                .is_ok_and(|s| s.status == IndexStatus::Serving)
        },
        &format!("index {} to be serving", index.index_name),
    )
    .await;
}

async fn wait_for_bootstrapping(client: &HttpClient, index: &IndexMetadata) {
    let ks = index.keyspace_name.as_ref().into();
    let idx = index.index_name.as_ref().into();
    wait_for(
        || async {
            client
                .index_status(&ks, &idx)
                .await
                .is_ok_and(|s| s.status == IndexStatus::Bootstrapping)
        },
        &format!("index {} to be bootstrapping", index.index_name),
    )
    .await;
}

async fn post_ann(client: &HttpClient, index: &IndexMetadata) -> reqwest::Response {
    let keyspace_name = index.keyspace_name.as_ref().into();
    let index_name = index.index_name.as_ref().into();
    client
        .post_ann(
            &keyspace_name,
            &index_name,
            vec![0.0_f32, 0.0, 0.0].into(),
            None,
            NonZeroUsize::new(ANN_LIMIT).unwrap().into(),
        )
        .await
}

async fn post_ann_without_routing(client: &HttpClient, index: &IndexMetadata) -> reqwest::Response {
    let keyspace_name = index.keyspace_name.as_ref().into();
    let index_name = index.index_name.as_ref().into();
    client
        .post_ann_data(
            &keyspace_name,
            &index_name,
            &PostIndexAnnRequest {
                vector: vec![0.0_f32, 0.0, 0.0].into(),
                filter: None,
                limit: NonZeroUsize::new(ANN_LIMIT).unwrap().into(),
                routing: false,
                return_columns: vec![],
            },
        )
        .await
}

/// Posts an ANN request whose JSON body has no "routing" key at all, as an
/// older client that predates the "routing" field would send. This must
/// still be accepted and must still preserve the default (routing-enabled)
/// behavior, exercising the `#[serde(default = "default_routing")]` path
/// rather than relying on `PostIndexAnnRequest`'s Rust-level default.
async fn post_ann_without_routing_field(
    client: &HttpClient,
    index: &IndexMetadata,
) -> reqwest::Response {
    let keyspace_name = index.keyspace_name.as_ref().into();
    let index_name = index.index_name.as_ref().into();
    client
        .post_ann_data(
            &keyspace_name,
            &index_name,
            &serde_json::json!({
                "vector": [0.0_f32, 0.0, 0.0],
                "limit": ANN_LIMIT,
            }),
        )
        .await
}

async fn post_ann_with_filter(
    client: &HttpClient,
    index: &IndexMetadata,
    filter: PostIndexAnnFilter,
) -> reqwest::Response {
    let keyspace_name = index.keyspace_name.as_ref().into();
    let index_name = index.index_name.as_ref().into();
    client
        .post_ann(
            &keyspace_name,
            &index_name,
            vec![0.0_f32, 0.0, 0.0].into(),
            Some(filter),
            NonZeroUsize::new(ANN_LIMIT).unwrap().into(),
        )
        .await
}

async fn assert_ann_served_by(
    client: &HttpClient,
    expected: &IndexMetadata,
    request: impl std::future::Future<Output = reqwest::Response>,
) -> reqwest::Response {
    assert_served_by(client, "ann", expected, request).await
}

async fn assert_served_by(
    client: &HttpClient,
    operation: &str,
    expected: &IndexMetadata,
    request: impl std::future::Future<Output = reqwest::Response>,
) -> reqwest::Response {
    client
        .internals_clear_counters()
        .await
        .expect("internals counters must be cleared");
    let counter_name = format!(
        "{operation}-served-request--{}--{}",
        expected.keyspace_name, expected.index_name
    );
    client
        .internals_start_counter(counter_name.clone())
        .await
        .expect("internals served counter must be registered");

    let before = client
        .internals_counters()
        .await
        .unwrap()
        .get(&counter_name)
        .copied()
        .unwrap_or(0);
    let response = request.await;
    let after = client
        .internals_counters()
        .await
        .unwrap()
        .get(&counter_name)
        .copied()
        .unwrap_or(0);
    assert_eq!(
        after - before,
        1,
        "expected {operation} request to be served by {}",
        expected.index_name,
    );
    response
}

#[rstest]
#[timeout(Duration::from_secs(10))]
#[tokio::test]
#[cfg_attr(not(feature = "slow-test-hooks"), ignore = "requires slow-test-hooks")]
async fn ann_routes_to_serving_index_while_replacement_is_bootstrapping() {
    crate::enable_tracing();
    let (client, db, _keep) = setup().await;

    add_table(
        &db,
        ["pk".into()],
        1,
        [("pk".into(), NativeType::Int)],
        ["embedding".into()],
    );

    let oldest = make_vs_index(
        "oldest",
        &["pk"],
        1,
        "embedding",
        DbIndexPartitioning::Global,
        &[],
        ordered_timeuuid(1),
    );
    db.add_index(Index::new(oldest.clone()).with_range_scan(
        Token::new(TOKEN_MIN),
        common::single_row_range_scan([CqlValue::Int(1)]),
    ))
    .unwrap();
    wait_for_serving(&client, &oldest).await;

    let replacement = make_vs_index(
        "replacement",
        &["pk"],
        1,
        "embedding",
        DbIndexPartitioning::Global,
        &[],
        ordered_timeuuid(2),
    );
    db.add_index(
        Index::new(replacement.clone())
            .with_range_scan(Token::new(TOKEN_MIN), db_basic::pending_range_scan_fn()),
    )
    .unwrap();
    wait_for_bootstrapping(&client, &replacement).await;

    let response = assert_ann_served_by(&client, &oldest, post_ann(&client, &replacement)).await;
    assert_eq!(response.status(), StatusCode::OK);
}

/// Sets up a table with two globally-partitioned, fully-serving indexes on
/// the same column, "oldest" and "replacement" (the newer of the two) -
/// the shared fixture for the "which of two equally-matching indexes
/// serves the query" tests below.
async fn setup_oldest_and_replacement() -> (HttpClient, impl Sized, IndexMetadata, IndexMetadata) {
    let (client, db, keep) = setup().await;

    add_table(
        &db,
        ["pk".into()],
        1,
        [("pk".into(), NativeType::Int)],
        ["embedding".into()],
    );

    let oldest = make_vs_index(
        "oldest",
        &["pk"],
        1,
        "embedding",
        DbIndexPartitioning::Global,
        &[],
        ordered_timeuuid(1),
    );
    db.add_index(Index::new(oldest.clone()).with_range_scan(
        Token::new(TOKEN_MIN),
        common::single_row_range_scan([CqlValue::Int(1)]),
    ))
    .unwrap();
    wait_for_serving(&client, &oldest).await;

    let replacement = make_vs_index(
        "replacement",
        &["pk"],
        1,
        "embedding",
        DbIndexPartitioning::Global,
        &[],
        ordered_timeuuid(2),
    );
    db.add_index(Index::new(replacement.clone()).with_range_scan(
        Token::new(TOKEN_MIN),
        common::single_row_range_scan([CqlValue::Int(1)]),
    ))
    .unwrap();
    wait_for_serving(&client, &replacement).await;

    (client, (db, keep), oldest, replacement)
}

#[rstest]
#[timeout(Duration::from_secs(10))]
#[tokio::test]
#[cfg_attr(not(feature = "slow-test-hooks"), ignore = "requires slow-test-hooks")]
async fn ann_routes_to_newest_serving_index() {
    crate::enable_tracing();
    let (client, _keep, oldest, replacement) = setup_oldest_and_replacement().await;

    let response = assert_ann_served_by(&client, &replacement, post_ann(&client, &oldest)).await;
    assert_eq!(response.status(), StatusCode::OK);
}

async fn post_ann_with_return_columns(
    client: &HttpClient,
    index: &IndexMetadata,
    return_columns: Vec<httpapi::ColumnName>,
) -> reqwest::Response {
    let keyspace_name = index.keyspace_name.as_ref().into();
    let index_name = index.index_name.as_ref().into();
    client
        .post_ann_data(
            &keyspace_name,
            &index_name,
            &PostIndexAnnRequest {
                vector: vec![0.0_f32, 0.0, 0.0].into(),
                filter: None,
                limit: NonZeroUsize::new(ANN_LIMIT).unwrap().into(),
                routing: true,
                return_columns,
            },
        )
        .await
}

/// return_columns must never influence routing: a request for a column
/// that only an older index in the routing group projects must still be
/// routed to the newest serving index, not fall back to the older one
/// just because it happens to still track that column. The newer index
/// simply reports the column as null, the same as any other column it
/// doesn't track.
#[rstest]
#[timeout(Duration::from_secs(10))]
#[tokio::test]
#[cfg_attr(not(feature = "slow-test-hooks"), ignore = "requires slow-test-hooks")]
async fn ann_return_columns_does_not_affect_routing() {
    crate::enable_tracing();
    let (client, db, _keep) = setup().await;

    add_table(
        &db,
        ["pk".into()],
        1,
        [
            ("pk".into(), NativeType::Int),
            ("color".into(), NativeType::Text),
        ],
        ["embedding".into()],
    );

    let oldest = make_vs_index(
        "oldest",
        &["pk"],
        1,
        "embedding",
        DbIndexPartitioning::Global,
        &["color"],
        ordered_timeuuid(1),
    );
    db.add_index(Index::new(oldest.clone()).with_range_scan(
        Token::new(TOKEN_MIN),
        db_basic::range_scan_fn_vectors([(
            [CqlValue::Int(1)],
            Some(vec![1.0, 2.0, 3.0].into()),
            [Some(CqlValue::Text("red".to_string()))],
            10,
        )]),
    ))
    .unwrap();
    wait_for_serving(&client, &oldest).await;

    let replacement = make_vs_index(
        "replacement",
        &["pk"],
        1,
        "embedding",
        DbIndexPartitioning::Global,
        &[],
        ordered_timeuuid(2),
    );
    db.add_index(Index::new(replacement.clone()).with_range_scan(
        Token::new(TOKEN_MIN),
        common::single_row_range_scan([CqlValue::Int(1)]),
    ))
    .unwrap();
    wait_for_serving(&client, &replacement).await;

    let response = assert_ann_served_by(
        &client,
        &replacement,
        post_ann_with_return_columns(&client, &oldest, vec!["color".into()]),
    )
    .await;
    assert_eq!(response.status(), StatusCode::OK);
    let response: httpapi::PostIndexAnnResponse = response.json().await.unwrap();
    assert_eq!(
        response.column_values.get(&"color".into()),
        Some(&vec![None])
    );
}

#[rstest]
#[timeout(Duration::from_secs(10))]
#[tokio::test]
#[cfg_attr(not(feature = "slow-test-hooks"), ignore = "requires slow-test-hooks")]
async fn ann_with_routing_disabled_is_not_rerouted() {
    crate::enable_tracing();
    let (client, _keep, oldest, _replacement) = setup_oldest_and_replacement().await;

    // With routing enabled (the default, exercised by
    // ann_routes_to_newest_serving_index above), a query addressed to
    // "oldest" would be routed to "replacement". With routing disabled, it
    // must stay pinned to the index it was addressed to.
    let response =
        assert_ann_served_by(&client, &oldest, post_ann_without_routing(&client, &oldest)).await;
    assert_eq!(response.status(), StatusCode::OK);
}

#[rstest]
#[timeout(Duration::from_secs(10))]
#[tokio::test]
#[cfg_attr(not(feature = "slow-test-hooks"), ignore = "requires slow-test-hooks")]
async fn ann_with_routing_field_omitted_routes_to_newest_serving_index() {
    crate::enable_tracing();
    let (client, _keep, oldest, replacement) = setup_oldest_and_replacement().await;

    // A request whose body never mentions "routing" at all - as sent by a
    // client written before this field existed - must still get the
    // default (routing-enabled) behavior via serde's field default, not
    // just via PostIndexAnnRequest's Rust-level Default.
    let response = assert_ann_served_by(
        &client,
        &replacement,
        post_ann_without_routing_field(&client, &oldest),
    )
    .await;
    assert_eq!(response.status(), StatusCode::OK);
}

#[rstest]
#[timeout(Duration::from_secs(10))]
#[tokio::test]
#[cfg_attr(not(feature = "slow-test-hooks"), ignore = "requires slow-test-hooks")]
async fn ann_routes_to_newest_local_index_with_same_score() {
    crate::enable_tracing();
    let (client, db, _keep) = setup().await;

    add_table(
        &db,
        ["pk".into(), "ck".into()],
        1,
        [
            ("pk".into(), NativeType::Int),
            ("ck".into(), NativeType::Int),
        ],
        ["embedding".into()],
    );

    let older_local = make_vs_index(
        "older",
        &["pk", "ck"],
        1,
        "embedding",
        DbIndexPartitioning::Local(NonemptyArc::new(["pk"]).unwrap()),
        &[],
        ordered_timeuuid(1),
    );
    db.add_index(Index::new(older_local.clone()).with_range_scan(
        Token::new(TOKEN_MIN),
        common::single_row_range_scan([CqlValue::Int(1), CqlValue::Int(1)]),
    ))
    .unwrap();
    wait_for_serving(&client, &older_local).await;

    let newer_local = make_vs_index(
        "newer",
        &["pk", "ck"],
        1,
        "embedding",
        DbIndexPartitioning::Local(NonemptyArc::new(["pk"]).unwrap()),
        &[],
        ordered_timeuuid(2),
    );
    db.add_index(Index::new(newer_local.clone()).with_range_scan(
        Token::new(TOKEN_MIN),
        common::single_row_range_scan([CqlValue::Int(1), CqlValue::Int(1)]),
    ))
    .unwrap();
    wait_for_serving(&client, &newer_local).await;

    let filter = PostIndexAnnFilter {
        restrictions: vec![PostIndexAnnRestriction::Eq {
            lhs: "pk".into(),
            rhs: 1.into(),
        }],
        allow_filtering: false,
    };

    let response = assert_ann_served_by(
        &client,
        &newer_local,
        post_ann_with_filter(&client, &older_local, filter),
    )
    .await;
    assert_eq!(response.status(), StatusCode::OK);
}

#[rstest]
#[timeout(Duration::from_secs(10))]
#[tokio::test]
#[cfg_attr(not(feature = "slow-test-hooks"), ignore = "requires slow-test-hooks")]
async fn ann_routes_to_local_index_with_more_matching_partition_key_columns() {
    crate::enable_tracing();
    let (client, db, _keep) = setup().await;

    add_table(
        &db,
        ["pk1".into(), "pk2".into(), "ck".into()],
        2,
        [
            ("pk1".into(), NativeType::Int),
            ("pk2".into(), NativeType::Int),
            ("ck".into(), NativeType::Int),
        ],
        ["embedding".into()],
    );

    let less_precise = make_vs_index(
        "less_precise",
        &["pk1", "pk2", "ck"],
        2,
        "embedding",
        DbIndexPartitioning::Local(NonemptyArc::new(["pk1"]).unwrap()),
        &[],
        ordered_timeuuid(1),
    );
    db.add_index(Index::new(less_precise.clone()).with_range_scan(
        Token::new(TOKEN_MIN),
        common::single_row_range_scan([CqlValue::Int(1), CqlValue::Int(1), CqlValue::Int(1)]),
    ))
    .unwrap();
    wait_for_serving(&client, &less_precise).await;

    let more_precise = make_vs_index(
        "more_precise",
        &["pk1", "pk2", "ck"],
        2,
        "embedding",
        DbIndexPartitioning::Local(NonemptyArc::new(["pk1", "pk2"]).unwrap()),
        &[],
        ordered_timeuuid(2),
    );
    db.add_index(Index::new(more_precise.clone()).with_range_scan(
        Token::new(TOKEN_MIN),
        common::single_row_range_scan([CqlValue::Int(1), CqlValue::Int(1), CqlValue::Int(1)]),
    ))
    .unwrap();
    wait_for_serving(&client, &more_precise).await;

    let filter = PostIndexAnnFilter {
        restrictions: vec![
            PostIndexAnnRestriction::Eq {
                lhs: "pk1".into(),
                rhs: 1.into(),
            },
            PostIndexAnnRestriction::Eq {
                lhs: "pk2".into(),
                rhs: 1.into(),
            },
        ],
        allow_filtering: false,
    };

    let response = assert_ann_served_by(
        &client,
        &more_precise,
        post_ann_with_filter(&client, &less_precise, filter),
    )
    .await;
    assert_eq!(response.status(), StatusCode::OK);
}

#[rstest]
#[timeout(Duration::from_secs(10))]
#[tokio::test]
#[cfg_attr(not(feature = "slow-test-hooks"), ignore = "requires slow-test-hooks")]
async fn ann_routes_to_local_index_with_filter_columns_covering_restriction() {
    crate::enable_tracing();
    let (client, db, _keep) = setup().await;

    add_table(
        &db,
        ["pk".into(), "ck".into()],
        1,
        [
            ("pk".into(), NativeType::Int),
            ("ck".into(), NativeType::Int),
            ("f".into(), NativeType::Int),
        ],
        ["embedding".into()],
    );

    let covering = make_vs_index(
        "covering",
        &["pk", "ck"],
        1,
        "embedding",
        DbIndexPartitioning::Local(NonemptyArc::new(["pk"]).unwrap()),
        &["f"],
        ordered_timeuuid(1),
    );
    db.add_index(Index::new(covering.clone()).with_range_scan(
        Token::new(TOKEN_MIN),
        db_basic::make_range_scan_fn([DbRow {
            columns: vec![
                Some(DbValue::Value(CqlValue::Int(1))),
                Some(DbValue::Value(CqlValue::Int(1))),
                Some(DbValue::Vector(vec![1.0, 2.0, 3.0].into())),
                Some(DbValue::Value(CqlValue::BigInt(10))),
                Some(DbValue::Value(CqlValue::Int(1))),
                Some(DbValue::Value(CqlValue::BigInt(10))),
            ],
        }]),
    ))
    .unwrap();
    wait_for_serving(&client, &covering).await;

    let non_covering = make_vs_index(
        "non_covering",
        &["pk", "ck"],
        1,
        "embedding",
        DbIndexPartitioning::Local(NonemptyArc::new(["pk"]).unwrap()),
        &[],
        ordered_timeuuid(2),
    );
    db.add_index(Index::new(non_covering.clone()).with_range_scan(
        Token::new(TOKEN_MIN),
        common::single_row_range_scan([CqlValue::Int(1), CqlValue::Int(1)]),
    ))
    .unwrap();
    wait_for_serving(&client, &non_covering).await;

    let filter = PostIndexAnnFilter {
        restrictions: vec![
            PostIndexAnnRestriction::Eq {
                lhs: "pk".into(),
                rhs: 1.into(),
            },
            PostIndexAnnRestriction::Eq {
                lhs: "f".into(),
                rhs: 1.into(),
            },
        ],
        allow_filtering: true,
    };

    let response = assert_ann_served_by(
        &client,
        &covering,
        post_ann_with_filter(&client, &non_covering, filter),
    )
    .await;
    assert_eq!(response.status(), StatusCode::OK);
}

#[rstest]
#[timeout(Duration::from_secs(10))]
#[tokio::test]
#[cfg_attr(not(feature = "slow-test-hooks"), ignore = "requires slow-test-hooks")]
async fn ann_routes_to_global_index_with_filter_columns_covering_restriction() {
    crate::enable_tracing();
    let (client, db, _keep) = setup().await;

    add_table(
        &db,
        ["pk".into(), "ck".into()],
        1,
        [
            ("pk".into(), NativeType::Int),
            ("ck".into(), NativeType::Int),
            ("f".into(), NativeType::Int),
        ],
        ["embedding".into()],
    );

    let covering = make_vs_index(
        "covering",
        &["pk", "ck"],
        1,
        "embedding",
        DbIndexPartitioning::Global,
        &["f"],
        ordered_timeuuid(1),
    );
    db.add_index(Index::new(covering.clone()).with_range_scan(
        Token::new(TOKEN_MIN),
        common::single_row_range_scan([CqlValue::Int(1), CqlValue::Int(1)]),
    ))
    .unwrap();
    wait_for_serving(&client, &covering).await;

    let non_covering = make_vs_index(
        "non_covering",
        &["pk", "ck"],
        1,
        "embedding",
        DbIndexPartitioning::Global,
        &[],
        ordered_timeuuid(2),
    );
    db.add_index(Index::new(non_covering.clone()).with_range_scan(
        Token::new(TOKEN_MIN),
        common::single_row_range_scan([CqlValue::Int(1), CqlValue::Int(1)]),
    ))
    .unwrap();
    wait_for_serving(&client, &non_covering).await;

    let filter = PostIndexAnnFilter {
        restrictions: vec![
            PostIndexAnnRestriction::Eq {
                lhs: "pk".into(),
                rhs: 1.into(),
            },
            PostIndexAnnRestriction::Eq {
                lhs: "f".into(),
                rhs: 1.into(),
            },
        ],
        allow_filtering: true,
    };

    let response = assert_ann_served_by(
        &client,
        &covering,
        post_ann_with_filter(&client, &non_covering, filter),
    )
    .await;
    assert_eq!(response.status(), StatusCode::OK);
}

#[rstest]
#[timeout(Duration::from_secs(10))]
#[tokio::test]
#[cfg_attr(not(feature = "slow-test-hooks"), ignore = "requires slow-test-hooks")]
async fn ann_routes_to_local_index_when_pk_restrictions_match() {
    crate::enable_tracing();
    let (client, db, _keep) = setup().await;

    add_table(
        &db,
        ["pk".into(), "ck".into()],
        1,
        [
            ("pk".into(), NativeType::Int),
            ("ck".into(), NativeType::Int),
        ],
        ["embedding".into()],
    );

    let local_index = make_vs_index(
        "local_idx",
        &["pk", "ck"],
        1,
        "embedding",
        DbIndexPartitioning::Local(NonemptyArc::new(["pk"]).unwrap()),
        &[],
        ordered_timeuuid(1),
    );
    db.add_index(Index::new(local_index.clone()).with_range_scan(
        Token::new(TOKEN_MIN),
        common::single_row_range_scan([CqlValue::Int(1), CqlValue::Int(1)]),
    ))
    .unwrap();
    wait_for_serving(&client, &local_index).await;

    let global_index = make_vs_index(
        "global_idx",
        &["pk", "ck"],
        1,
        "embedding",
        DbIndexPartitioning::Global,
        &[],
        ordered_timeuuid(2),
    );
    db.add_index(Index::new(global_index.clone()).with_range_scan(
        Token::new(TOKEN_MIN),
        common::single_row_range_scan([CqlValue::Int(1), CqlValue::Int(1)]),
    ))
    .unwrap();
    wait_for_serving(&client, &global_index).await;

    let filter = PostIndexAnnFilter {
        restrictions: vec![PostIndexAnnRestriction::Eq {
            lhs: "pk".into(),
            rhs: 1.into(),
        }],
        allow_filtering: false,
    };

    let response = assert_ann_served_by(
        &client,
        &local_index,
        post_ann_with_filter(&client, &global_index, filter),
    )
    .await;
    assert_eq!(response.status(), StatusCode::OK);
}

#[rstest]
#[timeout(Duration::from_secs(10))]
#[tokio::test]
#[cfg_attr(not(feature = "slow-test-hooks"), ignore = "requires slow-test-hooks")]
async fn ann_routes_to_global_index_without_pk_restrictions() {
    crate::enable_tracing();
    let (client, db, _keep) = setup().await;

    add_table(
        &db,
        ["pk".into(), "ck".into()],
        1,
        [
            ("pk".into(), NativeType::Int),
            ("ck".into(), NativeType::Int),
        ],
        ["embedding".into()],
    );

    let local_index = make_vs_index(
        "local_idx",
        &["pk", "ck"],
        1,
        "embedding",
        DbIndexPartitioning::Local(NonemptyArc::new(["pk"]).unwrap()),
        &[],
        ordered_timeuuid(1),
    );
    db.add_index(Index::new(local_index.clone()).with_range_scan(
        Token::new(TOKEN_MIN),
        common::single_row_range_scan([CqlValue::Int(1), CqlValue::Int(1)]),
    ))
    .unwrap();
    wait_for_serving(&client, &local_index).await;

    let global_index = make_vs_index(
        "global_idx",
        &["pk", "ck"],
        1,
        "embedding",
        DbIndexPartitioning::Global,
        &[],
        ordered_timeuuid(2),
    );
    db.add_index(Index::new(global_index.clone()).with_range_scan(
        Token::new(TOKEN_MIN),
        common::single_row_range_scan([CqlValue::Int(1), CqlValue::Int(1)]),
    ))
    .unwrap();
    wait_for_serving(&client, &global_index).await;

    let response =
        assert_ann_served_by(&client, &global_index, post_ann(&client, &local_index)).await;
    assert_eq!(response.status(), StatusCode::OK);
}

const TEXT_LIMIT: usize = 5;

fn add_text_table(db: &db_basic::DbBasic) {
    add_table(
        db,
        ["pk".into(), "ck".into()],
        1,
        [
            ("pk".into(), NativeType::Int),
            ("ck".into(), NativeType::Int),
            ("content".into(), NativeType::Text),
        ],
        [],
    );
}

async fn add_text_index(
    client: &HttpClient,
    db: &db_basic::DbBasic,
    name: &str,
    partitioning: DbIndexPartitioning,
    version: u32,
    kind: IndexKind,
) -> IndexMetadata {
    let index = make_index_with_kind(
        name,
        &["pk", "ck"],
        1,
        "content",
        partitioning,
        &[],
        ordered_timeuuid(version),
        kind,
    );
    db.add_index(Index::new(index.clone()).with_range_scan(
        Token::new(TOKEN_MIN),
        db_basic::range_scan_fn_documents([(
            [CqlValue::Int(1), CqlValue::Int(1)],
            Some("hello world".to_string()),
            10,
        )]),
    ))
    .unwrap();
    wait_for_serving(client, &index).await;
    index
}

fn fts_kind() -> IndexKind {
    IndexKind::Fts(IndexOptionsFts::default())
}

fn pattern_kind() -> IndexKind {
    IndexKind::Pattern(IndexOptionsPattern::default())
}

fn local_by_pk() -> DbIndexPartitioning {
    DbIndexPartitioning::Local(NonemptyArc::new(["pk"]).unwrap())
}

fn eq(column: &str, value: i32) -> PostIndexAnnRestriction {
    PostIndexAnnRestriction::Eq {
        lhs: column.into(),
        rhs: value.into(),
    }
}

fn filter(restrictions: Vec<PostIndexAnnRestriction>) -> Option<PostIndexAnnFilter> {
    Some(PostIndexAnnFilter {
        restrictions,
        allow_filtering: false,
    })
}

async fn post_bm25(
    client: &HttpClient,
    index: &IndexMetadata,
    filter: Option<PostIndexAnnFilter>,
    routing: bool,
) -> reqwest::Response {
    client
        .post_bm25_data(
            &index.keyspace_name.as_ref().into(),
            &index.index_name.as_ref().into(),
            &PostIndexBm25Request {
                query: "hello".to_string(),
                filter,
                limit: NonZeroUsize::new(TEXT_LIMIT).unwrap().into(),
                routing,
            },
        )
        .await
}

async fn post_like(
    client: &HttpClient,
    index: &IndexMetadata,
    filter: Option<PostIndexAnnFilter>,
    routing: bool,
) -> reqwest::Response {
    client
        .post_like_data(
            &index.keyspace_name.as_ref().into(),
            &index.index_name.as_ref().into(),
            &PostIndexLikeRequest {
                pattern: "hello%".to_string(),
                filter,
                limit: NonZeroUsize::new(TEXT_LIMIT).unwrap().into(),
                routing,
            },
        )
        .await
}

/// The body ScyllaDB sends for a query without restrictions: no "filter", no "routing".
async fn post_bare_bm25(client: &HttpClient, index: &IndexMetadata) -> reqwest::Response {
    let body = serde_json::json!({"query": "hello", "limit": TEXT_LIMIT});
    client
        .post_bm25_data(
            &index.keyspace_name.as_ref().into(),
            &index.index_name.as_ref().into(),
            &body,
        )
        .await
}

/// The body ScyllaDB sends for a query without restrictions: no "filter", no "routing".
async fn post_bare_like(client: &HttpClient, index: &IndexMetadata) -> reqwest::Response {
    let body = serde_json::json!({"pattern": "hello%", "limit": TEXT_LIMIT});
    client
        .post_like_data(
            &index.keyspace_name.as_ref().into(),
            &index.index_name.as_ref().into(),
            &body,
        )
        .await
}

async fn setup_oldest_and_replacement_text(
    kind: IndexKind,
) -> (HttpClient, impl Sized, IndexMetadata, IndexMetadata) {
    let (client, db, keep) = setup().await;
    add_text_table(&db);
    let oldest = add_text_index(
        &client,
        &db,
        "oldest",
        DbIndexPartitioning::Global,
        1,
        kind.clone(),
    )
    .await;
    let replacement = add_text_index(
        &client,
        &db,
        "replacement",
        DbIndexPartitioning::Global,
        2,
        kind,
    )
    .await;
    (client, (db, keep), oldest, replacement)
}

/// The global index is the newer one.
async fn setup_global_and_local_fts() -> (HttpClient, impl Sized, IndexMetadata, IndexMetadata) {
    let (client, db, keep) = setup().await;
    add_text_table(&db);
    let local = add_text_index(&client, &db, "local", local_by_pk(), 1, fts_kind()).await;
    let global = add_text_index(
        &client,
        &db,
        "global",
        DbIndexPartitioning::Global,
        2,
        fts_kind(),
    )
    .await;
    (client, (db, keep), global, local)
}

#[rstest]
#[timeout(Duration::from_secs(10))]
#[tokio::test]
#[cfg_attr(not(feature = "slow-test-hooks"), ignore = "requires slow-test-hooks")]
async fn bm25_routes_to_newest_serving_index() {
    crate::enable_tracing();
    let (client, _keep, oldest, replacement) = setup_oldest_and_replacement_text(fts_kind()).await;

    let response = assert_served_by(
        &client,
        "bm25",
        &replacement,
        post_bare_bm25(&client, &oldest),
    )
    .await;
    assert_eq!(response.status(), StatusCode::OK);
}

#[rstest]
#[timeout(Duration::from_secs(10))]
#[tokio::test]
#[cfg_attr(not(feature = "slow-test-hooks"), ignore = "requires slow-test-hooks")]
async fn bm25_with_routing_disabled_is_not_rerouted() {
    crate::enable_tracing();
    let (client, _keep, oldest, _replacement) = setup_oldest_and_replacement_text(fts_kind()).await;

    let response = assert_served_by(
        &client,
        "bm25",
        &oldest,
        post_bm25(&client, &oldest, None, false),
    )
    .await;
    assert_eq!(response.status(), StatusCode::OK);
}

#[rstest]
#[timeout(Duration::from_secs(10))]
#[tokio::test]
#[cfg_attr(not(feature = "slow-test-hooks"), ignore = "requires slow-test-hooks")]
async fn bm25_is_not_routed_to_newer_pattern_index_on_same_column() {
    crate::enable_tracing();
    let (client, db, _keep) = setup().await;
    add_text_table(&db);
    let fts = add_text_index(
        &client,
        &db,
        "fts",
        DbIndexPartitioning::Global,
        1,
        fts_kind(),
    )
    .await;
    add_text_index(
        &client,
        &db,
        "pattern",
        DbIndexPartitioning::Global,
        2,
        pattern_kind(),
    )
    .await;

    let response =
        assert_served_by(&client, "bm25", &fts, post_bm25(&client, &fts, None, true)).await;
    assert_eq!(response.status(), StatusCode::OK);
}

#[rstest]
#[timeout(Duration::from_secs(10))]
#[tokio::test]
#[cfg_attr(not(feature = "slow-test-hooks"), ignore = "requires slow-test-hooks")]
async fn bm25_without_restrictions_routes_to_global_index() {
    crate::enable_tracing();
    let (client, _keep, global, local) = setup_global_and_local_fts().await;

    let response = assert_served_by(
        &client,
        "bm25",
        &global,
        post_bm25(&client, &local, None, true),
    )
    .await;
    assert_eq!(response.status(), StatusCode::OK);
}

/// ScyllaDB sends a filter without restrictions for a query that only allows filtering.
#[rstest]
#[timeout(Duration::from_secs(10))]
#[tokio::test]
#[cfg_attr(not(feature = "slow-test-hooks"), ignore = "requires slow-test-hooks")]
async fn bm25_with_empty_filter_routes_to_global_index() {
    crate::enable_tracing();
    let (client, _keep, global, local) = setup_global_and_local_fts().await;

    let empty_filter = Some(PostIndexAnnFilter {
        restrictions: vec![],
        allow_filtering: true,
    });
    let response = assert_served_by(
        &client,
        "bm25",
        &global,
        post_bm25(&client, &local, empty_filter, true),
    )
    .await;
    assert_eq!(response.status(), StatusCode::OK);
}

/// Only the routing is checked: a local full-text index cannot be searched yet.
#[rstest]
#[timeout(Duration::from_secs(10))]
#[tokio::test]
#[cfg_attr(not(feature = "slow-test-hooks"), ignore = "requires slow-test-hooks")]
async fn bm25_with_partition_key_routes_to_local_index() {
    crate::enable_tracing();
    let (client, _keep, global, local) = setup_global_and_local_fts().await;

    assert_served_by(
        &client,
        "bm25",
        &local,
        post_bm25(&client, &global, filter(vec![eq("pk", 1)]), true),
    )
    .await;
}

#[rstest]
#[case::range_on_partition_key(vec![PostIndexAnnRestriction::Gt { lhs: "pk".into(), rhs: 0.into() }], false)]
#[case::in_on_partition_key(vec![PostIndexAnnRestriction::In { lhs: "pk".into(), rhs: vec![1.into()] }], false)]
#[case::tuple_on_partition_key(vec![PostIndexAnnRestriction::EqTuple { lhs: vec!["pk".into()], rhs: vec![1.into()] }], false)]
#[case::other_column_only(vec![eq("ck", 1)], false)]
#[case::partition_key_and_other_column(vec![eq("pk", 1), eq("ck", 1)], false)]
#[case::allow_filtering(vec![eq("pk", 1), eq("ck", 1)], true)]
#[timeout(Duration::from_secs(10))]
#[tokio::test]
async fn bm25_with_restrictions_no_index_serves_is_rejected(
    #[case] restrictions: Vec<PostIndexAnnRestriction>,
    #[case] allow_filtering: bool,
) {
    crate::enable_tracing();
    let (client, _keep, global, _local) = setup_global_and_local_fts().await;

    let filter = Some(PostIndexAnnFilter {
        restrictions,
        allow_filtering,
    });
    let response = post_bm25(&client, &global, filter, true).await;
    assert_eq!(response.status(), StatusCode::BAD_REQUEST);
}

#[rstest]
#[timeout(Duration::from_secs(10))]
#[tokio::test]
async fn bm25_with_routing_disabled_is_rejected_by_index_not_serving_restrictions() {
    crate::enable_tracing();
    let (client, _keep, global, local) = setup_global_and_local_fts().await;

    let response = post_bm25(&client, &global, filter(vec![eq("pk", 1)]), false).await;
    assert_eq!(response.status(), StatusCode::BAD_REQUEST);

    let response = post_bm25(&client, &local, None, false).await;
    assert_eq!(response.status(), StatusCode::BAD_REQUEST);
}

#[rstest]
#[timeout(Duration::from_secs(10))]
#[tokio::test]
#[cfg_attr(not(feature = "slow-test-hooks"), ignore = "requires slow-test-hooks")]
async fn like_routes_to_newest_serving_index() {
    crate::enable_tracing();
    let (client, _keep, oldest, replacement) =
        setup_oldest_and_replacement_text(pattern_kind()).await;

    let response = assert_served_by(
        &client,
        "like",
        &replacement,
        post_bare_like(&client, &oldest),
    )
    .await;
    assert_eq!(response.status(), StatusCode::OK);
}

#[rstest]
#[timeout(Duration::from_secs(10))]
#[tokio::test]
#[cfg_attr(not(feature = "slow-test-hooks"), ignore = "requires slow-test-hooks")]
async fn like_with_routing_disabled_is_not_rerouted() {
    crate::enable_tracing();
    let (client, _keep, oldest, _replacement) =
        setup_oldest_and_replacement_text(pattern_kind()).await;

    let response = assert_served_by(
        &client,
        "like",
        &oldest,
        post_like(&client, &oldest, None, false),
    )
    .await;
    assert_eq!(response.status(), StatusCode::OK);
}

#[rstest]
#[timeout(Duration::from_secs(10))]
#[tokio::test]
#[cfg_attr(not(feature = "slow-test-hooks"), ignore = "requires slow-test-hooks")]
async fn like_is_not_routed_to_newer_fts_index_on_same_column() {
    crate::enable_tracing();
    let (client, db, _keep) = setup().await;
    add_text_table(&db);
    let pattern = add_text_index(
        &client,
        &db,
        "pattern",
        DbIndexPartitioning::Global,
        1,
        pattern_kind(),
    )
    .await;
    add_text_index(
        &client,
        &db,
        "fts",
        DbIndexPartitioning::Global,
        2,
        fts_kind(),
    )
    .await;

    let response = assert_served_by(
        &client,
        "like",
        &pattern,
        post_like(&client, &pattern, None, true),
    )
    .await;
    assert_eq!(response.status(), StatusCode::OK);
}

#[rstest]
#[case::partition_key(vec![eq("pk", 1)], false)]
#[case::range(vec![PostIndexAnnRestriction::Gt { lhs: "ck".into(), rhs: 0.into() }], false)]
#[case::allow_filtering(vec![eq("ck", 1)], true)]
#[timeout(Duration::from_secs(10))]
#[tokio::test]
async fn like_with_restrictions_is_rejected(
    #[case] restrictions: Vec<PostIndexAnnRestriction>,
    #[case] allow_filtering: bool,
) {
    crate::enable_tracing();
    let (client, _keep, oldest, _replacement) =
        setup_oldest_and_replacement_text(pattern_kind()).await;

    let filter = Some(PostIndexAnnFilter {
        restrictions,
        allow_filtering,
    });
    let response = post_like(&client, &oldest, filter, true).await;
    assert_eq!(response.status(), StatusCode::BAD_REQUEST);
}
