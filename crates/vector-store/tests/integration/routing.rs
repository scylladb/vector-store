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
    filter: impl Into<Option<PostIndexAnnFilter>>,
) -> reqwest::Response {
    let keyspace_name = index.keyspace_name.as_ref().into();
    let index_name = index.index_name.as_ref().into();
    client
        .post_ann(
            &keyspace_name,
            &index_name,
            vec![0.0_f32, 0.0, 0.0].into(),
            filter.into(),
            NonZeroUsize::new(ANN_LIMIT).unwrap().into(),
        )
        .await
}

fn filter(
    restrictions: Vec<PostIndexAnnRestriction>,
    allow_filtering: bool,
) -> Option<PostIndexAnnFilter> {
    Some(PostIndexAnnFilter {
        restrictions,
        allow_filtering,
    })
}

async fn assert_ann_served_by(
    client: &HttpClient,
    expected: &IndexMetadata,
    request: impl std::future::Future<Output = reqwest::Response>,
) -> reqwest::Response {
    client
        .internals_clear_counters()
        .await
        .expect("internals counters must be cleared");
    let counter_name = format!(
        "ann-served-request--{}--{}",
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
        "expected ANN request to be served by {}",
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
#[case::no_restrictions(None)]
#[case::in_on_partition_key(filter(vec![PostIndexAnnRestriction::In { lhs: "pk".into(), rhs: vec![1.into()] }], true))]
#[case::tuple_on_partition_key(filter(vec![PostIndexAnnRestriction::EqTuple { lhs: vec!["pk".into()], rhs: vec![1.into()] }], true))]
#[timeout(Duration::from_secs(10))]
#[tokio::test]
#[cfg_attr(not(feature = "slow-test-hooks"), ignore = "requires slow-test-hooks")]
async fn ann_routes_to_global_index_without_eq_on_partition_key(
    #[case] filter: Option<PostIndexAnnFilter>,
) {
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

    let response = assert_ann_served_by(
        &client,
        &global_index,
        post_ann_with_filter(&client, &local_index, filter),
    )
    .await;
    assert_eq!(response.status(), StatusCode::OK);
}

const TEXT_LIMIT: usize = 5;

/// A kind of text index, together with the query it answers.
#[derive(Clone, Copy, Debug)]
enum TextSearch {
    Bm25,
    Like,
}

impl TextSearch {
    fn kind(self) -> IndexKind {
        match self {
            Self::Bm25 => IndexKind::Fts(IndexOptionsFts::default()),
            Self::Like => IndexKind::Pattern(IndexOptionsPattern::default()),
        }
    }

    /// Sends the query naming `index`. A `routing` of `None` is left out of the body,
    /// as ScyllaDB does.
    async fn post(
        self,
        client: &HttpClient,
        index: &TextIndex,
        filter: Option<PostIndexAnnFilter>,
        routing: Option<bool>,
    ) -> reqwest::Response {
        let keyspace = index.metadata.keyspace_name.as_ref().into();
        let name = index.metadata.index_name.as_ref().into();
        let mut body = match self {
            Self::Bm25 => serde_json::json!({"query": "hello", "limit": TEXT_LIMIT}),
            Self::Like => serde_json::json!({"pattern": "hello%", "limit": TEXT_LIMIT}),
        };
        if let Some(filter) = filter {
            body["filter"] = serde_json::to_value(filter).unwrap();
        }
        if let Some(routing) = routing {
            body["routing"] = routing.into();
        }
        match self {
            Self::Bm25 => client.post_bm25_data(&keyspace, &name, &body).await,
            Self::Like => client.post_like_data(&keyspace, &name, &body).await,
        }
    }
}

/// A text index and the partition key of the only document it holds. Every index
/// holds a document of its own, so a response tells which index answered.
struct TextIndex {
    metadata: IndexMetadata,
    document_pk: i32,
}

async fn add_text_index(
    client: &HttpClient,
    db: &db_basic::DbBasic,
    name: &str,
    partitioning: DbIndexPartitioning,
    version: u32,
    kind: IndexKind,
) -> TextIndex {
    let document_pk = version as i32;
    let metadata = make_index_with_kind(
        name,
        &["pk", "ck"],
        1,
        "content",
        partitioning,
        &[],
        ordered_timeuuid(version),
        kind,
    );
    db.add_index(Index::new(metadata.clone()).with_range_scan(
        Token::new(TOKEN_MIN),
        db_basic::range_scan_fn_documents([(
            [CqlValue::Int(document_pk), CqlValue::Int(1)],
            Some("hello world".to_string()),
            10,
        )]),
    ))
    .unwrap();
    wait_for_serving(client, &metadata).await;
    TextIndex {
        metadata,
        document_pk,
    }
}

/// Sets up a table with two indexes on its text column, the second one newer.
async fn setup_text_indexes(
    first: (&str, DbIndexPartitioning, IndexKind),
    second: (&str, DbIndexPartitioning, IndexKind),
) -> (HttpClient, impl Sized, TextIndex, TextIndex) {
    let (client, db, keep) = setup().await;
    add_table(
        &db,
        ["pk".into(), "ck".into()],
        1,
        [
            ("pk".into(), NativeType::Int),
            ("ck".into(), NativeType::Int),
            ("content".into(), NativeType::Text),
        ],
        [],
    );
    let first = add_text_index(&client, &db, first.0, first.1, 1, first.2).await;
    let second = add_text_index(&client, &db, second.0, second.1, 2, second.2).await;
    (client, (db, keep), first, second)
}

async fn setup_oldest_and_replacement_text(
    search: TextSearch,
) -> (HttpClient, impl Sized, TextIndex, TextIndex) {
    setup_text_indexes(
        ("oldest", DbIndexPartitioning::Global, search.kind()),
        ("replacement", DbIndexPartitioning::Global, search.kind()),
    )
    .await
}

/// The global index is the newer one.
async fn setup_local_and_global_text(
    search: TextSearch,
) -> (HttpClient, impl Sized, TextIndex, TextIndex) {
    let local = DbIndexPartitioning::Local(NonemptyArc::new(["pk"]).unwrap());
    setup_text_indexes(
        ("local", local, search.kind()),
        ("global", DbIndexPartitioning::Global, search.kind()),
    )
    .await
}

async fn assert_answered_by(response: reqwest::Response, expected: &TextIndex) {
    assert_eq!(response.status(), StatusCode::OK);
    let body: serde_json::Value = response.json().await.unwrap();
    assert_eq!(
        body["primary_keys"]["pk"],
        serde_json::json!([expected.document_pk]),
        "expected the request to be answered by {}",
        expected.metadata.index_name,
    );
}

fn eq(column: &str, value: i32) -> PostIndexAnnRestriction {
    PostIndexAnnRestriction::Eq {
        lhs: column.into(),
        rhs: value.into(),
    }
}

#[rstest]
#[timeout(Duration::from_secs(10))]
#[tokio::test]
async fn text_query_routes_to_newest_serving_index(
    #[values(TextSearch::Bm25, TextSearch::Like)] search: TextSearch,
) {
    crate::enable_tracing();
    let (client, _keep, oldest, replacement) = setup_oldest_and_replacement_text(search).await;

    let response = search.post(&client, &oldest, None, None).await;
    assert_answered_by(response, &replacement).await;
}

#[rstest]
#[timeout(Duration::from_secs(10))]
#[tokio::test]
async fn text_query_with_routing_disabled_is_not_rerouted(
    #[values(TextSearch::Bm25, TextSearch::Like)] search: TextSearch,
) {
    crate::enable_tracing();
    let (client, _keep, oldest, _replacement) = setup_oldest_and_replacement_text(search).await;

    let response = search.post(&client, &oldest, None, Some(false)).await;
    assert_answered_by(response, &oldest).await;
}

#[rstest]
#[case::bm25(TextSearch::Bm25, IndexKind::Pattern(IndexOptionsPattern::default()))]
#[case::like(TextSearch::Like, IndexKind::Fts(IndexOptionsFts::default()))]
#[timeout(Duration::from_secs(10))]
#[tokio::test]
async fn text_query_is_not_routed_to_newer_index_of_other_kind_on_same_column(
    #[case] search: TextSearch,
    #[case] other: IndexKind,
) {
    crate::enable_tracing();
    let (client, _keep, requested, _other) = setup_text_indexes(
        ("requested", DbIndexPartitioning::Global, search.kind()),
        ("other", DbIndexPartitioning::Global, other),
    )
    .await;

    let response = search.post(&client, &requested, None, None).await;
    assert_answered_by(response, &requested).await;
}

/// ScyllaDB sends a filter without restrictions for a query that only allows filtering.
#[rstest]
#[case::no_filter(None)]
#[case::empty_filter(filter(vec![], true))]
#[timeout(Duration::from_secs(10))]
#[tokio::test]
async fn text_query_without_restrictions_routes_to_global_index(
    #[values(TextSearch::Bm25, TextSearch::Like)] search: TextSearch,
    #[case] filter: Option<PostIndexAnnFilter>,
) {
    crate::enable_tracing();
    let (client, _keep, local, global) = setup_local_and_global_text(search).await;

    let response = search.post(&client, &local, filter, None).await;
    assert_answered_by(response, &global).await;
}

/// A local text index cannot be searched yet, so the error tells
/// which index the query was routed to.
#[rstest]
#[timeout(Duration::from_secs(10))]
#[tokio::test]
async fn text_query_with_partition_key_routes_to_local_index(
    #[values(TextSearch::Bm25, TextSearch::Like)] search: TextSearch,
) {
    crate::enable_tracing();
    let (client, _keep, local, global) = setup_local_and_global_text(search).await;

    let response = search
        .post(&client, &global, filter(vec![eq("pk", 1)], false), None)
        .await;
    assert_eq!(response.status(), StatusCode::INTERNAL_SERVER_ERROR);
    let message = response.text().await.unwrap();
    assert!(
        message.contains(local.metadata.index_name.as_ref()),
        "expected the request to be routed to the local index: {message}"
    );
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
async fn text_query_with_restrictions_no_index_serves_is_rejected(
    #[values(TextSearch::Bm25, TextSearch::Like)] search: TextSearch,
    #[case] restrictions: Vec<PostIndexAnnRestriction>,
    #[case] allow_filtering: bool,
) {
    crate::enable_tracing();
    let (client, _keep, _local, global) = setup_local_and_global_text(search).await;

    let filter = filter(restrictions, allow_filtering);
    let response = search.post(&client, &global, filter, None).await;
    assert_eq!(response.status(), StatusCode::BAD_REQUEST);
}

#[rstest]
#[timeout(Duration::from_secs(10))]
#[tokio::test]
async fn text_query_with_routing_disabled_is_rejected_by_index_not_serving_restrictions(
    #[values(TextSearch::Bm25, TextSearch::Like)] search: TextSearch,
) {
    crate::enable_tracing();
    let (client, _keep, local, global) = setup_local_and_global_text(search).await;

    let response = search
        .post(
            &client,
            &global,
            filter(vec![eq("pk", 1)], false),
            Some(false),
        )
        .await;
    assert_eq!(response.status(), StatusCode::BAD_REQUEST);

    let response = search.post(&client, &local, None, Some(false)).await;
    assert_eq!(response.status(), StatusCode::BAD_REQUEST);
}
