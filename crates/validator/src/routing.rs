/*
 * Copyright 2026-present ScyllaDB
 * SPDX-License-Identifier: LicenseRef-ScyllaDB-Source-Available-1.1
 */

use crate::TestActors;
use crate::common::*;
use e2etest_scylla_proxy_cluster::ScyllaProxyClusterExt;
use httpapi::IndexInfo;
use httpapi::IndexStatus;
use httpapi::PostIndexAnnRequest;
use httpapi::PostIndexBm25Request;
use httpapi::PostIndexLikeRequest;
use httpclient::HttpClient;
use scylla::client::session::Session;
use scylla_proxy::Condition;
use scylla_proxy::Reaction;
use scylla_proxy::RequestReaction;
use scylla_proxy::RequestRule;
use std::num::NonZeroUsize;
use std::sync::Arc;
use std::time::Duration;
use tracing::info;

const ANN_LIMIT: usize = 5;
const TEXT_LIMIT: usize = 5;
const TEXT_TERM: &str = "fox";
const COLUMN: &str = "target";
const OTHER_COLUMN: &str = "target2";
const FRAME_DELAY: Duration = Duration::from_millis(500);

struct Fixture {
    actors: Arc<TestActors>,
}

impl e2etest::Fixture for Fixture {
    async fn setup(setup: &mut impl e2etest::Setup) -> Option<Self> {
        let actors = setup.setup::<TestActors>().await?;
        init_with_proxy_single_vs(&actors).await;
        Some(Self { actors })
    }

    async fn teardown(self) {
        cleanup(&self.actors).await;
    }
}

async fn wait_for_bootstrapping(client: &HttpClient, index: &IndexInfo) {
    wait_for_value(
        || async {
            match client.index_status(&index.keyspace, &index.index).await {
                Ok(status) if status.status == IndexStatus::Bootstrapping => Some(status),
                _ => None,
            }
        },
        format!(
            "index '{}' must stay bootstrapping at {}",
            index.index,
            client.url()
        ),
        Duration::from_secs(60),
    )
    .await;
}

/// A kind of index, together with the query it answers.
#[derive(Clone, Copy)]
enum Search {
    Ann,
    Bm25,
    Like,
}

impl Search {
    fn column_type(self) -> &'static str {
        match self {
            Self::Ann => "VECTOR<FLOAT, 3>",
            Self::Bm25 | Self::Like => "TEXT",
        }
    }

    fn value(self) -> &'static str {
        match self {
            Self::Ann => "[1.0, 2.0, 3.0]",
            Self::Bm25 | Self::Like => "'the quick brown fox'",
        }
    }

    fn index_type(self) -> &'static str {
        match self {
            Self::Ann => "vector_index",
            Self::Bm25 => "fulltext_index",
            Self::Like => "pattern_index",
        }
    }

    fn select(self, table: &TableName, column: &str) -> String {
        match self {
            Self::Ann => format!(
                "SELECT pk FROM {table} ORDER BY {column} ANN OF [1.0, 2.0, 3.0] LIMIT {ANN_LIMIT}"
            ),
            Self::Bm25 => format!(
                "SELECT pk FROM {table} WHERE BM25({column}, '{TEXT_TERM}') > 0 \
                 ORDER BY BM25({column}, '{TEXT_TERM}') LIMIT {TEXT_LIMIT}"
            ),
            Self::Like => format!(
                "SELECT pk FROM {table} WHERE {column} LIKE '%{TEXT_TERM}%' LIMIT {TEXT_LIMIT}"
            ),
        }
    }

    /// Sends the query straight to Vector Store, naming `index`, and returns the status code.
    async fn post(self, client: &HttpClient, index: &IndexInfo, routing: bool) -> u16 {
        let response = match self {
            Self::Ann => {
                let request = PostIndexAnnRequest {
                    vector: vec![1.0, 2.0, 3.0].into(),
                    filter: None,
                    limit: NonZeroUsize::new(ANN_LIMIT).unwrap().into(),
                    routing,
                    return_columns: Vec::new(),
                };
                client
                    .post_ann_data(&index.keyspace, &index.index, &request)
                    .await
            }
            Self::Bm25 => {
                let request = PostIndexBm25Request {
                    query: TEXT_TERM.to_string(),
                    filter: None,
                    limit: NonZeroUsize::new(TEXT_LIMIT).unwrap().into(),
                    routing,
                };
                client
                    .post_bm25_data(&index.keyspace, &index.index, &request)
                    .await
            }
            Self::Like => {
                let request = PostIndexLikeRequest {
                    pattern: format!("%{TEXT_TERM}%"),
                    filter: None,
                    limit: NonZeroUsize::new(TEXT_LIMIT).unwrap().into(),
                    routing,
                };
                client
                    .post_like_data(&index.keyspace, &index.index, &request)
                    .await
            }
        };
        response.status().as_u16()
    }
}

/// A table with one row, matched by a query of `search` on either of its two target columns.
async fn create_search_table(session: &Session, search: Search) -> TableName {
    let column_type = search.column_type();
    let value = search.value();
    let table = create_table(
        session,
        &format!("pk INT PRIMARY KEY, {COLUMN} {column_type}, {OTHER_COLUMN} {column_type}"),
        None,
    )
    .await;
    session
        .query_unpaged(
            format!(
                "INSERT INTO {table} (pk, {COLUMN}, {OTHER_COLUMN}) VALUES (0, {value}, {value})"
            ),
            (),
        )
        .await
        .expect("failed to insert test row");
    table
}

async fn create_search_index(
    session: &Session,
    clients: &[HttpClient],
    table: &TableName,
    column: &str,
    search: Search,
) -> IndexInfo {
    create_index(
        CreateIndexQuery::new(session, clients, table, column).index_type(search.index_type()),
    )
    .await
}

async fn query_pks(session: &Session, table: &TableName, column: &str, search: Search) -> Vec<i32> {
    get_query_rows::<(i32,)>(search.select(table, column), (), session)
        .await
        .into_iter()
        .map(|(pk,)| pk)
        .collect()
}

async fn delay_db_requests(actors: &TestActors) {
    actors
        .db_proxy
        .change_request_rules(Some(vec![RequestRule(
            Condition::True,
            RequestReaction::delay(FRAME_DELAY),
        )]))
        .await;
}

async fn query_routes_to_serving_index_while_replacement_is_bootstrapping(
    fixture: &Fixture,
    search: Search,
) {
    let actors = &fixture.actors;

    let (session, clients) = prepare_connection_single_vs_no_tls(actors).await;
    let client = clients.first().expect("expected a single HTTP client");

    let keyspace = create_keyspace(&session).await;
    let table = create_search_table(&session, search).await;

    let oldest = create_search_index(&session, &clients, &table, COLUMN, search).await;
    let oldest_status = wait_for_index(client, &oldest).await;
    assert_eq!(oldest_status.count, 1);

    delay_db_requests(actors).await;

    let replacement = create_search_index(&session, &clients, &table, COLUMN, search).await;
    wait_for_bootstrapping(client, &replacement).await;

    // ScyllaDB may name either index, so the bootstrapping one is also named directly.
    assert_eq!(search.post(client, &replacement, false).await, 503);
    assert_eq!(search.post(client, &replacement, true).await, 200);

    assert_eq!(query_pks(&session, &table, COLUMN, search).await, vec![0]);

    actors.db_proxy.turn_off_rules().await;
    let replacement_status = wait_for_index(client, &replacement).await;
    assert_eq!(replacement_status.count, 1);

    session
        .query_unpaged(format!("DROP INDEX {}", oldest.index), ())
        .await
        .expect("failed to drop oldest index");

    wait_for_no_index(client, &oldest).await;

    assert_eq!(query_pks(&session, &table, COLUMN, search).await, vec![0]);

    session
        .query_unpaged(format!("DROP KEYSPACE {keyspace}"), ())
        .await
        .expect("failed to drop keyspace");
}

async fn query_does_not_route_between_columns_while_requested_index_is_bootstrapping(
    fixture: &Fixture,
    search: Search,
) {
    let actors = &fixture.actors;

    let (session, clients) = prepare_connection_single_vs_no_tls(actors).await;
    let client = clients.first().expect("expected a single HTTP client");

    let keyspace = create_keyspace(&session).await;
    let table = create_search_table(&session, search).await;

    let source = create_search_index(&session, &clients, &table, COLUMN, search).await;
    let source_status = wait_for_index(client, &source).await;
    assert_eq!(source_status.count, 1);

    delay_db_requests(actors).await;

    let requested = create_search_index(&session, &clients, &table, OTHER_COLUMN, search).await;
    wait_for_bootstrapping(client, &requested).await;

    session
        .query_unpaged(search.select(&table, OTHER_COLUMN), ())
        .await
        .expect_err("query should fail when index is bootstrapping");

    actors.db_proxy.turn_off_rules().await;

    session
        .query_unpaged(format!("DROP KEYSPACE {keyspace}"), ())
        .await
        .expect("failed to drop keyspace");
}

/// Both kinds of index have to accept the same column type.
async fn query_does_not_route_to_other_kind_of_index_on_same_column(
    fixture: &Fixture,
    search: Search,
    other: Search,
) {
    let actors = &fixture.actors;

    let (session, clients) = prepare_connection_single_vs_no_tls(actors).await;
    let client = clients.first().expect("expected a single HTTP client");

    let keyspace = create_keyspace(&session).await;
    let table = create_search_table(&session, search).await;

    let serving = create_search_index(&session, &clients, &table, COLUMN, other).await;
    wait_for_index(client, &serving).await;

    delay_db_requests(actors).await;

    let requested = create_search_index(&session, &clients, &table, COLUMN, search).await;
    wait_for_bootstrapping(client, &requested).await;

    session
        .query_unpaged(search.select(&table, COLUMN), ())
        .await
        .expect_err("query should fail when index of its kind is bootstrapping");
    assert_eq!(search.post(client, &requested, true).await, 503);

    assert_eq!(query_pks(&session, &table, COLUMN, other).await, vec![0]);

    actors.db_proxy.turn_off_rules().await;

    session
        .query_unpaged(format!("DROP KEYSPACE {keyspace}"), ())
        .await
        .expect("failed to drop keyspace");
}

#[e2etest::test]
async fn ann_routes_to_serving_index_while_replacement_is_bootstrapping(fixture: Arc<Fixture>) {
    info!("started");

    query_routes_to_serving_index_while_replacement_is_bootstrapping(&fixture, Search::Ann).await;

    info!("finished");
}

#[e2etest::test]
async fn ann_does_not_route_between_columns_while_requested_index_is_bootstrapping(
    fixture: Arc<Fixture>,
) {
    info!("started");

    query_does_not_route_between_columns_while_requested_index_is_bootstrapping(
        &fixture,
        Search::Ann,
    )
    .await;

    info!("finished");
}

#[e2etest::test]
async fn bm25_routes_to_serving_index_while_replacement_is_bootstrapping(fixture: Arc<Fixture>) {
    info!("started");

    query_routes_to_serving_index_while_replacement_is_bootstrapping(&fixture, Search::Bm25).await;

    info!("finished");
}

#[e2etest::test]
async fn bm25_does_not_route_between_columns_while_requested_index_is_bootstrapping(
    fixture: Arc<Fixture>,
) {
    info!("started");

    query_does_not_route_between_columns_while_requested_index_is_bootstrapping(
        &fixture,
        Search::Bm25,
    )
    .await;

    info!("finished");
}

#[e2etest::test]
async fn like_routes_to_serving_index_while_replacement_is_bootstrapping(fixture: Arc<Fixture>) {
    info!("started");

    query_routes_to_serving_index_while_replacement_is_bootstrapping(&fixture, Search::Like).await;

    info!("finished");
}

#[e2etest::test]
async fn like_does_not_route_between_columns_while_requested_index_is_bootstrapping(
    fixture: Arc<Fixture>,
) {
    info!("started");

    query_does_not_route_between_columns_while_requested_index_is_bootstrapping(
        &fixture,
        Search::Like,
    )
    .await;

    info!("finished");
}

#[e2etest::test]
async fn bm25_does_not_route_to_pattern_index_on_same_column(fixture: Arc<Fixture>) {
    info!("started");

    query_does_not_route_to_other_kind_of_index_on_same_column(
        &fixture,
        Search::Bm25,
        Search::Like,
    )
    .await;

    info!("finished");
}

#[e2etest::test]
async fn like_does_not_route_to_fulltext_index_on_same_column(fixture: Arc<Fixture>) {
    info!("started");

    query_does_not_route_to_other_kind_of_index_on_same_column(
        &fixture,
        Search::Like,
        Search::Bm25,
    )
    .await;

    info!("finished");
}

#[e2etest::test]
async fn ann_returns_not_found_for_nonexistent_index(fixture: Arc<Fixture>) {
    info!("started");

    let actors = &fixture.actors;

    let (session, _clients) = prepare_connection_single_vs_no_tls(actors).await;

    let keyspace = create_keyspace(&session).await;
    let table = create_table(
        &session,
        "pk INT PRIMARY KEY, embedding VECTOR<FLOAT, 3>",
        None,
    )
    .await;

    session
        .query_unpaged(
            format!(
                "SELECT * FROM {table} ORDER BY embedding ANN OF [1.0, 2.0, 3.0] LIMIT {ANN_LIMIT}"
            ),
            (),
        )
        .await
        .expect_err("ANN query should fail when no index exists");

    session
        .query_unpaged(format!("DROP KEYSPACE {keyspace}"), ())
        .await
        .expect("failed to drop keyspace");

    info!("finished");
}

#[e2etest::test]
async fn ann_returns_unavailable_when_only_index_is_bootstrapping(fixture: Arc<Fixture>) {
    info!("started");

    let actors = &fixture.actors;

    let (session, clients) = prepare_connection_single_vs_no_tls(actors).await;
    let client = clients.first().expect("expected a single HTTP client");

    let keyspace = create_keyspace(&session).await;
    let table = create_table(
        &session,
        "pk INT PRIMARY KEY, embedding VECTOR<FLOAT, 3>",
        None,
    )
    .await;

    session
        .query_unpaged(
            format!("INSERT INTO {table} (pk, embedding) VALUES (0, [1.0, 2.0, 3.0])"),
            (),
        )
        .await
        .expect("failed to insert test embedding");

    actors
        .db_proxy
        .change_request_rules(Some(vec![RequestRule(
            Condition::True,
            RequestReaction::delay(FRAME_DELAY),
        )]))
        .await;

    let index = create_index(CreateIndexQuery::new(
        &session,
        &clients,
        &table,
        "embedding",
    ))
    .await;

    wait_for_bootstrapping(client, &index).await;

    session
        .query_unpaged(
            format!(
                "SELECT * FROM {table} ORDER BY embedding ANN OF [1.0, 2.0, 3.0] LIMIT {ANN_LIMIT}"
            ),
            (),
        )
        .await
        .expect_err("ANN query should fail when index is bootstrapping");

    actors.db_proxy.turn_off_rules().await;

    session
        .query_unpaged(format!("DROP KEYSPACE {keyspace}"), ())
        .await
        .expect("failed to drop keyspace");

    info!("finished");
}

#[e2etest::test]
async fn ann_returns_not_found_after_index_is_dropped(fixture: Arc<Fixture>) {
    info!("started");

    let actors = &fixture.actors;

    let (session, clients) = prepare_connection_single_vs_no_tls(actors).await;
    let client = clients.first().expect("expected a single HTTP client");

    let keyspace = create_keyspace(&session).await;
    let table = create_table(
        &session,
        "pk INT PRIMARY KEY, embedding VECTOR<FLOAT, 3>",
        None,
    )
    .await;

    session
        .query_unpaged(
            format!("INSERT INTO {table} (pk, embedding) VALUES (0, [1.0, 2.0, 3.0])"),
            (),
        )
        .await
        .expect("failed to insert test embedding");

    let index = create_index(CreateIndexQuery::new(
        &session,
        &clients,
        &table,
        "embedding",
    ))
    .await;
    let index_status = wait_for_index(client, &index).await;
    assert_eq!(index_status.count, 1);

    get_query_results(
        format!(
            "SELECT * FROM {table} ORDER BY embedding ANN OF [1.0, 2.0, 3.0] LIMIT {ANN_LIMIT}"
        ),
        &session,
    )
    .await;

    session
        .query_unpaged(format!("DROP INDEX {}", index.index), ())
        .await
        .expect("failed to drop index");

    wait_for_no_index(client, &index).await;

    session
        .query_unpaged(
            format!(
                "SELECT * FROM {table} ORDER BY embedding ANN OF [1.0, 2.0, 3.0] LIMIT {ANN_LIMIT}"
            ),
            (),
        )
        .await
        .expect_err("ANN query should fail after index is dropped");

    session
        .query_unpaged(format!("DROP KEYSPACE {keyspace}"), ())
        .await
        .expect("failed to drop keyspace");

    info!("finished");
}
