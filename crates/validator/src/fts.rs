/*
 * Copyright 2026-present ScyllaDB
 * SPDX-License-Identifier: LicenseRef-ScyllaDB-Source-Available-1.1
 */

use crate::TestActors;
use crate::common::*;
use async_backtrace::framed;
use httpapi::FulltextIndexOptions;
use httpapi::IndexInfo;
use httpapi::IndexOptions;
use httpapi::KeyspaceName;
use httpclient::HttpClient;
use scylla::client::session::Session;
use scylla::response::PagingState;
use scylla::response::query_result::QueryRowsResult;
use scylla::statement::Statement;
use std::collections::HashMap;
use std::sync::Arc;
use std::sync::RwLock;
use tracing::info;

e2etest::group!(name = fts, fixtures = (Cluster));

struct Cluster {
    actors: Arc<TestActors>,
}

impl e2etest::Fixture for Cluster {
    async fn setup(setup: &mut impl e2etest::Setup) -> Option<Self> {
        let actors = setup.setup::<TestActors>().await?;
        init(&actors).await;
        Some(Self { actors })
    }

    async fn teardown(self) {
        cleanup(&self.actors).await;
    }
}

struct Fixture<const ID: u64> {
    session: Arc<Session>,
    keyspace: KeyspaceName,
    table: TableName,
    clients: Vec<HttpClient>,
    index: RwLock<Option<Arc<IndexInfo>>>,
}

impl<const ID: u64> e2etest::Fixture for Fixture<ID> {
    async fn setup(setup: &mut impl e2etest::Setup) -> Option<Self> {
        let cluster = setup.setup::<Cluster>().await?;
        let (session, clients, keyspace, table) = Self::init_fts_table(&cluster.actors).await;
        Some(Self {
            session,
            keyspace,
            table,
            clients,
            index: RwLock::new(None),
        })
    }

    async fn teardown(self) {
        drop_fts_keyspace(&self.session, &self.keyspace).await;
    }
}

impl<const ID: u64> Fixture<ID> {
    #[framed]
    async fn insert_documents<S: Into<String>>(&self, docs: impl IntoIterator<Item = (i32, S)>) {
        let stmt = self
            .session
            .prepare(format!(
                "INSERT INTO {} (pk, content) VALUES (?, ?)",
                self.table
            ))
            .await
            .expect("failed to prepare insert statement");
        for (pk, content) in docs {
            self.session
                .execute_unpaged(&stmt, (pk, content.into()))
                .await
                .expect("failed to insert data");
        }
    }

    #[framed]
    async fn delete_document(&self, pk: i32) {
        self.session
            .query_unpaged(format!("DELETE FROM {} WHERE pk = ?", self.table), (pk,))
            .await
            .expect("failed to delete data");
    }

    async fn bm25_search_pks(&self, query: &str) -> Vec<i32> {
        let result = self.bm25_search(query).await;
        extract_pks(&result)
    }

    #[framed]
    async fn bm25_search(&self, query: &str) -> QueryRowsResult {
        self.bm25_search_impl(query, 100).await
    }

    async fn bm25_search_with_limit(&self, query: &str, limit: usize) -> QueryRowsResult {
        self.bm25_search_impl(query, limit).await
    }

    #[framed]
    async fn bm25_search_impl(&self, query: &str, cql_limit: usize) -> QueryRowsResult {
        let cql = self.bm25_select_query(query, cql_limit);
        get_opt_query_results(&cql, &self.session)
            .await
            .unwrap_or_else(|| panic!("BM25 query '{query}' failed to return results"))
    }

    #[framed]
    async fn create_fts_index(&self) {
        self.create_fts_index_on(&self.table).await;
    }

    #[framed]
    async fn create_fts_index_on(&self, table: &TableName) {
        let index = create_fts_index(&self.session, &self.clients, table).await;
        self.wait_for_index_on_all_nodes(index).await;
    }

    #[framed]
    async fn create_fts_index_with_options(&self, options: &[(&str, &str)]) {
        let index =
            create_fts_index_with_options(&self.session, &self.clients, &self.table, options).await;
        self.wait_for_index_on_all_nodes(index).await;
    }

    async fn wait_for_index_on_all_nodes(&self, index: IndexInfo) {
        wait_for_index_on_all_nodes(&self.clients, &index).await;
        *self.index.write().unwrap() = Some(Arc::new(index));
    }

    fn index(&self) -> Arc<IndexInfo> {
        Arc::clone(
            self.index
                .read()
                .unwrap()
                .as_ref()
                .expect("fts index has not been created yet, call create_fts_index() first"),
        )
    }

    #[framed]
    async fn drop_index(&self) {
        let index = self.index();
        self.session
            .query_unpaged(format!("DROP INDEX {}", index.index), ())
            .await
            .expect("failed to drop index");
        for client in &self.clients {
            wait_for_no_index(client, &index).await;
        }
    }

    fn bm25_select_query(&self, query: &str, limit: usize) -> String {
        bm25_ordered_query(&self.table, "pk", &format!("'{query}'"), limit)
    }

    fn highlight_select_query(&self, query: &str, limit: usize) -> String {
        bm25_ordered_query(
            &self.table,
            &format!("pk, BM25_HIGHLIGHT(content, '{query}') AS excerpt"),
            &format!("'{query}'"),
            limit,
        )
    }

    async fn highlight_search(&self, query: &str, limit: usize) -> Vec<(i32, String)> {
        get_query_rows(self.highlight_select_query(query, limit), (), &self.session).await
    }

    #[framed]
    async fn highlight_search_error(&self, query: &str) -> String {
        self.session
            .query_unpaged(self.highlight_select_query(query, 100), ())
            .await
            .expect_err(&format!("BM25_HIGHLIGHT() query '{query}' should fail"))
            .to_string()
    }

    #[framed]
    async fn highlight_excerpts(&self, query: &str) -> HashMap<i32, String> {
        let mut excerpts = HashMap::new();
        for (pk, excerpt) in self.highlight_search(query, 100).await {
            assert!(
                excerpts.insert(pk, excerpt).is_none(),
                "pk {pk} returned more than once for '{query}'"
            );
        }
        excerpts
    }

    #[framed]
    async fn init_fts_table(
        actors: &TestActors,
    ) -> (Arc<Session>, Vec<HttpClient>, KeyspaceName, TableName) {
        let (session, clients) = prepare_connection(actors).await;

        let keyspace = create_keyspace(&session).await;
        let table = create_table(&session, "pk INT PRIMARY KEY, content TEXT", None).await;

        (session, clients, keyspace, table)
    }
}

/// A query of `columns` of the rows of `table` matching `term`, in BM25 order.
/// `term` is as written in CQL, a quoted literal or a bind marker.
fn bm25_ordered_query(table: &TableName, columns: &str, term: &str, limit: usize) -> String {
    format!(
        "SELECT {columns} FROM {table} WHERE BM25(content, {term}) > 0 \
         ORDER BY BM25(content, {term}) LIMIT {limit}"
    )
}

/// The Vector Store keeps axum's default request body limit, and the coordinator ships
/// the text of every matched row in a single request, so the limit also caps how much
/// content one `BM25_HIGHLIGHT()` query can carry.
const REQUEST_BODY_LIMIT: usize = 2 * 1024 * 1024;

/// Content of `len` bytes, together with the term it is searched by.
fn content_of_len(len: usize) -> (&'static str, String) {
    const TERM: &str = "needle";
    const FILLER: &str = "haystack ";

    let mut content = format!("{TERM} ");
    while content.len() < len {
        content.push_str(FILLER);
    }
    content.truncate(len);
    (TERM, content)
}

/// Content whose text makes the coordinator's request body `overshoot` bytes past
/// the Vector Store's request body limit, together with the term it is searched by.
fn content_past_request_body_limit(overshoot: usize) -> (&'static str, String) {
    const ENVELOPE: &str = r#"{"query":"","documents":[""]}"#;

    let (term, mut content) = content_of_len(REQUEST_BODY_LIMIT + overshoot - ENVELOPE.len());
    content.truncate(content.len() - term.len());
    (term, content)
}

/// The excerpt's text without the marks around matched terms.
fn unmarked(excerpt: &str) -> String {
    excerpt.replace("<b>", "").replace("</b>", "")
}

async fn create_fts_index(
    session: &Session,
    clients: &[HttpClient],
    table: &TableName,
) -> IndexInfo {
    create_fts_index_with_options(session, clients, table, &[]).await
}

async fn create_fts_index_with_options(
    session: &Session,
    clients: &[HttpClient],
    table: &TableName,
    options: &[(&str, &str)],
) -> IndexInfo {
    create_index(
        CreateIndexQuery::new(session, clients, table, "content")
            .index_type("fulltext_index")
            .options(options.iter().copied()),
    )
    .await
}

#[framed]
async fn drop_fts_keyspace(session: &Session, keyspace: &KeyspaceName) {
    session
        .query_unpaged(format!("DROP KEYSPACE {keyspace}"), ())
        .await
        .expect("failed to drop a keyspace");
}

#[e2etest::test(group = fts)]
async fn fts_index_lifecycle(actors: Arc<TestActors>) {
    info!("started");

    let (session, clients) = prepare_connection(&actors).await;

    let keyspace = create_keyspace(&session).await;
    let table = create_table(&session, "pk INT PRIMARY KEY, content TEXT", None).await;

    info!("Creating fulltext index");
    let index = create_fts_index(&session, &clients, &table).await;

    info!("Verifying index is SERVING on all nodes");
    for client in &clients {
        wait_for_index(client, &index).await;
    }

    info!("Dropping fulltext index");
    session
        .query_unpaged(format!("DROP INDEX {}", index.index), ())
        .await
        .expect("failed to drop index");

    info!("Verifying index is removed on all nodes");
    for client in &clients {
        wait_for_no_index(client, &index).await;
    }

    drop_fts_keyspace(&session, &keyspace).await;

    info!("finished");
}

#[e2etest::test(group = fts)]
async fn bm25_search_returns_matching_docs(fixture: Arc<Fixture<{ unique_id!() }>>) {
    info!("started");

    fixture
        .insert_documents([
            (1, "the quick brown fox jumps over the lazy dog"),
            (2, "a slow turtle walks through the garden"),
            (3, "the fox runs across the meadow"),
        ])
        .await;
    fixture.create_fts_index().await;

    let pks = fixture.bm25_search_pks("fox").await;

    assert_eq!(pks.len(), 2, "expected exactly 2 results for 'fox'");
    assert!(pks.contains(&1), "expected pk 1 in results");
    assert!(pks.contains(&3), "expected pk 3 in results");

    info!("finished");
}

#[e2etest::test(group = fts)]
async fn bm25_boolean_and_query(fixture: Arc<Fixture<{ unique_id!() }>>) {
    info!("started");

    fixture
        .insert_documents([
            (1, "the quick brown fox jumps over the lazy dog"),
            (2, "a slow turtle walks through the garden"),
            (3, "the fox runs across the meadow"),
        ])
        .await;
    fixture.create_fts_index().await;

    let pks = fixture.bm25_search_pks("fox AND meadow").await;

    assert_eq!(pks, vec![3], "expected only pk 3 for 'fox AND meadow'");

    info!("finished");
}

#[e2etest::test(group = fts)]
async fn bm25_boolean_or_query(fixture: Arc<Fixture<{ unique_id!() }>>) {
    info!("started");

    fixture
        .insert_documents([
            (1, "the quick brown fox jumps over the lazy dog"),
            (2, "a slow turtle walks through the garden"),
            (3, "the fox runs across the meadow"),
        ])
        .await;
    fixture.create_fts_index().await;

    let pks = fixture.bm25_search_pks("fox OR turtle").await;

    assert_eq!(
        pks.len(),
        3,
        "expected exactly 3 results for 'fox OR turtle'"
    );
    assert!(pks.contains(&1), "expected pk 1 in results");
    assert!(pks.contains(&2), "expected pk 2 in results");
    assert!(pks.contains(&3), "expected pk 3 in results");

    info!("finished");
}

#[e2etest::test(group = fts)]
async fn bm25_boolean_not_query(fixture: Arc<Fixture<{ unique_id!() }>>) {
    info!("started");

    fixture
        .insert_documents([
            (1, "the quick brown fox jumps over the lazy dog"),
            (2, "a slow turtle walks through the garden"),
            (3, "the fox runs across the meadow"),
        ])
        .await;
    fixture.create_fts_index().await;

    let pks = fixture.bm25_search_pks("fox NOT meadow").await;

    assert_eq!(pks, vec![1], "expected only pk 1 for 'fox NOT meadow'");

    info!("finished");
}

#[e2etest::test(group = fts)]
async fn bm25_phrase_query(fixture: Arc<Fixture<{ unique_id!() }>>) {
    info!("started");

    fixture
        .insert_documents([
            (1, "the quick brown fox jumps over the lazy dog"),
            (2, "a slow turtle walks through the garden"),
            (3, "the fox runs across the meadow"),
        ])
        .await;
    fixture.create_fts_index().await;

    let pks = fixture.bm25_search_pks(r#""quick brown fox""#).await;

    assert_eq!(
        pks,
        vec![1],
        "expected only pk 1 for phrase '\"quick brown fox\"'"
    );

    info!("finished");
}

#[e2etest::test(group = fts)]
async fn fts_crud_insert(fixture: Arc<Fixture<{ unique_id!() }>>) {
    info!("started");

    fixture.create_fts_index().await;
    fixture
        .insert_documents([(1, "searchable document about databases")])
        .await;

    wait_for(
        || async { fixture.bm25_search_pks("databases").await == vec![1] },
        "index to reflect inserted document",
        DEFAULT_OPERATION_TIMEOUT,
    )
    .await;

    info!("finished");
}

#[e2etest::test(group = fts)]
async fn fts_crud_update(fixture: Arc<Fixture<{ unique_id!() }>>) {
    info!("started");

    fixture.create_fts_index().await;
    fixture
        .insert_documents([(1, "original content about alpha")])
        .await;

    fixture
        .insert_documents([(1, "updated content about beta")])
        .await;

    wait_for(
        || async { fixture.bm25_search_pks("alpha").await.is_empty() },
        "index to stop matching old term 'alpha'",
        DEFAULT_OPERATION_TIMEOUT,
    )
    .await;

    wait_for(
        || async { fixture.bm25_search_pks("beta").await == vec![1] },
        "index to reflect updated term 'beta'",
        DEFAULT_OPERATION_TIMEOUT,
    )
    .await;

    info!("finished");
}

#[e2etest::test(group = fts)]
async fn fts_crud_delete(fixture: Arc<Fixture<{ unique_id!() }>>) {
    info!("started");

    fixture
        .insert_documents([
            (1, "the quick brown fox jumps over the lazy dog"),
            (2, "a slow turtle walks through the garden"),
            (3, "the fox runs across the meadow"),
        ])
        .await;
    fixture.create_fts_index().await;

    fixture.delete_document(1).await;

    wait_for(
        || async { fixture.bm25_search_pks("fox").await == vec![3] },
        "index to reflect deletion of pk 1",
        DEFAULT_OPERATION_TIMEOUT,
    )
    .await;

    info!("finished");
}

#[e2etest::test(group = fts)]
async fn bm25_empty_results_for_nonexistent_term(fixture: Arc<Fixture<{ unique_id!() }>>) {
    info!("started");

    fixture
        .insert_documents([
            (1, "the quick brown fox jumps over the lazy dog"),
            (2, "a slow turtle walks through the garden"),
            (3, "the fox runs across the meadow"),
        ])
        .await;
    fixture.create_fts_index().await;

    let pks = fixture.bm25_search_pks("xyznonexistent").await;

    assert!(pks.is_empty(), "expected no results for non-existent term");

    info!("finished");
}

#[e2etest::test(group = fts)]
async fn bm25_case_insensitive_search(fixture: Arc<Fixture<{ unique_id!() }>>) {
    info!("started");

    fixture
        .insert_documents([
            (1, "the quick brown fox jumps over the lazy dog"),
            (2, "a slow turtle walks through the garden"),
            (3, "the fox runs across the meadow"),
        ])
        .await;
    fixture.create_fts_index().await;

    let uppercase_pks = fixture.bm25_search_pks("FOX").await;

    assert_eq!(
        uppercase_pks.len(),
        2,
        "expected exactly 2 results for 'FOX', got {uppercase_pks:?}"
    );
    assert!(
        uppercase_pks.contains(&1),
        "uppercase 'FOX' should match pk 1, got {uppercase_pks:?}"
    );
    assert!(
        uppercase_pks.contains(&3),
        "uppercase 'FOX' should match pk 3, got {uppercase_pks:?}"
    );

    info!("finished");
}

#[e2etest::test(group = fts)]
async fn bm25_stop_word_filtering(fixture: Arc<Fixture<{ unique_id!() }>>) {
    info!("started");

    fixture
        .insert_documents([
            (1, "the quick brown fox jumps over the lazy dog"),
            (2, "a slow turtle walks through the garden"),
            (3, "the fox runs across the meadow"),
        ])
        .await;
    fixture.create_fts_index().await;

    let with_stop_word_pks = fixture.bm25_search_pks("the fox").await;

    assert_eq!(
        with_stop_word_pks.len(),
        2,
        "expected exactly 2 results for 'the fox'"
    );
    assert!(
        with_stop_word_pks.contains(&1),
        "stop word 'the' should not change the result set for 'the fox'"
    );
    assert!(
        with_stop_word_pks.contains(&3),
        "stop word 'the' should not change the result set for 'the fox'"
    );

    info!("finished");
}

#[e2etest::test(group = fts)]
async fn bm25_tokenizes_by_punctuation(fixture: Arc<Fixture<{ unique_id!() }>>) {
    info!("started");

    fixture
        .insert_documents([(1, "fox-runs fast, or: jumps!")])
        .await;
    fixture.create_fts_index().await;

    let fox_pks = fixture.bm25_search_pks("fox").await;
    let runs_pks = fixture.bm25_search_pks("runs").await;
    let jumps_pks = fixture.bm25_search_pks("jumps").await;

    assert_eq!(fox_pks, vec![1], "term 'fox' should be tokenized out");
    assert_eq!(runs_pks, vec![1], "term 'runs' should be tokenized out");
    assert_eq!(jumps_pks, vec![1], "term 'jumps' should be tokenized out");

    info!("finished");
}

#[e2etest::test(group = fts)]
async fn bm25_relevance_ranking_order(fixture: Arc<Fixture<{ unique_id!() }>>) {
    info!("started");

    fixture
        .insert_documents([
            (1, "fox fox fox jumps"),
            (2, "fox runs across the meadow"),
            (3, "a slow turtle walks through the garden"),
        ])
        .await;
    fixture.create_fts_index().await;

    let pks = fixture.bm25_search_pks("fox").await;

    assert_eq!(
        pks,
        vec![1, 2],
        "document with higher term frequency should rank first"
    );

    info!("finished");
}

#[e2etest::test(group = fts)]
async fn bm25_limit_restricts_result_count(fixture: Arc<Fixture<{ unique_id!() }>>) {
    info!("started");

    fixture
        .insert_documents((1..=10).map(|pk| (pk, "searchable document about databases")))
        .await;
    fixture.create_fts_index().await;

    let result = fixture.bm25_search_with_limit("databases", 3).await;

    assert_eq!(
        result.rows_num(),
        3,
        "LIMIT 3 should restrict results to 3 rows"
    );

    info!("finished");
}

#[e2etest::test(group = fts)]
async fn bm25_grouped_boolean_query(fixture: Arc<Fixture<{ unique_id!() }>>) {
    info!("started");

    fixture
        .insert_documents([
            (1, "the quick brown fox jumps over the lazy dog"),
            (2, "a slow turtle walks through the meadow"),
            (3, "the fox runs across the meadow"),
        ])
        .await;
    fixture.create_fts_index().await;

    let pks = fixture.bm25_search_pks("(fox OR turtle) AND meadow").await;

    assert!(
        pks.contains(&2),
        "expected pk 2 (turtle + meadow) in results"
    );
    assert!(pks.contains(&3), "expected pk 3 (fox + meadow) in results");
    assert!(
        !pks.contains(&1),
        "pk 1 has no 'meadow' and must be excluded"
    );

    info!("finished");
}

#[e2etest::test(group = fts)]
async fn fts_recreate_index_serves_existing_data(fixture: Arc<Fixture<{ unique_id!() }>>) {
    info!("started");

    info!("Inserting documents");
    fixture
        .insert_documents([
            (1, "the quick brown fox jumps over the lazy dog"),
            (2, "a fox walks through the garden"),
            (3, "the fox runs across the meadow"),
        ])
        .await;
    fixture.create_fts_index().await;

    fixture.drop_index().await;
    fixture.create_fts_index().await;

    let pks = fixture.bm25_search_pks("fox").await;

    assert!(pks.contains(&1), "expected pk 1 after index recreate");
    assert!(pks.contains(&2), "expected pk 2 after index recreate");
    assert!(pks.contains(&3), "expected pk 3 after index recreate");

    info!("finished");
}

#[e2etest::test(group = fts)]
async fn fts_query_without_limit_returns_error(fixture: Arc<Fixture<{ unique_id!() }>>) {
    info!("started");

    fixture
        .insert_documents([
            (1, "the quick brown fox jumps over the lazy dog"),
            (2, "the fox runs across the meadow"),
        ])
        .await;
    fixture.create_fts_index().await;

    let err = fixture
        .session
        .query_unpaged(
            format!(
                "SELECT pk FROM {} WHERE BM25(content, 'fox') > 0 \
         ORDER BY BM25(content, 'fox')",
                fixture.table
            ),
            (),
        )
        .await
        .expect_err("BM25 ordered query without LIMIT should fail");

    assert!(
        err.to_string()
            .contains("Full-text search queries must have a limit specified"),
        "unexpected error message: {err}"
    );

    info!("finished");
}

#[e2etest::test(group = fts)]
async fn fts_index_on_int_column_returns_error(actors: Arc<TestActors>) {
    info!("started");

    let (session, _clients) = prepare_connection(&actors).await;
    let keyspace = create_keyspace(&session).await;
    let table = create_table(&session, "pk INT PRIMARY KEY, num INT", None).await;
    let index = unique_index_name();

    let err = session
        .query_unpaged(
            format!("CREATE CUSTOM INDEX {index} ON {table}(num) USING 'fulltext_index'"),
            (),
        )
        .await
        .expect_err("fulltext_index on an INT column should fail");

    assert!(
        err.to_string()
            .contains("Fulltext index is only supported on text, varchar, or ascii columns"),
        "unexpected error message: {err}"
    );

    drop_fts_keyspace(&session, &keyspace).await;

    info!("finished");
}

#[e2etest::test(group = fts)]
async fn fts_large_document_set(fixture: Arc<Fixture<{ unique_id!() }>>) {
    info!("started");

    let needle_pks = [1234, 5678, 9012];
    const LARGE_DATASET_SIZE: i32 = 10_000;
    const MAX_SEARCH_LIMIT: usize = 1000;

    info!("Inserting {LARGE_DATASET_SIZE} documents");
    let docs = (1..=LARGE_DATASET_SIZE).map(|pk| {
        let content = if needle_pks.contains(&pk) {
            format!("haystack needle document number {pk}")
        } else {
            format!("haystack document number {pk}")
        };
        (pk, content)
    });
    fixture.insert_documents(docs).await;

    info!("Creating fulltext index over {LARGE_DATASET_SIZE} documents");
    measure_duration(
        format!("Index build for {LARGE_DATASET_SIZE} documents"),
        || fixture.create_fts_index(),
    )
    .await;

    info!("Step 1: Verifying rare term matches only the expected documents");
    let rare_hits_pks = measure_duration(
        format!("BM25 needle search over {LARGE_DATASET_SIZE} documents"),
        || fixture.bm25_search_pks("needle"),
    )
    .await;
    let needle_pks_len = needle_pks.len();
    let rare_hits_pks_len = rare_hits_pks.len();

    assert_eq!(
        rare_hits_pks_len, needle_pks_len,
        "Expected exactly {needle_pks_len} rare-term results, got {rare_hits_pks_len}"
    );
    assert!(
        rare_hits_pks.contains(&needle_pks[0]),
        "expected pk {} in results",
        needle_pks[0]
    );
    assert!(
        rare_hits_pks.contains(&needle_pks[1]),
        "expected pk {} in results",
        needle_pks[1]
    );
    assert!(
        rare_hits_pks.contains(&needle_pks[2]),
        "expected pk {} in results",
        needle_pks[2]
    );

    info!("Step 2: Verifying common term matches all documents, but is capped by LIMIT");
    let common_hits = measure_duration(
        format!("BM25 haystack search over {LARGE_DATASET_SIZE} documents"),
        || fixture.bm25_search_with_limit("haystack", MAX_SEARCH_LIMIT),
    )
    .await;
    let common_hits_rows_num = common_hits.rows_num();

    assert_eq!(
        common_hits_rows_num, MAX_SEARCH_LIMIT,
        "Expected common-term results capped at {MAX_SEARCH_LIMIT}, got {common_hits_rows_num}"
    );

    info!("finished");
}

#[e2etest::test(group = fts)]
async fn fts_index_options_are_reported(fixture: Arc<Fixture<{ unique_id!() }>>) {
    info!("started");

    fixture
        .create_fts_index_with_options(&[("analyzer", "german"), ("positions", "false")])
        .await;

    let index = fixture.index();
    for client in &fixture.clients {
        let info = client
            .index_info(&fixture.keyspace, &index.index)
            .await
            .expect("failed to get index info");
        assert_eq!(
            info.options,
            IndexOptions::Fulltext(FulltextIndexOptions {
                analyzer: "german".to_string(),
                positions: false,
            }),
            "reported index options do not match the ones it was created with"
        );
    }

    info!("finished");
}

#[e2etest::test(group = fts)]
async fn fts_english_analyzer_stems_terms(fixture: Arc<Fixture<{ unique_id!() }>>) {
    info!("started");

    fixture
        .insert_documents([
            (1, "the runners are running quickly"),
            (2, "a turtle walks through the garden"),
        ])
        .await;
    fixture
        .create_fts_index_with_options(&[("analyzer", "english")])
        .await;

    // Both the document and the query are stemmed, so "run" matches "running"
    // but not the semantically matching "walks" document.
    let pks = fixture.bm25_search_pks("run").await;
    assert_eq!(pks, vec![1], "expected only pk 1 matching 'run'");

    info!("finished");
}

#[e2etest::test(group = fts)]
async fn fts_standard_analyzer_does_not_stem_terms(fixture: Arc<Fixture<{ unique_id!() }>>) {
    info!("started");

    fixture
        .insert_documents([
            (1, "the runners are running quickly"),
            (2, "a turtle walks through the garden"),
        ])
        .await;
    fixture
        .create_fts_index_with_options(&[("analyzer", "standard")])
        .await;

    // The standard analyzer does not stem, so only the exact term matches.
    assert!(
        fixture.bm25_search_pks("run").await.is_empty(),
        "the standard analyzer should not match 'run' against 'running'"
    );

    info!("finished");
}

#[e2etest::test(group = fts)]
async fn fts_whitespace_analyzer_keeps_case(fixture: Arc<Fixture<{ unique_id!() }>>) {
    info!("started");

    fixture.insert_documents([(1, "Quick brown Fox")]).await;
    fixture
        .create_fts_index_with_options(&[("analyzer", "whitespace")])
        .await;

    // The whitespace analyzer neither lowercases nor splits on punctuation.
    assert_eq!(
        fixture.bm25_search_pks("Quick").await,
        vec![1],
        "the whitespace analyzer should match the exact term 'Quick'"
    );
    assert!(
        fixture.bm25_search_pks("quick").await.is_empty(),
        "the whitespace analyzer should keep the letter case of the indexed terms"
    );

    info!("finished");
}

#[e2etest::test(group = fts)]
async fn fts_index_with_unsupported_options_returns_error(fixture: Arc<Fixture<{ unique_id!() }>>) {
    info!("started");

    for (option, value) in [("analyzer", "klingon"), ("positions", "sometimes")] {
        fixture
            .session
            .query_unpaged(
                format!(
                    "CREATE CUSTOM INDEX {} ON {}(content) USING 'fulltext_index' \
                     WITH OPTIONS = {{'{option}': '{value}'}}",
                    unique_index_name(),
                    fixture.table
                ),
                (),
            )
            .await
            .expect_err(&format!("'{option}': '{value}' should be rejected"));
    }

    info!("finished");
}

#[e2etest::test(group = fts)]
async fn highlight_aligns_with_correct_row(fixture: Arc<Fixture<{ unique_id!() }>>) {
    info!("started");

    fixture
        .insert_documents([
            (1, "the quick brown fox jumps over the lazy dog"),
            (3, "the fox runs across the meadow"),
        ])
        .await;
    fixture.create_fts_index().await;

    let excerpts = fixture.highlight_excerpts("fox").await;

    let excerpt_1 = &excerpts[&1];
    assert!(
        excerpt_1.contains("quick brown <b>fox</b> jumps"),
        "excerpt for pk 1 doesn't match its own content: {excerpt_1}"
    );

    let excerpt_3 = &excerpts[&3];
    assert!(
        excerpt_3.contains("<b>fox</b> runs across"),
        "excerpt for pk 3 doesn't match its own content: {excerpt_3}"
    );

    info!("finished");
}

#[e2etest::test(group = fts)]
async fn highlight_marks_the_term_matched_by_each_or_branch(
    fixture: Arc<Fixture<{ unique_id!() }>>,
) {
    info!("started");

    fixture
        .insert_documents([
            (1, "the quick brown fox jumps over the lazy turtle"),
            (2, "a slow turtle walks through the garden"),
            (3, "the fox runs across the meadow"),
        ])
        .await;
    fixture.create_fts_index().await;

    let excerpts = fixture.highlight_excerpts("fox OR turtle").await;

    let excerpt_1 = &excerpts[&1];
    assert!(
        excerpt_1.contains("<b>fox</b>"),
        "expected '<b>fox</b>' in excerpt for pk 1, got: {excerpt_1}"
    );
    assert!(
        excerpt_1.contains("<b>turtle</b>"),
        "expected '<b>turtle</b>' in excerpt for pk 1, got: {excerpt_1}"
    );

    let excerpt_2 = &excerpts[&2];
    assert!(
        !excerpt_2.contains("<b>fox</b>"),
        "pk 2 has no 'fox' and must not have it marked, got: {excerpt_2}"
    );
    assert!(
        excerpt_2.contains("<b>turtle</b>"),
        "expected '<b>turtle</b>' in excerpt for pk 2, got: {excerpt_2}"
    );

    let excerpt_3 = &excerpts[&3];
    assert!(
        excerpt_3.contains("<b>fox</b>"),
        "expected '<b>fox</b>' in excerpt for pk 3, got: {excerpt_3}"
    );
    assert!(
        !excerpt_3.contains("<b>turtle</b>"),
        "pk 3 has no 'turtle' and must not have it marked, got: {excerpt_3}"
    );

    info!("finished");
}

#[e2etest::test(group = fts)]
async fn highlight_row_order_follows_bm25_ranking(fixture: Arc<Fixture<{ unique_id!() }>>) {
    info!("started");

    fixture
        .insert_documents([
            (1, "fox fox jumps over"),
            (2, "fox runs across the wide meadow"),
            (3, "fox fox fox"),
            (4, "a slow turtle walks through the garden"),
        ])
        .await;
    fixture.create_fts_index().await;

    let rows = fixture.highlight_search("fox", 100).await;
    let pks: Vec<_> = rows.iter().map(|(pk, _)| *pk).collect();

    assert_eq!(pks, vec![3, 1, 2], "rows must come in BM25 relevance order");
    assert_eq!(
        pks,
        fixture.bm25_search_pks("fox").await,
        "BM25_HIGHLIGHT() must not disturb the BM25 relevance order"
    );

    info!("finished");
}

#[e2etest::test(group = fts)]
async fn highlight_respects_limit(fixture: Arc<Fixture<{ unique_id!() }>>) {
    info!("started");

    fixture
        .insert_documents(
            (1..=10).map(|pk| (pk, format!("searchable document about databases - {pk}"))),
        )
        .await;
    fixture.create_fts_index().await;

    let rows = fixture.highlight_search("databases", 3).await;

    assert_eq!(rows.len(), 3, "LIMIT 3 should restrict results to 3 rows");
    for (pk, excerpt) in &rows {
        assert!(
            excerpt.contains("<b>databases</b>"),
            "expected '<b>databases</b>' in excerpt for pk {pk}, got: {excerpt}"
        );
    }

    info!("finished");
}

#[e2etest::test(group = fts)]
async fn highlight_skips_deleted_documents(fixture: Arc<Fixture<{ unique_id!() }>>) {
    info!("started");

    fixture
        .insert_documents([
            (1, "the quick brown fox jumps over the lazy dog"),
            (3, "the fox runs across the meadow"),
        ])
        .await;
    fixture.create_fts_index().await;

    fixture.delete_document(1).await;

    wait_for(
        || async { fixture.bm25_search_pks("fox").await == vec![3] },
        "index to reflect deletion of pk 1",
        DEFAULT_OPERATION_TIMEOUT,
    )
    .await;

    let excerpts = fixture.highlight_excerpts("fox").await;
    assert_eq!(excerpts.len(), 1);

    let excerpt = &excerpts[&3];
    assert!(
        excerpt.contains("<b>fox</b> runs across"),
        "expected only pk 3 to survive the delete, got: {excerpt}"
    );

    info!("finished");
}

#[e2etest::test(group = fts)]
async fn highlight_marks_terms_in_unicode_content(fixture: Arc<Fixture<{ unique_id!() }>>) {
    info!("started");

    fixture.insert_documents([(1, "zażółć gęślą jaźń")]).await;
    fixture.create_fts_index().await;

    let excerpts = fixture.highlight_excerpts("zażółć").await;

    let excerpt = &excerpts[&1];
    assert!(
        excerpt.contains("<b>zażółć</b>"),
        "expected the accented term marked for pk 1, got: {excerpt}"
    );

    info!("finished");
}

#[e2etest::test(group = fts)]
async fn highlight_handles_queries_needing_json_escaping(fixture: Arc<Fixture<{ unique_id!() }>>) {
    info!("started");

    fixture
        .insert_documents([
            (1, r"the quick brown fox jumps over a back\slash"),
            (2, "a brown dog chases a fox"),
        ])
        .await;
    fixture.create_fts_index().await;

    // A phrase query sends double quotes.
    let excerpts = fixture.highlight_excerpts(r#""brown fox""#).await;
    assert_eq!(
        excerpts.len(),
        1,
        "only pk 1 has the phrase, got: {excerpts:?}"
    );
    let excerpt = &excerpts[&1];
    assert!(
        excerpt.contains("<b>brown</b> <b>fox</b>"),
        "expected the phrase marked for pk 1, got: {excerpt}"
    );

    // An escaped backslash sends a backslash.
    let excerpts = fixture.highlight_excerpts(r"back\\slash").await;
    assert_eq!(
        excerpts.len(),
        1,
        "only pk 1 has the term, got: {excerpts:?}"
    );
    let excerpt = &excerpts[&1];
    assert!(
        excerpt.contains(r"<b>back</b>\<b>slash</b>"),
        "expected the term marked for pk 1, got: {excerpt}"
    );

    info!("finished");
}

#[e2etest::test(group = fts)]
async fn highlight_escapes_content_for_json_and_html(fixture: Arc<Fixture<{ unique_id!() }>>) {
    info!("started");

    fixture
        .insert_documents([(1, "<i>fox</i> & \"friends\"\n\tend")])
        .await;
    fixture.create_fts_index().await;

    let excerpts = fixture.highlight_excerpts("fox").await;

    assert_eq!(
        excerpts[&1],
        "&lt;i&gt;<b>fox</b>&lt;/i&gt; &amp; &quot;friends&quot;\n\tend"
    );

    info!("finished");
}

#[e2etest::test(group = fts)]
async fn highlight_marks_terms_of_boosted_query(fixture: Arc<Fixture<{ unique_id!() }>>) {
    info!("started");

    fixture.insert_documents([(1, "the quick brown fox")]).await;
    fixture.create_fts_index().await;

    assert_eq!(
        fixture.bm25_search_pks("fox^2").await,
        vec![1],
        "BM25() must accept a boosted query"
    );

    let excerpts = fixture.highlight_excerpts("fox^2").await;

    assert_eq!(excerpts[&1], "the quick brown <b>fox</b>");

    info!("finished");
}

#[e2etest::test(group = fts)]
async fn highlight_aligns_with_clustering_rows(fixture: Arc<Fixture<{ unique_id!() }>>) {
    info!("started");

    let session = &fixture.session;
    let table = create_table(
        session,
        "pk INT, ck INT, content TEXT, PRIMARY KEY (pk, ck)",
        None,
    )
    .await;
    let keys: Vec<_> = (1..=3)
        .flat_map(|pk| (1..=3).map(move |ck| (pk, ck)))
        .collect();
    for &(pk, ck) in &keys {
        session
            .query_unpaged(
                format!("INSERT INTO {table} (pk, ck, content) VALUES (?, ?, ?)"),
                (pk, ck, format!("fox in partition {pk} row {ck}")),
            )
            .await
            .expect("failed to insert data");
    }
    fixture.create_fts_index_on(&table).await;

    let columns = "pk, ck, BM25_HIGHLIGHT(content, 'fox')";
    let mut rows: Vec<(i32, i32, String)> = get_query_rows(
        bm25_ordered_query(&table, columns, "'fox'", 100),
        (),
        session,
    )
    .await;
    rows.sort();

    let expected: Vec<_> = keys
        .into_iter()
        .map(|(pk, ck)| (pk, ck, format!("<b>fox</b> in partition {pk} row {ck}")))
        .collect();
    assert_eq!(
        rows, expected,
        "every row once, with an excerpt of its own content"
    );

    info!("finished");
}

#[e2etest::test(group = fts)]
async fn highlight_matches_selected_content_and_score(fixture: Arc<Fixture<{ unique_id!() }>>) {
    info!("started");

    fixture
        .insert_documents([
            (1, "the quick brown fox jumps over the lazy dog"),
            (2, "fox fox"),
            (3, "the fox runs across the meadow"),
        ])
        .await;
    fixture.create_fts_index().await;

    let query = |columns| bm25_ordered_query(&fixture.table, columns, "'fox'", 100);
    let scores: Vec<(i32, f32)> = get_query_rows(
        query("pk, BM25_SCORE(content, 'fox')"),
        (),
        &fixture.session,
    )
    .await;
    let rows: Vec<(i32, String, f32, String)> = get_query_rows(
        query("pk, content, BM25_SCORE(content, 'fox'), BM25_HIGHLIGHT(content, 'fox')"),
        (),
        &fixture.session,
    )
    .await;

    assert_eq!(
        rows.len(),
        scores.len(),
        "BM25_HIGHLIGHT() must not change the rows"
    );
    for ((pk, content, score, excerpt), expected) in rows.iter().zip(&scores) {
        assert_eq!(
            (*pk, *score),
            *expected,
            "BM25_HIGHLIGHT() must not change the scores"
        );
        assert_eq!(
            unmarked(excerpt),
            *content,
            "excerpt for pk {pk} doesn't come from its returned content"
        );
    }

    info!("finished");
}

#[e2etest::test(group = fts)]
async fn highlight_applies_index_analyzer(fixture: Arc<Fixture<{ unique_id!() }>>) {
    info!("started");

    fixture
        .insert_documents([(1, "she keeps running every morning")])
        .await;
    fixture
        .create_fts_index_with_options(&[("analyzer", "english")])
        .await;

    let excerpts = fixture.highlight_excerpts("run").await;

    let excerpt = &excerpts[&1];
    assert!(
        excerpt.contains("<b>running</b>"),
        "expected the stemmed term marked for pk 1, got: {excerpt}"
    );

    info!("finished");
}

#[e2etest::test(group = fts)]
async fn highlight_accepts_bound_search_term(fixture: Arc<Fixture<{ unique_id!() }>>) {
    info!("started");

    fixture
        .insert_documents([
            (1, "the quick brown fox"),
            (2, "a slow turtle walks through the garden"),
        ])
        .await;
    fixture.create_fts_index().await;

    let columns = "pk, BM25_HIGHLIGHT(content, ?)";
    let rows: Vec<(i32, String)> = get_query_rows(
        bm25_ordered_query(&fixture.table, columns, "?", 100),
        ("fox", "fox", "fox"),
        &fixture.session,
    )
    .await;

    assert_eq!(rows, vec![(1, "the quick brown <b>fox</b>".to_string())]);

    info!("finished");
}

#[e2etest::test(group = fts)]
async fn highlight_returns_whole_result_in_one_page(fixture: Arc<Fixture<{ unique_id!() }>>) {
    info!("started");

    fixture
        .insert_documents((1..=5).map(|pk| (pk, "fox")))
        .await;
    fixture.create_fts_index().await;

    let mut stmt = Statement::new(fixture.highlight_select_query("fox", 10));
    stmt.set_page_size(2);
    let (result, paging) = fixture
        .session
        .query_single_page(stmt, (), PagingState::start())
        .await
        .expect("failed to run paged BM25_HIGHLIGHT() query");

    assert!(paging.finished(), "expected a single page");
    assert!(
        result
            .warnings()
            .any(|warning| warning.contains("Paging is not supported")),
        "expected a paging warning"
    );
    assert_eq!(
        result
            .into_rows_result()
            .expect("failed to get rows")
            .rows_num(),
        5,
        "expected every match in the one page"
    );

    info!("finished");
}

#[e2etest::test(group = fts)]
async fn highlight_handles_content_at_the_request_body_limit(
    fixture: Arc<Fixture<{ unique_id!() }>>,
) {
    info!("started");

    // The largest request the Vector Store accepts.
    let (term, content) = content_past_request_body_limit(0);
    fixture.insert_documents([(1, content)]).await;
    fixture.create_fts_index().await;

    let excerpts = fixture.highlight_excerpts(term).await;

    let excerpt = &excerpts[&1];
    assert!(
        excerpt.contains(&format!("<b>{term}</b>")),
        "expected the term marked in a document filling the request body, got: {excerpt}"
    );

    info!("finished");
}

#[e2etest::test(group = fts)]
async fn highlight_of_content_over_the_request_body_limit_returns_error(
    fixture: Arc<Fixture<{ unique_id!() }>>,
) {
    info!("started");

    // One byte past the limit. The smallest request the Vector Store rejects.
    // Splitting the request across rows (SCYLLADB-4871) can't help a single row,
    // so this should keep failing once that lands.
    let (term, content) = content_past_request_body_limit(1);
    fixture.insert_documents([(1, content)]).await;
    fixture.create_fts_index().await;

    // BM25() alone ships primary keys only, so the oversized row still ranks.
    assert_eq!(
        fixture.bm25_search_pks(term).await,
        vec![1],
        "BM25() must still match a document too large to highlight"
    );

    // BM25_HIGHLIGHT() has to ship the row's whole text, which the Vector Store
    // rejects, and the coordinator turns that into a query error.
    let err = fixture.highlight_search_error(term).await;

    assert!(
        err.contains("HTTP status 413"),
        "unexpected error message: {err}"
    );

    info!("finished");
}

#[e2etest::test(group = fts)]
async fn highlight_of_rows_over_the_request_body_limit_together_returns_error(
    fixture: Arc<Fixture<{ unique_id!() }>>,
) {
    info!("started");

    // Each row is well within the limit, only together do they go past it.
    let (term, content) = content_of_len(REQUEST_BODY_LIMIT / 2);
    fixture
        .insert_documents((1..=3).map(|pk| (pk, content.clone())))
        .await;
    fixture.create_fts_index().await;

    assert_eq!(
        fixture.bm25_search_pks(term).await.len(),
        3,
        "BM25() must still match every row"
    );

    // The coordinator sends every row in one request. Splitting it (SCYLLADB-4871)
    // should make this pass, and then this test has to change.
    let err = fixture.highlight_search_error(term).await;

    assert!(
        err.contains("HTTP status 413"),
        "unexpected error message: {err}"
    );

    info!("finished");
}

#[e2etest::test(group = fts)]
async fn bm25_regex_query(fixture: Arc<Fixture>) {
    info!("started");

    fixture
        .insert_documents([
            (1, "the quick brown Fox jumps over the lazy dog"),
            (2, "a slow turtle walks through the garden"),
        ])
        .await;
    fixture.create_fts_index().await;

    let pks = fixture.bm25_search_pks("/fo.*/").await;

    // `Fox` is indexed as `fox`, which the regex matches.
    assert_eq!(pks, vec![1], "expected only pk 1 for regex '/fo.*/'");

    info!("finished");
}

#[e2etest::test(group = fts)]
async fn bm25_range_query(fixture: Arc<Fixture>) {
    info!("started");

    fixture
        .insert_documents([
            (1, "the quick brown fox jumps over the lazy dog"),
            (2, "a slow turtle walks through the garden"),
            (3, "the fox runs across the meadow"),
        ])
        .await;
    fixture.create_fts_index().await;

    let mut pks = fixture.bm25_search_pks("[f TO g]").await;
    pks.sort();

    // pks 1 and 3 have `fox`, and `garden` in pk 2 sorts after `g`.
    assert_eq!(pks, vec![1, 3], "expected pks 1 and 3 for range '[f TO g]'");

    info!("finished");
}

#[e2etest::test(group = fts)]
async fn bm25_set_query(fixture: Arc<Fixture>) {
    info!("started");

    fixture
        .insert_documents([
            (1, "the quick brown fox jumps over the lazy dog"),
            (2, "a slow turtle walks through the garden"),
            (3, "the fox runs across the meadow"),
        ])
        .await;
    fixture.create_fts_index().await;

    let mut pks = fixture.bm25_search_pks("IN [dog turtle]").await;
    pks.sort();

    // pk 1 has `dog` and pk 2 has `turtle`.
    assert_eq!(
        pks,
        vec![1, 2],
        "expected pks 1 and 2 for set 'IN [dog turtle]'"
    );

    info!("finished");
}

#[e2etest::test(group = fts)]
async fn bm25_field_prefix_returns_error(fixture: Arc<Fixture>) {
    info!("started");

    fixture
        .insert_documents([
            (1, "the quick brown fox jumps over the lazy dog"),
            (2, "a slow turtle walks through the garden"),
        ])
        .await;
    fixture.create_fts_index().await;

    // The range covers every internal primary id.
    let query = "primary_id:[0 TO 18446744073709551615]";
    let err = fixture
        .session
        .query_unpaged(fixture.bm25_select_query(query, 100), ())
        .await
        .expect_err(&format!("BM25 query '{query}' should fail"))
        .to_string();

    // The Vector Store rejects the query instead of matching every row.
    assert!(
        err.contains("HTTP status 400"),
        "unexpected error message: {err}"
    );
    assert!(
        err.contains("Field prefixes are not supported"),
        "unexpected error message: {err}"
    );

    info!("finished");
}
