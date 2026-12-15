/*
 * Copyright 2025-present ScyllaDB
 * SPDX-License-Identifier: LicenseRef-ScyllaDB-Source-Available-1.1
 */

use crate::TestActors;
use crate::common;
use crate::common::*;
use scylla::statement::{Consistency, Statement};
use scylla::value::CqlTimestamp;
use scylla::value::CqlValue;
use std::collections::HashSet;
use std::sync::Arc;
use std::time::Duration;

const CDC_WAIT: Duration = Duration::from_secs(10);

e2etest::group!(name = serde, fixtures = (Fixture));

struct Fixture {
    actors: Arc<TestActors>,
}

impl e2etest::Fixture for Fixture {
    async fn setup(setup: &mut impl e2etest::Setup) -> Option<Self> {
        let actors = setup.setup::<TestActors>().await?;
        common::init(&actors).await;
        Some(Self { actors })
    }

    async fn teardown(self) {
        common::cleanup(&self.actors).await;
    }
}

#[e2etest::test(group = serde)]
async fn test_serialization_deserialization_all_types(actors: Arc<TestActors>) {
    let (session, clients) = common::prepare_connection(&actors).await;

    let cases = vec![
        ("ascii", "'random_text'"),
        ("bigint", "1234"),
        ("blob", "0xdeadbeef"),
        ("boolean", "true"),
        ("date", "'2023-10-01'"),
        ("decimal", "-98765432109876543210.123456789"),
        ("double", "3.14159"),
        ("float", "2.71828"),
        ("inet", "'10.0.0.1'"),
        ("int", "42"),
        ("smallint", "123"),
        ("tinyint", "7"),
        ("uuid", "841685b2-8803-11f0-8de9-0242ac120002"),
        ("timeuuid", "841685b2-8803-11f0-8de9-0242ac120002"),
        ("time", "'08:12:54.2137'"),
        ("timestamp", "'2023-10-01T12:34:56.789Z'"),
        ("text", "'some_text'"),
        ("varint", "-98765432109876543210"),
    ];

    let keyspace = create_keyspace(&session).await;

    for (typ, data) in &cases {
        apply_schema_change(
            &session,
            format!(
                "CREATE TABLE IF NOT EXISTS tbl_{typ} (id {typ} PRIMARY KEY, vec vector<float, 3>)"
            ),
        )
        .await;
        session
            .query_unpaged(
                format!("INSERT INTO tbl_{typ} (id, vec) VALUES ({data}, [1.0, 2.0, 3.0])"),
                (),
            )
            .await
            .expect("failed to insert data");

        let index = create_index(CreateIndexQuery::new(
            &session,
            &clients,
            format!("tbl_{typ}"),
            "vec",
        ))
        .await;
        for client in &clients {
            wait_for_index(client, &index).await;
        }

        let rows = session
            .query_unpaged(
                format!("SELECT * FROM tbl_{typ} ORDER BY vec ANN OF [1.0, 2.0, 3.0] LIMIT 1"),
                (),
            )
            .await
            .expect("failed to select data");
        let rows = rows.into_rows_result().unwrap();
        assert_eq!(rows.rows_num(), 1);
        let value: (CqlValue, Vec<f32>) = rows.first_row().unwrap();
        assert_eq!(value.1, vec![1.0, 2.0, 3.0]);
    }

    drop_keyspace(&session, &keyspace).await;
}

#[e2etest::test(group = serde)]
async fn test_varint_filter(actors: Arc<TestActors>) {
    let (session, clients) = common::prepare_connection(&actors).await;
    let keyspace = create_keyspace(&session).await;

    let table = create_table(
        &session,
        "pk int, ck varint, vec vector<float, 3>, PRIMARY KEY (pk, ck)",
        None,
    )
    .await;

    let rows_to_insert = [
        "-42",
        "0",
        "42",
        // 98765432109876543210: exceeds i64 max (~9.2e18); requires BigInt comparison.
        "98765432109876543210",
    ];

    for ck in &rows_to_insert {
        session
            .query_unpaged(
                format!("INSERT INTO {table} (pk, ck, vec) VALUES (1, {ck}, [1.0, 2.0, 3.0])"),
                (),
            )
            .await
            .unwrap_or_else(|e| panic!("failed to insert ck={ck}: {e}"));
    }

    let index = create_index(
        CreateIndexQuery::new(&session, &clients, &table, "vec")
            .partition_columns(["pk"])
            .filter_columns(["ck"]),
    )
    .await;
    for client in &clients {
        wait_for_index(client, &index).await;
    }

    // Helper: run a query with a ck restriction and return the number of rows.
    let count_rows = |restriction: &str| {
        let session = session.clone();
        let table = table.clone();
        let restriction = restriction.to_string();
        async move {
            let rows = session
                .query_unpaged(
                    format!(
                        "SELECT ck FROM {table} WHERE pk = 1 AND {restriction} \
                        ORDER BY vec ANN OF [1.0, 2.0, 3.0] LIMIT 10 ALLOW FILTERING"
                    ),
                    (),
                )
                .await
                .unwrap_or_else(|e| panic!("query failed for restriction '{restriction}': {e}"));
            rows.into_rows_result().unwrap().rows_num()
        }
    };

    // Small range: excludes the beyond-i64 value.
    assert_eq!(
        count_rows("ck > -100 AND ck < 100").await,
        3,
        "ck > -100 AND ck < 100 should return {{-42, 0, 42}}"
    );

    // Lower-bounded: includes the beyond-i64 value.
    assert_eq!(
        count_rows("ck >= 0").await,
        3,
        "ck >= 0 should return {{0, 42, 98765432109876543210}}"
    );

    // Tight range: nothing between 42 and the big value.
    assert_eq!(
        count_rows("ck > 42 AND ck < 98765432109876543210").await,
        0,
        "ck > 42 AND ck < 98765432109876543210 should return no rows"
    );

    // Beyond-i64 boundary: naive i64 cast of 98765432109876543210 overflows.
    // Must use BigInt comparison to return exactly 1 row.
    assert_eq!(
        count_rows("ck > 98765432109876543209").await,
        1,
        "ck > 98765432109876543209 should return {{98765432109876543210}} (requires BigInt, not i64)"
    );

    drop_keyspace(&session, &keyspace).await;
}

/// Reproducer for VECTOR-1250: a timestamp key returned one millisecond off
/// made ScyllaDB drop the row from an ANN result without an error.
#[e2etest::test(group = serde)]
async fn test_timestamp_key_is_returned_exactly(actors: Arc<TestActors>) {
    // 2017-04-01 13:43:08.030+0000, one of the values that came back lower.
    const CREATED_AT: i64 = 1_491_054_188_030;

    let (session, clients) = common::prepare_connection(&actors).await;
    let keyspace = create_keyspace(&session).await;

    for columns in [
        "id int, created_at timestamp, vec vector<float, 3>, PRIMARY KEY (id, created_at)",
        "created_at timestamp PRIMARY KEY, id int, vec vector<float, 3>",
    ] {
        let table = create_table(&session, columns, None).await;
        session
            .query_unpaged(
                format!("INSERT INTO {table} (id, created_at, vec) VALUES (1, ?, [1.0, 2.0, 3.0])"),
                (CqlTimestamp(CREATED_AT),),
            )
            .await
            .expect("failed to insert data");

        let index = create_index(CreateIndexQuery::new(&session, &clients, &table, "vec")).await;
        wait_for_index_count(&clients, &index, 1).await;

        let found: Vec<i64> = get_query_rows::<(CqlTimestamp,)>(
            format!("SELECT created_at FROM {table} ORDER BY vec ANN OF [1.0, 2.0, 3.0] LIMIT 1"),
            (),
            &session,
        )
        .await
        .into_iter()
        .map(|(created_at,)| created_at.0)
        .collect();
        assert_eq!(found, [CREATED_AT], "table with ({columns})");
    }

    drop_keyspace(&session, &keyspace).await;
}

/// Test the fundamental PK vs CK asymmetry for decimal types:
///
/// - PK is byte-identity: `1.0` and `1.00` are different partitions.
/// - CK is semantic: `3.14` and `3.140` are the same row (overwrite).
///
/// Verified via index_status.count and direct VS ANN queries (not CQL).
#[e2etest::test(group = serde)]
async fn test_decimal_key(actors: Arc<TestActors>) {
    let (session, clients) = common::prepare_connection(&actors).await;
    let client = clients.first().unwrap();
    let keyspace = create_keyspace(&session).await;

    let table = create_table(
        &session,
        "pk decimal, ck decimal, vec vector<float, 3>, PRIMARY KEY (pk, ck)",
        None,
    )
    .await;

    let insert = |pk: &'static str, ck: &'static str, v: [f32; 3]| {
        let table = table.clone();
        let session = session.clone();
        async move {
            let mut query = Statement::new(format!(
                "INSERT INTO {table} (pk, ck, vec) VALUES ({pk}, {ck}, [{}, {}, {}])",
                v[0], v[1], v[2]
            ));
            query.set_consistency(Consistency::All);
            session
                .query_unpaged(query, ())
                .await
                .unwrap_or_else(|e| panic!("insert pk={pk}, ck={ck}: {e}"));
        }
    };

    // Phase 1: before index creation (full scan path).
    // CK: inserting ck=3.140 after ck=3.14 in pk=1.0 is an upsert
    // (same row after lookup normalization).
    // PK byte-identity: pk=1.00 is a separate partition (no normalization for PK).
    insert("1.0", "3.14", [1.0, 2.0, 3.0]).await;
    insert("1.0", "3.140", [4.0, 5.0, 6.0]).await;
    insert("1.00", "3.140", [7.0, 8.0, 9.0]).await;

    let index = create_index(CreateIndexQuery::new(&session, &clients, &table, "vec")).await;
    for c in &clients {
        wait_for_index(c, &index).await;
    }

    let get_keys = || async {
        let (primary_keys, _, _) = client
            .ann(
                &index.keyspace,
                &index.index,
                vec![1.0, 2.0, 3.0].into(),
                None,
                std::num::NonZeroUsize::new(10).unwrap().into(),
            )
            .await;
        let pks = primary_keys.get(&"pk".into()).expect("pk column");
        let cks = primary_keys.get(&"ck".into()).expect("ck column");
        let mut keys: Vec<(String, String)> = pks
            .iter()
            .zip(cks.iter())
            .map(|(pk, ck)| {
                (
                    pk.as_str().unwrap().to_string(),
                    ck.as_str().unwrap().to_string(),
                )
            })
            .collect();
        keys.sort();
        keys
    };

    let status = client
        .index_status(&index.keyspace, &index.index)
        .await
        .unwrap();
    assert_eq!(
        status.count, 2,
        "full scan: 2 rows (CK overwrite + PK identity)"
    );

    let keys = get_keys().await;
    let mut expected_pks: HashSet<_> = ["1.0".to_string(), "1.00".to_string()]
        .into_iter()
        .collect();
    for (pk, ck) in &keys {
        assert!(expected_pks.remove(pk), "PK byte-identity preserved");
        match pk.as_str() {
            "1.0" => assert!(ck == "3.14" || ck == "3.140"),
            "1.00" => assert_eq!(ck, "3.140"),
            _ => panic!("unexpected pk={pk}"),
        }
    }
    assert!(expected_pks.is_empty());

    // Phase 2: after index creation (CDC path).
    // Same pattern as Phase 1.
    insert("2.0", "7.5", [1.0, 2.0, 3.0]).await;
    insert("2.0", "7.50", [4.0, 5.0, 6.0]).await;
    insert("2.00", "7.50", [7.0, 8.0, 9.0]).await;

    for client in &clients {
        wait_for(
            || async {
                let status = client.index_status(&index.keyspace, &index.index).await;
                matches!(status, Ok(s) if s.count == 4)
            },
            "Waiting for CDC (count == 4)",
            CDC_WAIT,
        )
        .await;
    }

    let keys = get_keys().await;
    let mut expected_pks: HashSet<_> = [
        "1.0".to_string(),
        "1.00".to_string(),
        "2.0".to_string(),
        "2.00".to_string(),
    ]
    .into_iter()
    .collect();
    for (pk, ck) in &keys {
        assert!(expected_pks.remove(pk), "PK byte-identity preserved");
        match pk.as_str() {
            "1.0" => assert!(ck == "3.14" || ck == "3.140"),
            "1.00" => assert_eq!(ck, "3.140"),
            "2.0" => assert!(ck == "7.5" || ck == "7.50"),
            "2.00" => assert_eq!(ck, "7.50"),
            _ => panic!("unexpected pk={pk}"),
        }
    }
    assert!(expected_pks.is_empty());

    drop_keyspace(&session, &keyspace).await;
}

/// Verify decimal filters use semantic BigDecimal comparison (not byte/unscaled comparison).
/// Tests PK byte-identity (pk=1.0 vs pk=1.00 are separate partitions) and CK semantic
/// comparison (cross-scale ordering, unnormalized CK match, beyond-i64 values).
#[e2etest::test(group = serde)]
async fn test_decimal_filter(actors: Arc<TestActors>) {
    let (session, clients) = common::prepare_connection(&actors).await;
    let keyspace = create_keyspace(&session).await;

    let table = create_table(
        &session,
        "pk decimal, ck decimal, vec vector<float, 3>, PRIMARY KEY (pk, ck)",
        None,
    )
    .await;

    let insert = |pk: &'static str, ck: &'static str| {
        let table = table.clone();
        let session = session.clone();
        async move {
            session
                .query_unpaged(
                    format!(
                        "INSERT INTO {table} (pk, ck, vec) VALUES ({pk}, {ck}, [1.0, 2.0, 3.0])"
                    ),
                    (),
                )
                .await
                .unwrap_or_else(|e| panic!("insert pk={pk}, ck={ck}: {e}"));
        }
    };

    // pk=1.0 partition: CK values with different scales.
    insert("1.0", "3.14").await;
    insert("1.0", "3.9").await;
    insert("1.0", "7.50").await; // unnormalized representation
    insert("1.0", "98765432109876543210.1").await; // beyond i64

    // pk=1.00 partition: separate from pk=1.0 (byte-identity).
    insert("1.00", "5.0").await;

    let index = create_index(
        CreateIndexQuery::new(&session, &clients, &table, "vec")
            .partition_columns(["pk"])
            .filter_columns(["ck"]),
    )
    .await;
    for client in &clients {
        wait_for_index(client, &index).await;
    }

    let count_rows = |pk: &str, restriction: &str| {
        let session = session.clone();
        let table = table.clone();
        let pk = pk.to_string();
        let restriction = restriction.to_string();
        async move {
            let rows = session
                .query_unpaged(
                    format!(
                        "SELECT ck FROM {table} WHERE pk = {pk} AND {restriction} \
                         ORDER BY vec ANN OF [1.0, 2.0, 3.0] LIMIT 10 ALLOW FILTERING"
                    ),
                    (),
                )
                .await
                .unwrap_or_else(|e| panic!("query failed: {e}"));
            rows.into_rows_result().unwrap().rows_num()
        }
    };

    // Cross-scale ordering: 3.14 < 3.9 (naive unscaled: 314 > 39).
    assert_eq!(
        count_rows("1.0", "ck > 3.0 AND ck < 4.0").await,
        2,
        "should find both 3.14 and 3.9"
    );

    // Unnormalized CK: 7.50 was inserted, ck = 7.5 should match semantically.
    assert_eq!(
        count_rows("1.0", "ck >= 7.5 AND ck <= 7.5").await,
        1,
        "unnormalized CK 7.50 should match filter for 7.5"
    );

    // Unnormalized filter value: querying with ck = 7.50 should also match.
    assert_eq!(
        count_rows("1.0", "ck >= 7.50 AND ck <= 7.50").await,
        1,
        "unnormalized filter value 7.50 should match stored 7.50"
    );

    // Beyond-i64 range filter.
    assert_eq!(
        count_rows(
            "1.0",
            "ck > 98765432109876543210.0 AND ck < 98765432109876543210.9"
        )
        .await,
        1,
        "beyond-i64 value should be comparable"
    );

    // PK byte-identity: pk=1.00 is a separate partition from pk=1.0.
    assert_eq!(
        count_rows("1.00", "ck > 0.0").await,
        1,
        "pk=1.00 partition should have only its own row"
    );

    drop_keyspace(&session, &keyspace).await;
}
