/*
 * Copyright 2026-present ScyllaDB
 * SPDX-License-Identifier: LicenseRef-ScyllaDB-Source-Available-1.1
 */

use crate::TestActors;
use crate::common::*;
use e2etest_firewall::FirewallExt;
use std::sync::Arc;
use std::time::Duration;
use tokio::time;
use tracing::info;

struct Fixture {
    actors: Arc<TestActors>,
}

impl e2etest::Fixture for Fixture {
    async fn setup(setup: &mut impl e2etest::Setup) -> Option<Self> {
        let actors = setup.setup::<TestActors>().await?;
        init_with_proxy(&actors).await;
        Some(Self { actors })
    }

    async fn teardown(self) {
        cleanup(&self.actors).await;
    }
}

/// Test that CDC is working after rust driver session's client timeout.
///
/// Steps:
/// - Create a keyspace and a table with a vector column.
/// - Create a vector index on the vector column (table without data).
/// - Wait until vector-stores create indexes.
/// - Insert 10 vectors into the table that will be picked up by CDC.
/// - Simulate a client timeout using firewall.
/// - Insert 10 vectors into the table that will be picked up by CDC.
/// - Wait until vector-stores lose all database connections.
/// - Check that the new vectors are not indexed yet.
/// - Turn off the firewall rules.
/// - Wait until vector-stores update indexes using CDC.
/// - Drop the keyspace.
#[e2etest::test]
async fn client_timeout_doesnt_stop_cdc(fixture: Arc<Fixture>) {
    info!("started");
    let actors = &fixture.actors;
    let (session, clients) = prepare_connection_no_tls(actors).await;
    let keyspace = create_keyspace(&session).await;
    let table = create_table(
        &session,
        "pk INT, v VECTOR<FLOAT, 1>, PRIMARY KEY (pk)",
        None,
    )
    .await;

    info!("Initially, the index should have 0 vectors");
    let index = create_index(CreateIndexQuery::new(&session, &clients, &table, "v")).await;

    for client in &clients {
        let index_status = wait_for_index(client, &index).await;
        assert_eq!(index_status.count, 0, "Expected 0 vectors to be indexed");
    }

    info!("Insert initial data that will be picked up by CDC");
    const DATA_SIZE: usize = 10;
    let insert_vectors = async |start| {
        for i in start..start + DATA_SIZE {
            session
                .query_unpaged(
                    format!("INSERT INTO {table} (pk, v) VALUES (?, ?)"),
                    (i as i32, vec![i as f32]),
                )
                .await
                .expect("failed to insert data");
        }
    };
    insert_vectors(0).await;

    info!("Waiting till all vector-stores update indexes using CDC");
    const INSERT_FROM_CDC_TIMEOUT: Duration = Duration::from_secs(30);
    wait_for(
        || async {
            for client in &clients {
                loop {
                    let index_status = wait_for_index(client, &index).await;
                    if index_status.count == DATA_SIZE {
                        break;
                    }
                    time::sleep(Duration::from_secs(1)).await;
                }
            }
            true
        },
        "Waiting for all vector-stores update indexes using CDC",
        INSERT_FROM_CDC_TIMEOUT,
    )
    .await;

    info!("Simulate client timeout using firewall");
    actors
        .firewall
        .drop_traffic(get_default_db_proxy_ips(actors))
        .await;

    for client in &clients {
        let index_status = wait_for_index(client, &index).await;
        info!("Current index status: {index_status:?}");
    }

    info!("Insert new data that will be picked up by CDC");
    insert_vectors(DATA_SIZE).await;

    for client in &clients {
        let index_status = client
            .index_status(&index.keyspace, &index.index)
            .await
            .unwrap();
        info!("Current index status: {index_status:?}");
    }

    info!("Waiting till all vector-stores lose all database connections");
    wait_for(
        || async {
            for client in &clients {
                let counters = client.internals_session_counters().await.unwrap();
                info!("Session counters: {counters:?}");
                if counters.get("total-connections") != Some(&0) {
                    return false;
                }
            }
            true
        },
        "Waiting for all vector-stores to lose all database connections",
        // The driver needs about 12s: 2s keepalive interval + 10s keepalive timeout.
        Duration::from_secs(30),
    )
    .await;

    // The new rows are not indexed while the database is unreachable.
    for client in &clients {
        let index_status = client
            .index_status(&index.keyspace, &index.index)
            .await
            .unwrap();
        assert_eq!(index_status.count, DATA_SIZE);
    }

    info!("Stop timeout simulation");
    actors.firewall.turn_off_rules().await;

    info!("Waiting till all vector-stores update indexes with new data using CDC");
    wait_for(
        || async {
            for client in &clients {
                loop {
                    let index_status = client
                        .index_status(&index.keyspace, &index.index)
                        .await
                        .unwrap();
                    info!("Current index status: {index_status:?}");
                    if index_status.count == 2 * DATA_SIZE {
                        break;
                    }
                    time::sleep(Duration::from_secs(1)).await;
                }
            }
            true
        },
        "Waiting for all vector-stores update indexes with new data using CDC",
        Duration::from_secs(30),
    )
    .await;

    info!("Drop keyspace");
    session
        .query_unpaged(format!("DROP KEYSPACE {keyspace}"), ())
        .await
        .expect("failed to drop a keyspace");
    info!("finished");
}
