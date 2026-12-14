/*
 * Copyright 2025-present ScyllaDB
 * SPDX-License-Identifier: LicenseRef-ScyllaDB-Source-Available-1.1
 */

use httpapi::ColumnName;
use httpapi::Distance;
use httpapi::IndexInfo;
use httpapi::IndexName;
use httpapi::InfoResponse;
use httpapi::KeyspaceName;
use httpapi::Limit;
use httpapi::NodeStatus;
use httpapi::PostIndexAnnFilter;
use httpapi::PostIndexAnnRequest;
use httpapi::PostIndexAnnResponse;
use httpapi::PostIndexBm25Request;
use httpapi::PostIndexBm25Response;
use httpapi::PostIndexHighlightRequest;
use httpapi::PostIndexHighlightResponse;
use httpapi::PostIndexLikeRequest;
use httpapi::PostIndexLikeResponse;
use httpapi::SimilarityScore;
use httpapi::Vector;
use reqwest::Client;
use serde::Serialize;
use serde_json::Value;
use std::collections::BTreeMap;
use std::collections::HashMap;
use std::net::SocketAddr;

#[derive(Debug, Clone)]
pub struct HttpClient {
    client: Client,
    url_api: String,
    url_internals_api: String,
}

impl HttpClient {
    pub fn new(addr: SocketAddr) -> Self {
        Self {
            url_api: format!("http://{addr}/api/v1"),
            url_internals_api: format!("http://{addr}/api/internals"),
            client: Client::new(),
        }
    }

    pub fn url(&self) -> &str {
        self.url_api.as_str()
    }

    pub async fn indexes(&self) -> Vec<IndexInfo> {
        self.client
            .get(format!("{}/indexes", self.url_api))
            .send()
            .await
            .unwrap()
            .json()
            .await
            .unwrap()
    }

    pub async fn ann(
        &self,
        keyspace_name: &KeyspaceName,
        index_name: &IndexName,
        vector: Vector,
        filter: Option<PostIndexAnnFilter>,
        limit: Limit,
    ) -> (
        HashMap<ColumnName, Vec<Value>>,
        Vec<Distance>,
        Vec<SimilarityScore>,
    ) {
        let resp = self
            .post_ann(keyspace_name, index_name, vector, filter, limit)
            .await
            .json::<PostIndexAnnResponse>()
            .await
            .unwrap();
        (resp.primary_keys, resp.distances, resp.similarity_scores)
    }

    pub async fn post_ann(
        &self,
        keyspace_name: &KeyspaceName,
        index_name: &IndexName,
        vector: Vector,
        filter: Option<PostIndexAnnFilter>,
        limit: Limit,
    ) -> reqwest::Response {
        let request = PostIndexAnnRequest {
            vector,
            filter,
            limit,
            routing: true,
            return_columns: vec![],
        };
        self.post_ann_data(keyspace_name, index_name, &request)
            .await
    }

    pub async fn post_ann_data<T: Serialize>(
        &self,
        keyspace_name: &KeyspaceName,
        index_name: &IndexName,
        data: &T,
    ) -> reqwest::Response {
        self.client
            .post(format!(
                "{}/indexes/{}/{}/ann",
                self.url_api, keyspace_name, index_name
            ))
            .json(data)
            .send()
            .await
            .unwrap()
    }

    pub async fn bm25(
        &self,
        keyspace_name: &KeyspaceName,
        index_name: &IndexName,
        query: String,
        limit: Limit,
    ) -> (HashMap<ColumnName, Vec<Value>>, Vec<f32>) {
        let resp = self
            .post_bm25(keyspace_name, index_name, query, limit)
            .await
            .json::<PostIndexBm25Response>()
            .await
            .unwrap();
        (resp.primary_keys, resp.scores)
    }

    pub async fn post_bm25(
        &self,
        keyspace_name: &KeyspaceName,
        index_name: &IndexName,
        query: String,
        limit: Limit,
    ) -> reqwest::Response {
        let request = PostIndexBm25Request {
            query,
            filter: None,
            limit,
            routing: true,
        };
        self.post_bm25_data(keyspace_name, index_name, &request)
            .await
    }

    pub async fn post_bm25_data<T: Serialize>(
        &self,
        keyspace_name: &KeyspaceName,
        index_name: &IndexName,
        data: &T,
    ) -> reqwest::Response {
        self.client
            .post(format!(
                "{}/indexes/{}/{}/bm25",
                self.url_api, keyspace_name, index_name
            ))
            .json(data)
            .send()
            .await
            .unwrap()
    }

    pub async fn highlight(
        &self,
        keyspace_name: &KeyspaceName,
        index_name: &IndexName,
        query: String,
        documents: Vec<String>,
    ) -> Vec<Option<String>> {
        self.post_highlight(keyspace_name, index_name, query, documents)
            .await
            .json::<PostIndexHighlightResponse>()
            .await
            .unwrap()
            .highlights
    }

    pub async fn post_highlight(
        &self,
        keyspace_name: &KeyspaceName,
        index_name: &IndexName,
        query: String,
        documents: Vec<String>,
    ) -> reqwest::Response {
        let request = PostIndexHighlightRequest { query, documents };
        self.client
            .post(format!(
                "{}/indexes/{}/{}/highlight",
                self.url_api, keyspace_name, index_name
            ))
            .json(&request)
            .send()
            .await
            .unwrap()
    }

    pub async fn like(
        &self,
        keyspace_name: &KeyspaceName,
        index_name: &IndexName,
        pattern: String,
        limit: Limit,
    ) -> HashMap<ColumnName, Vec<Value>> {
        let resp = self
            .post_like(keyspace_name, index_name, pattern, limit)
            .await
            .json::<PostIndexLikeResponse>()
            .await
            .unwrap();
        resp.primary_keys
    }

    pub async fn post_like(
        &self,
        keyspace_name: &KeyspaceName,
        index_name: &IndexName,
        pattern: String,
        limit: Limit,
    ) -> reqwest::Response {
        let request = PostIndexLikeRequest {
            pattern,
            filter: None,
            limit,
            routing: true,
        };
        self.post_like_data(keyspace_name, index_name, &request)
            .await
    }

    pub async fn post_like_data<T: Serialize>(
        &self,
        keyspace_name: &KeyspaceName,
        index_name: &IndexName,
        data: &T,
    ) -> reqwest::Response {
        self.client
            .post(format!(
                "{}/indexes/{}/{}/like",
                self.url_api, keyspace_name, index_name
            ))
            .json(data)
            .send()
            .await
            .unwrap()
    }

    pub async fn index_status(
        &self,
        keyspace_name: &KeyspaceName,
        index_name: &IndexName,
    ) -> anyhow::Result<IndexInfo> {
        let response = self
            .client
            .get(format!(
                "{}/indexes/{}/{}/status",
                self.url_api, keyspace_name, index_name
            ))
            .send()
            .await?;

        if response.status().is_success() {
            Ok(response.json::<IndexInfo>().await?)
        } else {
            let status = response.status();
            let error_text = response.text().await?;
            Err(anyhow::anyhow!("HTTP {status}: {error_text}"))
        }
    }

    pub async fn index_info(
        &self,
        keyspace_name: &KeyspaceName,
        index_name: &IndexName,
    ) -> anyhow::Result<IndexInfo> {
        let response = self
            .client
            .get(format!(
                "{}/indexes/{}/{}",
                self.url_api, keyspace_name, index_name
            ))
            .send()
            .await?;

        if response.status().is_success() {
            Ok(response.json::<IndexInfo>().await?)
        } else {
            let status = response.status();
            let error_text = response.text().await?;
            Err(anyhow::anyhow!("HTTP {status}: {error_text}"))
        }
    }

    pub async fn info(&self) -> InfoResponse {
        self.client
            .get(format!("{}/info", self.url_api))
            .send()
            .await
            .unwrap()
            .json()
            .await
            .unwrap()
    }

    pub async fn status(&self) -> anyhow::Result<NodeStatus> {
        Ok(self
            .client
            .get(format!("{}/status", self.url_api))
            .send()
            .await?
            .json()
            .await?)
    }

    pub async fn internals_counters(&self) -> anyhow::Result<BTreeMap<String, u64>> {
        Ok(self
            .client
            .get(format!("{}/counters", self.url_internals_api))
            .send()
            .await?
            .json()
            .await?)
    }

    pub async fn internals_clear_counters(&self) -> anyhow::Result<()> {
        self.client
            .delete(format!("{}/counters", self.url_internals_api))
            .send()
            .await?;
        Ok(())
    }

    pub async fn internals_start_counter(&self, id: String) -> anyhow::Result<()> {
        self.client
            .put(format!("{}/counters/{id}", self.url_internals_api))
            .send()
            .await?;
        Ok(())
    }

    pub async fn internals_session_counters(&self) -> anyhow::Result<BTreeMap<String, u64>> {
        Ok(self
            .client
            .get(format!("{}/session-counters", self.url_internals_api))
            .send()
            .await?
            .json()
            .await?)
    }

    pub async fn get_metrics_text(&self) -> String {
        self.client
            .get(format!(
                "{}/metrics",
                self.url_api.trim_end_matches("/api/v1")
            ))
            .send()
            .await
            .unwrap()
            .text()
            .await
            .unwrap()
    }
}
