/*
 * Copyright 2026-present ScyllaDB
 * SPDX-License-Identifier: LicenseRef-ScyllaDB-Source-Available-1.1
 */

//! Reads `/highlight` request bodies as a stream, one document at a time, so that the
//! FTS index highlights a document while the next one arrives.

use actson::JsonEvent;
use actson::JsonParser;
use actson::feeder::PushJsonFeeder;
use actson::options::JsonParserOptionsBuilder;
use axum::body::Body;
use axum::extract::FromRequest;
use axum::extract::Request;
use axum::http::HeaderMap;
use axum::http::StatusCode;
use axum::http::header;
use axum::response::IntoResponse;
use axum::response::Response;
use bytes::Buf;
use bytes::Bytes;
use futures::Stream;
use futures::StreamExt;
use std::time::Duration;
use tokio::sync::mpsc;
use tokio::sync::oneshot;
use tracing::debug;

const MIB: usize = 1024 * 1024;
/// Limits of a `/highlight` request.
#[derive(Clone, Copy, Debug)]
pub(crate) struct HighlightLimits {
    pub(crate) max_body_bytes: u64,
    /// Counted after JSON unescaping, once the text is read whole; until then only
    /// `max_body_bytes` bounds it. Also bounds each string and number of a skipped field.
    pub(crate) max_text_bytes: usize,
    /// tantivy copies an invalid query whole into its error, outside the memory budget.
    pub(crate) max_query_bytes: usize,
    pub(crate) max_documents: usize,
    pub(crate) max_name_bytes: usize,
    pub(crate) drain_timeout: Duration,
    /// A body that stops arriving for this long gets 408.
    pub(crate) receive_idle_timeout: Duration,
}

impl Default for HighlightLimits {
    fn default() -> Self {
        Self {
            // Bounds the work for one request: 100 MiB of text, which ScyllaDB reads at most in
            // one query, escaped up to 6 times longer. A table with clustering columns is read
            // row by row, so many large rows can come to more.
            max_body_bytes: 640 * MIB as u64,
            max_text_bytes: 100 * MIB,
            // What `/bm25` accepts within axum's default body limit.
            max_query_bytes: 2 * MIB,
            // The largest LIMIT of a BM25 query.
            max_documents: 1000,
            max_name_bytes: 4096,
            // As long as a whole body may take to arrive.
            drain_timeout: Duration::from_secs(120),
            receive_idle_timeout: Duration::from_secs(30),
        }
    }
}

#[derive(Debug, thiserror::Error)]
pub(crate) enum BodyError {
    #[error("Failed to parse the request body as JSON: {0}")]
    Syntax(String),
    #[error("Failed to deserialize the JSON body into the target type: {0}")]
    Data(String),
    #[error("a highlight document or query may be at most {max} bytes long")]
    TextTooLong { max: usize },
    #[error("a highlight request may carry at most {max} documents")]
    TooManyDocuments { max: usize },
    #[error("a field name may be at most {max} bytes long")]
    NameTooLong { max: usize },
    #[error("the highlight request body is too large")]
    BodyTooLarge,
    #[error("failed to receive the request body")]
    Receive,
    #[error("the request body stopped arriving")]
    Timeout,
    #[error("the request was answered before its body was read")]
    Cancelled,
    #[error("index.highlight request error: the index stopped after {highlighted} documents")]
    IndexStopped { highlighted: usize },
    #[error("index.highlight request error: highlighted {highlighted} of {documents} documents")]
    Incomplete {
        highlighted: usize,
        documents: usize,
    },
    #[error("failed to read the highlight request body: {0}")]
    Reader(String),
}

impl IntoResponse for BodyError {
    fn into_response(self) -> Response {
        debug!("post_index_highlight: {self}");
        let status = match self {
            BodyError::Syntax(_) | BodyError::Receive => StatusCode::BAD_REQUEST,
            BodyError::Timeout => StatusCode::REQUEST_TIMEOUT,
            BodyError::Data(_) => StatusCode::UNPROCESSABLE_ENTITY,
            BodyError::TextTooLong { .. }
            | BodyError::TooManyDocuments { .. }
            | BodyError::NameTooLong { .. }
            | BodyError::BodyTooLarge => StatusCode::PAYLOAD_TOO_LARGE,
            // `Cancelled` is never answered: the handler is gone, or `finish_reading` turns it
            // into `IndexStopped`.
            BodyError::Cancelled
            | BodyError::IndexStopped { .. }
            | BodyError::Incomplete { .. }
            | BodyError::Reader(_) => StatusCode::INTERNAL_SERVER_ERROR,
        };
        (status, self.to_string()).into_response()
    }
}

/// Discards the rest of a body after an early answer, so that a client sending the whole
/// body before reading the answer gets it instead of a reset (RFC 9112 section 9.6).
/// Whatever limit stopped the read, the client may still be sending, and discarding holds no
/// memory, so only time, and a pause as long as the idle timeout, end it.
async fn drain<S, E>(mut body: S, limits: HighlightLimits)
where
    S: Stream<Item = Result<Bytes, E>> + Unpin,
{
    let mut discarded: u64 = 0;
    let drained = tokio::time::timeout(limits.drain_timeout, async {
        loop {
            match tokio::time::timeout(limits.receive_idle_timeout, body.next()).await {
                Ok(Some(Ok(chunk))) => discarded += chunk.len() as u64,
                Ok(None) => return true,
                Ok(Some(Err(_))) | Err(_) => return false,
            }
        }
    })
    .await;
    if drained != Ok(true) {
        debug!("highlight: stopped discarding the request body after {discarded} bytes");
    }
}

/// The body of a `/highlight` request. It is read only once the handler has accepted the
/// request, so that a 403 or 404 doesn't wait for it to be parsed.
pub(crate) struct HighlightBody {
    body: Body,
    limits: HighlightLimits,
}

/// The reading task ended without telling how, as after a panic.
const READER_STOPPED: &str = "the reading task stopped unexpectedly";

/// The documents of a body, in order. They end with the body, or sooner if it is invalid.
pub(crate) type Documents = mpsc::Receiver<String>;

/// How many documents the body had, once it is read to its end, or why it wasn't.
pub(crate) type BodyEnd = oneshot::Receiver<Result<usize, BodyError>>;

impl<S: Send + Sync> FromRequest<S> for HighlightBody {
    type Rejection = Response;

    async fn from_request(req: Request, _state: &S) -> Result<Self, Self::Rejection> {
        let json = is_json_content_type(req.headers());
        let body = Self {
            body: req.into_body(),
            limits: HighlightLimits::default(),
        };
        if !json {
            body.discard();
            return Err((
                StatusCode::UNSUPPORTED_MEDIA_TYPE,
                "Expected request with `Content-Type: application/json`",
            )
                .into_response());
        }
        Ok(body)
    }
}

impl HighlightBody {
    /// For an answer given without reading the body: the rest of it is discarded.
    pub(crate) fn discard(self) {
        tokio::spawn(drain(self.body.into_data_stream(), self.limits));
    }

    /// Starts reading the body in a task of its own, and waits for the query. The documents
    /// follow as they arrive, and then how the body ended, for [`finish_reading`]. After an
    /// error, or once nobody takes the documents, the task discards the rest of the body.
    pub(crate) async fn start_reading(self) -> Result<(String, Documents, BodyEnd), BodyError> {
        let (query_tx, query) = oneshot::channel();
        let (end_tx, end) = oneshot::channel();
        let limits = self.limits;
        let body = self.body.into_data_stream();
        tokio::spawn(async move {
            let (result, rest) = read_body(body, limits, query_tx).await;
            let failed = result.is_err();
            _ = end_tx.send(result);
            if failed {
                drain(rest, limits).await;
            }
        });
        match query.await {
            Ok((query, documents)) => Ok((query, documents, end)),
            // The body ended or failed before the query.
            Err(_) => Err(match end.await {
                Ok(Err(err)) => err,
                Ok(Ok(_)) | Err(_) => BodyError::Reader(READER_STOPPED.to_string()),
            }),
        }
    }
}

/// Whether the body was valid to its end and each of its documents got an excerpt, of which
/// there are `highlighted`.
pub(crate) async fn finish_reading(end: BodyEnd, highlighted: usize) -> Result<(), BodyError> {
    match end.await {
        Ok(Ok(documents)) if documents == highlighted => Ok(()),
        Ok(Ok(documents)) => Err(BodyError::Incomplete {
            highlighted,
            documents,
        }),
        // The index stopped taking the documents.
        Ok(Err(BodyError::Cancelled)) => Err(BodyError::IndexStopped { highlighted }),
        Ok(Err(err)) => Err(err),
        Err(_) => Err(BodyError::Reader(READER_STOPPED.to_string())),
    }
}

/// Whether the request has a JSON body, as axum's `Json` extractor decides it.
fn is_json_content_type(headers: &HeaderMap) -> bool {
    let Some(content_type) = headers
        .get(header::CONTENT_TYPE)
        .and_then(|value| value.to_str().ok())
    else {
        return false;
    };
    let Ok(mime) = content_type.parse::<mime::Mime>() else {
        return false;
    };
    mime.type_() == mime::APPLICATION
        && (mime.subtype() == mime::JSON || mime.suffix() == Some(mime::JSON))
}

/// Returns the number of documents, and the body for discarding the rest of it. The query is
/// sent with the documents that follow it, or dropped if the body fails before it.
async fn read_body<S>(
    body: S,
    limits: HighlightLimits,
    query: oneshot::Sender<(String, Documents)>,
) -> (Result<usize, BodyError>, S)
where
    S: Stream<Item = Result<Bytes, axum::Error>> + Unpin,
{
    let mut reader = BodyReader {
        body,
        received: 0,
        // Skipping a field takes memory for each level, and a body may be 640 MiB. actson's
        // stack has one entry below the outer object, so 129 allows 128 levels, the outer object
        // included.
        json: JsonParser::new_with_options(
            PushJsonFeeder::new(),
            JsonParserOptionsBuilder::default()
                .with_max_depth(129)
                .build(),
        ),
        chunk: Bytes::new(),
        limits,
        state: ParseState::Query(query),
    };
    let result = reader.read().await;
    (result, reader.body)
}

/// The largest string, number or name allowed, and the error past it.
#[derive(Clone, Copy)]
struct TokenLimit {
    max: usize,
    too_long: fn(usize) -> BodyError,
}

impl TokenLimit {
    fn text(max: usize) -> Self {
        Self {
            max,
            too_long: |max| BodyError::TextTooLong { max },
        }
    }

    fn name(max: usize) -> Self {
        Self {
            max,
            too_long: |max| BodyError::NameTooLong { max },
        }
    }
}

enum Field {
    Query,
    Documents,
    Other,
}

/// Reads a body with actson, which takes the bytes as they arrive, so that a request waiting
/// for its client holds no thread.
struct BodyReader<S> {
    body: S,
    received: u64,
    json: JsonParser<PushJsonFeeder>,
    chunk: Bytes,
    limits: HighlightLimits,
    state: ParseState,
}

/// What the body is read for: the query first, then the documents.
enum ParseState {
    /// Where the query goes, with the receiver of the documents.
    Query(oneshot::Sender<(String, Documents)>),
    Documents(mpsc::Sender<String>),
}

impl<S> BodyReader<S>
where
    S: Stream<Item = Result<Bytes, axum::Error>> + Unpin,
{
    async fn read(&mut self) -> Result<usize, BodyError> {
        let mut documents = None;

        let event = self
            .next(TokenLimit::text(self.limits.max_text_bytes))
            .await?;
        if event != JsonEvent::StartObject {
            return Err(BodyError::Data(format!(
                "invalid type: {}, expected a map",
                event_name(event)
            )));
        }
        loop {
            match self
                .next(TokenLimit::name(self.limits.max_name_bytes))
                .await?
            {
                JsonEvent::FieldName => {}
                JsonEvent::EndObject => break,
                event => return Err(BodyError::Syntax(format!("unexpected {event:?}"))),
            }
            let field = match self.text()? {
                "query" => Field::Query,
                "documents" => Field::Documents,
                _ => Field::Other,
            };
            match field {
                Field::Query => {
                    let text = self.read_text(self.limits.max_query_bytes).await?;
                    // One document waits while another is highlighted.
                    let (documents_tx, documents) = mpsc::channel(1);
                    let state = ParseState::Documents(documents_tx);
                    let ParseState::Query(query) = std::mem::replace(&mut self.state, state) else {
                        return Err(BodyError::Data("duplicate field `query`".to_string()));
                    };
                    query
                        .send((text, documents))
                        .map_err(|_| BodyError::Cancelled)?;
                }
                Field::Documents => {
                    if documents.is_some() {
                        return Err(BodyError::Data("duplicate field `documents`".to_string()));
                    }
                    let ParseState::Documents(documents_tx) = &self.state else {
                        return Err(BodyError::Data(
                            "field `query` must come before field `documents`".to_string(),
                        ));
                    };
                    let documents_tx = documents_tx.clone();
                    documents = Some(self.read_documents(&documents_tx).await?);
                }
                // Skipped, as before, so that a newer ScyllaDB can add fields.
                Field::Other => self.skip_value().await?,
            }
        }
        self.read_end().await?;

        if matches!(self.state, ParseState::Query(_)) {
            return Err(BodyError::Data("missing field `query`".to_string()));
        }
        documents.ok_or_else(|| BodyError::Data("missing field `documents`".to_string()))
    }

    async fn read_documents(
        &mut self,
        documents_tx: &mpsc::Sender<String>,
    ) -> Result<usize, BodyError> {
        let event = self
            .next(TokenLimit::text(self.limits.max_text_bytes))
            .await?;
        if event != JsonEvent::StartArray {
            return Err(BodyError::Data(format!(
                "invalid type: {}, expected a sequence",
                event_name(event)
            )));
        }
        let mut count = 0;
        loop {
            let event = self
                .next(TokenLimit::text(self.limits.max_text_bytes))
                .await?;
            if event == JsonEvent::EndArray {
                return Ok(count);
            }
            count += 1;
            if count > self.limits.max_documents {
                return Err(BodyError::TooManyDocuments {
                    max: self.limits.max_documents,
                });
            }
            let document = self.string(event)?.to_owned();
            documents_tx
                .send(document)
                .await
                .map_err(|_| BodyError::Cancelled)?;
        }
    }

    async fn read_text(&mut self, max: usize) -> Result<String, BodyError> {
        let event = self.next(TokenLimit::text(max)).await?;
        Ok(self.string(event)?.to_owned())
    }

    /// The string of `event`, or why it isn't one.
    fn string(&self, event: JsonEvent) -> Result<&str, BodyError> {
        if event != JsonEvent::ValueString {
            return Err(BodyError::Data(format!(
                "invalid type: {}, expected a string",
                event_name(event)
            )));
        }
        self.text()
    }

    /// The string or number just read.
    fn text(&self) -> Result<&str, BodyError> {
        self.json
            .current_str()
            .map_err(|err| BodyError::Syntax(format!("invalid UTF-8 in a string: {err}")))
    }

    async fn skip_value(&mut self) -> Result<(), BodyError> {
        let limit = TokenLimit::text(self.limits.max_text_bytes);
        let mut depth = 0;
        loop {
            match self.next(limit).await? {
                JsonEvent::StartObject | JsonEvent::StartArray => depth += 1,
                JsonEvent::EndObject | JsonEvent::EndArray => depth -= 1,
                _ => {}
            }
            if depth == 0 {
                return Ok(());
            }
        }
    }

    /// Only whitespace may follow the object.
    async fn read_end(&mut self) -> Result<(), BodyError> {
        loop {
            match self.json.next_event() {
                Ok(Some(JsonEvent::NeedMoreInput)) => self.feed().await?,
                Ok(None) => return Ok(()),
                Ok(Some(event)) => {
                    return Err(BodyError::Syntax(format!(
                        "trailing {event:?} after the object"
                    )));
                }
                Err(err) => return Err(BodyError::Syntax(err.to_string())),
            }
        }
    }

    /// The next event, feeding the parser as the body arrives. A string, number or name may be
    /// at most `limit` bytes long, after unescaping.
    async fn next(&mut self, limit: TokenLimit) -> Result<JsonEvent, BodyError> {
        let event = loop {
            match self.json.next_event() {
                Ok(Some(JsonEvent::NeedMoreInput)) => self.feed().await?,
                Ok(Some(event)) => break event,
                Ok(None) => return Err(BodyError::Syntax("unexpected end of the body".into())),
                Err(err) => return Err(BodyError::Syntax(err.to_string())),
            }
        };
        if matches!(
            event,
            JsonEvent::FieldName
                | JsonEvent::ValueString
                | JsonEvent::ValueInt
                | JsonEvent::ValueFloat
        ) {
            // Also checks the UTF-8 of skipped strings, as serde_json did.
            if self.text()?.len() > limit.max {
                return Err((limit.too_long)(limit.max));
            }
        }
        Ok(event)
    }

    /// Gives the parser the next bytes of the body. Stops once nobody waits for the query or
    /// takes the documents.
    async fn feed(&mut self) -> Result<(), BodyError> {
        if self.chunk.is_empty() {
            // Only time waiting for the client counts as idle, not pauses of the server.
            let next = tokio::time::timeout(self.limits.receive_idle_timeout, self.body.next());
            // Whoever waits: for the query, or for the documents once it is sent.
            let abandoned = async {
                match &mut self.state {
                    ParseState::Query(query) => query.closed().await,
                    ParseState::Documents(documents) => documents.closed().await,
                }
            };
            let chunk = tokio::select! {
                biased;
                () = abandoned => return Err(BodyError::Cancelled),
                chunk = next => chunk.map_err(|_| BodyError::Timeout)?,
            };
            match chunk {
                Some(Ok(chunk)) => {
                    self.received += chunk.len() as u64;
                    if self.received > self.limits.max_body_bytes {
                        return Err(BodyError::BodyTooLarge);
                    }
                    self.chunk = chunk;
                }
                Some(Err(_)) => return Err(BodyError::Receive),
                None => {
                    self.json.feeder.done();
                    return Ok(());
                }
            }
        }
        let pushed = self.json.feeder.push_bytes(&self.chunk);
        self.chunk.advance(pushed);
        Ok(())
    }
}

/// The type of a value starting with `event`, as serde names it.
fn event_name(event: JsonEvent) -> &'static str {
    match event {
        JsonEvent::StartObject => "map",
        JsonEvent::StartArray => "sequence",
        JsonEvent::ValueString => "string",
        JsonEvent::ValueInt | JsonEvent::ValueFloat => "number",
        JsonEvent::ValueTrue | JsonEvent::ValueFalse => "boolean",
        JsonEvent::ValueNull => "null",
        JsonEvent::NeedMoreInput
        | JsonEvent::EndObject
        | JsonEvent::EndArray
        | JsonEvent::FieldName => "nothing",
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::pin::Pin;
    use std::sync::Arc;
    use std::sync::atomic::AtomicUsize;
    use std::sync::atomic::Ordering;

    fn limits() -> HighlightLimits {
        HighlightLimits {
            max_body_bytes: 1024 * 1024,
            max_text_bytes: 1000,
            max_query_bytes: 1000,
            max_documents: 3,
            ..HighlightLimits::default()
        }
    }

    type Chunks = Pin<Box<dyn Stream<Item = Result<Bytes, axum::Error>> + Send>>;

    fn chunks(parts: Vec<Bytes>) -> Chunks {
        Box::pin(futures::stream::iter(parts.into_iter().map(Ok)))
    }

    /// The query and the documents read, and the result.
    async fn read_chunks(
        body: Chunks,
        limits: &HighlightLimits,
    ) -> (Vec<String>, Result<usize, BodyError>) {
        let (query_tx, query) = oneshot::channel();
        let reading = tokio::spawn(read_body(body, *limits, query_tx));
        let mut items = Vec::new();
        if let Ok((query, mut documents)) = query.await {
            items.push(format!("query: {query}"));
            while let Some(document) = documents.recv().await {
                items.push(format!("document: {document}"));
            }
        }
        let (result, _) = reading.await.unwrap();
        (items, result)
    }

    async fn read(
        body: &[u8],
        limits: &HighlightLimits,
    ) -> (Vec<String>, Result<usize, BodyError>) {
        read_chunks(chunks(vec![Bytes::copy_from_slice(body)]), limits).await
    }

    /// Reads `body` in chunks of `size` bytes.
    async fn read_in(
        body: &[u8],
        size: usize,
        limits: &HighlightLimits,
    ) -> (Vec<String>, Result<usize, BodyError>) {
        let parts = body.chunks(size).map(Bytes::copy_from_slice).collect();
        read_chunks(chunks(parts), limits).await
    }

    #[test]
    fn is_json_content_type_decides_as_axum() {
        let decide = |content_type: &str| {
            let mut headers = HeaderMap::new();
            headers.insert(header::CONTENT_TYPE, content_type.parse().unwrap());
            is_json_content_type(&headers)
        };

        assert!(decide("application/json"));
        assert!(decide("Application/JSON; charset=utf-8"));
        assert!(decide("application/cloudevents+json"));
        assert!(!decide("text/json"));
        assert!(!decide("application/jsonx"));
        assert!(!decide(r#"application/json; charset="utf-8"#));
        assert!(!is_json_content_type(&HeaderMap::new()));
    }

    #[tokio::test]
    async fn the_rest_of_a_body_over_the_limit_is_discarded() {
        let sent = Arc::new(AtomicUsize::new(0));
        let body = futures::stream::iter(0..4).map({
            let sent = Arc::clone(&sent);
            move |_| {
                sent.fetch_add(1, Ordering::Relaxed);
                Ok::<_, axum::Error>(Bytes::from(vec![b' '; 1024]))
            }
        });
        let limits = HighlightLimits {
            max_body_bytes: 1536,
            ..HighlightLimits::default()
        };
        let (query_tx, _query) = oneshot::channel();
        let (result, rest) = read_body(body, limits, query_tx).await;
        assert!(matches!(result, Err(BodyError::BodyTooLarge)), "{result:?}");

        drain(rest, limits).await;

        assert_eq!(sent.load(Ordering::Relaxed), 4);
    }

    #[tokio::test]
    async fn discarding_stops_once_the_body_pauses_too_long() {
        let body = futures::stream::iter([Ok::<_, axum::Error>(Bytes::from_static(b" "))])
            .chain(futures::stream::pending());
        let limits = HighlightLimits {
            receive_idle_timeout: Duration::from_millis(50),
            ..limits()
        };

        let discarding = tokio::time::timeout(Duration::from_secs(5), drain(body, limits)).await;

        assert!(discarding.is_ok());
    }

    #[tokio::test]
    async fn a_body_that_stops_arriving_fails_the_read() {
        let body: Chunks = Box::pin(
            futures::stream::iter([Ok(Bytes::from_static(b"{"))]).chain(futures::stream::pending()),
        );
        let limits = HighlightLimits {
            receive_idle_timeout: Duration::from_millis(100),
            ..limits()
        };

        let (_, result) = read_chunks(body, &limits).await;

        assert!(matches!(result, Err(BodyError::Timeout)), "{result:?}");
    }

    #[tokio::test]
    async fn pauses_of_the_server_do_not_count_as_idle() {
        let (chunks_tx, mut chunks_rx) = mpsc::channel::<Result<Bytes, axum::Error>>(2);
        let chunks: Chunks = Box::pin(futures::stream::poll_fn(move |cx| chunks_rx.poll_recv(cx)));
        let limits = HighlightLimits {
            receive_idle_timeout: Duration::from_millis(500),
            ..limits()
        };
        let (query_tx, query) = oneshot::channel();
        let reading = tokio::spawn(read_body(chunks, limits, query_tx));
        chunks_tx
            .send(Ok(Bytes::from_static(
                br#"{"query":"q","documents":["a","b","#,
            )))
            .await
            .unwrap();
        let (_, mut documents) = query.await.unwrap();

        // The reader waits for a document to be taken, not for the client.
        tokio::time::sleep(Duration::from_millis(600)).await;
        assert_eq!(documents.recv().await.unwrap(), "a");
        assert_eq!(documents.recv().await.unwrap(), "b");
        tokio::spawn(async move {
            tokio::time::sleep(Duration::from_millis(20)).await;
            chunks_tx
                .send(Ok(Bytes::from_static(br#""c"]}"#)))
                .await
                .unwrap();
        });

        assert_eq!(documents.recv().await.unwrap(), "c");
        assert_eq!(reading.await.unwrap().0.unwrap(), 3);
    }

    #[tokio::test]
    async fn query_comes_first_then_documents_in_order() {
        let (items, result) = read(
            br#"{"query":"q","documents":["a","b\n\u00e9\ud83d\ude00"]}"#,
            &limits(),
        )
        .await;

        assert_eq!(result.unwrap(), 2);
        assert_eq!(items, ["query: q", "document: a", "document: b\né😀"]);
    }

    #[tokio::test]
    async fn a_body_in_chunks_of_one_byte_is_read() {
        let body = r#" { "query" : "q\u00e9" , "x" : [ 1.5 , { "y" : null } ] , "documents" : [ "a\"b" , "zażółć 😀" ] } "#;

        let (items, result) = read_in(body.as_bytes(), 1, &limits()).await;

        assert_eq!(result.unwrap(), 2);
        assert_eq!(
            items,
            ["query: qé", "document: a\"b", "document: zażółć 😀"]
        );
    }

    #[tokio::test]
    async fn documents_before_the_query_are_rejected() {
        let (items, result) = read(br#"{"documents":["a","b"],"query":"q"}"#, &limits()).await;

        assert!(matches!(result, Err(BodyError::Data(_))), "{result:?}");
        assert!(items.is_empty(), "{items:?}");
    }

    #[tokio::test]
    async fn unknown_fields_are_skipped() {
        let (items, result) = read(
            br#"{"x":[1,{"y":null}],"query":"q","documents":[],"z":"w"}"#,
            &limits(),
        )
        .await;

        assert_eq!(result.unwrap(), 0);
        assert_eq!(items, ["query: q"]);
    }

    #[tokio::test]
    async fn too_many_documents_are_too_large() {
        let (items, result) =
            read(br#"{"query":"q","documents":["a","b","c","d"]}"#, &limits()).await;

        assert!(
            matches!(result, Err(BodyError::TooManyDocuments { max: 3 })),
            "{result:?}"
        );
        assert_eq!(
            items.len(),
            4,
            "the documents before the limit were sent: {items:?}"
        );
    }

    #[tokio::test]
    async fn a_document_over_the_limit_is_too_large() {
        let body = format!(
            r#"{{"query":"q","documents":["a","{}"]}}"#,
            "x".repeat(1001)
        );

        let (items, result) = read(body.as_bytes(), &limits()).await;

        assert!(
            matches!(result, Err(BodyError::TextTooLong { max: 1000 })),
            "{result:?}"
        );
        assert_eq!(items, ["query: q", "document: a"]);
    }

    #[tokio::test]
    async fn a_document_is_limited_after_unescaping() {
        // 1000 quotes, escaped to 2000 bytes, then one more.
        let quotes = |n: usize| r#"\""#.repeat(n);
        let at_limit = format!(r#"{{"query":"q","documents":["{}"]}}"#, quotes(1000));
        let over = format!(r#"{{"query":"q","documents":["{}"]}}"#, quotes(1001));

        let (items, at_limit) = read_in(at_limit.as_bytes(), 100, &limits()).await;
        let (_, over) = read_in(over.as_bytes(), 100, &limits()).await;

        assert_eq!(at_limit.unwrap(), 1);
        assert_eq!(items[1].len(), "document: ".len() + 1000);
        assert!(
            matches!(over, Err(BodyError::TextTooLong { max: 1000 })),
            "{over:?}"
        );
    }

    /// A text is measured once it is read whole, so one that never ends runs into the limit of
    /// the body.
    #[tokio::test]
    async fn a_document_that_never_ends_is_stopped_by_the_body_limit() {
        let limits = HighlightLimits {
            max_text_bytes: 100,
            max_body_bytes: 64 * 1024,
            ..limits()
        };
        let head = Bytes::from_static(br#"{"query":"q","documents":[""#);
        let body: Chunks = Box::pin(futures::stream::iter([Ok(head)]).chain(
            futures::stream::repeat_with(|| Ok(Bytes::from(vec![b'x'; 1024]))),
        ));

        let (_, result) = read_chunks(body, &limits).await;

        assert!(matches!(result, Err(BodyError::BodyTooLarge)), "{result:?}");
    }

    /// Only `{` or `[` is valid there, but actson reads a string whole before it tells.
    #[rstest::rstest]
    #[case::the_body("")]
    #[case::the_documents(r#"{"query":"q","documents":"#)]
    #[tokio::test]
    async fn a_long_string_where_a_value_starts_is_too_large(#[case] head: &str) {
        let limits = HighlightLimits {
            max_text_bytes: 100,
            ..limits()
        };
        let body = format!(r#"{head}"{}""#, "x".repeat(101));

        let (_, result) = read(body.as_bytes(), &limits).await;

        assert!(
            matches!(result, Err(BodyError::TextTooLong { max: 100 })),
            "{result:?}"
        );
    }

    #[tokio::test]
    async fn a_query_has_a_lower_limit_than_a_document() {
        let limits = HighlightLimits {
            max_query_bytes: 10,
            ..limits()
        };
        let body = format!(r#"{{"query":"{}","documents":[]}}"#, "x".repeat(11));

        let (_, result) = read(body.as_bytes(), &limits).await;

        assert!(
            matches!(result, Err(BodyError::TextTooLong { max: 10 })),
            "{result:?}"
        );
    }

    #[tokio::test]
    async fn a_query_over_the_limit_is_too_large() {
        let body = format!(r#"{{"query":"{}","documents":[]}}"#, "x".repeat(1001));

        let (_, result) = read(body.as_bytes(), &limits()).await;

        assert!(
            matches!(result, Err(BodyError::TextTooLong { .. })),
            "{result:?}"
        );
    }

    #[tokio::test]
    async fn a_document_at_the_limit_is_read() {
        let body = format!(r#"{{"query":"q","documents":["{}"]}}"#, "x".repeat(1000));

        let (items, result) = read(body.as_bytes(), &limits()).await;

        assert_eq!(result.unwrap(), 1);
        assert_eq!(items[1].len(), "document: ".len() + 1000);
    }

    #[tokio::test]
    async fn a_field_name_over_the_limit_is_too_large() {
        let limits = HighlightLimits {
            max_name_bytes: 100,
            ..limits()
        };
        let body = format!(
            r#"{{"{}":0,"query":"q","documents":[]}}"#,
            "x".repeat(10_000)
        );

        let (_, result) = read(body.as_bytes(), &limits).await;

        assert!(
            matches!(result, Err(BodyError::NameTooLong { max: 100 })),
            "{result:?}"
        );
    }

    #[tokio::test]
    async fn long_names_inside_a_skipped_field_are_skipped() {
        let limits = HighlightLimits {
            max_name_bytes: 100,
            ..limits()
        };
        let body = format!(
            r#"{{"x":{{"{}":0}},"query":"q","documents":["a"]}}"#,
            "x".repeat(900)
        );

        let (items, result) = read(body.as_bytes(), &limits).await;

        assert_eq!(result.unwrap(), 1);
        assert_eq!(items, ["query: q", "document: a"]);
    }

    #[tokio::test]
    async fn a_skipped_string_over_the_document_limit_is_too_large() {
        let body = format!(
            r#"{{"x":["{}"],"query":"q","documents":["a"]}}"#,
            "x".repeat(1001)
        );

        let (_, result) = read(body.as_bytes(), &limits()).await;

        assert!(
            matches!(result, Err(BodyError::TextTooLong { max: 1000 })),
            "{result:?}"
        );
    }

    /// serde_json didn't check them; actson reads them whole, like the documents.
    #[tokio::test]
    async fn invalid_utf8_in_a_skipped_field_is_rejected() {
        let (_, result) = read(
            b"{\"x\":\"\xff\",\"query\":\"q\",\"documents\":[]}",
            &limits(),
        )
        .await;

        assert!(matches!(result, Err(BodyError::Syntax(_))), "{result:?}");
    }

    #[tokio::test]
    async fn field_names_within_the_limit_are_read() {
        let limits = HighlightLimits {
            max_name_bytes: 100,
            ..limits()
        };
        let body = format!(
            r#"{{"{}":0,"query":"q","documents":["a"]}}"#,
            "x".repeat(90)
        );

        let (items, result) = read(body.as_bytes(), &limits).await;

        assert_eq!(result.unwrap(), 1);
        assert_eq!(items, ["query: q", "document: a"]);
    }

    #[tokio::test]
    async fn skipping_a_field_stops_once_nobody_takes_the_documents() {
        let sent = Arc::new(AtomicUsize::new(0));
        let body = format!(
            r#"{{"query":"q","x":"{}","documents":["a"]}}"#,
            "x".repeat(100_000)
        );
        let parts: Vec<_> = body
            .as_bytes()
            .chunks(1024)
            .map(Bytes::copy_from_slice)
            .collect();
        let (query_tx, query) = oneshot::channel();
        // The query is in the first part: the documents are dropped as the second is read.
        let mut query = Some(query);
        let body = futures::stream::iter(parts).enumerate().map({
            let sent = Arc::clone(&sent);
            move |(i, part)| {
                sent.fetch_add(1, Ordering::Relaxed);
                if i == 1 {
                    drop(query.take());
                }
                Ok::<_, axum::Error>(part)
            }
        });

        // The skipped string fits, so that only the dropped documents stop the read.
        let limits = HighlightLimits {
            max_text_bytes: 200_000,
            ..limits()
        };

        let (result, _) = read_body(body, limits, query_tx).await;

        assert!(matches!(result, Err(BodyError::Cancelled)), "{result:?}");
        assert!(sent.load(Ordering::Relaxed) < 10, "read {sent:?} chunks");
    }

    #[tokio::test]
    async fn stopping_at_the_end_of_the_body_is_cancelled() {
        let (query_tx, query) = oneshot::channel();
        // The whole object, then whitespace, once nobody takes the documents.
        let mut query = Some(query);
        let parts = [
            Bytes::from_static(br#"{"query":"q","documents":[]}"#),
            Bytes::from_static(b" \n"),
        ];
        let body = futures::stream::iter(parts).map(move |part| {
            if part.starts_with(b" ") {
                drop(query.take());
            }
            Ok::<_, axum::Error>(part)
        });

        let (result, _) = read_body(body, limits(), query_tx).await;

        assert!(matches!(result, Err(BodyError::Cancelled)), "{result:?}");
    }

    #[tokio::test]
    async fn reading_stops_once_nobody_waits_for_the_query() {
        let (query_tx, query) = oneshot::channel();
        drop(query);
        let body = chunks(vec![Bytes::from_static(
            br#"{"query":"q","documents":["a"]}"#,
        )]);

        let (result, _) = read_body(body, limits(), query_tx).await;

        assert!(matches!(result, Err(BodyError::Cancelled)), "{result:?}");
    }

    #[tokio::test]
    async fn reading_before_the_query_stops_once_nobody_waits_for_it() {
        let sent = Arc::new(AtomicUsize::new(0));
        let body = format!(
            r#"{{"x":"{}","query":"q","documents":["a"]}}"#,
            "x".repeat(100_000)
        );
        let parts: Vec<_> = body
            .as_bytes()
            .chunks(1024)
            .map(Bytes::copy_from_slice)
            .collect();
        let body = futures::stream::iter(parts).map({
            let sent = Arc::clone(&sent);
            move |part| {
                sent.fetch_add(1, Ordering::Relaxed);
                Ok::<_, axum::Error>(part)
            }
        });
        let limits = HighlightLimits {
            max_text_bytes: 200_000,
            ..limits()
        };
        let (query_tx, query) = oneshot::channel();
        drop(query);

        let (result, _) = read_body(body, limits, query_tx).await;

        assert!(matches!(result, Err(BodyError::Cancelled)), "{result:?}");
        assert!(sent.load(Ordering::Relaxed) < 10, "read {sent:?} chunks");
    }

    /// A body of `parts` that tells when it was read to the end.
    fn body_read_to_the_end(parts: Vec<Bytes>) -> (Body, oneshot::Receiver<()>) {
        let (end_tx, end) = oneshot::channel();
        let end_tx = std::sync::Mutex::new(Some(end_tx));
        let tail = futures::stream::poll_fn(move |_| {
            if let Some(end_tx) = end_tx.lock().unwrap().take() {
                _ = end_tx.send(());
            }
            std::task::Poll::Ready(None)
        });
        let body = futures::stream::iter(parts.into_iter().map(Ok::<_, axum::Error>)).chain(tail);
        (Body::from_stream(body), end)
    }

    fn highlight_body(parts: Vec<Bytes>) -> (HighlightBody, oneshot::Receiver<()>) {
        let (body, end) = body_read_to_the_end(parts);
        let body = HighlightBody {
            body,
            limits: limits(),
        };
        (body, end)
    }

    async fn read_to_the_end(end: oneshot::Receiver<()>) {
        tokio::time::timeout(Duration::from_secs(5), end)
            .await
            .unwrap()
            .unwrap();
    }

    #[tokio::test]
    async fn an_error_before_the_query_is_answered_instead_of_it() {
        let (body, read_end) = highlight_body(vec![
            Bytes::from_static(br#"{"documents":["a"],"#),
            Bytes::from(vec![b' '; 1024]),
        ]);

        let started = body.start_reading().await;

        assert!(matches!(started, Err(BodyError::Data(_))), "{started:?}");
        // The rest of the body is discarded.
        read_to_the_end(read_end).await;
    }

    #[tokio::test]
    async fn an_error_after_the_query_ends_the_documents_and_the_reading() {
        let (body, read_end) = highlight_body(vec![
            Bytes::from_static(br#"{"query":"q","documents":["a"]x"#),
            Bytes::from(vec![b' '; 1024]),
        ]);

        let (query, mut documents, end) = body.start_reading().await.unwrap();

        assert_eq!(query, "q");
        assert_eq!(documents.recv().await.unwrap(), "a");
        assert!(documents.recv().await.is_none());
        let finished = finish_reading(end, 1).await;
        assert!(
            matches!(finished, Err(BodyError::Syntax(_))),
            "{finished:?}"
        );
        read_to_the_end(read_end).await;
    }

    #[tokio::test]
    async fn a_body_with_each_document_highlighted_finishes() {
        let (body, _) = highlight_body(vec![Bytes::from_static(
            br#"{"query":"q","documents":["a","b"]}"#,
        )]);

        let (_, mut documents, end) = body.start_reading().await.unwrap();
        let mut highlighted = 0;
        while documents.recv().await.is_some() {
            highlighted += 1;
        }

        assert!(finish_reading(end, highlighted).await.is_ok());
    }

    #[tokio::test]
    async fn fewer_excerpts_than_documents_fail_the_reading() {
        let (body, _) = highlight_body(vec![Bytes::from_static(
            br#"{"query":"q","documents":["a","b"]}"#,
        )]);

        let (_, mut documents, end) = body.start_reading().await.unwrap();
        while documents.recv().await.is_some() {}

        let finished = finish_reading(end, 1).await;
        assert!(
            matches!(
                finished,
                Err(BodyError::Incomplete {
                    highlighted: 1,
                    documents: 2
                })
            ),
            "{finished:?}"
        );
    }

    #[tokio::test]
    async fn an_index_that_stops_taking_documents_fails_the_reading() {
        // The first document waits in the channel and the second for its place.
        let (body, read_end) = highlight_body(vec![
            Bytes::from_static(br#"{"query":"q","documents":["a","b","#),
            Bytes::from_static(br#""c"]}"#),
        ]);

        let (_, documents, end) = body.start_reading().await.unwrap();
        drop(documents);

        let finished = finish_reading(end, 0).await;
        assert!(
            matches!(finished, Err(BodyError::IndexStopped { highlighted: 0 })),
            "{finished:?}"
        );
        // The rest of the body is discarded.
        read_to_the_end(read_end).await;
    }

    /// The answers of the `Json` extractor before: the bodies it accepted, and 400 or 422 for
    /// the others.
    #[tokio::test]
    async fn answers_bodies_as_the_json_extractor_did() {
        use serde_json::error::Category;

        let deep = format!(
            r#"{{"query":"q","x":{}{},"documents":["a"]}}"#,
            "[".repeat(100),
            "]".repeat(100)
        );
        let cases: &[(&str, &[u8])] = &[
            ("valid", br#"{"query":"q","documents":["a","b"]}"#),
            ("empty documents", br#"{"query":"q","documents":[]}"#),
            (
                "whitespace around",
                b" \n{ \"query\" : \"q\" , \"documents\" : [ \"a\" ] } \n",
            ),
            (
                "escapes",
                br#"{"query":"\"q\\","documents":["\t\/\b\f\r\u0000"]}"#,
            ),
            (
                "duplicate query",
                br#"{"query":"q","query":"r","documents":["a"]}"#,
            ),
            (
                "duplicate documents",
                br#"{"query":"q","documents":[],"documents":["a"]}"#,
            ),
            (
                "unknown field",
                br#"{"query":"q","x":[1,{"y":2}],"documents":["a"]}"#,
            ),
            ("nested unknown field", deep.as_bytes()),
            ("trailing data", br#"{"query":"q","documents":["a"]} x"#),
            ("second object", br#"{"query":"q","documents":["a"]}{}"#),
            (
                "trailing comma in array",
                br#"{"query":"q","documents":["a",]}"#,
            ),
            (
                "trailing comma in object",
                br#"{"query":"q","documents":["a"],}"#,
            ),
            ("comment", br#"{"query":"q",/*c*/"documents":["a"]}"#),
            ("bad escape", br#"{"query":"q","documents":["\x"]}"#),
            (
                "raw control char",
                b"{\"query\":\"q\",\"documents\":[\"a\x01b\"]}",
            ),
            (
                "invalid utf8",
                b"{\"query\":\"q\",\"documents\":[\"\xff\"]}",
            ),
            (
                "surrogate pair",
                br#"{"query":"q","documents":["\ud83d\ude00"]}"#,
            ),
            (
                "lone high surrogate",
                br#"{"query":"q","documents":["\ud800"]}"#,
            ),
            (
                "high surrogate before another escape",
                br#"{"query":"q","documents":["\ud800\n"]}"#,
            ),
            (
                "lone low surrogate",
                br#"{"query":"q","documents":["\udc00"]}"#,
            ),
            ("number document", br#"{"query":"q","documents":[1]}"#),
            ("null document", br#"{"query":"q","documents":[null]}"#),
            ("null documents", br#"{"query":"q","documents":null}"#),
            ("number query", br#"{"query":1,"documents":[]}"#),
            ("missing query", br#"{"documents":["a"]}"#),
            ("missing documents", br#"{"query":"q"}"#),
            ("empty body", b""),
            ("truncated", br#"{"query":"q","documents":["a""#),
            ("truncated string", br#"{"query":"q","documents":["a"#),
        ];
        let mut failures = Vec::new();
        for (name, body) in cases {
            let serde = serde_json::from_slice::<httpapi::PostIndexHighlightRequest>(body)
                .map(|_| ())
                .map_err(|err| err.classify());
            let (_, ours) = read(body, &HighlightLimits::default()).await;
            let same = matches!(
                (&serde, &ours),
                (Ok(()), Ok(_))
                    | (Err(Category::Data), Err(BodyError::Data(_)))
                    | (
                        Err(Category::Syntax | Category::Eof),
                        Err(BodyError::Syntax(_))
                    )
            );
            if !same {
                failures.push(format!("{name}: serde_json {serde:?}, streaming {ours:?}"));
            }
        }

        assert!(failures.is_empty(), "{failures:#?}");
    }

    /// serde's derived `Deserialize` takes this; no client sends it.
    #[tokio::test]
    async fn rejects_the_request_written_as_an_array() {
        let body = br#"["q",["a"]]"#;
        assert!(serde_json::from_slice::<httpapi::PostIndexHighlightRequest>(body).is_ok());

        let (_, result) = read(body, &HighlightLimits::default()).await;

        assert!(matches!(result, Err(BodyError::Data(_))), "{result:?}");
    }

    /// The `Json` extractor accepted any depth here; see `read_body`.
    #[tokio::test]
    async fn rejects_an_unknown_field_nested_over_128_levels() {
        let nested = |depth: usize| {
            format!(
                r#"{{"query":"q","x":{}{},"documents":["a"]}}"#,
                "[".repeat(depth),
                "]".repeat(depth)
            )
        };
        let deepest = nested(127);
        let too_deep = nested(128);
        assert!(
            serde_json::from_slice::<httpapi::PostIndexHighlightRequest>(too_deep.as_bytes())
                .is_ok()
        );

        let (_, deepest) = read(deepest.as_bytes(), &HighlightLimits::default()).await;
        let (_, too_deep) = read(too_deep.as_bytes(), &HighlightLimits::default()).await;

        assert!(deepest.is_ok(), "{deepest:?}");
        assert!(
            matches!(too_deep, Err(BodyError::Syntax(_))),
            "{too_deep:?}"
        );
    }

    #[tokio::test]
    async fn the_body_limit_fails_the_read() {
        let body = chunks(vec![
            Bytes::from_static(br#"{"query":"q","documents":["#),
            Bytes::from(vec![b' '; 100]),
        ]);
        let limits = HighlightLimits {
            max_body_bytes: 50,
            ..limits()
        };

        let (_, result) = read_chunks(body, &limits).await;

        assert!(matches!(result, Err(BodyError::BodyTooLarge)), "{result:?}");
    }
}
