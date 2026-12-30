// Project:   scalo
// File:      crates/scalo/tests/integration/http_client_options.rs
// Purpose:   Per-call hooks on the HttpClient retry loop
// Language:  Rust
//
// License:   Apache-2.0
// Copyright: (c) 2026 HYPERI PTY LIMITED

//! `send_signed_with`: the observer, the body-aware classifier and ignored
//! statuses, against an axum router on an ephemeral port that answers each
//! route from a script and counts its hits.

use std::collections::HashMap;
use std::net::SocketAddr;
use std::sync::{Arc, Mutex};

use axum::Router;
use axum::extract::{Path, State};
use axum::http::StatusCode;
use axum::response::{IntoResponse, Response};
use axum::routing::any;
use reqwest::Method;
use scalo::http_client::{
    AttemptOutcome, HttpClient, HttpClientConfig, RetryDecision, SendOptions, Unsigned,
};

/// A route's answers in order, the last repeating, and its hit count.
type Scripts = Arc<Mutex<HashMap<String, (Vec<(u16, &'static str)>, u32)>>>;

async fn answer(State(scripts): State<Scripts>, Path(route): Path<String>) -> Response {
    let (status, body) = {
        let mut scripts = scripts.lock().unwrap();
        let (script, hits) = scripts.get_mut(&route).expect("a scripted route");
        let index = (*hits as usize).min(script.len() - 1);
        *hits += 1;
        script[index]
    };
    (
        StatusCode::from_u16(status).unwrap(),
        [("x-quota-remaining", (100 - i32::from(status)).to_string())],
        body,
    )
        .into_response()
}

/// A server answering `/<route>` from `scripts`.
async fn fixture(routes: &[(&str, &[(u16, &'static str)])]) -> (SocketAddr, Scripts) {
    let scripts: Scripts = Arc::new(Mutex::new(
        routes
            .iter()
            .map(|(route, script)| ((*route).to_owned(), (script.to_vec(), 0)))
            .collect(),
    ));
    let app = Router::new()
        .route("/{route}", any(answer))
        .with_state(Arc::clone(&scripts));
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();
    tokio::spawn(async move { axum::serve(listener, app).await.unwrap() });
    (addr, scripts)
}

fn hits(scripts: &Scripts, route: &str) -> u32 {
    scripts.lock().unwrap()[route].1
}

fn client(max_retries: u32) -> HttpClient {
    HttpClient::new(HttpClientConfig {
        max_retries,
        min_retry_interval_ms: 1,
        max_retry_interval_ms: 20,
        ..Default::default()
    })
    .unwrap()
}

async fn send(
    client: &HttpClient,
    method: Method,
    url: String,
    options: &SendOptions,
) -> reqwest::Response {
    client
        .send_signed_with(method, &url, None, |request| request, &Unsigned, options)
        .await
        .unwrap()
}

/// The classifier retries what the table would not, stops what it would
/// retry, defers on `Default`, and the default options change nothing.
#[tokio::test]
async fn a_classifier_overrules_the_status_table_by_status_and_body() {
    let (addr, scripts) = fixture(&[
        ("throttled-400", &[(400, "throttled"), (200, "served")]),
        ("maintenance", &[(503, "maintenance")]),
        ("flaky", &[(503, "come back"), (200, "served")]),
        ("denied", &[(403, "denied")]),
    ])
    .await;
    let classify = |rejected: &scalo::http_client::Rejected<'_>| {
        let text = String::from_utf8_lossy(rejected.body).into_owned();
        match text.as_str() {
            "throttled" => RetryDecision::Retry,
            "maintenance" => RetryDecision::Stop,
            _ => RetryDecision::Default,
        }
    };
    let options = SendOptions::new().classify(classify);
    let client = client(3);

    // (route, status returned, body returned, hits)
    let cases = [
        ("throttled-400", 200, "served", 2),
        ("maintenance", 503, "maintenance", 1),
        ("flaky", 200, "served", 2),
        ("denied", 403, "denied", 1),
    ];
    for (route, status, body, want_hits) in cases {
        let response = send(
            &client,
            Method::GET,
            format!("http://{addr}/{route}"),
            &options,
        )
        .await;
        assert_eq!(response.status(), status, "{route}: status");
        assert_eq!(response.text().await.unwrap(), body, "{route}: body");
        assert_eq!(hits(&scripts, route), want_hits, "{route}: hits");
    }

    let (addr, scripts) = fixture(&[("always", &[(503, "down")])]).await;
    let plain = send(
        &client,
        Method::GET,
        format!("http://{addr}/always"),
        &SendOptions::default(),
    )
    .await;
    assert_eq!(
        plain.status(),
        503,
        "retries spent, the last response comes back"
    );
    assert_eq!(
        hits(&scripts, "always"),
        4,
        "1 attempt and 3 retries, as send_signed does"
    );
}

/// A `Retry` verdict is still bound by the method's replay rule and by
/// `max_retries`.
#[tokio::test]
async fn a_retry_verdict_keeps_the_replay_rule_and_the_retry_cap() {
    let (addr, scripts) = fixture(&[
        ("post", &[(400, "throttled"), (200, "served")]),
        ("forever", &[(400, "throttled")]),
    ])
    .await;
    let options = SendOptions::new().classify(|_| RetryDecision::Retry);
    let client = client(2);

    let posted = send(
        &client,
        Method::POST,
        format!("http://{addr}/post"),
        &options,
    )
    .await;
    assert_eq!(
        posted.status(),
        400,
        "a POST is not replayed without the opt-in"
    );
    assert_eq!(hits(&scripts, "post"), 1);

    let got = send(
        &client,
        Method::GET,
        format!("http://{addr}/forever"),
        &options,
    )
    .await;
    assert_eq!(got.status(), 400);
    assert_eq!(hits(&scripts, "forever"), 3, "1 attempt and max_retries");
}

/// The classifier is handed the start of the body and the headers, and the
/// response it lets through carries that much body.
#[tokio::test]
async fn the_classifier_reads_a_bounded_body_and_hands_it_back() {
    let (addr, _) = fixture(&[("long", &[(404, "0123456789abcdef")])]).await;
    let seen = Arc::new(Mutex::new(Vec::new()));
    let record = Arc::clone(&seen);
    let options = SendOptions::new().body_limit(10).classify(move |rejected| {
        record.lock().unwrap().push((
            rejected.status.as_u16(),
            rejected.body.to_vec(),
            rejected.headers.contains_key("x-quota-remaining"),
        ));
        RetryDecision::Default
    });

    let response = send(
        &client(0),
        Method::GET,
        format!("http://{addr}/long"),
        &options,
    )
    .await;

    assert_eq!(response.status(), 404);
    assert_eq!(response.text().await.unwrap(), "0123456789");
    assert_eq!(*seen.lock().unwrap(), [(404, b"0123456789".to_vec(), true)]);
}

/// An ignored status is returned at once, even a retryable one, is never
/// shown to the classifier, and other statuses behave as before.
#[tokio::test]
async fn an_ignored_status_is_returned_at_once() {
    let (addr, scripts) = fixture(&[
        ("gone", &[(410, "gone")]),
        ("busy", &[(503, "busy"), (200, "served")]),
        ("other", &[(502, "bad"), (200, "served")]),
    ])
    .await;
    let classified = Arc::new(Mutex::new(0_u32));
    let count = Arc::clone(&classified);
    let options = SendOptions::new()
        .ignore_statuses([410, 503])
        .classify(move |_| {
            *count.lock().unwrap() += 1;
            RetryDecision::Default
        });
    let client = client(3);

    // (route, status returned, hits)
    let cases = [("gone", 410, 1), ("busy", 503, 1), ("other", 200, 2)];
    for (route, status, want_hits) in cases {
        let response = send(
            &client,
            Method::GET,
            format!("http://{addr}/{route}"),
            &options,
        )
        .await;
        assert_eq!(response.status(), status, "{route}");
        assert_eq!(hits(&scripts, route), want_hits, "{route}: hits");
    }
    assert_eq!(
        *classified.lock().unwrap(),
        1,
        "only the 502 reached the classifier"
    );
}

/// The observer sees every attempt that was sent, numbered from 1, with its
/// status and headers, and a transport failure as a failure.
#[tokio::test]
async fn the_observer_sees_each_attempt() {
    let (addr, _) = fixture(&[("flaky", &[(503, "come back"), (200, "served")])]).await;
    let seen = Arc::new(Mutex::new(Vec::new()));
    let record = Arc::clone(&seen);
    let options = SendOptions::new().observe(move |attempt| {
        let (status, quota) = match attempt.outcome {
            AttemptOutcome::Response { status, headers } => (
                Some(status.as_u16()),
                headers
                    .get("x-quota-remaining")
                    .and_then(|v| v.to_str().ok())
                    .map(str::to_owned),
            ),
            _ => (None, None),
        };
        record.lock().unwrap().push((attempt.number, status, quota));
    });

    let response = send(
        &client(3),
        Method::GET,
        format!("http://{addr}/flaky"),
        &options,
    )
    .await;
    assert_eq!(response.status(), 200);
    assert_eq!(
        *seen.lock().unwrap(),
        [
            (1, Some(503), Some("-403".to_owned())),
            (2, Some(200), Some("-100".to_owned())),
        ]
    );

    // A port nothing listens on: both attempts fail to connect.
    let closed = {
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        listener.local_addr().unwrap()
    };
    let failed = Arc::new(Mutex::new(Vec::new()));
    let record = Arc::clone(&failed);
    let options = SendOptions::new().observe(move |attempt| {
        let is_failure = matches!(attempt.outcome, AttemptOutcome::Failed(_));
        record.lock().unwrap().push((attempt.number, is_failure));
    });
    let result = client(1)
        .send_signed_with(
            Method::GET,
            &format!("http://{closed}/x"),
            None,
            |request| request,
            &Unsigned,
            &options,
        )
        .await;
    assert!(result.is_err());
    assert_eq!(*failed.lock().unwrap(), [(1, true), (2, true)]);
}
