// Project:   scalo
// File:      crates/scalo/src/sub/top/metrics.rs
// Purpose:   Prometheus text format parser and HTTP metrics fetcher
// Language:  Rust
//
// License:   Apache-2.0
// Copyright: (c) 2026 HYPERI PTY LIMITED

//! Prometheus text exposition format parser and HTTP scraper.
//!
//! Reads the plain-text format from `/metrics` endpoints into typed samples
//! through grippo's Prometheus reader.
//! Uses raw TCP for HTTP GET to avoid async runtime conflicts in the TUI loop.

use std::collections::HashMap;
use std::io::{BufRead, BufReader, Write};
use std::net::{TcpStream, ToSocketAddrs};
use std::time::Duration;

use grippo::format::prometheus::{PrometheusLine, PrometheusReader};
use grippo::parse::Fields;
use grippo::path::keys;

use super::TopError;

/// A single metric sample parsed from Prometheus text format.
#[derive(Debug, Clone)]
pub struct MetricSample {
    /// Metric name (e.g. `kafka_messages_consumed_total`).
    pub name: String,

    /// Label key-value pairs (e.g. `{topic="events"}`).
    pub labels: HashMap<String, String>,

    /// Metric value.
    pub value: f64,

    /// Metric type from `# TYPE` declaration.
    pub metric_type: MetricType,
}

impl MetricSample {
    /// Format labels as a compact string: `{key="val", ...}` or empty string.
    #[must_use]
    pub fn labels_string(&self) -> String {
        if self.labels.is_empty() {
            return String::new();
        }
        let pairs: Vec<String> = self
            .labels
            .iter()
            .map(|(k, v)| format!("{k}={v}"))
            .collect();
        format!("{{{}}}", pairs.join(", "))
    }

    /// Get the display name including labels.
    #[must_use]
    pub fn display_name(&self) -> String {
        let labels = self.labels_string();
        if labels.is_empty() {
            self.name.clone()
        } else {
            format!("{}{labels}", self.name)
        }
    }
}

/// Prometheus metric type.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default)]
pub enum MetricType {
    Counter,
    Gauge,
    Histogram,
    Summary,
    #[default]
    Untyped,
}

impl MetricType {
    /// The type a `# TYPE` line names. Any other name is untyped.
    fn from_type_name(name: &str) -> Self {
        match name {
            "counter" => Self::Counter,
            "gauge" => Self::Gauge,
            "histogram" => Self::Histogram,
            "summary" => Self::Summary,
            _ => Self::Untyped,
        }
    }

    /// Short display label.
    #[must_use]
    pub fn as_str(self) -> &'static str {
        match self {
            Self::Counter => "counter",
            Self::Gauge => "gauge",
            Self::Histogram => "histogram",
            Self::Summary => "summary",
            Self::Untyped => "untyped",
        }
    }
}

/// Result of scraping a metrics endpoint.
#[derive(Debug, Clone, Default)]
pub struct ScrapeResult {
    /// All parsed metric samples.
    pub samples: Vec<MetricSample>,

    /// HELP text per metric name.
    pub help: HashMap<String, String>,
}

/// Parse Prometheus text exposition format into metric samples.
///
/// Reads each line with grippo's [`PrometheusReader`], so `# HELP`, `# TYPE`,
/// quoted UTF-8 names and `OpenMetrics` exemplars are read as grippo reads
/// them. A line the reader rejects is skipped, so one bad line never drops a
/// scrape.
#[must_use]
pub fn parse_prometheus(text: &str) -> ScrapeResult {
    let mut result = ScrapeResult::default();
    let mut reader = PrometheusReader::new();
    let mut fields = Fields::new();

    for line in text.lines() {
        fields.clear();
        match reader.line(line.as_bytes(), &mut fields) {
            Ok(PrometheusLine::Sample(_)) => result.samples.extend(sample_from(&fields)),
            Ok(PrometheusLine::Directive) => {
                if let Some(family) = reader.family()
                    && let Some(help) = &family.help
                {
                    result.help.insert(family.name.clone(), help.clone());
                }
            }
            Ok(_) | Err(_) => {}
        }
    }

    result
}

/// The sample the reader wrote into `fields`, or `None` without a numeric value.
fn sample_from(fields: &Fields<'_>) -> Option<MetricSample> {
    let mut name: Option<String> = None;
    let mut value: Option<f64> = None;
    let mut metric_type = MetricType::Untyped;
    let mut labels: HashMap<String, String> = HashMap::new();

    for (field, field_value) in fields.iter() {
        let Ok(text) = std::str::from_utf8(&field_value.bytes) else {
            continue;
        };
        match field {
            "name" => name = Some(text.to_owned()),
            "value" => value = text.parse().ok(),
            "type" => metric_type = MetricType::from_type_name(text),
            _ => {
                let mut parts = keys(field);
                if parts.next().as_deref() == Some("labels")
                    && let Some(label) = parts.next()
                {
                    labels.insert(label.into_owned(), text.to_owned());
                }
            }
        }
    }

    Some(MetricSample {
        name: name?,
        labels,
        value: value?,
        metric_type,
    })
}

/// Fetch metrics from an HTTP endpoint using raw TCP.
///
/// Simple HTTP/1.0 GET -- suitable for Prometheus `/metrics` endpoints
/// which return plain text without chunked encoding.
///
/// # Errors
///
/// Returns `TopError::Fetch` if the connection or response fails.
pub fn fetch_metrics_http(url: &str) -> Result<String, TopError> {
    let (host, port, path) = parse_http_url(url)?;

    let addr = format!("{host}:{port}");
    let mut stream = connect(&addr)?;

    stream
        .set_read_timeout(Some(Duration::from_secs(10)))
        .map_err(|e| TopError::Fetch(format!("set timeout: {e}")))?;

    // Send HTTP/1.0 GET (server will close connection after response)
    let request = format!("GET {path} HTTP/1.0\r\nHost: {host}\r\nConnection: close\r\n\r\n");
    stream
        .write_all(request.as_bytes())
        .map_err(|e| TopError::Fetch(format!("send request: {e}")))?;

    // Read response
    let reader = BufReader::new(stream);
    let mut body = String::new();
    let mut in_body = false;
    let mut status_ok = false;

    for line in reader.lines() {
        let line = line.map_err(|e| TopError::Fetch(format!("read response: {e}")))?;

        if in_body {
            body.push_str(&line);
            body.push('\n');
        } else {
            // Check status line
            if !status_ok && line.starts_with("HTTP/") {
                status_ok = line.contains("200");
            }
            // Empty line separates headers from body
            if line.is_empty() {
                in_body = true;
            }
        }
    }

    if !status_ok {
        return Err(TopError::Fetch(format!("non-200 response from {url}")));
    }

    Ok(body)
}

/// Connect to the first address `addr` resolves to that answers.
fn connect(addr: &str) -> Result<TcpStream, TopError> {
    let resolved = addr
        .to_socket_addrs()
        .map_err(|e| TopError::Fetch(format!("invalid address {addr}: {e}")))?;
    let mut failure = TopError::Fetch(format!("{addr} resolves to no address"));
    for address in resolved {
        match TcpStream::connect_timeout(&address, Duration::from_secs(5)) {
            Ok(stream) => return Ok(stream),
            Err(e) => failure = TopError::Fetch(format!("connect to {addr}: {e}")),
        }
    }
    Err(failure)
}

/// Parse `http://host:port/path` into components. An IPv6 host keeps its
/// brackets.
fn parse_http_url(url: &str) -> Result<(String, u16, String), TopError> {
    let rest = url
        .strip_prefix("http://")
        .ok_or_else(|| TopError::Fetch(format!("URL must start with http:// -- got {url}")))?;

    let (host_port, path) = rest
        .split_once('/')
        .map(|(hp, p)| (hp, format!("/{p}")))
        .unwrap_or((rest, "/metrics".to_string()));

    let invalid = || TopError::Fetch(format!("invalid host or port in {url}"));
    let authority: http::uri::Authority = host_port.parse().map_err(|_| invalid())?;
    let port = match authority.as_str().strip_prefix(authority.host()) {
        Some("") => 80,
        Some(_) => authority.port_u16().ok_or_else(invalid)?,
        None => return Err(invalid()),
    };

    Ok((authority.host().to_owned(), port, path))
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn test_parse_simple_metric() {
        let text = "process_cpu_seconds_total 0.52\n";
        let result = parse_prometheus(text);
        assert_eq!(result.samples.len(), 1);
        assert_eq!(result.samples[0].name, "process_cpu_seconds_total");
        assert!(result.samples[0].labels.is_empty());
        assert!((result.samples[0].value - 0.52).abs() < f64::EPSILON);
    }

    #[test]
    fn test_parse_metric_with_labels() {
        let text = r#"kafka_messages_consumed_total{topic="events"} 12345"#;
        let result = parse_prometheus(text);
        assert_eq!(result.samples.len(), 1);
        assert_eq!(result.samples[0].name, "kafka_messages_consumed_total");
        assert_eq!(result.samples[0].labels.get("topic").unwrap(), "events");
        assert!((result.samples[0].value - 12345.0).abs() < f64::EPSILON);
    }

    #[test]
    fn test_parse_metric_with_multiple_labels() {
        let text = r#"http_requests_total{method="GET", status="200"} 42"#;
        let result = parse_prometheus(text);
        assert_eq!(result.samples.len(), 1);
        assert_eq!(result.samples[0].labels.get("method").unwrap(), "GET");
        assert_eq!(result.samples[0].labels.get("status").unwrap(), "200");
    }

    #[test]
    fn test_parse_type_and_help() {
        let text = concat!(
            "# HELP process_cpu CPU time\n",
            "# TYPE process_cpu counter\n",
            "process_cpu 1.5\n",
        );
        let result = parse_prometheus(text);
        assert_eq!(result.help.get("process_cpu").unwrap(), "CPU time");
        assert_eq!(result.samples[0].metric_type, MetricType::Counter);
    }

    #[test]
    fn test_parse_gauge_type() {
        let text = concat!(
            "# TYPE buffer_rows gauge\n",
            r#"buffer_rows{table="auth"} 500"#,
            "\n",
        );
        let result = parse_prometheus(text);
        assert_eq!(result.samples[0].metric_type, MetricType::Gauge);
        assert_eq!(result.samples[0].labels.get("table").unwrap(), "auth");
    }

    #[test]
    fn test_parse_histogram_suffix_type() {
        let text = concat!(
            "# TYPE http_duration histogram\n",
            r#"http_duration_bucket{le="0.05"} 24054"#,
            "\n",
            "http_duration_sum 53423\n",
            "http_duration_count 144320\n",
        );
        let result = parse_prometheus(text);
        assert_eq!(result.samples.len(), 3);
        // _bucket, _sum, _count all resolve to histogram type via base name
        assert_eq!(result.samples[0].metric_type, MetricType::Histogram);
        assert_eq!(result.samples[1].metric_type, MetricType::Histogram);
        assert_eq!(result.samples[2].metric_type, MetricType::Histogram);
    }

    #[test]
    fn test_parse_special_values() {
        let text = concat!(
            "metric_nan NaN\n",
            "metric_inf +Inf\n",
            "metric_neg_inf -Inf\n",
        );
        let result = parse_prometheus(text);
        assert!(result.samples[0].value.is_nan());
        assert!(result.samples[1].value.is_infinite());
        assert!(
            result.samples[2].value.is_infinite() && result.samples[2].value.is_sign_negative()
        );
    }

    #[test]
    fn test_parse_skips_blank_comments_and_bad_lines() {
        let text = concat!(
            "# This is a random comment\n",
            "\n",
            "metric_a 1\n",
            "metric_bad not_a_number\n",
            "metric_open{a=\"1\" 5\n",
            "# TYPE metric_c nonsense\n",
            "\n",
            "# Another comment\n",
            "metric_b 2\n",
        );
        let result = parse_prometheus(text);
        let names: Vec<&str> = result.samples.iter().map(|s| s.name.as_str()).collect();
        assert_eq!(names, ["metric_a", "metric_b"]);
    }

    /// A sample takes the type of the family the last `# TYPE` named, and a
    /// type name the formats leave out reads as untyped.
    #[test]
    fn test_parse_type_mapping() {
        let cases = [
            ("summary", "m_sum 3", MetricType::Summary),
            ("summary", r#"m{quantile="0.5"} 3"#, MetricType::Summary),
            ("counter", "m_total 3", MetricType::Counter),
            ("untyped", "m 3", MetricType::Untyped),
            ("unknown", "m 3", MetricType::Untyped),
            ("gaugehistogram", "m_gcount 3", MetricType::Untyped),
            ("gauge", "other 3", MetricType::Untyped),
        ];
        for (kind, sample, expected) in cases {
            let result = parse_prometheus(&format!("# TYPE m {kind}\n{sample}\n"));
            assert_eq!(result.samples.len(), 1, "{kind} {sample}");
            assert_eq!(result.samples[0].metric_type, expected, "{kind} {sample}");
        }
    }

    #[test]
    fn test_parse_help_escapes() {
        let result = parse_prometheus("# HELP m line one\\nline two \\\\ done\nm 1\n");
        assert_eq!(result.help.get("m").unwrap(), "line one\nline two \\ done");
    }

    /// A quoted name and a quoted label name holding a dot, as Prometheus 3 writes them.
    #[test]
    fn test_parse_quoted_utf8_names() {
        let result = parse_prometheus("{\"my.metric\", \"my.label\"=\"x\", plain=\"y\"} 7\n");
        assert_eq!(result.samples.len(), 1);
        let sample = &result.samples[0];
        assert_eq!(sample.name, "my.metric");
        assert_eq!(sample.labels.get("my.label").unwrap(), "x");
        assert_eq!(sample.labels.get("plain").unwrap(), "y");
        assert_eq!(sample.labels.len(), 2);
    }

    /// An `OpenMetrics` exemplar's labels and value stay out of the sample.
    #[test]
    fn test_parse_exemplar_ignored() {
        let text = "m_bucket{le=\"1\"} 5 # {trace_id=\"abc\"} 0.5 1625000000\n";
        let sample = &parse_prometheus(text).samples[0];
        assert_eq!(sample.labels.len(), 1);
        assert_eq!(sample.labels.get("le").unwrap(), "1");
        assert_eq!(sample.value, 5.0);
    }

    #[test]
    fn test_parse_metric_with_timestamp() {
        // Timestamps are optional and should be ignored
        let text = "metric_a 42 1625000000000\n";
        let result = parse_prometheus(text);
        assert_eq!(result.samples.len(), 1);
        assert!((result.samples[0].value - 42.0).abs() < f64::EPSILON);
    }

    #[test]
    fn test_labels_string_empty() {
        let sample = MetricSample {
            name: "test".into(),
            labels: HashMap::new(),
            value: 1.0,
            metric_type: MetricType::Gauge,
        };
        assert_eq!(sample.labels_string(), "");
    }

    #[test]
    fn test_display_name_with_labels() {
        let mut labels = HashMap::new();
        labels.insert("topic".into(), "events".into());
        let sample = MetricSample {
            name: "kafka_msgs".into(),
            labels,
            value: 1.0,
            metric_type: MetricType::Counter,
        };
        let name = sample.display_name();
        assert!(name.starts_with("kafka_msgs{"));
        assert!(name.contains("topic=events"));
    }

    #[test]
    fn a_metrics_url_gives_its_host_port_and_path() {
        for (url, want) in [
            (
                "http://127.0.0.1:9090/metrics",
                Some(("127.0.0.1", 9090, "/metrics")),
            ),
            (
                "http://localhost/health",
                Some(("localhost", 80, "/health")),
            ),
            (
                "http://localhost:9090",
                Some(("localhost", 9090, "/metrics")),
            ),
            (
                "http://[::1]:9091/metrics",
                Some(("[::1]", 9091, "/metrics")),
            ),
            ("http://[::1]/metrics", Some(("[::1]", 80, "/metrics"))),
            ("https://localhost/metrics", None),
            ("http://localhost:nine/metrics", None),
            ("http://localhost:99999/metrics", None),
            ("http://user@localhost:9090/metrics", None),
            ("http:///metrics", None),
        ] {
            let got = parse_http_url(url).ok();
            let got = got
                .as_ref()
                .map(|(host, port, path)| (host.as_str(), *port, path.as_str()));
            assert_eq!(got, want, "{url}");
        }
    }

    /// A host name is resolved, and an IPv6 address is read from its brackets.
    #[test]
    fn metrics_are_fetched_from_a_name_and_an_ipv6_address() {
        for (bind, host) in [("127.0.0.1:0", "localhost"), ("[::1]:0", "[::1]")] {
            let Ok(listener) = std::net::TcpListener::bind(bind) else {
                eprintln!("skipped {host}: this machine has no such loopback");
                continue;
            };
            let port = listener.local_addr().unwrap().port();
            let server = std::thread::spawn(move || {
                let (mut stream, _) = listener.accept().unwrap();
                let mut request = [0_u8; 512];
                let _ = std::io::Read::read(&mut stream, &mut request).unwrap();
                stream.write_all(b"HTTP/1.0 200 OK\r\n\r\nup 1\n").unwrap();
            });
            let body = fetch_metrics_http(&format!("http://{host}:{port}/metrics")).unwrap();
            assert_eq!(body, "up 1\n", "{host}");
            server.join().unwrap();
        }
    }

    #[test]
    fn test_metric_type_as_str() {
        assert_eq!(MetricType::Counter.as_str(), "counter");
        assert_eq!(MetricType::Gauge.as_str(), "gauge");
        assert_eq!(MetricType::Histogram.as_str(), "histogram");
        assert_eq!(MetricType::Summary.as_str(), "summary");
        assert_eq!(MetricType::Untyped.as_str(), "untyped");
    }

    /// A comma, a `}`, an escaped quote or backslash, and non-ASCII text in a
    /// quoted value stay in that value.
    #[test]
    fn test_quoted_label_with_comma() {
        let cases = [
            (
                r#"metric{path="/api/v1,v2",method="GET"} 1"#,
                "/api/v1,v2",
                1.0,
            ),
            (r#"metric{path="a}b",method="GET"} 2"#, "a}b", 2.0),
            (
                r#"metric{path="say \"hi\", ok",method="GET"} 3"#,
                r#"say "hi", ok"#,
                3.0,
            ),
            (
                r#"metric{path="C:\\dir\\",method="GET"} 4"#,
                r"C:\dir\",
                4.0,
            ),
            (
                r#"metric{path="東京/café",method="GET"} 5"#,
                "東京/café",
                5.0,
            ),
            (
                "metric{path=\"line\\nbreak\",method=\"GET\"} 6",
                "line\nbreak",
                6.0,
            ),
        ];
        for (text, path, value) in cases {
            let result = parse_prometheus(text);
            assert_eq!(result.samples.len(), 1, "{text}");
            let sample = &result.samples[0];
            assert_eq!(sample.labels.get("path").unwrap(), path, "{text}");
            assert_eq!(sample.labels.get("method").unwrap(), "GET", "{text}");
            assert_eq!(sample.value, value, "{text}");
        }
    }
}
