// Project:   scalo
// File:      crates/scalo/src/sub/top/oneshot.rs
// Purpose:   Non-interactive single-scrape output for top command
// Language:  Rust
//
// License:   Apache-2.0
// Copyright: (c) 2026 HYPERI PTY LIMITED

//! Single-scrape output modes for `top --once` and `top --json`.
//!
//! Fetches metrics once, optionally filters, and prints to stdout
//! as either tab-separated values (TSV) or JSON.
//!
//! ## Bash-friendly output
//!
//! `--once` produces TSV (tab-separated) with a header line, suitable for
//! piping through standard Unix tools:
//!
//! ```bash
//! myapp top --once | grep kafka          # filter by name
//! myapp top --once | awk -F'\t' '$3>100' # value > 100
//! myapp top --once | cut -f1,3           # name and value only
//! myapp top --once | tail -n+2 | sort -t$'\t' -k3 -rn  # sort by value
//! ```

use std::collections::HashMap;
use std::fmt::Write as _;
use std::io::Write as _;

use grippo::strmatch::StrMatcher;

use super::TopError;
use super::config::{TopConfig, TopOutputMode};
use super::metrics::{self, MetricSample, MetricType};

/// Run a single scrape and print results to stdout, as JSON in that mode and as
/// a table in any other.
///
/// # Errors
///
/// Returns `TopError::Fetch` if the metrics endpoint is unreachable and
/// `TopError::Runtime` if the filter isn't a valid regex.
pub fn run_oneshot(config: &TopConfig) -> Result<(), TopError> {
    let filter = config.matcher()?;
    let body = metrics::fetch_metrics_http(&config.metrics_url)?;
    let scrape = metrics::parse_prometheus(&body);

    let samples = filter_samples(&scrape.samples, filter.as_ref());

    match config.output_mode {
        TopOutputMode::Once | TopOutputMode::Tui => print_table(&samples, &config.metrics_url),
        TopOutputMode::Json => write_stdout(&json_of(&samples)),
    }
}

/// The samples `filter` matches by name, or all of them without one.
fn filter_samples<'a>(
    samples: &'a [MetricSample],
    filter: Option<&StrMatcher>,
) -> Vec<&'a MetricSample> {
    samples
        .iter()
        .filter(|s| filter.is_none_or(|f| f.is_match_str(&s.name)))
        .collect()
}

/// Writes `text` to stdout. A reader that has closed the pipe, such as `head`,
/// has what it wants.
fn write_stdout(text: &str) -> Result<(), TopError> {
    let mut out = std::io::stdout().lock();
    match out.write_all(text.as_bytes()).and_then(|()| out.flush()) {
        Err(e) if e.kind() != std::io::ErrorKind::BrokenPipe => {
            Err(TopError::Terminal(e.to_string()))
        }
        _ => Ok(()),
    }
}

/// Print metrics as tab-separated values (TSV).
///
/// Output format: `NAME\tTYPE\tVALUE\tLABELS`
///
/// Designed for piping through `grep`, `awk -F'\t'`, `cut -f`, `sort -t$'\t'`.
/// Summary line goes to stderr so stdout is clean for piping.
fn print_table(samples: &[&MetricSample], url: &str) -> Result<(), TopError> {
    // Summary to stderr (doesn't pollute piped stdout)
    let counters = samples
        .iter()
        .filter(|s| s.metric_type == MetricType::Counter)
        .count();
    let gauges = samples
        .iter()
        .filter(|s| s.metric_type == MetricType::Gauge)
        .count();
    let histograms = samples
        .iter()
        .filter(|s| s.metric_type == MetricType::Histogram)
        .count();
    eprintln!(
        "{} metrics ({counters} counters, {gauges} gauges, {histograms} histograms) from {url}",
        samples.len()
    );

    write_stdout(&table_of(samples))
}

fn table_of(samples: &[&MetricSample]) -> String {
    let mut out = String::from("NAME\tTYPE\tVALUE\tLABELS\n");
    for sample in samples {
        let _ = writeln!(
            out,
            "{}\t{}\t{}\t{}",
            in_column(&sample.name),
            sample.metric_type.as_str(),
            format_value(sample),
            format_labels_tsv(&sample.labels)
        );
    }
    out
}

/// Format labels as comma-separated `key=value` pairs for TSV output.
/// No braces, no quotes -- clean for awk/grep. A tab or line break in a value
/// is written escaped, so a row keeps its columns.
fn format_labels_tsv(labels: &HashMap<String, String>) -> String {
    if labels.is_empty() {
        return String::new();
    }
    let mut pairs: Vec<String> = labels.iter().map(|(k, v)| format!("{k}={v}")).collect();
    pairs.sort();
    in_column(&pairs.join(","))
}

/// `text` with its backslashes, tabs and line breaks escaped, so a row keeps
/// its columns.
fn in_column(text: &str) -> String {
    text.replace('\\', "\\\\")
        .replace('\t', "\\t")
        .replace('\n', "\\n")
        .replace('\r', "\\r")
}

/// `text` as a JSON string.
fn quoted(text: &str) -> String {
    serde_json::Value::from(text).to_string()
}

fn json_of(samples: &[&MetricSample]) -> String {
    let mut out = String::from("[\n");
    for (i, sample) in samples.iter().enumerate() {
        let comma = if i + 1 < samples.len() { "," } else { "" };

        // Build labels object
        let labels_json = if sample.labels.is_empty() {
            "{}".to_string()
        } else {
            let pairs: Vec<String> = sample
                .labels
                .iter()
                .map(|(k, v)| format!("    {}: {}", quoted(k), quoted(v)))
                .collect();
            format!("{{\n{}\n  }}", pairs.join(",\n"))
        };

        let value_str = format_value_json(sample.value);

        let _ = write!(
            out,
            "  {{\n    \"name\": {},\n    \"type\": \"{}\",\n    \"value\": {value_str},\n    \
             \"labels\": {labels_json}\n  }}{comma}\n",
            quoted(&sample.name),
            sample.metric_type.as_str(),
        );
    }
    out.push_str("]\n");
    out
}

/// Format a metric value for table display.
fn format_value(sample: &MetricSample) -> String {
    let v = sample.value;
    if v.is_nan() {
        return "NaN".to_string();
    }
    if v.is_infinite() {
        return if v.is_sign_positive() { "+Inf" } else { "-Inf" }.to_string();
    }
    if v.fract() == 0.0 && v.abs() < 1e15 {
        #[expect(
            clippy::cast_possible_truncation,
            reason = "the value is whole and below 1e15"
        )]
        return format!("{}", v as i64);
    }
    if v.abs() < 1.0 {
        return format!("{v:.6}");
    }
    format!("{v:.2}")
}

/// Format a value for JSON output (NaN/Inf as strings since JSON has no native representation).
fn format_value_json(v: f64) -> String {
    if v.is_nan() {
        return "\"NaN\"".to_string();
    }
    if v.is_infinite() {
        return if v.is_sign_positive() {
            "\"+Inf\""
        } else {
            "\"-Inf\""
        }
        .to_string();
    }
    if v.fract() == 0.0 && v.abs() < 1e15 {
        #[expect(
            clippy::cast_possible_truncation,
            reason = "the value is whole and below 1e15"
        )]
        return format!("{}", v as i64);
    }
    format!("{v}")
}

#[cfg(test)]
mod tests {
    use std::collections::HashMap;

    use super::*;

    fn make_sample(name: &str, value: f64, mt: MetricType) -> MetricSample {
        MetricSample {
            name: name.to_string(),
            labels: HashMap::new(),
            value,
            metric_type: mt,
        }
    }

    fn make_sample_with_labels(
        name: &str,
        value: f64,
        mt: MetricType,
        labels: Vec<(&str, &str)>,
    ) -> MetricSample {
        MetricSample {
            name: name.to_string(),
            labels: labels
                .into_iter()
                .map(|(k, v)| (k.to_string(), v.to_string()))
                .collect(),
            value,
            metric_type: mt,
        }
    }

    #[test]
    fn a_filter_is_a_regex_over_the_name() {
        let samples = [
            make_sample("loader_kafka_lag", 10.0, MetricType::Gauge),
            make_sample("loader_buffer_rows", 20.0, MetricType::Gauge),
        ];
        let (lag, rows) = ("loader_kafka_lag", "loader_buffer_rows");
        for (filter, matched) in [
            (None, vec![lag, rows]),
            (Some(""), vec![lag, rows]),
            (Some("kafka"), vec![lag]),
            (Some("absent"), vec![]),
            (Some("^loader"), vec![lag, rows]),
            (Some("^kafka"), vec![]),
            (Some("lag$"), vec![lag]),
            (Some("kafka$"), vec![]),
            (Some("kafka.*$"), vec![lag]),
            (Some("^loader.*lag$"), vec![lag]),
            (Some("^kafka.*lag"), vec![]),
            (Some("buffer.*rows"), vec![rows]),
            (Some("lag|rows"), vec![lag, rows]),
            (Some("_(kafka|spool)_"), vec![lag]),
        ] {
            let config = TopConfig {
                filter: filter.map(str::to_owned),
                ..TopConfig::default()
            };
            let matcher = config.matcher().expect("valid filter");
            let names: Vec<&str> = filter_samples(&samples, matcher.as_ref())
                .iter()
                .map(|s| s.name.as_str())
                .collect();
            assert_eq!(names, matched, "{filter:?}");
        }
    }

    /// The filter is read before the scrape, so this URL is never fetched.
    #[test]
    fn a_filter_that_is_no_regex_is_refused() {
        let config = TopConfig {
            filter: Some("kafka(".to_owned()),
            metrics_url: "http://127.0.0.1:1/metrics".to_owned(),
            output_mode: TopOutputMode::Once,
            ..TopConfig::default()
        };
        let refused = run_oneshot(&config).expect_err("an open group");
        assert!(matches!(&refused, TopError::Runtime(e) if e.starts_with("--filter")));
    }

    #[test]
    fn a_table_row_keeps_its_columns() {
        let sample =
            make_sample_with_labels("u\np", 1.0, MetricType::Gauge, vec![("path", "a\tb\nc\rd")]);
        assert_eq!(
            table_of(&[&sample]),
            "NAME\tTYPE\tVALUE\tLABELS\nu\\np\tgauge\t1\tpath=a\\tb\\nc\\rd\n"
        );
        assert_ne!(in_column("C:\\temp"), in_column("C:\temp"));
    }

    /// A label value with a quote, a backslash or a line break is valid JSON.
    #[test]
    fn json_escapes_a_label() {
        let value = "C:\\logs \"a\"\nb";
        let sample = make_sample_with_labels("up", 1.0, MetricType::Gauge, vec![("path", value)]);
        let parsed: serde_json::Value =
            serde_json::from_str(&json_of(&[&sample, &sample])).expect("valid JSON");
        assert_eq!(parsed[1]["name"], "up");
        assert_eq!(parsed[1]["labels"]["path"], value);
    }

    #[test]
    fn test_format_value_integer() {
        let sample = make_sample("test", 42.0, MetricType::Counter);
        assert_eq!(format_value(&sample), "42");
    }

    #[test]
    #[expect(clippy::approx_constant, reason = "a sample value, not pi")]
    fn test_format_value_float() {
        let sample = make_sample("test", 3.14, MetricType::Gauge);
        assert_eq!(format_value(&sample), "3.14");
    }

    #[test]
    fn test_format_value_small() {
        let sample = make_sample("test", 0.000_123, MetricType::Gauge);
        assert_eq!(format_value(&sample), "0.000123");
    }

    #[test]
    fn test_format_value_json_nan() {
        assert_eq!(format_value_json(f64::NAN), "\"NaN\"");
    }

    #[test]
    fn test_format_value_json_inf() {
        assert_eq!(format_value_json(f64::INFINITY), "\"+Inf\"");
        assert_eq!(format_value_json(f64::NEG_INFINITY), "\"-Inf\"");
    }

    #[test]
    fn test_format_value_json_integer() {
        assert_eq!(format_value_json(42.0), "42");
    }

    #[test]
    #[expect(clippy::approx_constant, reason = "a sample value, not pi")]
    fn test_format_value_json_float() {
        assert_eq!(format_value_json(3.14), "3.14");
    }

    #[test]
    fn test_format_labels_tsv_empty() {
        assert_eq!(format_labels_tsv(&HashMap::new()), "");
    }

    #[test]
    fn test_format_labels_tsv_sorted() {
        let mut labels = HashMap::new();
        labels.insert("topic".to_string(), "events".to_string());
        labels.insert("partition".to_string(), "0".to_string());
        let result = format_labels_tsv(&labels);
        // Labels are sorted alphabetically
        assert_eq!(result, "partition=0,topic=events");
    }
}
