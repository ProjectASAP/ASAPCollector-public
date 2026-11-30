//! [`LabelMatcher`] and series-key helpers.
//!
//! The exact byte layout of [`series_key`] / [`attributes_key`] is
//! Prometheus' label-set text, locked by the golden vectors in
//! `tests/golden/series-keys.json`.

use crate::config::AggId;
use crate::observation::{KeyValue, Observation};

/// Picks the comparison operator for a [`LabelMatcher`]; written `=` and
/// `!=` in configs, as in PromQL.
#[derive(
    Copy, Clone, Debug, Default, PartialEq, Eq, Hash, serde::Serialize, serde::Deserialize,
)]
pub enum MatchOp {
    /// Requires `v == matcher.value`.
    #[default]
    #[serde(rename = "=")]
    Equal,
    /// Requires `v != matcher.value`.
    #[serde(rename = "!=")]
    NotEqual,
}

impl MatchOp {
    /// Returns the operator's debug name.
    pub fn name(&self) -> &'static str {
        match self {
            Self::Equal => "=",
            Self::NotEqual => "!=",
        }
    }
}

/// The matcher name that selects by metric name, as in PromQL.
pub const METRIC_NAME_LABEL: &str = "__name__";

/// Selects observations by metric name (`name == "__name__"`) or by a
/// data-point label (any other `name`), as a PromQL `name="value"` or
/// `name!="value"` matcher.
#[derive(Clone, Debug, Default, PartialEq, Eq, Hash, serde::Serialize, serde::Deserialize)]
#[serde(deny_unknown_fields)]
pub struct LabelMatcher {
    /// Data-point label key to match against, or [`METRIC_NAME_LABEL`]
    /// to match the metric name. Never empty.
    pub name: String,
    /// Exact target value.
    pub value: String,
    /// Picks `Equal` vs `NotEqual`.
    pub op: MatchOp,
}

impl LabelMatcher {
    /// Constructs a new equality matcher. Convenience constructor;
    /// callers that want `NotEqual` build the struct literal.
    pub fn equal(name: impl Into<String>, value: impl Into<String>) -> Self {
        Self {
            name: name.into(),
            value: value.into(),
            op: MatchOp::Equal,
        }
    }

    /// Rejects a matcher with an empty name.
    pub fn validate(&self) -> Result<(), String> {
        if self.name.is_empty() {
            return Err(format!(
                "matcher name must be a label key or {METRIC_NAME_LABEL:?}, got \"\""
            ));
        }
        Ok(())
    }

    /// Returns whether the observation satisfies all matchers.
    ///
    /// Empty matcher list returns `true`. For each matcher:
    ///   - For `Equal`: missing key fails the match. Mismatched value
    ///     fails. Match-equal-empty-string against missing key
    ///     behaves like the existing OTel processor: missing key
    ///     returns false.
    ///   - For `NotEqual`: missing key passes (no value to disagree
    ///     with); present-and-equal fails.
    pub fn matches_all(matchers: &[LabelMatcher], obs: &Observation) -> bool {
        if matchers.is_empty() {
            return true;
        }
        for m in matchers {
            let (val, present) = if m.name == METRIC_NAME_LABEL {
                (obs.metric.as_str(), !obs.metric.is_empty())
            } else {
                lookup_label(&obs.labels, &m.name)
                    .map(|v| (v, true))
                    .unwrap_or(("", false))
            };
            match m.op {
                MatchOp::Equal => {
                    if !present || val != m.value {
                        return false;
                    }
                }
                MatchOp::NotEqual => {
                    if present && val == m.value {
                        return false;
                    }
                }
            }
        }
        true
    }
}

/// Returns the value for `key` in `labels`. Linear scan; label sets
/// are small (typically < 10) so this beats building a map for
/// ephemeral matching.
pub(crate) fn lookup_label<'a>(labels: &'a [KeyValue], key: &str) -> Option<&'a str> {
    labels
        .iter()
        .find(|kv| kv.key == key)
        .map(|kv| kv.value.as_str())
}

/// Produces a stable string identifying the `(agg_id, label_key)`
/// series for storage and snapshot lookup.
///
/// Format: `<agg_id>|<resource labels>|<labels>`, each label set written as
/// Prometheus writes one ([`attributes_key`]), e.g.
///
/// ```text
/// 42|{"service.name"="web"}|{"http.method"="GET", region="us-east"}
/// ```
///
/// Each label set is quoted and braced, so the key tells every two label
/// sets apart, whatever their values hold. The `agg_id` is prepended as a
/// stable per-Precompute prefix so the same global series-key namespace can
/// hold series from multiple Precompute instances.
pub fn series_key(
    agg_id: AggId,
    resource_labels: &[KeyValue],
    labels: &[KeyValue],
    aggregate_by: &[String],
) -> String {
    let mut buf = String::new();
    write_series_key(&mut buf, agg_id, resource_labels, labels, aggregate_by);
    buf
}

/// Writes [`series_key`] into `buf`, replacing its contents, so a hot path
/// can reuse one buffer.
pub(crate) fn write_series_key(
    buf: &mut String,
    agg_id: AggId,
    resource_labels: &[KeyValue],
    labels: &[KeyValue],
    aggregate_by: &[String],
) {
    buf.clear();
    // `agg_id` in decimal, without the formatting machinery: this runs per
    // point.
    let mut digits = [0u8; 20];
    let mut start = digits.len();
    let mut rest = agg_id;
    loop {
        start -= 1;
        digits[start] = b'0' + (rest % 10) as u8;
        rest /= 10;
        if rest == 0 {
            break;
        }
    }
    buf.push_str(std::str::from_utf8(&digits[start..]).expect("ASCII digits"));
    buf.push('|');
    write_attributes_key(buf, resource_labels, &[]);
    buf.push('|');
    write_attributes_key(buf, labels, aggregate_by);
}

/// Returns just the per-label-set portion of [`series_key`]: the labels as
/// Prometheus' `Labels.String()` writes them (`model/labels`), e.g.
/// `{"http.method"="GET", region="us-east"}`.
///
/// - Names are sorted, joined by `, `; a name that is not a legacy
///   Prometheus label name (`[a-zA-Z_][a-zA-Z0-9_]*`, e.g. `http.method`
///   or the empty name) is quoted, as Prometheus 3 quotes UTF-8 names.
///   No name is refused.
/// - Values are quoted as Go's `strconv.Quote` quotes them, except that
///   non-ASCII runes other than the C1 controls are written as they are
///   (Go escapes other non-printable runes too, e.g. U+00A0). Only `"` and
///   `\` delimit, so the key stays unambiguous.
/// - Values are UTF-8: the OTAP decoder has already read attribute bytes
///   as UTF-8, replacing invalid bytes with U+FFFD, as the labels the
///   series is emitted with read.
///
/// When `aggregate_by` is non-empty, only the listed keys are included in
/// their `aggregate_by` order (config validation sorts it); missing keys
/// are skipped. With duplicate names (not valid OTLP), each label is
/// written, sorted by name then value.
pub fn attributes_key(labels: &[KeyValue], aggregate_by: &[String]) -> String {
    let mut buf = String::new();
    write_attributes_key(&mut buf, labels, aggregate_by);
    buf
}

fn write_attributes_key(buf: &mut String, labels: &[KeyValue], aggregate_by: &[String]) {
    buf.push('{');
    let mut first = true;
    if !aggregate_by.is_empty() {
        for k in aggregate_by {
            if let Some(v) = lookup_label(labels, k) {
                write_label(buf, &mut first, k, v);
            }
        }
    } else if labels.windows(2).all(|w| w[0].key < w[1].key) {
        // Already sorted with unique keys (e.g. one label): no sort.
        for kv in labels {
            write_label(buf, &mut first, &kv.key, &kv.value);
        }
    } else {
        let mut sorted: Vec<&KeyValue> = labels.iter().collect();
        sorted.sort_by(|a, b| a.key.cmp(&b.key).then_with(|| a.value.cmp(&b.value)));
        for kv in sorted {
            write_label(buf, &mut first, &kv.key, &kv.value);
        }
    }
    buf.push('}');
}

/// Writes `name="value"` (see [`attributes_key`]), after `, ` unless it is
/// the first label.
fn write_label(buf: &mut String, first: &mut bool, name: &str, value: &str) {
    if !std::mem::take(first) {
        buf.push_str(", ");
    }
    if is_legacy_label_name(name) {
        buf.push_str(name);
    } else {
        write_quoted(buf, name);
    }
    buf.push('=');
    write_quoted(buf, value);
}

/// Whether Prometheus' legacy validation accepts `name`
/// (`model.LegacyValidation.IsValidLabelName`): `[a-zA-Z_][a-zA-Z0-9_]*`.
fn is_legacy_label_name(name: &str) -> bool {
    let bytes = name.as_bytes();
    bytes
        .first()
        .is_some_and(|b| b.is_ascii_alphabetic() || *b == b'_')
        && bytes
            .iter()
            .all(|b| b.is_ascii_alphanumeric() || *b == b'_')
}

/// Writes `text` in double quotes, escaped as Go's `strconv.Quote` escapes
/// it (see [`attributes_key`] for the one difference).
fn write_quoted(buf: &mut String, text: &str) {
    buf.push('"');
    // Bytes that start an escape: C0 controls, `"`, `\`, DEL, and 0xC2, the
    // lead byte of the C1 controls (U+0080..U+009F).
    let plain = |b: &u8| *b >= 0x20 && !matches!(*b, b'"' | b'\\' | 0x7f | 0xc2);
    if text.as_bytes().iter().all(plain) {
        buf.push_str(text);
    } else {
        const HEX: &[u8; 16] = b"0123456789abcdef";
        let hex = |n: u32| HEX[n as usize & 0xf] as char;
        for c in text.chars() {
            match c {
                '"' => buf.push_str("\\\""),
                '\\' => buf.push_str("\\\\"),
                '\x07' => buf.push_str("\\a"),
                '\x08' => buf.push_str("\\b"),
                '\x0c' => buf.push_str("\\f"),
                '\n' => buf.push_str("\\n"),
                '\r' => buf.push_str("\\r"),
                '\t' => buf.push_str("\\t"),
                '\x0b' => buf.push_str("\\v"),
                c if c < ' ' || c == '\x7f' => {
                    buf.push_str("\\x");
                    buf.push(hex(c as u32 >> 4));
                    buf.push(hex(c as u32));
                }
                c if c.is_control() => {
                    buf.push_str("\\u00");
                    buf.push(hex(c as u32 >> 4));
                    buf.push(hex(c as u32));
                }
                c => buf.push(c),
            }
        }
    }
    buf.push('"');
}

/// Filters `labels` to only those in `aggregate_by`, preserving
/// `aggregate_by` order.
///
/// When `aggregate_by` is
/// empty, returns a copy of all labels; otherwise returns only the
/// listed-and-present ones.
pub fn series_attrs(labels: &[KeyValue], aggregate_by: &[String]) -> Vec<KeyValue> {
    if aggregate_by.is_empty() {
        return labels.to_vec();
    }
    let mut out = Vec::with_capacity(aggregate_by.len());
    for k in aggregate_by {
        if let Some(v) = lookup_label(labels, k) {
            out.push(KeyValue::new(k.clone(), v.to_string()));
        }
    }
    out
}

/// Label carrying the attribute key in per-attribute series.
pub const ATTRIBUTE_KEY_LABEL: &str = "attribute.key";

/// Splits one data point into one observation per attribute key in `keys`
/// (`"*"` = every attribute it has): labels `attribute.key=<key>`, value =
/// the attribute's value as bytes. A cardinality or frequency sketch over
/// these series answers "how many distinct values" and "which values
/// dominate" per attribute key.
///
/// Each split is written into `scratch` and passed to `f`, so a stream of
/// points reuses one observation's buffers instead of allocating per point.
pub fn per_attribute<E>(
    obs: &Observation,
    keys: &[String],
    scratch: &mut Observation,
    mut f: impl FnMut(&Observation) -> Result<(), E>,
) -> Result<(), E> {
    let all = keys.iter().any(|k| k == "*");
    for kv in &obs.labels {
        if !all && !keys.contains(&kv.key) {
            continue;
        }
        scratch.timestamp_ms = obs.timestamp_ms;
        scratch.metric.clone_from(&obs.metric);
        scratch.resource_labels.clone_from(&obs.resource_labels);
        scratch.labels.resize_with(1, KeyValue::default);
        scratch.labels[0].key.clear();
        scratch.labels[0].key.push_str(ATTRIBUTE_KEY_LABEL);
        scratch.labels[0].value.clone_from(&kv.key);
        let value = &mut scratch.value;
        value.kind = crate::observation::ObservationValueKind::Bytes;
        value.envelope = None;
        value.bytes.clear();
        value.bytes.extend_from_slice(kv.value.as_bytes());
        f(scratch)?;
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::observation::ObservationValue;

    #[test]
    fn empty_matchers_admit_everything() {
        let obs = Observation::new(0, "m", vec![], vec![], ObservationValue::float(0.0));
        assert!(LabelMatcher::matches_all(&[], &obs));
    }

    #[test]
    fn equal_matcher_rejects_missing_label() {
        let obs = Observation::new(0, "m", vec![], vec![], ObservationValue::float(0.0));
        let matchers = vec![LabelMatcher::equal("region", "us-east")];
        assert!(!LabelMatcher::matches_all(&matchers, &obs));
    }

    #[test]
    fn name_matcher_selects_the_metric_and_ops_parse_as_promql() {
        let obs = Observation::new(0, "m", vec![], vec![], ObservationValue::float(0.0));
        let m: Vec<LabelMatcher> = serde_json::from_str(
            r#"[{"name": "__name__", "op": "=", "value": "m"},
                {"name": "__name__", "op": "!=", "value": "other"}]"#,
        )
        .unwrap();
        assert!(LabelMatcher::matches_all(&m, &obs));
        let other = Observation::new(0, "other", vec![], vec![], ObservationValue::float(0.0));
        assert!(!LabelMatcher::matches_all(&m, &other));
        assert!(LabelMatcher::equal("", "m").validate().is_err());
    }

    #[test]
    fn equal_matcher_admits_matching_value() {
        let obs = Observation::new(
            0,
            "m",
            vec![],
            vec![KeyValue::new("region", "us-east")],
            ObservationValue::float(0.0),
        );
        let matchers = vec![LabelMatcher::equal("region", "us-east")];
        assert!(LabelMatcher::matches_all(&matchers, &obs));
    }

    #[test]
    fn sorted_fast_path_writes_the_same_key_as_the_sorted_walk() {
        let sorted = vec![KeyValue::new("a", "1"), KeyValue::new("b", "2")];
        let unsorted = vec![KeyValue::new("b", "2"), KeyValue::new("a", "1")];
        assert_eq!(attributes_key(&sorted, &[]), r#"{a="1", b="2"}"#);
        assert_eq!(attributes_key(&unsorted, &[]), r#"{a="1", b="2"}"#);
        let mut buf = "stale".to_string();
        write_series_key(&mut buf, 7, &sorted, &unsorted, &[]);
        assert_eq!(buf, series_key(7, &sorted, &unsorted, &[]));
    }

    /// The label-set key is Prometheus' `Labels.String()`: the vectors were
    /// printed by Go's `strconv.Quote` and the legacy label-name rule, as
    /// `model/labels` writes them.
    #[test]
    fn attributes_key_is_prometheus_labels_string() {
        let vectors: Vec<serde_json::Value> =
            serde_json::from_str(include_str!("../tests/golden/series-keys.json")).unwrap();
        for vector in vectors {
            let labels: Vec<KeyValue> = vector["labels"]
                .as_array()
                .unwrap()
                .iter()
                .map(|pair| KeyValue::new(pair[0].as_str().unwrap(), pair[1].as_str().unwrap()))
                .collect();
            let want = vector["key"].as_str().unwrap();
            assert_eq!(attributes_key(&labels, &[]), want, "{labels:?}");
            let names: Vec<String> = labels.iter().map(|kv| kv.key.clone()).collect();
            let mut by = names.clone();
            by.sort();
            assert_eq!(attributes_key(&labels, &by), want, "aggregate_by {by:?}");
        }
    }

    /// Label sets that differ only in where a value ends are different keys:
    /// `a=b, c=d` is not `a="b;c=d"`, and neither forges the other's quotes.
    #[test]
    fn values_holding_separators_are_different_keys() {
        let sets: [&[(&str, &str)]; 7] = [
            &[("a", "b"), ("c", "d")],
            &[("a", "b;c=d")],
            &[("a", "b;c=d;")],
            &[("a", "b"), ("c", "d;")],
            &[("a", r#"b", c="d"#)],
            &[("a", r#"b\"#), ("c", "d")],
            &[("a=b", ""), ("c", "d")],
        ];
        let keys: std::collections::BTreeSet<String> = sets
            .iter()
            .map(|set| {
                let labels: Vec<KeyValue> =
                    set.iter().map(|(k, v)| KeyValue::new(*k, *v)).collect();
                series_key(0, &[], &labels, &[])
            })
            .collect();
        assert_eq!(keys.len(), sets.len(), "{keys:#?}");
        // Nor does a value move a label across the resource boundary.
        let a = [KeyValue::new("a", "b")];
        assert_ne!(series_key(0, &a, &[], &[]), series_key(0, &[], &a, &[]));
    }

    /// Prometheus quotes non-printable runes too (`strconv.Quote`); the key
    /// escapes only the C0 and C1 controls, DEL, `"` and `\`, and writes
    /// other runes as they are, which keeps it unambiguous.
    #[test]
    fn non_ascii_runes_other_than_controls_are_written_as_is() {
        let labels = [KeyValue::new("v", "a\u{a0}b\u{200b}c\u{85}")];
        assert_eq!(
            attributes_key(&labels, &[]),
            "{v=\"a\u{a0}b\u{200b}c\\u0085\"}"
        );
    }

    #[test]
    fn per_attribute_reuses_the_scratch_for_each_selected_key() {
        let obs = Observation::new(
            5,
            "m",
            vec![KeyValue::new("service", "s")],
            vec![KeyValue::new("route", "/a"), KeyValue::new("user", "u1")],
            ObservationValue::float(1.0),
        );
        let mut scratch = Observation::default();
        let mut seen = Vec::new();
        per_attribute::<()>(&obs, &["*".into()], &mut scratch, |o| {
            seen.push(o.clone());
            Ok(())
        })
        .unwrap();
        let attr = |key: &str, value: &str| {
            Observation::new(
                5,
                "m",
                vec![KeyValue::new("service", "s")],
                vec![KeyValue::new(ATTRIBUTE_KEY_LABEL, key)],
                ObservationValue::bytes(value.as_bytes().to_vec()),
            )
        };
        assert_eq!(seen, vec![attr("route", "/a"), attr("user", "u1")]);
    }
}
