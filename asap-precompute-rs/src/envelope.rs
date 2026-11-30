//! Runtime sketch envelope: an ASAPv1 sketch payload from
//! [`asap_sketchlib`] plus the runtime metadata around it (window
//! bounds, the collector view it is a state of, sketch type, labels,
//! metric name, count, temporality).

use std::sync::Arc;

use crate::observation::{KeyValue, SourceDescriptor};

/// The collector view a state belongs to, in ASAPPlanner's terms: within the
/// installed plan `plan_id`, the view at node `node_id`, whose stored state is
/// `view_state_key`. The OTAP codec writes it as the state's metric metadata
/// (`asap.plan_id`, `asap.node_id`, `asap.view_state_key`).
///
/// Example: `{plan_id: "9f1c…", node_id: 1, view_state_key:
/// "{\"definition_id\":\"5597…\",\"window\":{\"tumbling\":{\"width_ms\":5000}},…}"}`.
#[derive(
    Clone, Debug, PartialEq, Eq, Hash, PartialOrd, Ord, serde::Serialize, serde::Deserialize,
)]
pub struct ViewIdentity {
    /// `PhysicalASAPDAG::plan_id()` of the installed plan.
    pub plan_id: String,
    /// The view's node id in that plan.
    pub node_id: u64,
    /// The planner's `ViewStateKey` of the view, as its JSON text.
    pub view_state_key: String,
}

/// Identifies which sketch algorithm produced the envelope's payload
/// bytes. The ASAPv1 payload carries its own kind id; the runtime keeps
/// this explicit tag so routing does not need to parse the payload.
#[derive(
    Copy, Clone, Debug, Default, PartialEq, Eq, Hash, serde::Serialize, serde::Deserialize,
)]
pub enum SketchType {
    /// Type was not set; reject at decode boundaries.
    #[default]
    Unspecified,
    /// DDSketch quantile sketch.
    DDSketch,
    /// KLL quantile sketch.
    KLLSketch,
    /// HyperLogLog cardinality sketch.
    HLLSketch,
    /// Count Sketch frequency sketch.
    CountSketch,
    /// Count-Min Sketch frequency sketch.
    CountMinSketch,
    /// Count-Min Sketch plus a top-k heavy-hitter heap (ASAPv1 kind `0x03 0x00`).
    CountMinSketchWithHeap,
    /// Not a sketch: an exact baseline window ([`crate::answers::ExactWindow`]).
    Exact,
}

impl SketchType {
    /// Returns the canonical name for the sketch type.
    pub fn name(&self) -> &'static str {
        match self {
            Self::DDSketch => "DDSketch",
            Self::KLLSketch => "KLLSketch",
            Self::HLLSketch => "HLLSketch",
            Self::CountSketch => "CountSketch",
            Self::CountMinSketch => "CountMinSketch",
            Self::CountMinSketchWithHeap => "CountMinSketchWithHeap",
            Self::Exact => "Exact",
            Self::Unspecified => "Unspecified",
        }
    }

    /// Parses a canonical [`Self::name`]; an empty string is `Unspecified`.
    pub fn from_name(name: &str) -> Option<Self> {
        [
            Self::DDSketch,
            Self::KLLSketch,
            Self::HLLSketch,
            Self::CountSketch,
            Self::CountMinSketch,
            Self::CountMinSketchWithHeap,
            Self::Exact,
            Self::Unspecified,
        ]
        .into_iter()
        .find(|t| t.name() == name)
        .or_else(|| name.is_empty().then_some(Self::Unspecified))
    }
}

/// A collector view state's place in its lineage: the records one collector
/// instance (`producer_epoch`) sends for one (view, series, window), numbered
/// from 0. Record 0 is a full state (the samples folded into the window when
/// it was sent); record `n ≥ 1` is a delta on record `n − 1` (the state of the
/// samples folded since). The OTAP codec writes the epoch as the metric's
/// `asap.producer_epoch` metadata and the sequence in the lineage frame
/// around the state's ASAPv1 bytes in `sketch.envelope` ([`Lineage::frame`]).
#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash, serde::Serialize, serde::Deserialize)]
pub struct Lineage {
    /// The collector instance: a random number drawn at start.
    pub producer_epoch: u64,
    /// 0 for a full; a delta's base is `sequence − 1`.
    pub sequence: u64,
}

/// The first byte of a version 1 lineage frame. The high nibble `0xA` marks
/// a lineage frame and the low one is its version; an ASAPv1 envelope starts
/// with `b'A'` (`0x41`), so a bare one is never taken for a frame.
pub const LINEAGE_FRAME_V1: u8 = 0xA1;
/// The flags byte's bit of a delta; the other bits are 0.
const LINEAGE_FRAME_DELTA: u8 = 0x01;

impl Lineage {
    /// A delta's base sequence; `None` for a full.
    pub fn base_sequence(&self) -> Option<u64> {
        self.sequence.checked_sub(1)
    }

    /// `asapv1` behind this record's lineage frame, the bytes of its
    /// `sketch.envelope`:
    ///
    /// ```text
    /// [ 0xA1 | flags:u8 (bit 0: delta) | sequence:uleb128
    ///        | base_sequence:uleb128 (deltas only) | ASAPv1 bytes ]
    /// ```
    ///
    /// A full is 3 bytes longer than its ASAPv1 bytes (`A1 00 00`); a delta
    /// below sequence 128 is 4 longer. The epoch is not in the frame: it is
    /// the metric's, shared by all of its points.
    pub fn frame(&self, asapv1: &[u8]) -> Vec<u8> {
        let mut framed = Vec::with_capacity(asapv1.len() + 2 + 2 * 10);
        framed.push(LINEAGE_FRAME_V1);
        match self.base_sequence() {
            None => {
                framed.push(0);
                push_uleb128(&mut framed, self.sequence);
            }
            Some(base) => {
                framed.push(LINEAGE_FRAME_DELTA);
                push_uleb128(&mut framed, self.sequence);
                push_uleb128(&mut framed, base);
            }
        }
        framed.extend_from_slice(asapv1);
        framed
    }

    /// The sequence of a framed state ([`Self::frame`]) and its ASAPv1
    /// bytes. Errs, saying why, for bytes that are no version 1 frame (a
    /// bare ASAPv1 envelope from a collector without lineage frames, or
    /// another frame version), with unknown flags, or whose kind disagrees
    /// with its sequence and base (a full is sequence 0, a delta `n ≥ 1` has
    /// base `n − 1`).
    pub fn unframe(bytes: &[u8]) -> Result<(u64, &[u8]), String> {
        match bytes.first() {
            Some(&LINEAGE_FRAME_V1) => {}
            Some(_) if bytes.starts_with(b"ASAPv1") => {
                return Err("a bare ASAPv1 state without a lineage frame".into())
            }
            Some(&first) if first >> 4 == 0xA => {
                return Err(format!(
                    "lineage frame version {}; this reader reads version 1",
                    first & 0x0F
                ))
            }
            _ => return Err("not a lineage frame".into()),
        }
        let flags = *bytes.get(1).ok_or("a truncated lineage frame")?;
        if flags & !LINEAGE_FRAME_DELTA != 0 {
            return Err(format!("unknown lineage frame flags {flags:#04x}"));
        }
        let mut rest = &bytes[2..];
        let sequence = read_uleb128(&mut rest)?;
        if flags & LINEAGE_FRAME_DELTA == 0 {
            if sequence != 0 {
                return Err(format!("a full has sequence {sequence}, not 0"));
            }
        } else {
            let base = read_uleb128(&mut rest)?;
            if sequence == 0 || base != sequence - 1 {
                return Err(format!(
                    "a delta of sequence {sequence} has base {base}, not its sequence − 1"
                ));
            }
        }
        Ok((sequence, rest))
    }
}

fn push_uleb128(out: &mut Vec<u8>, mut value: u64) {
    loop {
        let byte = (value & 0x7F) as u8;
        value >>= 7;
        if value == 0 {
            out.push(byte);
            return;
        }
        out.push(byte | 0x80);
    }
}

fn read_uleb128(bytes: &mut &[u8]) -> Result<u64, String> {
    let mut value = 0u64;
    for (i, &byte) in bytes.iter().enumerate().take(10) {
        let bits = u64::from(byte & 0x7F);
        if i == 9 && bits > 1 {
            return Err("a lineage frame varint overflows u64".into());
        }
        value |= bits << (7 * i);
        if byte & 0x80 == 0 {
            *bytes = &bytes[i + 1..];
            return Ok(value);
        }
    }
    Err("a truncated lineage frame varint".into())
}

/// One emitted sketch (or scalar estimate) plus its runtime metadata.
///
/// `payload` is the sketch's ASAPv1 envelope bytes and is what
/// [`crate::precompute::Precompute::observe_envelope`] merges.
#[derive(Clone, Debug, Default, PartialEq, serde::Serialize, serde::Deserialize)]
pub struct SketchEnvelope {
    /// Wire schema version. Adapters
    /// reject envelopes whose version exceeds the highest version
    /// they understand.
    pub schema_version: u32,
    /// Identifies which sketch algorithm produced `payload`.
    pub sketch_type: SketchType,
    /// The collector view this is a state of; `None` outside
    /// `planner_views` (a sketch configured by hand).
    #[serde(default)]
    pub view: Option<Arc<ViewIdentity>>,
    /// Resource-scope attributes captured at observation time (for
    /// OTel: `pmetric::ResourceMetrics::Resource()` attrs). Carried
    /// in-process so the adapter's encode path can faithfully
    /// reconstruct the host's resource hierarchy on emission.
    pub resource_labels: Vec<KeyValue>,
    /// Host-neutral string-string label pairs identifying the
    /// data-point-level (metric × attrs) series.
    pub labels: Vec<KeyValue>,
    /// The scope, unit and description the series' points arrived with; a
    /// collector view emits its state with them.
    #[serde(default)]
    pub source: Arc<SourceDescriptor>,
    /// Exclusive lower bound of the window `(start, end]` the payload
    /// summarizes (Unix milliseconds), as a Prometheus range selector and
    /// an OTLP delta point's `start_time_unix_nano`.
    pub window_start_ms: u64,
    /// Inclusive upper bound of the window `(start, end]` the payload
    /// summarizes (Unix milliseconds); a sample at exactly this time is in
    /// the window. The OTLP point's `time_unix_nano`.
    pub window_end_ms: u64,
    /// ASAPv1 sketch envelope bytes; empty on the estimate path.
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub payload: Vec<u8>,
    /// Metric name the envelope was emitted for.
    ///
    /// Today's per-processor `flushWindow` builds the output
    /// `pmetric::Metric` and sets its `Name()` from a config field;
    /// once the shims delegate to this runtime, the runtime needs to
    /// know the metric name per-emission so `Adapter::encode` can
    /// stamp it onto the synthesized output Metric.
    pub metric_name: String,
    /// Total observation count this envelope represents (sum of
    /// `dp.Count()` for the producing window's input samples).
    ///
    /// The OTel adapter copies it into output Sum data points via
    /// `dp.SetCount()`; some downstream consumers use it as a sanity
    /// field. In-process only.
    pub count: u64,
    /// OTel temporality enum stored as an `i32` to keep the runtime
    /// host-neutral (no `pmetric` import here): 0 = unspecified,
    /// 1 = delta, 2 = cumulative.
    ///
    /// The OTel adapter encode path reads this to set
    /// `Sum::SetAggregationTemporality(...)`. In-process only.
    pub aggregation_temporality: i32,
    /// Estimated scalar result for the `transmit_sketch = false` output
    /// mode — a quantile value (DDSketch / KLL) or a cardinality estimate
    /// (HLL). Zero and ignored when a sketch `payload` is present; the
    /// distinguishing labels (e.g. `quantile`) live in [`Self::labels`].
    /// Encode writes it to the `value` column.
    #[serde(default)]
    pub value: f64,
    /// A collector view state's lineage; `None` outside `planner_views`.
    #[serde(default)]
    pub lineage: Option<Lineage>,
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn sketch_envelope_serde_round_trip() {
        let env = SketchEnvelope {
            schema_version: 1,
            sketch_type: SketchType::DDSketch,
            view: Some(Arc::new(ViewIdentity {
                plan_id: "p".into(),
                node_id: 1,
                view_state_key: "{}".into(),
            })),
            resource_labels: vec![KeyValue::new("region", "us-east")],
            labels: vec![KeyValue::new("path", "/api")],
            source: Arc::new(SourceDescriptor {
                scope_name: "meter".into(),
                unit: "s".into(),
                ..Default::default()
            }),
            window_start_ms: 1_000,
            window_end_ms: 2_000,
            payload: vec![1, 2, 3, 4],
            metric_name: "http_request_duration".into(),
            count: 100,
            aggregation_temporality: 1,
            value: 88.0,
            lineage: Some(Lineage {
                producer_epoch: 9,
                sequence: 2,
            }),
        };
        let json = serde_json::to_string(&env).expect("serialize");
        let decoded: SketchEnvelope = serde_json::from_str(&json).expect("deserialize");
        assert_eq!(env, decoded);
    }

    /// The lineage frame's bytes, pinned: ASAPQuery-backend's decoder holds
    /// the same vectors.
    #[test]
    fn lineage_frames_are_these_bytes_and_round_trip() {
        let asapv1 = b"ASAPv1\x01rest";
        let lineage = |sequence| Lineage {
            producer_epoch: 7,
            sequence,
        };
        let cases: [(u64, &[u8]); 3] = [
            (0, &[0xA1, 0x00, 0x00]),
            (1, &[0xA1, 0x01, 0x01, 0x00]),
            (300, &[0xA1, 0x01, 0xAC, 0x02, 0xAB, 0x02]),
        ];
        for (sequence, head) in cases {
            let framed = lineage(sequence).frame(asapv1);
            assert_eq!(&framed[..head.len()], head, "sequence {sequence}");
            assert_eq!(&framed[head.len()..], asapv1);
            assert_eq!(Lineage::unframe(&framed), Ok((sequence, &asapv1[..])));
        }
        let max = lineage(u64::MAX).frame(asapv1);
        assert_eq!(Lineage::unframe(&max), Ok((u64::MAX, &asapv1[..])));
    }

    /// Bytes that are no version 1 lineage frame, or whose kind disagrees
    /// with its sequence and base, are refused, saying why.
    #[test]
    fn bad_lineage_frames_are_refused() {
        let refused = |bytes: &[u8]| Lineage::unframe(bytes).unwrap_err();
        assert!(refused(b"ASAPv1\x01rest").contains("without a lineage frame"));
        assert!(refused(&[0xA2, 0x00, 0x00]).contains("version 2"));
        assert!(refused(&[0x00]).contains("not a lineage frame"));
        assert!(refused(&[]).contains("not a lineage frame"));
        assert!(refused(&[0xA1]).contains("truncated"));
        assert!(refused(&[0xA1, 0x02, 0x00]).contains("flags"));
        assert!(refused(&[0xA1, 0x00, 0x80]).contains("truncated"));
        assert!(refused(&[0xA1, 0x00, 0x01]).contains("a full has sequence 1"));
        assert!(refused(&[0xA1, 0x01, 0x00, 0x00]).contains("base"));
        assert!(refused(&[0xA1, 0x01, 0x03, 0x01]).contains("base 1"));
        let overflow = [
            0xA1, 0x00, 0xFF, 0xFF, 0xFF, 0xFF, 0xFF, 0xFF, 0xFF, 0xFF, 0xFF, 0x02,
        ];
        assert!(refused(&overflow).contains("overflows"));
    }
}
