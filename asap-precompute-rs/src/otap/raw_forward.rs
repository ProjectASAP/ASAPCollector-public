//! `urn:asap:processor:raw_forward`: the raw path to the backend, minus the
//! metrics whose only readers are collector views.
//!
//! It loads the same `collector-views.json` as the collector views
//! ([`super::planner_views`]) and drops every metric the file marks
//! `backend_reads_raw: false`; every other metric, including one the plan
//! does not read, passes with its context (a message that drops nothing is
//! forwarded as received; one that drops some is copied without them, on
//! the OTLP bytes). A message left with no metric is acknowledged instead of
//! forwarded, and one that is not well-formed OTLP is refused (nack). It
//! counts the metrics it drops (`processor.raw_forward`, `metrics.dropped`).
//!
//! ```yaml
//! raw_forward:
//!   type: urn:asap:processor:raw_forward
//!   config: {planner_views: /etc/asap/collector-views.json}
//! ```

use std::path::PathBuf;
use std::sync::Arc;

use async_trait::async_trait;
use linkme::distributed_slice;
use otel_arrow_dfe_config::node::NodeUserConfig;
use otel_arrow_dfe_config::SignalType;
use otel_arrow_dfe_engine::config::ProcessorConfig;
use otel_arrow_dfe_engine::context::PipelineContext;
use otel_arrow_dfe_engine::control::{AckMsg, NackMsg, NodeControlMsg};
use otel_arrow_dfe_engine::error::Error;
use otel_arrow_dfe_engine::local::processor as local;
use otel_arrow_dfe_engine::message::Message;
use otel_arrow_dfe_engine::node::NodeId;
use otel_arrow_dfe_engine::processor::ProcessorWrapper;
use otel_arrow_dfe_engine::MessageSourceLocalEffectHandlerExtension as _;
use otel_arrow_dfe_engine::{ConsumerEffectHandlerExtension, ProcessorFactory};
use otel_arrow_dfe_otap::pdata::OtapPdata;
use otel_arrow_dfe_otap::OTAP_PROCESSOR_FACTORIES;
use otel_arrow_dfe_pdata::otlp::OtlpProtoBytes;
use otel_arrow_dfe_pdata::proto::consts::field_num::metrics::{
    METRICS_DATA_RESOURCE_METRICS, METRIC_NAME, RESOURCE_METRICS_SCOPE_METRICS,
    SCOPE_METRICS_METRICS,
};
use otel_arrow_dfe_pdata::proto::consts::wire_types;
use otel_arrow_dfe_pdata::views::otlp::bytes::decode::{
    read_fixed32, read_fixed64, read_len_delim, read_varint,
};
use otel_arrow_dfe_pdata::{OtapPayload, TryIntoWithOptions};
use otel_arrow_dfe_telemetry::instrument::Counter;
use otel_arrow_dfe_telemetry::metrics::MetricSet;
use otel_arrow_dfe_telemetry_macros::metric_set;
use serde::Deserialize;

use super::planner_views::{load, PlannerViews};

/// Registered URN.
pub const RAW_FORWARD_URN: &str = "urn:asap:processor:raw_forward";

/// Processor configuration.
#[derive(Clone, Debug, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct RawForwardConfig {
    /// The control plane's `collector-views.json`.
    pub planner_views: PathBuf,
}

/// What [`filter`] does with one message.
pub enum Filtered {
    /// Forward this message: as received, or without the dropped metrics.
    Forward(OtapPdata),
    /// Every metric was dropped: acknowledge this message upstream.
    Consumed(OtapPdata),
    /// The message is not well-formed OTLP: refuse it upstream.
    Refused {
        /// Why.
        reason: String,
        /// The message as received.
        pdata: OtapPdata,
    },
}

/// Drops from one message every metric `views` marks `backend_reads_raw:
/// false`, and the scopes and resources left empty, and returns how many
/// metrics it dropped. A message of another signal, or one that drops
/// nothing, is forwarded as received.
///
/// It works on the OTLP bytes without decoding them: the bytes of every
/// kept field are copied as received, and only the messages holding a
/// dropped metric get a new length.
pub fn filter(pdata: OtapPdata, views: &PlannerViews) -> (Filtered, usize) {
    if !views.backend_reads_raw.values().any(|reads| !reads) {
        return (Filtered::Forward(pdata), 0);
    }
    // Arrow batches and OTLP bytes are reference-counted: a cheap copy to
    // forward or refuse as received.
    let received = pdata.clone();
    let (context, payload) = pdata.into_parts();
    let bytes: OtlpProtoBytes = match payload.try_into_with_default() {
        Ok(bytes) => bytes,
        Err(e) => {
            let reason = format!("to OTLP: {e}");
            return (
                Filtered::Refused {
                    reason,
                    pdata: received,
                },
                0,
            );
        }
    };
    let OtlpProtoBytes::ExportMetricsRequest(bytes) = bytes else {
        return (Filtered::Forward(received), 0);
    };
    let mut kept = Vec::with_capacity(bytes.len());
    match copy_request(&bytes, views, &mut kept) {
        Err(reason) => (
            Filtered::Refused {
                reason,
                pdata: received,
            },
            0,
        ),
        Ok(Copied { dropped: 0, .. }) => (Filtered::Forward(received), 0),
        Ok(Copied { dropped, kept: 0 }) => (Filtered::Consumed(received), dropped),
        Ok(Copied { dropped, .. }) => {
            let payload =
                OtapPayload::from(OtlpProtoBytes::new_from_bytes(SignalType::Metrics, kept));
            (Filtered::Forward(OtapPdata::new(context, payload)), dropped)
        }
    }
}

/// What copying one message without the dropped metrics left.
struct Copied {
    /// Metrics dropped.
    dropped: usize,
    /// Children kept: resources of a request, scopes of a resource,
    /// metrics of a scope.
    kept: usize,
}

/// Copies an `ExportMetricsServiceRequest` (or `MetricsData`) to `out`.
fn copy_request(buf: &[u8], views: &PlannerViews, out: &mut Vec<u8>) -> Result<Copied, String> {
    copy_message(buf, out, METRICS_DATA_RESOURCE_METRICS, |resource, out| {
        copy_message(
            resource,
            out,
            RESOURCE_METRICS_SCOPE_METRICS,
            |scope, out| {
                copy_message(scope, out, SCOPE_METRICS_METRICS, |metric, _| {
                    let dropped = usize::from(views.drops_raw(metric_name(metric)?));
                    Ok(Copied {
                        dropped,
                        kept: 1 - dropped,
                    })
                })
            },
        )
    })
}

/// Copies the message `buf` to `out`, passing each `child` field's value to
/// `copy_child`, which writes what it keeps of it when it drops something
/// (a metric is kept or dropped whole, so writes nothing). A child that drops
/// nothing is copied as received; one that drops something and keeps
/// something is written with its new length; one that keeps nothing is
/// left out.
fn copy_message(
    buf: &[u8],
    out: &mut Vec<u8>,
    child: u64,
    mut copy_child: impl FnMut(&[u8], &mut Vec<u8>) -> Result<Copied, String>,
) -> Result<Copied, String> {
    let mut copied = Copied {
        dropped: 0,
        kept: 0,
    };
    let mut scratch = Vec::new();
    for field in fields(buf) {
        let field = field?;
        let Some(value) = field.value.filter(|_| field.number == child) else {
            out.extend_from_slice(field.whole);
            continue;
        };
        scratch.clear();
        let Copied { dropped, kept } = copy_child(value, &mut scratch)?;
        copied.dropped += dropped;
        if kept == 0 {
            continue;
        }
        copied.kept += 1;
        if dropped == 0 {
            out.extend_from_slice(field.whole);
        } else {
            write_varint(out, child << 3 | wire_types::LEN);
            write_varint(out, scratch.len() as u64);
            out.extend_from_slice(&scratch);
        }
    }
    Ok(copied)
}

/// A `Metric`'s name; empty when it has none.
fn metric_name(metric: &[u8]) -> Result<&str, String> {
    for field in fields(metric) {
        let field = field?;
        if let (METRIC_NAME, Some(name)) = (field.number, field.value) {
            return std::str::from_utf8(name).map_err(|e| format!("metric name: {e}"));
        }
    }
    Ok("")
}

/// One protobuf field.
struct Field<'a> {
    number: u64,
    /// The whole field, tag included.
    whole: &'a [u8],
    /// A length-delimited field's value.
    value: Option<&'a [u8]>,
}

/// The fields of the protobuf message `buf`, in order; an error ends them.
fn fields(buf: &[u8]) -> impl Iterator<Item = Result<Field<'_>, String>> {
    let mut pos = 0;
    std::iter::from_fn(move || {
        if pos >= buf.len() {
            return None;
        }
        let start = pos;
        let field = (|| {
            let (tag, after_tag) = read_varint(buf, start)?;
            let (value, end) = match tag & wire_types::PROTOBUF_TAG_BITMASK {
                wire_types::VARINT => (None, read_varint(buf, after_tag)?.1),
                wire_types::FIXED64 => (None, read_fixed64(buf, after_tag)?.1),
                wire_types::FIXED32 => (None, read_fixed32(buf, after_tag)?.1),
                wire_types::LEN => {
                    let (value, end) = read_len_delim(buf, after_tag)?;
                    (Some(value), end)
                }
                _ => return None,
            };
            Some((tag >> 3, value, end))
        })();
        Some(match field {
            Some((number, value, end)) => {
                pos = end;
                Ok(Field {
                    number,
                    whole: &buf[start..end],
                    value,
                })
            }
            None => {
                pos = buf.len();
                Err(format!("malformed OTLP protobuf at byte {start}"))
            }
        })
    })
}

fn write_varint(out: &mut Vec<u8>, mut value: u64) {
    while value >= 0x80 {
        out.push(value as u8 | 0x80);
        value >>= 7;
    }
    out.push(value as u8);
}

/// What the raw forward dropped.
#[metric_set(name = "processor.raw_forward")]
#[derive(Debug, Default, Clone)]
struct RawForwardMetrics {
    /// Metrics dropped because only collector views read them.
    #[metric(name = "metrics.dropped", unit = "{metric}")]
    metrics_dropped: Counter<u64>,
}

struct RawForward {
    views: PlannerViews,
    metrics: MetricSet<RawForwardMetrics>,
}

#[async_trait(?Send)]
impl local::Processor<OtapPdata> for RawForward {
    async fn process(
        &mut self,
        msg: Message<OtapPdata>,
        effects: &mut local::EffectHandler<OtapPdata>,
    ) -> Result<(), Error> {
        let pdata = match msg {
            Message::PData(pdata) => pdata,
            Message::Control(NodeControlMsg::CollectTelemetry {
                mut metrics_reporter,
            }) => {
                _ = metrics_reporter.report(&mut self.metrics);
                return Ok(());
            }
            Message::Control(_) => return Ok(()),
        };
        let (filtered, dropped) = filter(pdata, &self.views);
        self.metrics.metrics_dropped.add(dropped as u64);
        match filtered {
            Filtered::Forward(pdata) => effects.send_message_with_source_node(pdata).await?,
            Filtered::Consumed(pdata) => effects.notify_ack(AckMsg::new(pdata)).await?,
            Filtered::Refused { reason, pdata } => {
                effects
                    .notify_nack(NackMsg::new(format!("raw_forward: {reason}"), pdata))
                    .await?
            }
        }
        Ok(())
    }
}

#[allow(unsafe_code)]
#[distributed_slice(OTAP_PROCESSOR_FACTORIES)]
static RAW_FORWARD: ProcessorFactory<OtapPdata> = ProcessorFactory {
    name: RAW_FORWARD_URN,
    create: |pipeline_ctx: PipelineContext,
             node: NodeId,
             node_config: Arc<NodeUserConfig>,
             processor_config: &ProcessorConfig,
             _: &otel_arrow_dfe_engine::capability::registry::Capabilities| {
        let config: RawForwardConfig =
            serde_json::from_value(node_config.config.clone()).map_err(|e| {
                otel_arrow_dfe_config::error::Error::InvalidUserConfig {
                    error: format!("raw_forward: {e}"),
                }
            })?;
        let views = load(&config.planner_views).map_err(|e| {
            otel_arrow_dfe_config::error::Error::InvalidUserConfig {
                error: format!("raw_forward: {e}"),
            }
        })?;
        Ok(ProcessorWrapper::local(
            RawForward {
                views,
                metrics: pipeline_ctx.register_metrics::<RawForwardMetrics>(),
            },
            node,
            node_config,
            processor_config,
        ))
    },
    wiring_contract: otel_arrow_dfe_engine::wiring_contract::WiringContract::UNRESTRICTED,
    validate_config: otel_arrow_dfe_config::validation::validate_typed_config::<RawForwardConfig>,
};

#[cfg(test)]
mod tests {
    use super::*;
    use otel_arrow_dfe_pdata::proto::opentelemetry::common::v1::{
        AnyValue, InstrumentationScope, KeyValue,
    };
    use otel_arrow_dfe_pdata::proto::opentelemetry::metrics::v1::{
        metric::Data, Gauge, Metric, MetricsData, NumberDataPoint, ResourceMetrics, ScopeMetrics,
        Sum,
    };
    use otel_arrow_dfe_pdata::proto::opentelemetry::resource::v1::Resource;
    use otel_arrow_dfe_pdata::proto::OtlpProtoMessage;

    fn views() -> PlannerViews {
        super::super::planner_views::parse(include_str!(
            "../../tests/fixtures/collector-views/q01/collector-views.json"
        ))
        .expect("q01 loads")
    }

    fn gauge(name: &str) -> Metric {
        Metric {
            name: name.into(),
            data: Some(Data::Gauge(Gauge {
                data_points: vec![NumberDataPoint::default()],
            })),
            ..Default::default()
        }
    }

    fn data(names: &[&str]) -> MetricsData {
        MetricsData::new(vec![ResourceMetrics {
            scope_metrics: vec![ScopeMetrics {
                metrics: names.iter().map(|n| gauge(n)).collect(),
                ..Default::default()
            }],
            ..Default::default()
        }])
    }

    fn names(pdata: OtapPdata) -> Vec<String> {
        let (_, payload) = pdata.into_parts();
        let bytes: OtlpProtoBytes = payload.try_into_with_default().unwrap();
        let OtlpProtoMessage::Metrics(data) = OtlpProtoMessage::try_from(bytes).unwrap() else {
            panic!("metrics");
        };
        data.resource_metrics
            .iter()
            .flat_map(|r| &r.scope_metrics)
            .flat_map(|s| &s.metrics)
            .map(|m| m.name.clone())
            .collect()
    }

    fn pdata(names: &[&str]) -> OtapPdata {
        OtapPdata::new_todo_context(
            OtapPayload::try_from(OtlpProtoMessage::Metrics(data(names))).unwrap(),
        )
    }

    /// q01 alone reads `data` only through its collector view, so the raw
    /// forward drops `data`; a metric the plan does not read passes.
    #[test]
    fn drops_only_metrics_the_backend_does_not_read_raw() {
        let (Filtered::Forward(out), 1) = filter(pdata(&["data", "other"]), &views()) else {
            panic!("other is forwarded");
        };
        assert_eq!(names(out), ["other"]);
    }

    /// A message of only such metrics is acknowledged, not forwarded.
    #[test]
    fn a_message_left_empty_is_consumed() {
        assert!(matches!(
            filter(pdata(&["data"]), &views()),
            (Filtered::Consumed(_), 1)
        ));
    }

    /// With every metric still read raw, nothing is decoded or dropped.
    #[test]
    fn metrics_the_backend_reads_raw_pass() {
        let mut views = views();
        views.backend_reads_raw.insert("data".into(), true);
        let (Filtered::Forward(out), 0) = filter(pdata(&["data"]), &views) else {
            panic!("forwarded");
        };
        assert_eq!(names(out), ["data"]);
    }

    fn otlp_bytes(data: MetricsData) -> Vec<u8> {
        let payload = OtapPayload::try_from(OtlpProtoMessage::Metrics(data)).unwrap();
        let bytes: OtlpProtoBytes = payload.try_into_with_default().unwrap();
        bytes.as_bytes().to_vec()
    }

    /// Several Resources and Scopes: some hold only `data`, one Scope is
    /// empty, and the kept metrics carry attributes, units and a Sum.
    fn mixed() -> MetricsData {
        let point = |value: f64| {
            NumberDataPoint::build()
                .time_unix_nano(1_000_000_000u64)
                .value_double(value)
                .attributes(vec![KeyValue::new("job", AnyValue::new_string("j0"))])
                .finish()
        };
        let gauge = |name: &str| {
            Metric::build()
                .name(name)
                .unit("s")
                .data_gauge(Gauge::new(vec![point(1.0), point(2.0)]))
                .finish()
        };
        let sum = Metric::build()
            .name("other_total")
            .description("a counter")
            .data_sum(Sum::new(2, true, vec![point(3.0)]))
            .finish();
        let scope = |name: &str, metrics: Vec<Metric>| {
            ScopeMetrics::new(InstrumentationScope::build().name(name).finish(), metrics)
        };
        let resource = |name: &str, scopes: Vec<ScopeMetrics>| {
            ResourceMetrics::new(
                Resource::build()
                    .attributes(vec![KeyValue::new(
                        "service.name",
                        AnyValue::new_string(name),
                    )])
                    .finish(),
                scopes,
            )
        };
        MetricsData::new(vec![
            resource(
                "a",
                vec![
                    scope("s1", vec![gauge("data"), gauge("other"), sum.clone()]),
                    scope("s2", vec![gauge("data")]),
                    scope("s3", vec![]),
                    scope("s4", vec![gauge("other")]),
                ],
            ),
            resource("b", vec![scope("s1", vec![gauge("data")])]),
            resource("c", vec![scope("s1", vec![sum])]),
        ])
    }

    /// The byte copy forwards exactly the bytes the decode, drop and
    /// re-encode it replaced did: the received request without the metrics
    /// only collector views read, and the Scopes and Resources left empty.
    #[test]
    fn copies_the_bytes_a_decode_and_reencode_would_send() {
        let views = views();
        let mut expected = mixed();
        for resource in &mut expected.resource_metrics {
            for scope in &mut resource.scope_metrics {
                scope
                    .metrics
                    .retain(|metric| !views.drops_raw(&metric.name));
            }
            resource
                .scope_metrics
                .retain(|scope| !scope.metrics.is_empty());
        }
        expected
            .resource_metrics
            .retain(|resource| !resource.scope_metrics.is_empty());
        assert_eq!(expected.resource_metrics.len(), 2, "b is dropped whole");

        let received = OtapPdata::new_todo_context(OtapPayload::from(
            OtlpProtoBytes::new_from_bytes(SignalType::Metrics, otlp_bytes(mixed())),
        ));
        let (Filtered::Forward(out), 3) = filter(received, &views) else {
            panic!("forwarded");
        };
        let (_, payload) = out.into_parts();
        let sent: OtlpProtoBytes = payload.try_into_with_default().unwrap();
        assert_eq!(sent.as_bytes(), otlp_bytes(expected));
    }

    /// A request that is not protobuf is refused, as received.
    #[test]
    fn malformed_bytes_are_refused() {
        let received = OtapPdata::new_todo_context(OtapPayload::from(
            OtlpProtoBytes::new_from_bytes(SignalType::Metrics, vec![0x0a, 0x05, 0x01]),
        ));
        assert!(matches!(
            filter(received, &views()),
            (Filtered::Refused { .. }, 0)
        ));
    }

    /// The processor reports the metrics it dropped: one of `data, other`,
    /// one of `data`, none of `other`.
    #[test]
    fn reports_metrics_dropped() {
        use otel_arrow_dfe_engine::context::ControllerContext;
        use otel_arrow_dfe_engine::testing::processor::TestRuntime;
        use otel_arrow_dfe_engine::testing::test_node;

        let runtime = TestRuntime::new();
        let registry = runtime.metrics_registry();
        let pipeline_ctx = ControllerContext::new(registry.clone()).pipeline_context_with(
            "grp".into(),
            "pipeline".into(),
            0,
            1,
            0,
        );
        let processor = ProcessorWrapper::local(
            RawForward {
                views: views(),
                metrics: pipeline_ctx.register_metrics::<RawForwardMetrics>(),
            },
            test_node(runtime.config().name.clone()),
            Arc::new(NodeUserConfig::new_processor_config(RAW_FORWARD_URN)),
            runtime.config(),
        );
        let reporter = runtime.metrics_reporter();
        runtime
            .set_processor(processor)
            .run_test(move |mut ctx| async move {
                for names in [&["data", "other"][..], &["data"], &["other"]] {
                    ctx.process(Message::PData(pdata(names))).await.unwrap();
                }
                assert_eq!(ctx.drain_pdata().await.len(), 2, "two forwarded");
                ctx.process(Message::Control(NodeControlMsg::CollectTelemetry {
                    metrics_reporter: reporter,
                }))
                .await
                .unwrap();
            })
            // Gives the collection loop time to take the report.
            .validate(|_| async {
                tokio::time::sleep(std::time::Duration::from_millis(100)).await
            });
        assert_eq!(
            super::super::collector_views::tests::counters(&registry, "processor.raw_forward"),
            [((String::new(), "metrics.dropped".to_string()), 2)].into()
        );
    }
}
