//! `urn:asap:processor:collector_views`: builds the states of an installed
//! plan's collector views on ASAPPlanner's executor
//! ([`super::view_executor`]) and sends them as OTLP metrics, each a Summary
//! point with the ASAPv1 state in `sketch.envelope`, the series' Resource,
//! Scope and attributes, and the view identity as metric metadata
//! ([`super::codec`]).
//!
//! It loads the control plane's `collector-views.json`
//! ([`super::planner_views::load`]); a file the collector cannot execute
//! fails start-up. Each received message is acknowledged and its points of
//! the views' metrics are built; other points are ignored. A window closes
//! when a later sample of its metric passes it, or on the idle timer once the
//! wall clock is the processor's idle-close grace past its end, as
//! `asap_sketches` closes its tumbling windows; shutdown closes every open
//! window. A late sample of a window still within the view's retention goes
//! into a correction state of that window, sent at the next timer tick (or
//! shutdown) as the window's own state is; ASAPQuery-backend merges it into
//! the committed window.
//!
//! With `open_window_emit_interval_ms`, every interval (checked on the idle
//! timer) each open window's samples since its last emission are also sent,
//! so ASAPQuery-backend answers the open window with a fresh partial state.
//!
//! Every state carries its lineage (ASAPQuery-backend's
//! `docs/design/collector-sketch-ingest.md`, section 8): the processor's
//! producer epoch, drawn at start, as the metric's `asap.producer_epoch`
//! metadata, and the record's sequence and kind in the lineage frame in
//! front of its `sketch.envelope` bytes ([`crate::envelope::Lineage::frame`]).
//! A window's first emission for a series is a full
//! (sequence 0); every later one (an open-window emission, the close, a
//! correction) is a delta on the one before: the state of the samples since,
//! which the backend merges. A restarted collector has a new epoch, so its
//! lineages start again with a full.
//!
//! Per view (registration attribute `view`, its output metric) it reports
//! the counters of metric set `processor.collector_views`: samples folded
//! into the view's windows or corrections, samples dropped late beyond the
//! view's retention and rejected (a value the sketch refuses), and window
//! and correction states emitted, and states sent as deltas.
//!
//! ```yaml
//! collector_views:
//!   type: urn:asap:processor:collector_views
//!   config:
//!     planner_views: /etc/asap/collector-views.json
//!     # optional; absent: windows are emitted at their close only
//!     open_window_emit_interval_ms: 1000
//! ```

use std::path::PathBuf;
use std::sync::Arc;
use std::time::Duration;

use async_trait::async_trait;
use linkme::distributed_slice;
use otel_arrow_dfe_config::node::NodeUserConfig;
use otel_arrow_dfe_engine::config::ProcessorConfig;
use otel_arrow_dfe_engine::context::PipelineContext;
use otel_arrow_dfe_engine::control::{AckMsg, NodeControlMsg};
use otel_arrow_dfe_engine::error::Error;
use otel_arrow_dfe_engine::local::processor as local;
use otel_arrow_dfe_engine::message::Message;
use otel_arrow_dfe_engine::node::NodeId;
use otel_arrow_dfe_engine::processor::ProcessorWrapper;
use otel_arrow_dfe_engine::MessageSourceLocalEffectHandlerExtension as _;
use otel_arrow_dfe_engine::{ConsumerEffectHandlerExtension, ProcessorFactory};
use otel_arrow_dfe_otap::pdata::OtapPdata;
use otel_arrow_dfe_otap::OTAP_PROCESSOR_FACTORIES;
use otel_arrow_dfe_telemetry::instrument::Counter;
use otel_arrow_dfe_telemetry::metrics::MetricSet;
use otel_arrow_dfe_telemetry_macros::{attribute_set, metric_set};
use serde::Deserialize;

use super::codec::{decode_each_scalar, encode_envelopes_to_pdata};
use super::planner_views::load;
use super::processor::tumbling_idle_close_now_ms;
use super::view_executor::{Closed, ViewCounts, ViewExecutor};

/// Registered URN.
pub const COLLECTOR_VIEWS_URN: &str = "urn:asap:processor:collector_views";

/// Processor configuration.
#[derive(Clone, Debug, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct CollectorViewsConfig {
    /// The control plane's `collector-views.json`.
    pub planner_views: PathBuf,
    /// Also emit every open window's new samples this often (ms), as deltas
    /// after its first emission, so ASAPQuery-backend answers open windows
    /// with fresh partial states. Absent: a window is emitted at its close.
    #[serde(default)]
    pub open_window_emit_interval_ms: Option<u64>,
}

/// The idle timer's period: a second, or the narrowest window if narrower.
const MAX_TIMER_PERIOD: Duration = Duration::from_secs(1);

/// The view a metric set counts for: its output metric, e.g.
/// `data.asap_view.1`.
#[attribute_set(item, registration)]
#[derive(Debug, Clone)]
struct ViewAttributes {
    view: String,
}

/// What the processor did with one view's samples and states.
#[metric_set(
    name = "processor.collector_views",
    registration_attributes = ViewAttributes
)]
#[derive(Debug, Default, Clone)]
struct ViewMetrics {
    /// Samples taken into the view's open windows, or, late, into a
    /// correction of their window.
    #[metric(name = "samples.folded", unit = "{sample}")]
    samples_folded: Counter<u64>,
    /// Late samples dropped because their window is beyond the view's
    /// retention.
    #[metric(name = "samples.beyond_retention", unit = "{sample}")]
    samples_beyond_retention: Counter<u64>,
    /// Samples dropped because a sketch of the view's run group refuses the
    /// value (NaN, ±Inf, a DDSketch magnitude outside its range).
    #[metric(name = "samples.rejected", unit = "{sample}")]
    samples_rejected: Counter<u64>,
    /// Window states sent downstream at their window's close.
    #[metric(name = "states.emitted", unit = "{state}")]
    states_emitted: Counter<u64>,
    /// Correction states (a closed window's late samples) sent downstream.
    #[metric(name = "states.correction", unit = "{state}")]
    states_correction: Counter<u64>,
    /// States sent as deltas (sequence ≥ 1 of their lineage): open-window
    /// emissions after the first, closes after one, and corrections.
    #[metric(name = "states.delta", unit = "{state}")]
    states_delta: Counter<u64>,
}

struct CollectorViews {
    executor: ViewExecutor,
    timer_period: Duration,
    timer_started: bool,
    /// `open_window_emit_interval_ms`, and when open windows were last
    /// emitted.
    open_window_emit_interval: Option<Duration>,
    open_windows_emitted_at: std::time::Instant,
    /// Per view, in `collector-views.json` order: its node id, its metrics,
    /// and the executor's counts as last reported.
    node_ids: Vec<u64>,
    metrics: Vec<MetricSet<ViewMetrics>>,
    reported: Vec<ViewCounts>,
}

impl CollectorViews {
    /// Sends the closed windows' and corrections' states downstream as one
    /// message. A lost window, or states that do not encode, are logged and
    /// dropped, as `asap_sketches` drops a window it cannot encode.
    async fn emit(
        &mut self,
        closed: Closed,
        effects: &mut local::EffectHandler<OtapPdata>,
    ) -> Result<(), Error> {
        for failure in &closed.failures {
            effects
                .info(&format!("collector_views: dropping window: {failure}"))
                .await;
        }
        let windows = closed.states.len();
        let mut states = closed.states;
        states.extend(closed.corrections);
        if states.is_empty() {
            return Ok(());
        }
        match encode_envelopes_to_pdata(&states) {
            Ok(pdata) => {
                effects.send_message_with_source_node(pdata).await?;
                for (n, state) in states.iter().enumerate() {
                    let view = state.view.as_ref().map(|v| v.node_id);
                    if let Some(i) = self.node_ids.iter().position(|&id| Some(id) == view) {
                        if n < windows {
                            self.metrics[i].states_emitted.inc();
                        } else {
                            self.metrics[i].states_correction.inc();
                        }
                        if state.lineage.is_some_and(|l| l.sequence > 0) {
                            self.metrics[i].states_delta.inc();
                        }
                    }
                }
            }
            Err(error) => {
                effects
                    .info(&format!("collector_views: dropping windows: {error}"))
                    .await
            }
        }
        Ok(())
    }
}

#[async_trait(?Send)]
impl local::Processor<OtapPdata> for CollectorViews {
    async fn process(
        &mut self,
        msg: Message<OtapPdata>,
        effects: &mut local::EffectHandler<OtapPdata>,
    ) -> Result<(), Error> {
        if !self.timer_started {
            // Without the timer, idle windows close only at shutdown.
            self.timer_started = effects
                .start_periodic_timer(self.timer_period)
                .await
                .is_ok();
        }
        match msg {
            Message::PData(pdata) => {
                effects.notify_ack(AckMsg::new(pdata.clone())).await?;
                let executor = &mut self.executor;
                if let Err(error) = decode_each_scalar(pdata, |point| executor.observe_point(point))
                {
                    effects
                        .info(&format!("collector_views: dropping input: {error}"))
                        .await;
                }
                let closed = self.executor.flush();
                self.emit(closed, effects).await
            }
            Message::Control(NodeControlMsg::TimerTick { .. }) => {
                let closed = self.executor.close_idle(tumbling_idle_close_now_ms());
                self.emit(closed, effects).await?;
                match self.open_window_emit_interval {
                    Some(interval) if self.open_windows_emitted_at.elapsed() >= interval => {
                        self.open_windows_emitted_at = std::time::Instant::now();
                        let open = self.executor.emit_open();
                        self.emit(open, effects).await
                    }
                    _ => Ok(()),
                }
            }
            Message::Control(NodeControlMsg::Shutdown { .. }) => {
                let closed = self.executor.drain();
                self.emit(closed, effects).await
            }
            Message::Control(NodeControlMsg::CollectTelemetry {
                mut metrics_reporter,
            }) => {
                let counts = self.executor.counts();
                for ((metrics, now), last) in
                    self.metrics.iter_mut().zip(counts).zip(&mut self.reported)
                {
                    metrics.samples_folded.add(now.folded - last.folded);
                    metrics
                        .samples_beyond_retention
                        .add(now.beyond_retention - last.beyond_retention);
                    metrics.samples_rejected.add(now.rejected - last.rejected);
                    *last = *now;
                    _ = metrics_reporter.report(metrics);
                }
                Ok(())
            }
            Message::Control(_) => Ok(()),
        }
    }
}

/// Loads and compiles the configured file, refusing one the collector
/// cannot execute, and registers each view's metrics.
fn create(
    pipeline_ctx: &PipelineContext,
    node_config: &NodeUserConfig,
) -> Result<CollectorViews, String> {
    let config: CollectorViewsConfig =
        serde_json::from_value(node_config.config.clone()).map_err(|e| e.to_string())?;
    let views = load(&config.planner_views).map_err(|e| e.to_string())?;
    let narrowest = views
        .views
        .iter()
        .map(|v| Duration::from_millis(v.tumbling_window_width_ms))
        .min()
        .unwrap_or(MAX_TIMER_PERIOD);
    let executor = ViewExecutor::new(&views).map_err(|e| format!("planner_views: {e}"))?;
    let metrics = views
        .views
        .iter()
        .map(|view| {
            ViewMetrics::register(
                pipeline_ctx,
                &ViewAttributes {
                    view: view.output_metric_name.clone(),
                },
            )
        })
        .collect();
    if config.open_window_emit_interval_ms == Some(0) {
        return Err("open_window_emit_interval_ms must be positive".into());
    }
    let open_window_emit_interval = config
        .open_window_emit_interval_ms
        .map(Duration::from_millis);
    Ok(CollectorViews {
        executor,
        timer_period: open_window_emit_interval
            .map_or(narrowest, |interval| narrowest.min(interval))
            .min(MAX_TIMER_PERIOD),
        timer_started: false,
        open_window_emit_interval,
        open_windows_emitted_at: std::time::Instant::now(),
        node_ids: views.views.iter().map(|v| v.identity.node_id).collect(),
        metrics,
        reported: vec![ViewCounts::default(); views.views.len()],
    })
}

#[allow(unsafe_code)]
#[distributed_slice(OTAP_PROCESSOR_FACTORIES)]
static COLLECTOR_VIEWS: ProcessorFactory<OtapPdata> = ProcessorFactory {
    name: COLLECTOR_VIEWS_URN,
    create: |pipeline_ctx: PipelineContext,
             node: NodeId,
             node_config: Arc<NodeUserConfig>,
             processor_config: &ProcessorConfig,
             _: &otel_arrow_dfe_engine::capability::registry::Capabilities| {
        let processor = create(&pipeline_ctx, &node_config).map_err(|error| {
            otel_arrow_dfe_config::error::Error::InvalidUserConfig {
                error: format!("collector_views: {error}"),
            }
        })?;
        Ok(ProcessorWrapper::local(
            processor,
            node,
            node_config,
            processor_config,
        ))
    },
    wiring_contract: otel_arrow_dfe_engine::wiring_contract::WiringContract::UNRESTRICTED,
    validate_config: otel_arrow_dfe_config::validation::validate_typed_config::<CollectorViewsConfig>,
};

#[cfg(test)]
pub(crate) mod tests {
    use std::collections::BTreeMap;

    use super::*;
    use otel_arrow_dfe_engine::context::ControllerContext;
    use otel_arrow_dfe_engine::testing::processor::TestRuntime;
    use otel_arrow_dfe_engine::testing::test_node;
    use otel_arrow_dfe_pdata::proto::opentelemetry::common::v1::{AnyValue, KeyValue};
    use otel_arrow_dfe_pdata::proto::opentelemetry::metrics::v1::{
        Gauge, Metric, MetricsData, NumberDataPoint, ResourceMetrics, ScopeMetrics,
    };
    use otel_arrow_dfe_pdata::proto::OtlpProtoMessage;
    use otel_arrow_dfe_pdata::OtapPayload;
    use otel_arrow_dfe_telemetry::metrics::MetricValue;
    use otel_arrow_dfe_telemetry::registry::TelemetryRegistryHandle;

    const FIXTURE: &str = concat!(
        env!("CARGO_MANIFEST_DIR"),
        "/tests/fixtures/collector-views/q01/collector-views.json"
    );
    /// 2026-01-01T00:00:00Z, a window end.
    const T_MS: u64 = 1_767_225_600_000;

    /// One message of `data`: a sample per `(series, timestamp ms, value)`.
    pub(crate) fn message(samples: &[(u64, u64, f64)]) -> OtapPdata {
        let points = samples
            .iter()
            .map(|&(series, ts, value)| {
                NumberDataPoint::build()
                    .time_unix_nano(ts * 1_000_000)
                    .value_double(value)
                    .attributes(vec![KeyValue::new(
                        "label_0",
                        AnyValue::new_string(format!("l{series}")),
                    )])
                    .finish()
            })
            .collect::<Vec<_>>();
        let metric = Metric::build()
            .name("data")
            .data_gauge(Gauge::new(points))
            .finish();
        let data = MetricsData::new(vec![ResourceMetrics {
            scope_metrics: vec![ScopeMetrics {
                metrics: vec![metric],
                ..Default::default()
            }],
            ..Default::default()
        }]);
        OtapPdata::new_todo_context(
            OtapPayload::try_from(OtlpProtoMessage::Metrics(data)).expect("from OTLP"),
        )
    }

    /// The counters of metric set `set` in `registry`, by the set's `view`
    /// attribute (empty without one) and counter name.
    pub(crate) fn counters(
        registry: &TelemetryRegistryHandle,
        set: &str,
    ) -> BTreeMap<(String, String), u64> {
        let mut out = BTreeMap::new();
        registry.visit_current_metrics_with_item_attrs(
            |desc, _, attributes, values| {
                if desc.name != set {
                    return;
                }
                let view = attributes
                    .iter()
                    .find(|(key, _)| *key == "view")
                    .map_or("", |(_, value)| value);
                for (field, value) in values {
                    if let MetricValue::U64(value) = value {
                        *out.entry((view.to_string(), field.name.to_string()))
                            .or_default() += value;
                    }
                }
            },
            false,
        );
        out
    }

    /// Three series in the window ending at T, and a NaN; then a sample of
    /// the next window, which closes it (three states), a late sample of it
    /// (within q01's 60 s retention) and one of the window ending 70 s
    /// before T (beyond it). The timer tick closes the next window and the
    /// late sample's correction (one message, two states). The counters
    /// report 8 folded, 1 beyond retention, 1 rejected, 4 window states and
    /// 1 correction for q01's view.
    #[test]
    fn reports_per_view_counters() {
        let runtime = TestRuntime::new();
        let registry = runtime.metrics_registry();
        let pipeline_ctx = ControllerContext::new(registry.clone()).pipeline_context_with(
            "grp".into(),
            "pipeline".into(),
            0,
            1,
            0,
        );
        let mut node_config = NodeUserConfig::new_processor_config(COLLECTOR_VIEWS_URN);
        node_config.config = serde_json::json!({ "planner_views": FIXTURE });
        let processor = create(&pipeline_ctx, &node_config).expect("q01 loads");
        let processor = ProcessorWrapper::local(
            processor,
            test_node(runtime.config().name.clone()),
            Arc::new(node_config),
            runtime.config(),
        );
        let reporter = runtime.metrics_reporter();
        runtime
            .set_processor(processor)
            .run_test(move |mut ctx| async move {
                let window = (0..3)
                    .flat_map(|s| [(s, T_MS - 3_000, 1.0), (s, T_MS - 1_000, 2.0)])
                    .chain([(0, T_MS - 2_000, f64::NAN)])
                    .collect::<Vec<_>>();
                ctx.process(Message::PData(message(&window))).await.unwrap();
                let next = [
                    (0, T_MS + 1_000, 3.0),
                    (1, T_MS - 500, 4.0),
                    (2, T_MS - 70_000, 5.0),
                ];
                ctx.process(Message::PData(message(&next))).await.unwrap();
                assert_eq!(ctx.drain_pdata().await.len(), 1, "the closed window");
                // The wall clock is long past T: every window closes.
                ctx.process(Message::Control(NodeControlMsg::TimerTick {}))
                    .await
                    .unwrap();
                assert_eq!(ctx.drain_pdata().await.len(), 1, "window and correction");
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
        let view = "data.asap_view.1".to_string();
        let expected: BTreeMap<_, _> = [
            ("samples.folded", 8),
            ("samples.beyond_retention", 1),
            ("samples.rejected", 1),
            ("states.emitted", 4),
            ("states.correction", 1),
            ("states.delta", 1),
        ]
        .into_iter()
        .map(|(name, value)| ((view.clone(), name.to_string()), value))
        .collect();
        assert_eq!(counters(&registry, "processor.collector_views"), expected);
    }
}
