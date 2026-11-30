//! The collector views of an installed ASAPPlanner plan, loaded from the
//! control plane's `collector-views.json` (`planner_views: <path>` in the
//! `collector_views` and `raw_forward` configs).
//!
//! The file holds the plan's collector sub-DAG in the planner's own serde:
//!
//! ```json
//! {"planner_wire_version": 16, "plan_id": "<PhysicalASAPDAG::plan_id() of the installed plan>",
//!  "backend_reads_raw": {"data": false},
//!  "outputs": [1], "dag": <PhysicalASAPDAG>}
//! ```
//!
//! [`load`] refuses a file of another `planner_wire_version`, validates the
//! sub-DAG with `PhysicalASAPDAG::materialized_views`, and checks every
//! output against the collector's own capabilities
//! ([`super::capabilities::collector_capabilities`], the table
//! `--print-capabilities` prints), naming the node and the field that fails.
//! v1 accepts each output as a leaf view: a `SummaryTumblingWindowChain`
//! over a `Scan` of `TimeSeries { metric }`, with only label `Filter`s
//! between them, and reads it into a [`CollectorView`] in the planner's
//! terms: the summary family (a sketch, or an exact accumulator such as
//! `Sum`), its `Scan`, the tumbling width and where its states go. θ (an
//! out-of-range size is an error, never a default), an exact family the
//! capabilities exclude, and the label predicates on the way are checked,
//! not kept: ASAPPlanner's executor builds the states from the sub-DAG
//! itself ([`super::view_executor`]).

use std::collections::{BTreeMap, HashMap};
use std::path::Path;
use std::sync::Arc;

use asap_sketchlib::SketchAlgorithm;
use asap_types::ir::operator::arguments::Source;
use asap_types::ir::operator::{OperatorKind, Reduction};
use asap_types::ir::scalar::{ColumnRef, CompareOpKind, ScalarValue};
use asap_types::ir::schema::{DataType, FieldDataType, Schema};
use asap_types::ir::{ASAPOp, ExprSemantics, NonASAPOp, Operator, Predicate, ScalarExpr};
use asap_types::plan::materialized_view::InstallableDagError;
use asap_types::plan::physical_asap_dag::{
    PhysicalASAPDAG, PhysicalASAPDAGNode, PhysicalASAPNodeId,
};
use asap_types::summary_type::{
    parameter_list, ExactKind, SketchParams, SummaryFamily, SummaryInputExpr, SummaryUpdate,
};
use serde::Deserialize;

use super::capabilities::{
    collector_capabilities, variant_name, CollectorCapabilities, OperatorCapability,
};
use super::config::{SketchInput, SketchTypeSpec, SKETCH_TYPES};
use super::schema::VIEW_NAME_INFIX;
use crate::envelope::ViewIdentity;

/// The `INSTALLABLE_PLAN_WIRE_VERSION` of the ASAPPlanner revision whose
/// `asap-types` this crate pins (`Cargo.toml`); bump the two together. The
/// constant lives in the `asap-planner` crate, which the collector does not
/// build.
pub const PLANNER_WIRE_VERSION: u32 = 16;

/// `collector-views.json`: the collector sub-DAG of an installed plan, as the
/// control plane writes it.
#[derive(Debug, Clone, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct CollectorViewsFile {
    /// The planner wire version the file was written with; must be
    /// [`PLANNER_WIRE_VERSION`].
    pub planner_wire_version: u32,
    /// `PhysicalASAPDAG::plan_id()` of the installed plan (not of `dag`).
    pub plan_id: String,
    /// Per metric a `Scan` of the plan reads: whether the backend still
    /// reads its raw samples. `raw_forward` drops the metrics marked `false`.
    pub backend_reads_raw: BTreeMap<String, bool>,
    /// The collector's declared `window_close_delay_ms`, copied by the
    /// control plane for ASAPQuery-backend's idle close; the collector
    /// ignores it.
    #[serde(default)]
    pub window_close_delay_ms: Option<u64>,
    /// The collector views: the nodes whose states leave the collector.
    pub outputs: Vec<PhysicalASAPNodeId>,
    /// The collector sub-DAG; `roots = outputs`.
    pub dag: PhysicalASAPDAG,
}

/// One checked collector view, in the planner's terms: what a window state
/// of the collector must build, one state per series.
///
/// Example (q01): `source_metric: "data"`, `scan_node: 0`, `summary:
/// Sketch(DDSketch)`, `tumbling_window_width_ms: 5000`, `retention_ms:
/// 60000`, `output_metric_name: "data.asap_view.1"`.
#[derive(Debug, Clone, PartialEq)]
pub struct CollectorView {
    /// The identity stamped on each of its states.
    pub identity: Arc<ViewIdentity>,
    /// The `Scan`'s `TimeSeries` metric.
    pub source_metric: String,
    /// The `Scan` node below the chain.
    pub scan_node: PhysicalASAPNodeId,
    /// The name its states are emitted under: `<metric>.asap_view.<node_id>`.
    pub output_metric_name: String,
    /// The chain's summary family: a sketch, or an exact accumulator.
    pub summary: SummaryFamily,
    /// The chain's tumbling window width, positive.
    pub tumbling_window_width_ms: u64,
    /// The view node's `retention_ms`: how far back from the newest window
    /// the backend keeps the view's states, so how old a window a
    /// correction state may still be merged into.
    pub retention_ms: u64,
}

/// A loaded and checked `collector-views.json`.
#[derive(Debug, Clone)]
pub struct PlannerViews {
    /// One per output, in `outputs` order.
    pub views: Vec<CollectorView>,
    /// The file's collector sub-DAG, which the executor compiles.
    pub dag: PhysicalASAPDAG,
    /// The file's `backend_reads_raw`.
    pub backend_reads_raw: BTreeMap<String, bool>,
}

impl PlannerViews {
    /// Whether the raw forward drops `metric`'s samples: the file marks it
    /// `false`. A metric the plan does not read is forwarded.
    pub fn drops_raw(&self, metric: &str) -> bool {
        self.backend_reads_raw.get(metric) == Some(&false)
    }
}

/// Why `collector-views.json` cannot be loaded. Every variant is bad input:
/// the file, or a plan the collector cannot execute.
#[derive(Debug, thiserror::Error)]
pub enum PlannerViewsError {
    /// The file cannot be read.
    #[error("planner_views {path}: {source}")]
    Read {
        /// The configured path.
        path: String,
        /// The I/O error.
        source: std::io::Error,
    },
    /// The file is not a collector-views file of this planner's serde.
    #[error("planner_views: {0}")]
    Parse(#[from] serde_json::Error),
    /// The file was written by a planner of another wire version.
    #[error("planner_views: planner_wire_version {found}, but this collector reads {expected}")]
    WireVersion {
        /// The file's version.
        found: u32,
        /// [`PLANNER_WIRE_VERSION`].
        expected: u32,
    },
    /// The sub-DAG is not a valid installable DAG.
    #[error("planner_views: {0}")]
    InvalidDag(#[from] InstallableDagError),
    /// An output is not a materialized view of the sub-DAG.
    #[error("planner_views: output {node} is not a materialized view of the sub-DAG")]
    OutputNotAView {
        /// The output's node id.
        node: PhysicalASAPNodeId,
    },
    /// A node, or one of its arguments, is outside the collector's
    /// capabilities.
    #[error("planner_views: node {node}: {field}: {reason}")]
    NotExecutable {
        /// The node's id.
        node: PhysicalASAPNodeId,
        /// The failing field of the node, e.g. `parameters.alpha`.
        field: String,
        /// Why it fails.
        reason: String,
    },
}

fn not_executable(
    node: PhysicalASAPNodeId,
    field: impl Into<String>,
    reason: impl Into<String>,
) -> PlannerViewsError {
    PlannerViewsError::NotExecutable {
        node,
        field: field.into(),
        reason: reason.into(),
    }
}

/// Reads and checks the file at `path` ([`parse`]).
pub fn load(path: &Path) -> Result<PlannerViews, PlannerViewsError> {
    let text = std::fs::read_to_string(path).map_err(|source| PlannerViewsError::Read {
        path: path.display().to_string(),
        source,
    })?;
    parse(&text)
}

/// Parses `collector-views.json` and reads each output into a
/// [`CollectorView`], refusing what the collector cannot execute.
pub fn parse(text: &str) -> Result<PlannerViews, PlannerViewsError> {
    // The version first: a file of another version may not parse as this one.
    #[derive(Deserialize)]
    struct Version {
        planner_wire_version: u32,
    }
    let Version {
        planner_wire_version,
    } = serde_json::from_str(text)?;
    if planner_wire_version != PLANNER_WIRE_VERSION {
        return Err(PlannerViewsError::WireVersion {
            found: planner_wire_version,
            expected: PLANNER_WIRE_VERSION,
        });
    }
    let file: CollectorViewsFile = serde_json::from_str(text)?;
    // Validates the DAG; each view's key depends only on its node.
    let materialized = file.dag.materialized_views()?;
    let nodes: HashMap<PhysicalASAPNodeId, &PhysicalASAPDAGNode> =
        file.dag.nodes.iter().map(|node| (node.id, node)).collect();
    let capabilities = collector_capabilities();
    let views = file
        .outputs
        .iter()
        .map(|&output| {
            let view = materialized
                .iter()
                .find(|view| view.node_id == output)
                .ok_or(PlannerViewsError::OutputNotAView { node: output })?;
            let identity = ViewIdentity {
                plan_id: file.plan_id.clone(),
                node_id: output as u64,
                view_state_key: serde_json::to_string(view.view_state_key())?,
            };
            leaf_view(
                &nodes,
                nodes[&output],
                &capabilities,
                identity,
                view.retention_ms(),
            )
        })
        .collect::<Result<_, _>>()?;
    Ok(PlannerViews {
        views,
        dag: file.dag,
        backend_reads_raw: file.backend_reads_raw,
    })
}

/// Reads output `chain` into a [`CollectorView`]: the chain, then down its
/// input through label `Filter`s to the `Scan`.
fn leaf_view(
    nodes: &HashMap<PhysicalASAPNodeId, &PhysicalASAPDAGNode>,
    chain: &PhysicalASAPDAGNode,
    capabilities: &CollectorCapabilities,
    identity: ViewIdentity,
    retention_ms: u64,
) -> Result<CollectorView, PlannerViewsError> {
    let id = chain.id;
    let operator = operator_capability(chain, capabilities)?;
    let Operator::ASAP(ASAPOp::SummaryTumblingWindowChain {
        child,
        summary_type,
        input,
        reduction,
        filter,
        tumbling_window_width_ms,
    }) = &chain.payload
    else {
        return Err(not_executable(
            id,
            "payload",
            format!(
                "a collector view is a SummaryTumblingWindowChain, not {:?}",
                OperatorKind::of(&chain.payload)
            ),
        ));
    };
    if !operator
        .reductions
        .contains(&variant_name::<Reduction>(reduction))
    {
        return Err(not_executable(
            id,
            "reduction",
            format!("{reduction:?} is not in the collector's capabilities"),
        ));
    }
    if *tumbling_window_width_ms == 0 {
        return Err(not_executable(
            id,
            "tumbling_window_width_ms",
            "must be positive",
        ));
    }
    let summary = match summary_type {
        FieldDataType::ExactAggregate(kind, _) => {
            exact(chain, *kind, input, capabilities)?;
            SummaryFamily::Exact(*kind)
        }
        _ => SummaryFamily::Sketch(sketch(chain, summary_type, input, capabilities)?),
    };

    if let Some(filter) = filter {
        check_label_predicates(
            id,
            "filter",
            filter,
            &nodes[child].output_schema,
            capabilities,
        )?;
    }
    let mut node = nodes[child];
    let (scan_node, metric) = loop {
        let operator = operator_capability(node, capabilities)?;
        match &node.payload {
            Operator::NonASAP(NonASAPOp::Filter { pred, child }) => {
                let input_schema = &nodes[child].output_schema;
                check_label_predicates(node.id, "pred", pred, input_schema, capabilities)?;
                node = nodes[child];
            }
            Operator::NonASAP(NonASAPOp::Scan {
                source,
                predicates,
                schema,
            }) => {
                if !operator.sources.contains(&variant_name(source)) {
                    return Err(not_executable(
                        node.id,
                        "source",
                        format!(
                            "{} is not in the collector's capabilities",
                            variant_name(source)
                        ),
                    ));
                }
                let Source::TimeSeries { metric } = source else {
                    return Err(not_executable(
                        node.id,
                        "source",
                        "a collector view reads a TimeSeries source",
                    ));
                };
                for pred in predicates {
                    check_label_predicates(node.id, "predicates", pred, schema, capabilities)?;
                }
                break (node.id, metric.clone());
            }
            other => {
                return Err(not_executable(
                    node.id,
                    "payload",
                    format!(
                        "a collector view reads a Scan through label Filters only, not {:?}",
                        OperatorKind::of(other)
                    ),
                ))
            }
        }
    };
    Ok(CollectorView {
        identity: Arc::new(identity),
        output_metric_name: format!("{metric}{VIEW_NAME_INFIX}{id}"),
        source_metric: metric,
        scan_node,
        summary,
        tumbling_window_width_ms: *tumbling_window_width_ms,
        retention_ms,
    })
}

/// `node`'s operator entry in the capabilities.
fn operator_capability<'c>(
    node: &PhysicalASAPDAGNode,
    capabilities: &'c CollectorCapabilities,
) -> Result<&'c OperatorCapability, PlannerViewsError> {
    let kind = OperatorKind::of(&node.payload);
    capabilities
        .operators
        .iter()
        .find(|operator| operator.kind == kind)
        .ok_or_else(|| {
            not_executable(
                node.id,
                "payload",
                format!("{kind:?} is not in the collector's capabilities"),
            )
        })
}

/// The chain's sketch, from its summary type, with its input and θ checked
/// against the capabilities' `supported_summaries` entry.
fn sketch(
    chain: &PhysicalASAPDAGNode,
    summary_type: &FieldDataType,
    input: &SummaryUpdate,
    capabilities: &CollectorCapabilities,
) -> Result<SketchAlgorithm, PlannerViewsError> {
    let id = chain.id;
    let FieldDataType::Sketch(algorithm) = summary_type else {
        return Err(not_executable(
            id,
            "summary_type",
            format!("{summary_type:?} is not a sketch the collector builds"),
        ));
    };
    let entry = capabilities
        .executor
        .supported_summaries
        .iter()
        .find(|entry| entry.summary.summary_type == *algorithm)
        .ok_or_else(|| {
            not_executable(
                id,
                "summary_type",
                format!("{algorithm:?} is not in the collector's capabilities"),
            )
        })?;
    match entry.input {
        SketchInput::Value => {
            let sample_value = SummaryUpdate {
                item: None,
                weight: SummaryInputExpr::Column(ColumnRef::SampleValue),
            };
            if *input != sample_value {
                return Err(not_executable(
                    id,
                    "input",
                    format!("{algorithm:?} reads the sample value, not {input:?}"),
                ));
            }
        }
        // A per-series chain keyed by one of the series' own labels: the
        // collector builds no such view in v1 (it encodes DDSketch and KLL
        // states only).
        SketchInput::Label => {
            return Err(not_executable(
                id,
                "input",
                format!("a per-series {algorithm:?} chain over a label item is not built yet"),
            ))
        }
    }

    let Some(parameters) = &chain.parameters else {
        return Err(not_executable(id, "parameters", "a sketch view needs θ"));
    };
    if sketch_type_spec_of(parameters).map(|spec| spec.algorithm) != Some(*algorithm) {
        return Err(not_executable(
            id,
            "parameters",
            format!("{parameters:?} does not size {algorithm:?}"),
        ));
    }
    // θ's fields by name, e.g. {"alpha": 0.05}.
    let serde_json::Value::Object(variant) = serde_json::to_value(parameters)? else {
        unreachable!("θ serializes as an object");
    };
    let fields = variant
        .into_values()
        .next()
        .and_then(|fields| fields.as_object().cloned())
        .unwrap_or_default();
    for (name, value) in &fields {
        let field = format!("parameters.{name}");
        let parameter = entry
            .parameters
            .iter()
            .find(|p| p.name == name)
            .ok_or_else(|| not_executable(id, &field, "not a size the collector sets"))?;
        let value = value
            .as_f64()
            .ok_or_else(|| not_executable(id, &field, format!("{value} is not a number")))?;
        if !parameter.range.contains(value) {
            return Err(not_executable(
                id,
                &field,
                format!(
                    "{value} is outside the collector's range {}",
                    serde_json::to_string(&parameter.range)?
                ),
            ));
        }
    }
    if let Some(missing) = entry
        .parameters
        .iter()
        .find(|p| !fields.contains_key(p.name))
    {
        return Err(not_executable(
            id,
            format!("parameters.{}", missing.name),
            "missing",
        ));
    }
    Ok(*algorithm)
}

/// Checks an exact accumulator chain of `kind`: it folds each sample's value,
/// has no θ, and no exclusion the capabilities' `executor` expands into (in
/// the planner's reading, every exact family is supported unless one rules
/// it out) matches it.
fn exact(
    chain: &PhysicalASAPDAGNode,
    kind: ExactKind,
    input: &SummaryUpdate,
    capabilities: &CollectorCapabilities,
) -> Result<(), PlannerViewsError> {
    let id = chain.id;
    let sample_value = SummaryUpdate {
        item: None,
        weight: SummaryInputExpr::Column(ColumnRef::SampleValue),
    };
    if *input != sample_value {
        return Err(not_executable(
            id,
            "input",
            format!("an exact {kind:?} reads the sample value, not {input:?}"),
        ));
    }
    if let Some(parameters) = &chain.parameters {
        return Err(not_executable(
            id,
            "parameters",
            format!("an exact {kind:?} has no θ, not {parameters:?}"),
        ));
    }
    if let Some(source) = capabilities.exclusion_of(chain) {
        return Err(not_executable(
            id,
            "summary_type",
            format!("an exact {kind:?} is excluded by the collector's {source}"),
        ));
    }
    Ok(())
}

/// The `SKETCH_TYPES` row θ `parameters` size: the one whose algorithm's
/// planner parameter list (`parameter_list`) holds θ's variant, e.g.
/// `DDSketch { alpha }` for DDSketch, `Cms { width, depth }` for Count-Min.
pub(crate) fn sketch_type_spec_of(parameters: &SketchParams) -> Option<&'static SketchTypeSpec> {
    let variant = variant_name(parameters);
    SKETCH_TYPES.iter().find(|spec| {
        parameter_list(spec.algorithm)
            .first()
            .is_some_and(|listed| variant_name(listed) == variant)
    })
}

/// Checks that `pred` (field `field` of node `node`, over `schema`) is a
/// conjunction of `label <op> "literal"` with `op` in the capabilities'
/// `predicate_ops`.
fn check_label_predicates(
    node: PhysicalASAPNodeId,
    field: &str,
    pred: &Predicate<PhysicalASAPNodeId>,
    schema: &Schema,
    capabilities: &CollectorCapabilities,
) -> Result<(), PlannerViewsError> {
    let unsupported = |what: String| not_executable(node, field, what);
    let mut pending = vec![&pred.0];
    while let Some(expr) = pending.pop() {
        match expr {
            ScalarExpr::BoolAnd(terms) => pending.extend(terms.iter().rev()),
            ScalarExpr::Compare {
                left,
                op,
                right,
                semantics,
            } => {
                // SQL's `l != 'v'` excludes rows without `l` (NULL); PromQL's
                // `!=` keeps them. The collector's label columns read a
                // missing label as "", never NULL, so only PromQL's is built.
                if *op == CompareOpKind::Ne && *semantics != ExprSemantics::Promql {
                    return Err(unsupported(format!(
                        "{op:?} with {semantics:?} semantics is not supported"
                    )));
                }
                let (ScalarExpr::Column(column), ScalarExpr::Literal(ScalarValue::Utf8(value))) =
                    (left.as_ref(), right.as_ref())
                else {
                    return Err(unsupported(format!(
                        "only a label compared with a string literal is supported, not {expr:?}"
                    )));
                };
                if !capabilities.predicate_ops.contains(op) {
                    return Err(unsupported(format!(
                        "{op:?} is not in the collector's predicate_ops"
                    )));
                }
                let label = schema
                    .fields
                    .get(*column)
                    .filter(|f| f.dtype == FieldDataType::Plain(DataType::Utf8))
                    .ok_or_else(|| unsupported(format!("column {column} is not a label")))?;
                // PromQL's `l=""` also matches series without `l`; the
                // collector's label columns read a missing label as "", so
                // the executor would match them too, but v1 has no test of
                // it and keeps refusing it.
                if value.is_empty() {
                    return Err(unsupported(format!(
                        "a matcher on {:?} with an empty value is not supported",
                        label.name
                    )));
                }
            }
            other => {
                return Err(unsupported(format!(
                    "only conjunctions of label matchers are supported, not {other:?}"
                )))
            }
        }
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;

    const Q01: &str = include_str!("../../tests/fixtures/collector-views/q01/collector-views.json");
    const Q01_LABELS: &str = include_str!(
        "../../tests/fixtures/collector-views/q01-label-matchers/collector-views.json"
    );

    /// The installed plan the fixture's sub-DAG was cut from (the planner's
    /// `InstallablePlan` file).
    #[derive(Deserialize)]
    struct InstalledPlan {
        dag: PhysicalASAPDAG,
    }

    /// `edit` applied to the q01 file's JSON.
    fn q01_with(edit: impl FnOnce(&mut serde_json::Value)) -> String {
        let mut file: serde_json::Value = serde_json::from_str(Q01).unwrap();
        edit(&mut file);
        file.to_string()
    }

    fn chain(file: &mut serde_json::Value) -> &mut serde_json::Value {
        &mut file["dag"]["nodes"][1]
    }

    fn refused_field(text: &str) -> (PhysicalASAPNodeId, String) {
        match parse(text) {
            Err(PlannerViewsError::NotExecutable { node, field, .. }) => (node, field),
            other => panic!("expected NotExecutable, got {other:?}"),
        }
    }

    /// The q01 fixture's view: DDSketch α 0.05 per series in 5 s windows over
    /// `data`, named and keyed as the installed plan's node 1.
    #[test]
    fn q01_loads_one_ddsketch_view_with_the_installed_plans_identity() {
        let installed: InstalledPlan = serde_json::from_str(include_str!(
            "../../tests/fixtures/collector-views/q01/installed-plan.json"
        ))
        .unwrap();
        let loaded = parse(Q01).expect("q01 loads");
        let [view] = loaded.views.as_slice() else {
            panic!("one view");
        };
        assert_eq!(view.identity.plan_id, installed.dag.plan_id());
        assert_eq!(view.identity.node_id, 1);
        let installed_view = installed
            .dag
            .materialized_views()
            .unwrap()
            .into_iter()
            .find(|v| v.node_id == 1)
            .unwrap();
        assert_eq!(
            view.identity.view_state_key,
            serde_json::to_string(installed_view.view_state_key()).unwrap()
        );
        assert!(view
            .identity
            .view_state_key
            .ends_with(r#""window":{"tumbling":{"width_ms":5000}},"logical_properties":{"parameters":{"DDSketch":{"alpha":0.05}}}}"#));
        assert_eq!(view.source_metric, "data");
        assert_eq!(view.scan_node, 0);
        assert_eq!(view.output_metric_name, "data.asap_view.1");
        assert_eq!(
            view.summary,
            SummaryFamily::Sketch(SketchAlgorithm::DDSketch)
        );
        assert_eq!(view.tumbling_window_width_ms, 5000);
        assert_eq!(view.retention_ms, 60_000);
        assert!(loaded.drops_raw("data"));
        assert!(!loaded.drops_raw("not_in_the_plan"));
    }

    /// `data{region="r0", service!="s1"}`: the `Scan`'s predicates are
    /// label matchers the collector accepts (the executor applies them).
    #[test]
    fn scan_label_matchers_are_accepted() {
        assert_eq!(parse(Q01_LABELS).expect("loads").views.len(), 1);
    }

    #[test]
    fn another_wire_version_is_refused() {
        let text = q01_with(|f| f["planner_wire_version"] = 15.into());
        assert!(matches!(
            parse(&text),
            Err(PlannerViewsError::WireVersion {
                found: 15,
                expected: PLANNER_WIRE_VERSION
            })
        ));
    }

    /// A sketch outside the capabilities' `supported_summaries` (KMV).
    #[test]
    fn an_unsupported_sketch_is_refused_naming_node_and_field() {
        let text = q01_with(|f| {
            let chain = chain(f);
            chain["payload"]["ASAP"]["SummaryTumblingWindowChain"]["summary_type"] =
                serde_json::json!({"Sketch": "KMV"});
            chain["parameters"] = serde_json::json!({"Kmv": {"k": 1024}});
        });
        assert_eq!(refused_field(&text), (1, "summary_type".into()));
    }

    /// α = 1.5 is outside DDSketch's `(0, 1)`: refused, not defaulted.
    #[test]
    fn an_out_of_range_parameter_is_refused() {
        let text = q01_with(|f| {
            chain(f)["parameters"] = serde_json::json!({"DDSketch": {"alpha": 1.5}});
        });
        let Err(PlannerViewsError::NotExecutable {
            node,
            field,
            reason,
        }) = parse(&text)
        else {
            panic!("refused");
        };
        assert_eq!((node, field.as_str()), (1, "parameters.alpha"));
        assert!(reason.contains("1.5"), "{reason}");
    }

    /// θ of another sketch than the chain's.
    #[test]
    fn parameters_of_another_sketch_are_refused() {
        let text = q01_with(|f| chain(f)["parameters"] = serde_json::json!({"Kll": {"k": 200}}));
        assert_eq!(refused_field(&text), (1, "parameters".into()));
    }

    /// A regular-expression-like or non-label predicate: only `=` / `!=` on a
    /// label with a non-empty string.
    #[test]
    fn an_empty_matcher_value_is_refused() {
        let mut file: serde_json::Value = serde_json::from_str(Q01_LABELS).unwrap();
        file["dag"]["nodes"][0]["payload"]["NonASAP"]["Scan"]["predicates"][0]["Compare"]
            ["right"] = serde_json::json!({"Literal": {"Utf8": ""}});
        assert_eq!(refused_field(&file.to_string()), (0, "predicates".into()));
    }

    #[test]
    fn an_output_that_is_not_a_view_is_refused() {
        let text = q01_with(|f| f["outputs"] = serde_json::json!([0]));
        assert!(matches!(
            parse(&text),
            Err(PlannerViewsError::OutputNotAView { node: 0 })
        ));
    }

    #[test]
    fn an_invalid_sub_dag_is_refused() {
        let text = q01_with(|f| f["dag"]["roots"] = serde_json::json!([7]));
        assert!(matches!(
            parse(&text),
            Err(PlannerViewsError::InvalidDag(_))
        ));
    }

    /// ASAPQuery-backend writes no `commit_grace_ms` (it commits a window
    /// when its states arrive): such a file loads.
    #[test]
    fn a_file_without_commit_grace_loads() {
        let text = q01_with(|f| {
            f.as_object_mut().unwrap().remove("commit_grace_ms");
        });
        assert_eq!(parse(&text).expect("loads").views.len(), 1);
    }

    /// ASAPQuery-backend's control plane copies the collector's
    /// `window_close_delay_ms` into the file: it loads, and is ignored.
    #[test]
    fn a_file_with_the_window_close_delay_loads() {
        let text = q01_with(|f| f["window_close_delay_ms"] = 6000.into());
        assert_eq!(parse(&text).expect("loads").views.len(), 1);
    }

    #[test]
    fn unknown_fields_are_refused() {
        let text = q01_with(|f| f["extra"] = 1.into());
        assert!(matches!(parse(&text), Err(PlannerViewsError::Parse(_))));
    }

    const EXACT: &str =
        include_str!("../../tests/fixtures/collector-views/exact/collector-views.json");

    /// `EXACT` with `edit` applied to its `Sum` chain node.
    fn exact_sum_with(edit: impl FnOnce(&mut serde_json::Value)) -> (String, PhysicalASAPNodeId) {
        let mut file: serde_json::Value = serde_json::from_str(EXACT).unwrap();
        let node = file["dag"]["nodes"]
            .as_array_mut()
            .unwrap()
            .iter_mut()
            .find(|n| {
                n["payload"]["ASAP"]["SummaryTumblingWindowChain"]["summary_type"]
                    == serde_json::json!({"ExactAggregate": ["Sum", "Sum"]})
            })
            .unwrap();
        let id = node["id"].as_u64().unwrap() as PhysicalASAPNodeId;
        edit(node);
        (file.to_string(), id)
    }

    /// The control plane's cut of `sum`, `count`, `avg`, `min` and
    /// `max_over_time(data[1m])`: four exact views, `Sum`, `Count`, `Min`
    /// and `Max` per series in 5 s windows, with no θ; `data` is not read
    /// raw.
    #[test]
    fn exact_views_load() {
        let loaded = parse(EXACT).expect("loads");
        let mut families: Vec<SummaryFamily> = loaded.views.iter().map(|v| v.summary).collect();
        families.sort_by_key(|f| format!("{f:?}"));
        assert_eq!(
            families,
            [
                ExactKind::Count,
                ExactKind::Max,
                ExactKind::Min,
                ExactKind::Sum
            ]
            .map(SummaryFamily::Exact)
        );
        for view in &loaded.views {
            assert_eq!(view.source_metric, "data");
            assert_eq!(view.tumbling_window_width_ms, 5_000);
        }
        assert!(loaded.drops_raw("data"));
    }

    /// An exact chain the capabilities exclude (a `Counter`, ruled out by
    /// `counter_semantics`) is refused at `summary_type`.
    #[test]
    fn an_excluded_exact_family_is_refused() {
        let (text, id) = exact_sum_with(|node| {
            node["payload"]["ASAP"]["SummaryTumblingWindowChain"]["summary_type"] =
                serde_json::json!({"ExactAggregate": ["Counter", "Counter"]});
            node["output_schema"]["fields"][1]["dtype"] =
                serde_json::json!({"ExactAggregate": ["Counter", "Counter"]});
        });
        assert_eq!(refused_field(&text), (id, "summary_type".into()));
    }

    /// An exact chain over anything but the sample value, or with θ, is
    /// refused.
    #[test]
    fn an_exact_chain_needs_the_sample_value_and_no_theta() {
        let (text, id) = exact_sum_with(|node| {
            node["payload"]["ASAP"]["SummaryTumblingWindowChain"]["input"]["weight"] =
                serde_json::json!({"Constant": 1.0});
        });
        assert_eq!(refused_field(&text), (id, "input".into()));
        let (text, id) = exact_sum_with(|node| {
            node["parameters"] = serde_json::json!({"DDSketch": {"alpha": 0.05}});
        });
        assert_eq!(refused_field(&text), (id, "parameters".into()));
    }
}
