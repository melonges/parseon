use chrono::{DateTime, Utc};
use serde::{Deserialize, Serialize};
use utoipa::ToSchema;

use parseon_core::abi::AbiParam;
use parseon_core::filter::{FilterExpression, FilterPreview, FilterSample};
use parseon_core::status::{ChainStatusSnapshot, WorkerState};
use parseon_core::views::{ChainView, MonitorResultView, MonitorView};
use parseon_core::{Address, B256, Selector, TxHash, Url};

#[derive(Deserialize, ToSchema)]
#[serde(deny_unknown_fields)]
pub(crate) struct CreateChain {
    #[schema(write_only)]
    pub rpc_url: Url,
    #[serde(default = "default_enabled")]
    pub enabled: bool,
}

#[derive(Deserialize, ToSchema)]
#[serde(deny_unknown_fields)]
pub(crate) struct UpdateChain {
    #[schema(write_only)]
    pub rpc_url: Option<Url>,
    pub enabled: Option<bool>,
}

#[derive(Debug, Serialize, ToSchema)]
pub(crate) struct ChainAnchorRow {
    #[schema(value_type = String, pattern = "^0x[0-9a-fA-F]{64}$")]
    pub genesis_hash: B256,
    pub checkpoint_number: u64,
    #[schema(value_type = String, pattern = "^0x[0-9a-fA-F]{64}$")]
    pub checkpoint_hash: B256,
}

#[derive(Debug, Serialize, ToSchema)]
pub(crate) struct ChainConflictRow {
    pub number: u64,
    #[schema(value_type = String, pattern = "^0x[0-9a-fA-F]{64}$")]
    pub expected: B256,
    #[schema(value_type = String, pattern = "^0x[0-9a-fA-F]{64}$")]
    pub observed: B256,
}

#[derive(Debug, Serialize, ToSchema)]
pub(crate) struct ChainRow {
    pub last_conflict: Option<ChainConflictRow>,
    pub anchor: Option<ChainAnchorRow>,
    pub chain_id: u64,
    pub enabled: bool,
    pub created_at: DateTime<Utc>,
    pub updated_at: DateTime<Utc>,
}

impl From<ChainView> for ChainRow {
    fn from(record: ChainView) -> Self {
        Self {
            last_conflict: record.last_conflict.map(|conflict| ChainConflictRow {
                number: conflict.number,
                expected: conflict.expected,
                observed: conflict.observed,
            }),
            anchor: record.anchor.map(|anchor| ChainAnchorRow {
                genesis_hash: anchor.genesis_hash,
                checkpoint_number: anchor.checkpoint_number,
                checkpoint_hash: anchor.checkpoint_hash,
            }),
            chain_id: record.chain_id,
            enabled: record.enabled,
            created_at: record.created_at,
            updated_at: record.updated_at,
        }
    }
}

#[derive(Debug, Deserialize, ToSchema)]
#[serde(untagged, try_from = "Box<serde_json::value::RawValue>")]
pub(crate) enum CreateMonitor {
    Abi(AbiMonitor),
    AddressActivity(AddressMonitor),
}

#[derive(Debug, Deserialize, ToSchema)]
#[serde(deny_unknown_fields)]
pub(crate) struct AddressMonitor {
    pub kind: AddressMonitorKind,
    pub chain_id: u64,
    #[schema(value_type = String, pattern = "^0x[0-9a-fA-F]{40}$")]
    pub address: Address,
    pub start_block: Option<u64>,
    pub end_block: Option<u64>,
    #[schema(value_type = Option<Object>)]
    pub filter: Option<FilterExpression>,
}

#[derive(Debug, Deserialize, ToSchema)]
#[serde(rename_all = "snake_case")]
pub(crate) enum AddressMonitorKind {
    AddressActivity,
}

#[derive(Debug, Deserialize, ToSchema)]
#[serde(deny_unknown_fields)]
pub(crate) struct AbiMonitor {
    #[schema(schema_with = activation_schema)]
    pub activation: Option<parseon_core::monitor::Activation>,
    #[serde(default)]
    #[schema(value_type = String, default = "strict")]
    pub decode_policy: parseon_core::monitor::DecodePolicy,
    pub chain_id: u64,
    #[schema(value_type = String, pattern = "^0x[0-9a-fA-F]{40}$")]
    pub address: Address,
    #[serde(deserialize_with = "signature_input")]
    #[schema(schema_with = signature_schema)]
    pub signature: String,
    #[schema(schema_with = start_block_schema)]
    pub start_block: Option<u64>,
    #[serde(default)]
    pub end_block: Option<u64>,
    #[serde(default)]
    #[schema(value_type = Option<Object>)]
    pub filter: Option<FilterExpression>,
}

impl TryFrom<Box<serde_json::value::RawValue>> for CreateMonitor {
    type Error = serde_json::Error;

    fn try_from(raw: Box<serde_json::value::RawValue>) -> Result<Self, Self::Error> {
        #[derive(Deserialize)]
        struct Discriminator {
            kind: Option<AddressMonitorKind>,
        }
        let discriminator: Discriminator = serde_json::from_str(raw.get())?;
        if discriminator.kind.is_some() {
            serde_json::from_str(raw.get()).map(Self::AddressActivity)
        } else {
            serde_json::from_str(raw.get()).map(Self::Abi)
        }
    }
}

impl From<CreateMonitor> for parseon_core::commands::CreateMonitor {
    fn from(body: CreateMonitor) -> Self {
        let body = match body {
            CreateMonitor::Abi(abi) => abi,
            CreateMonitor::AddressActivity(AddressMonitor {
                kind: AddressMonitorKind::AddressActivity,
                chain_id,
                address,
                start_block,
                end_block,
                filter,
            }) => {
                return Self {
                    activation: None,
                    decode_policy: parseon_core::monitor::DecodePolicy::Strict,
                    chain_id,
                    address,
                    signature: None,
                    start_block,
                    end_block,
                    filter,
                };
            }
        };
        Self {
            activation: body.activation,
            decode_policy: body.decode_policy,
            chain_id: body.chain_id,
            address: body.address,
            signature: Some(body.signature),
            start_block: body.start_block,
            end_block: body.end_block,
            filter: body.filter,
        }
    }
}

#[derive(Debug, Deserialize, ToSchema)]
#[serde(deny_unknown_fields)]
pub(crate) struct Manifest {
    pub version: u16,
    pub name: String,
    pub monitor: CreateMonitor,
}

#[derive(Debug, Serialize, ToSchema)]
pub(crate) struct ManifestPlan {
    #[schema(schema_with = history_probe_schema)]
    pub history_probe: parseon_core::views::HistoryProbe,
    pub name: String,
    pub action: &'static str,
    pub source: &'static str,
    pub target_hash: Option<String>,
    #[schema(value_type = Option<String>)]
    pub abi_hash: Option<B256>,
    pub existing_monitor_id: Option<u64>,
    pub start_block: u64,
    pub finalized_head: u64,
    pub scan_through: Option<u64>,
    pub estimated_heights: u64,
}

impl From<parseon_core::views::ManifestPlan> for ManifestPlan {
    fn from(plan: parseon_core::views::ManifestPlan) -> Self {
        Self {
            name: plan.name,
            history_probe: plan.history_probe,
            action: plan.action,
            source: plan.source,
            target_hash: plan.target_hash,
            abi_hash: plan.abi_hash,
            existing_monitor_id: plan.existing_monitor_id,
            start_block: plan.start_block,
            finalized_head: plan.finalized_head,
            scan_through: plan.scan_through,
            estimated_heights: plan.estimated_heights,
        }
    }
}

#[derive(Debug, Deserialize, ToSchema)]
#[serde(deny_unknown_fields)]
pub(crate) struct UpdateMonitor {
    #[schema(schema_with = enabled_schema)]
    pub enabled: bool,
}

fn activation_schema() -> utoipa::openapi::ObjectBuilder {
    use utoipa::openapi::ObjectBuilder;
    let position = || {
        ObjectBuilder::new()
            .property("block_number", utoipa::schema!(u64))
            .required("block_number")
            .property("transaction_index", utoipa::schema!(u64))
            .required("transaction_index")
            .property("log_index", utoipa::schema!(Option<u64>))
    };
    ObjectBuilder::new()
        .property("from", position())
        .property("until", position())
        .description(Some("Immutable ABI activation from the inclusive start position to the exclusive end position. Omit log_index for a transaction boundary."))
}

fn history_probe_schema() -> utoipa::openapi::ObjectBuilder {
    utoipa::openapi::ObjectBuilder::new()
        .property("status", utoipa::schema!(String)).required("status")
        .property("block_number", utoipa::schema!(Option<u64>))
        .property("block_hash", utoipa::schema!(Option<String>))
        .property("dataset", utoipa::schema!(Option<String>))
        .property("source", utoipa::schema!(Option<String>))
        .property("checked", utoipa::schema!(Option<String>))
        .description(Some("Read-only first pending finalized height sample. Coverage of the rest of the interval remains unverified."))
}

fn signature_input<'de, D: serde::Deserializer<'de>>(deserializer: D) -> Result<String, D::Error> {
    use serde::de::Error;
    use serde_json::value::RawValue;

    #[derive(Deserialize)]
    struct Selection<'a> {
        #[serde(borrow)]
        abi: Option<Vec<&'a RawValue>>,
        item: Option<String>,
    }
    let raw = Box::<RawValue>::deserialize(deserializer)?;
    let text = raw.get();
    if text.starts_with('"') {
        return serde_json::from_str(text).map_err(D::Error::custom);
    }
    if text.starts_with('{') {
        let selection: Selection<'_> = serde_json::from_str(text).map_err(D::Error::custom)?;
        if let Some(items) = selection.abi {
            let item = selection
                .item
                .ok_or_else(|| D::Error::custom("provide item with the ABI array"))?;
            let mut selected = None;
            for entry in items {
                if parseon_core::abi::canonical_abi_item(entry.get())
                    .map_err(D::Error::custom)?
                    .as_ref()
                    == Some(&item)
                {
                    if selected.is_some() {
                        return Err(D::Error::custom("ambiguous ABI item"));
                    }
                    selected = Some(entry.get());
                }
            }
            return selected
                .map(str::to_owned)
                .ok_or_else(|| D::Error::custom("ABI item not found"));
        }
    }
    Ok(text.to_owned())
}

fn signature_schema() -> utoipa::openapi::OneOfBuilder {
    utoipa::openapi::OneOfBuilder::new()
        .item(utoipa::schema!(String))
        .item(utoipa::openapi::ObjectBuilder::new())
        .item(utoipa::openapi::ArrayBuilder::new().items(utoipa::openapi::ObjectBuilder::new()))
        .description(Some("Human-readable signature, JSON ABI fragment, or an object containing a full abi array and a canonical item such as event Transfer(address,address,uint256)."))
}

fn optional_signature_input<'de, D: serde::Deserializer<'de>>(
    deserializer: D,
) -> Result<Option<String>, D::Error> {
    #[derive(Deserialize)]
    struct Signature(#[serde(deserialize_with = "signature_input")] String);
    Option::<Signature>::deserialize(deserializer).map(|signature| signature.map(|value| value.0))
}

fn start_block_schema() -> utoipa::openapi::ObjectBuilder {
    utoipa::schema!(Option<u64>).description(Some("First block to index. Omit both block fields to start at the current finalized head and\ncontinue indexing new finalized blocks as they arrive."))
}

fn enabled_schema() -> utoipa::openapi::ObjectBuilder {
    utoipa::schema!(bool)
        .description(Some("`false` pauses indexing; `true` resumes from the current cursor."))
}

#[derive(Debug, Serialize, ToSchema)]
pub(crate) struct CoverageRow {
    pub filter_rejections_tracked: bool,
    pub from_block: u64,
    pub through_block: u64,
    #[schema(value_type = String)]
    pub block_hash: B256,
    #[schema(value_type = String)]
    pub parent_hash: B256,
    pub generation: i64,
    #[schema(value_type = String)]
    pub commit_id: B256,
}

impl From<parseon_core::ports::storage::CoverageSpan> for CoverageRow {
    fn from(span: parseon_core::ports::storage::CoverageSpan) -> Self {
        Self {
            filter_rejections_tracked: span.filter_rejections_tracked,
            from_block: span.from_block,
            through_block: span.through_block,
            block_hash: span.block_hash,
            parent_hash: span.parent_hash,
            generation: span.generation,
            commit_id: span.commit_id,
        }
    }
}

#[derive(Debug, Serialize, ToSchema)]
pub(crate) struct AbiParamSchema {
    pub name: String,
    pub sol_type: String,
    pub indexed: bool,
}

impl From<AbiParam> for AbiParamSchema {
    fn from(param: AbiParam) -> Self {
        let sol_type = param.sol_type();
        Self { name: param.name, sol_type, indexed: param.indexed }
    }
}

#[derive(Debug, Serialize, ToSchema)]
pub(crate) struct MonitorRow {
    #[schema(schema_with = activation_schema)]
    pub activation: Option<parseon_core::monitor::Activation>,
    pub abi_fragment: Option<String>,
    #[schema(value_type = Option<String>)]
    pub abi_hash: Option<B256>,
    pub manifest_name: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    #[schema(value_type = Option<String>)]
    pub decode_policy: Option<parseon_core::monitor::DecodePolicy>,
    pub id: u64,
    pub chain_id: u64,
    #[schema(value_type = String, pattern = "^0x[0-9a-f]{40}$")]
    pub address: Address,
    pub kind: String,
    #[serde(skip_serializing_if = "Option::is_none")]
    #[schema(value_type = Option<String>, pattern = "^0x[0-9a-f]{8}$")]
    pub selector: Option<Selector>,
    #[serde(skip_serializing_if = "Option::is_none")]
    #[schema(value_type = Option<String>, pattern = "^0x[0-9a-f]{64}$")]
    pub topic0: Option<B256>,
    pub param_schema: Vec<AbiParamSchema>,
    pub start_block: u64,
    pub end_block: Option<u64>,
    pub generation: i64,
    #[schema(value_type = Option<String>)]
    pub cursor_hash: Option<B256>,
    pub cursor: Option<u64>,
    pub completed: bool,
    pub enabled: bool,
    #[schema(value_type = Option<Object>)]
    pub filter: Option<FilterExpression>,
    pub created_at: DateTime<Utc>,
    pub updated_at: DateTime<Utc>,
}

impl From<MonitorView> for MonitorRow {
    fn from(record: MonitorView) -> Self {
        Self {
            activation: record
                .definition
                .as_ref()
                .map(|d| d.activation)
                .filter(|window| *window != parseon_core::monitor::Activation::default()),
            abi_fragment: record.definition.as_ref().and_then(|d| d.abi_fragment.clone()),
            abi_hash: record.definition.as_ref().and_then(|d| d.abi_hash),
            manifest_name: record.definition.and_then(|d| d.manifest.map(|m| m.name)),
            id: record.id.get(),
            chain_id: record.chain_id,
            address: record.address,
            kind: record.kind.as_str().into(),
            selector: record.selector,
            topic0: record.topic0,
            param_schema: record.param_schema.into_iter().map(Into::into).collect(),
            start_block: record.start_block,
            end_block: record.end_block,
            decode_policy: (record.kind != parseon_core::ports::MonitorKind::AddressActivity)
                .then_some(record.decode_policy),
            generation: record.generation,
            cursor_hash: record.cursor_hash,
            cursor: record.cursor,
            completed: record.completed,
            enabled: record.enabled,
            filter: record.filter,
            created_at: record.created_at,
            updated_at: record.updated_at,
        }
    }
}

#[derive(Debug, Deserialize, ToSchema)]
#[serde(deny_unknown_fields)]
pub(crate) struct FilterPreviewRequest {
    #[serde(default, deserialize_with = "optional_signature_input")]
    #[schema(schema_with = signature_schema)]
    pub signature: Option<String>,
    #[schema(value_type = Object)]
    pub filter: FilterExpression,
    pub sample: FilterSampleInput,
}

#[derive(Debug, Deserialize, ToSchema)]
#[serde(tag = "kind", rename_all = "snake_case", deny_unknown_fields)]
pub(crate) enum FilterSampleInput {
    AddressActivity {
        #[schema(value_type = String, pattern = "^0x[0-9a-fA-F]{40}$")]
        address: Address,
        block_number: u64,
        #[schema(value_type = String, pattern = "^0x[0-9a-fA-F]{64}$")]
        tx_hash: TxHash,
        #[schema(value_type = Object)]
        activity: parseon_core::activity::AddressActivity,
    },
    Call {
        block_number: u64,
        #[schema(value_type = String, pattern = "^0x[0-9a-fA-F]{64}$")]
        tx_hash: TxHash,
        #[schema(value_type = String, pattern = "^0x[0-9a-fA-F]{40}$")]
        from: Address,
        #[schema(value_type = String, pattern = "^0x[0-9a-fA-F]{40}$")]
        to: Address,
        #[schema(value_type = Object)]
        params: std::collections::BTreeMap<String, serde_json::Value>,
    },
    Event {
        block_number: u64,
        #[schema(value_type = String, pattern = "^0x[0-9a-fA-F]{64}$")]
        tx_hash: TxHash,
        #[schema(value_type = String, pattern = "^0x[0-9a-fA-F]{40}$")]
        emitter: Address,
        log_index: u64,
        #[schema(value_type = Object)]
        params: std::collections::BTreeMap<String, serde_json::Value>,
    },
}

impl From<FilterSampleInput> for FilterSample {
    fn from(sample: FilterSampleInput) -> Self {
        match sample {
            FilterSampleInput::AddressActivity { address, block_number, tx_hash, activity } => {
                Self::Activity { address, block_number, tx_hash, activity }
            }
            FilterSampleInput::Call { block_number, tx_hash, from, to, params } => {
                Self::Call { block_number, tx_hash, from, to, params: params.into_iter().collect() }
            }
            FilterSampleInput::Event { block_number, tx_hash, emitter, log_index, params } => {
                Self::Event {
                    block_number,
                    tx_hash,
                    emitter,
                    log_index,
                    params: params.into_iter().collect(),
                }
            }
        }
    }
}

#[derive(Debug, Serialize, ToSchema)]
pub(crate) struct FilterPreviewResponse {
    #[schema(value_type = Object)]
    pub filter: FilterExpression,
    pub matches: bool,
}

impl From<FilterPreview> for FilterPreviewResponse {
    fn from(preview: FilterPreview) -> Self {
        Self { filter: preview.filter, matches: preview.matches }
    }
}

#[derive(Debug, Serialize, ToSchema)]
pub(crate) struct Health {
    pub status: &'static str,
}

#[derive(Debug, Serialize, ToSchema)]
pub(crate) struct Status {
    pub mode: &'static str,
    pub chains: Vec<ChainStatusRow>,
}

#[derive(Debug, Serialize, ToSchema)]
pub(crate) struct BlockedRange {
    pub from_block: u64,
    pub to_block: u64,
}

#[derive(Debug, Serialize, ToSchema)]
pub(crate) struct ChainStatusRow {
    pub last_successful_commit_at: Option<DateTime<Utc>>,
    pub commit_age_seconds: Option<i64>,
    pub lag_blocks: Option<u64>,
    pub blocked_ranges: Vec<BlockedRange>,
    pub chain_id: u64,
    pub enabled: bool,
    pub worker_state: &'static str,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub finalized_head: Option<u64>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub last_successful_poll_at: Option<DateTime<Utc>>,
    pub last_error: Option<String>,
}

impl From<ChainStatusSnapshot> for ChainStatusRow {
    fn from(snapshot: ChainStatusSnapshot) -> Self {
        Self {
            chain_id: snapshot.chain_id,
            enabled: snapshot.enabled,
            last_successful_commit_at: snapshot.last_successful_commit_at,
            commit_age_seconds: snapshot
                .last_successful_commit_at
                .map(|timestamp| (Utc::now() - timestamp).num_seconds().max(0)),
            lag_blocks: snapshot.lag_blocks,
            blocked_ranges: snapshot
                .blocked_ranges
                .into_iter()
                .flatten()
                .map(|range| BlockedRange { from_block: range.start(), to_block: range.end() })
                .collect(),
            worker_state: match snapshot.worker_state {
                WorkerState::Starting => "starting",
                WorkerState::Running => "running",
                WorkerState::Degraded => "degraded",
                WorkerState::Disabled => "disabled",
                WorkerState::Suspended => "suspended",
            },
            finalized_head: snapshot.finalized_head,
            last_successful_poll_at: snapshot.last_successful_poll_at,
            last_error: snapshot.last_error,
        }
    }
}

#[derive(Debug, Serialize, ToSchema)]
pub(crate) struct ErrorResponse {
    pub code: &'static str,
    pub error: String,
}

#[derive(Debug, Deserialize, utoipa::IntoParams)]
#[serde(deny_unknown_fields)]
#[into_params(parameter_in = Query)]
pub(crate) struct ResultsQuery {
    #[serde(default = "default_limit")]
    pub limit: u64,
    pub cursor: Option<String>,
    pub from_block: Option<u64>,
    pub to_block: Option<u64>,
    #[param(ignore)]
    pub publication: Option<bool>,
    pub field: Option<String>,
    #[param(value_type = Option<String>, example = "gte")]
    pub op: Option<parseon_core::commands::ResultOperator>,
    pub value: Option<String>,
    #[param(value_type = Option<String>)]
    pub tx_hash: Option<TxHash>,
    pub activity_filter: Option<String>,
}

impl ResultsQuery {
    pub(crate) fn into_parts(
        self,
    ) -> Result<
        (parseon_core::commands::PageLimit, parseon_core::commands::ResultBounds, Option<String>),
        crate::error::AppError,
    > {
        let activity_filter = self
            .activity_filter
            .map(|json| {
                if json.len() > 2048 {
                    return Err(crate::error::AppError::BadRequest(
                        "activity_filter exceeds 2048 bytes".into(),
                    ));
                }
                serde_json::from_str(&json).map_err(|error| {
                    crate::error::AppError::BadRequest(format!("invalid activity_filter: {error}"))
                })
            })
            .transpose()?;
        Ok((
            parseon_core::commands::PageLimit::new(self.limit),
            parseon_core::commands::ResultBounds {
                from_block: self.from_block,
                to_block: self.to_block,
                field: self.field,
                op: self.op,
                value: self.value,
                tx_hash: self.tx_hash,
                activity_filter,
            },
            self.cursor,
        ))
    }
}

#[derive(Debug, Serialize, ToSchema)]
pub(crate) struct ResultWatermark {
    pub height: Option<u64>,
    #[schema(value_type = Option<String>)]
    pub hash: Option<B256>,
    pub generation: i64,
}

#[derive(Debug, Serialize, ToSchema)]
pub(crate) struct MonitorResults {
    pub revision_id: u64,
    pub chain_id: u64,
    pub monitor_id: u64,
    pub watermark: ResultWatermark,
    pub results: Vec<MonitorResult>,
    pub next_cursor: Option<String>,
}

impl From<parseon_core::results::ResultPage> for MonitorResults {
    fn from(page: parseon_core::results::ResultPage) -> Self {
        Self {
            chain_id: page.chain_id,
            revision_id: page.revision_id,
            monitor_id: page.monitor_id,
            watermark: ResultWatermark {
                height: page.watermark.height,
                hash: page.watermark.hash,
                generation: page.watermark.generation,
            },
            results: page.results.into_iter().map(Into::into).collect(),
            next_cursor: page.next_cursor,
        }
    }
}

#[derive(Debug, Serialize, ToSchema)]
pub(crate) struct MonitorResult {
    #[serde(flatten)]
    #[schema(value_type = ResultData)]
    pub data: ResultData,
    #[schema(value_type = String)]
    pub tx_hash: TxHash,
    pub block_number: u64,
    #[schema(value_type = Option<String>)]
    pub block_hash: Option<B256>,
    pub transaction_index: Option<u64>,
    pub generation: Option<i64>,
}

#[derive(Debug, Serialize, ToSchema)]
#[serde(tag = "kind", rename_all = "snake_case")]
pub(crate) enum ResultData {
    AddressActivity {
        #[schema(value_type = String)]
        from: Address,
        #[schema(value_type = Option<String>)]
        to: Option<Address>,
        value_wei: String,
        succeeded: bool,
        #[serde(skip_serializing_if = "Option::is_none")]
        block_timestamp: Option<u64>,
        #[schema(value_type = Vec<String>)]
        roles: std::collections::BTreeSet<parseon_core::activity::Role>,
        logs: Vec<ActivityLog>,
    },
    Call {
        #[schema(value_type = Object)]
        params: serde_json::Value,
        #[schema(value_type = Option<String>)]
        from: Option<Address>,
    },
    Event {
        #[schema(value_type = Object)]
        params: serde_json::Value,
        log_index: u64,
        #[schema(value_type = Option<String>)]
        emitter: Option<Address>,
    },
}

#[derive(Debug, Serialize, ToSchema)]
pub(crate) struct ActivityLog {
    log_index: u64,
    #[schema(value_type = String)]
    emitter: Address,
    #[schema(value_type = Vec<String>)]
    topics: Vec<B256>,
    #[schema(value_type = String)]
    data: parseon_core::Bytes,
    #[schema(value_type = Vec<String>)]
    roles: std::collections::BTreeSet<parseon_core::activity::Role>,
    token: Option<TokenEvent>,
}

#[derive(Debug, Serialize, ToSchema)]
pub(crate) struct TokenEvent {
    standard: String,
    event: String,
    #[schema(value_type = std::collections::BTreeMap<String, String>)]
    participants: std::collections::BTreeMap<parseon_core::activity::Role, Address>,
    #[serde(skip_serializing_if = "Vec::is_empty")]
    token_ids: Vec<String>,
    #[serde(skip_serializing_if = "Vec::is_empty")]
    values: Vec<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    approved: Option<bool>,
}

impl From<parseon_core::activity::ActivityLog> for ActivityLog {
    fn from(log: parseon_core::activity::ActivityLog) -> Self {
        Self {
            log_index: log.log_index,
            emitter: log.emitter,
            topics: log.topics,
            data: log.data,
            roles: log.roles,
            token: log.token.map(|t| TokenEvent {
                standard: t.standard,
                event: t.event,
                participants: t.participants,
                token_ids: t.token_ids,
                values: t.values,
                approved: t.approved,
            }),
        }
    }
}

impl From<MonitorResultView> for MonitorResult {
    fn from(record: MonitorResultView) -> Self {
        let (data, tx_hash, block_number, identity) = match record {
            MonitorResultView::AddressActivity { tx_hash, block_number, identity, activity } => (
                ResultData::AddressActivity {
                    from: activity.from,
                    to: activity.to,
                    value_wei: activity.value_wei,
                    succeeded: activity.succeeded,
                    block_timestamp: activity.block_timestamp,
                    roles: activity.roles,
                    logs: activity.logs.into_iter().map(Into::into).collect(),
                },
                tx_hash,
                block_number,
                identity,
            ),
            MonitorResultView::Call { tx_hash, block_number, identity, from, params } => {
                (ResultData::Call { from, params }, tx_hash, block_number, identity)
            }
            MonitorResultView::Event {
                tx_hash,
                log_index,
                block_number,
                identity,
                emitter,
                params,
            } => {
                (ResultData::Event { log_index, emitter, params }, tx_hash, block_number, identity)
            }
        };
        Self {
            data,
            tx_hash,
            block_number,
            block_hash: identity.block_hash,
            transaction_index: identity.transaction_index,
            generation: identity.generation,
        }
    }
}

fn default_limit() -> u64 {
    50
}

fn default_enabled() -> bool {
    true
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn chain_rpc_url_is_write_only() {
        let create: CreateChain = serde_json::from_value(serde_json::json!({
            "rpc_url": "https://user:secret@example.invalid"
        }))
        .unwrap();
        assert!(create.enabled);
        assert!(
            serde_json::from_value::<CreateChain>(serde_json::json!({
                "rpc_url": "not a URL"
            }))
            .is_err()
        );

        let row = ChainRow {
            last_conflict: None,
            anchor: None,
            chain_id: 1,
            enabled: true,
            created_at: Utc::now(),
            updated_at: Utc::now(),
        };
        let value = serde_json::to_value(row).unwrap();
        assert!(value.get("rpc_url").is_none());
        assert!(!value.to_string().contains("secret"));
    }

    #[test]
    fn rejects_invalid_typed_monitor_fields() {
        let base = serde_json::json!({
            "chain_id": 1,
            "address": "0x0000000000000000000000000000000000000001",
            "signature": "function transfer(address to, uint256 value)",
            "start_block": 0
        });
        assert!(serde_json::from_value::<CreateMonitor>(base).is_ok());
        assert!(
            serde_json::from_value::<CreateMonitor>(serde_json::json!({
                "chain_id": -1,
                "address": "0x0000000000000000000000000000000000000001",
                "signature": "function transfer(address to, uint256 value)",
                "start_block": 0
            }))
            .is_err()
        );
        assert!(
            serde_json::from_value::<CreateMonitor>(serde_json::json!({
                "chain_id": 1,
                "address": "not-an-address",
                "signature": "function transfer(address to, uint256 value)",
                "start_block": 0
            }))
            .is_err()
        );
    }

    #[test]
    fn address_activity_requires_an_address_and_excludes_abi_options() {
        let request =
            serde_json::json!({"kind":"address_activity","chain_id":1,"address":Address::ZERO});
        assert!(serde_json::from_value::<CreateMonitor>(request.clone()).is_ok());
        for key in ["signature", "decode_policy"] {
            let mut body = request.clone();
            body[key] = serde_json::Value::Null;
            assert!(serde_json::from_value::<CreateMonitor>(body).is_err());
        }
        for key in ["chain_id", "address", "kind"] {
            let mut body = request.clone();
            body.as_object_mut().unwrap().remove(key);
            assert!(serde_json::from_value::<CreateMonitor>(body).is_err());
        }
    }

    #[test]
    fn monitor_response_keeps_only_fixed_size_target_identity() {
        let row = MonitorRow {
            activation: None,
            abi_fragment: None,
            abi_hash: None,
            manifest_name: None,
            generation: 0,
            cursor_hash: None,
            decode_policy: Some(parseon_core::monitor::DecodePolicy::Strict),
            id: 1,
            chain_id: 1,
            address: Address::ZERO,
            kind: "call".into(),
            selector: Some([1, 2, 3, 4].into()),
            topic0: None,
            param_schema: Vec::new(),
            start_block: 0,
            end_block: None,
            cursor: None,
            completed: false,
            enabled: true,
            filter: None,
            created_at: Utc::now(),
            updated_at: Utc::now(),
        };
        let value = serde_json::to_value(row).unwrap();
        assert!(value.get("signature").is_none());
        assert_eq!(value["selector"], "0x01020304");
    }

    #[test]
    fn serializes_minimal_results() {
        let call_hash = TxHash::repeat_byte(0x11);
        let call = MonitorResult::from(MonitorResultView::Call {
            identity: parseon_core::ports::storage::ResultIdentity::default(),
            from: None,
            tx_hash: call_hash,
            block_number: 10,
            params: serde_json::json!({"value": "42"}),
        });
        assert_eq!(
            serde_json::to_value(call).unwrap(),
            serde_json::json!({
                "kind": "call",
                "tx_hash": call_hash.to_string(), "from":null, "block_hash":null, "transaction_index":null, "generation":null,
                "block_number": 10,
                "params": {"value": "42"}
            })
        );

        let event_hash = TxHash::repeat_byte(0x22);
        let event = MonitorResult::from(MonitorResultView::Event {
            identity: parseon_core::ports::storage::ResultIdentity::default(),
            emitter: None,
            tx_hash: event_hash,
            log_index: 3,
            block_number: 11,
            params: serde_json::json!({"owner": "0x1"}),
        });
        assert_eq!(
            serde_json::to_value(event).unwrap(),
            serde_json::json!({
                "kind": "event",
                "tx_hash": event_hash.to_string(), "emitter":null, "block_hash":null, "transaction_index":null, "generation":null,
                "log_index": 3,
                "block_number": 11,
                "params": {"owner": "0x1"}
            })
        );
    }
}

#[derive(Debug, Serialize, ToSchema)]
pub(crate) struct DeletionImpact {
    pub monitors: u64,
    pub result_rows: u64,
}

impl From<parseon_core::ports::DeletionImpact> for DeletionImpact {
    fn from(impact: parseon_core::ports::DeletionImpact) -> Self {
        Self { monitors: impact.monitors, result_rows: impact.result_rows }
    }
}
