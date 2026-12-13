use std::fmt;

use alloy::dyn_abi::{DynSolType, DynSolValue};
use alloy::primitives::{I256, U256};
use serde::{Deserialize, Serialize};

use crate::abi::AbiParam;
use crate::activity::{ActivityCriteria, ActivityFilter, AddressActivity};
use crate::ports::source::IndexedTopics;
use crate::{Address, B256, BlockNumber, Bytes, DecodedValue, Target};

pub const FILTER_VERSION: i16 = 1;
const MAX_BYTES: usize = 16 * 1024;
const MAX_NODES: usize = 128;
const MAX_DEPTH: usize = 16;
const MAX_CHILDREN: usize = 32;

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(untagged)]
pub enum FilterExpression {
    And(AndExpression),
    Or(OrExpression),
    Not(NotExpression),
    Activity(ActivityExpression),
    Compare(Comparison),
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct AndExpression {
    pub and: Vec<FilterExpression>,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct OrExpression {
    pub or: Vec<FilterExpression>,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct NotExpression {
    pub not: Box<FilterExpression>,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct ActivityExpression {
    pub activity: Box<ActivityCriteria>,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Comparison {
    pub field: String,
    pub op: ComparisonOperator,
    pub value: serde_json::Value,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum ComparisonOperator {
    Eq,
    Ne,
    Gt,
    Gte,
    Lt,
    Lte,
}

impl ComparisonOperator {
    const fn ordered(self) -> bool {
        matches!(self, Self::Gt | Self::Gte | Self::Lt | Self::Lte)
    }
}

#[derive(Debug, Clone, PartialEq)]
pub struct FilterDefinition {
    pub version: i16,
    pub expression: FilterExpression,
}

impl FilterDefinition {
    pub fn prepare(
        expression: FilterExpression,
        target: &Target,
    ) -> Result<(Self, Filter), FilterError> {
        validate_limits(&expression)?;
        let (expression, compiled) = compile_expression(expression, target, "/filter")?;
        Ok((Self { version: FILTER_VERSION, expression }, Filter::new(compiled)))
    }

    pub fn compile(&self, target: &Target) -> Result<Filter, FilterError> {
        if self.version != FILTER_VERSION {
            return Err(FilterError::at(
                "/filter_version",
                format!("unsupported filter version {}", self.version),
            ));
        }
        validate_limits(&self.expression)?;
        Ok(Filter::new(compile_expression(self.expression.clone(), target, "/filter")?.1))
    }
}

#[derive(Debug, Clone, Default)]
pub enum Filter {
    #[default]
    All,
    Expr {
        expression: CompiledExpression,
        indexed: Option<IndexedTopics>,
    },
}

impl Filter {
    fn new(expression: CompiledExpression) -> Self {
        let mut indexed = IndexedTopics::default();
        let indexed = expression.collect_required_topics(&mut indexed).then_some(indexed);
        Self::Expr { expression, indexed }
    }

    #[must_use]
    pub fn indexed_topics(&self) -> Option<IndexedTopics> {
        match self {
            Self::All => Some(IndexedTopics::default()),
            Self::Expr { indexed, .. } => *indexed,
        }
    }

    pub fn evaluate(&self, context: FilterContext<'_>) -> Result<bool, FilterError> {
        match self {
            Self::All => Ok(true),
            Self::Expr { expression, .. } => expression.evaluate(context),
        }
    }
}

#[derive(Debug, Clone, Copy)]
pub enum FilterContext<'a> {
    Activity {
        address: Address,
        block_number: BlockNumber,
        tx_hash: B256,
        activity: &'a AddressActivity,
    },
    Call {
        block_number: BlockNumber,
        tx_hash: B256,
        from: Address,
        to: Address,
        params: &'a [DecodedValue],
    },
    Event {
        block_number: BlockNumber,
        tx_hash: B256,
        emitter: Address,
        log_index: u64,
        params: &'a [DecodedValue],
    },
}

impl<'a> FilterContext<'a> {
    fn params(&self) -> &'a [DecodedValue] {
        match self {
            Self::Call { params, .. } | Self::Event { params, .. } => params,
            Self::Activity { .. } => &[],
        }
    }
}

#[derive(Debug, Clone)]
pub enum FilterSample {
    Activity {
        address: Address,
        block_number: BlockNumber,
        tx_hash: B256,
        activity: AddressActivity,
    },
    Call {
        block_number: BlockNumber,
        tx_hash: B256,
        from: Address,
        to: Address,
        params: serde_json::Map<String, serde_json::Value>,
    },
    Event {
        block_number: BlockNumber,
        tx_hash: B256,
        emitter: Address,
        log_index: u64,
        params: serde_json::Map<String, serde_json::Value>,
    },
}

#[derive(Debug, Clone)]
pub struct FilterPreview {
    pub filter: FilterExpression,
    pub matches: bool,
}

pub fn preview(
    target: &Target,
    expression: FilterExpression,
    sample: FilterSample,
) -> Result<FilterPreview, FilterError> {
    let (definition, filter) = FilterDefinition::prepare(expression, target)?;
    let matches = match (target, sample) {
        (
            Target::AddressActivity(address),
            FilterSample::Activity { block_number, tx_hash, activity, .. },
        ) => {
            crate::activity::parse_wei(&activity.value_wei, "/sample/value_wei")?;
            filter.evaluate(FilterContext::Activity {
                address: *address,
                block_number,
                tx_hash,
                activity: &activity,
            })?
        }
        (Target::Call(target), FilterSample::Call { block_number, tx_hash, from, to, params }) => {
            let values = decode_sample_params(&target.inputs, false, params)?;
            filter.evaluate(FilterContext::Call {
                block_number,
                tx_hash,
                from,
                to,
                params: &values,
            })?
        }
        (
            Target::Event(target),
            FilterSample::Event { block_number, tx_hash, emitter, log_index, params },
        ) => {
            let values = decode_sample_params(&target.params, true, params)?;
            filter.evaluate(FilterContext::Event {
                block_number,
                tx_hash,
                emitter,
                log_index,
                params: &values,
            })?
        }
        _ => {
            return Err(FilterError::at("/sample/kind", "sample kind does not match target"));
        }
    };
    Ok(FilterPreview { filter: definition.expression, matches })
}

#[derive(Debug, Clone)]
pub enum CompiledExpression {
    And(Vec<Self>),
    Or(Vec<Self>),
    Not(Box<Self>),
    Activity(Box<ActivityFilter>),
    Compare { field: ResolvedField, op: ComparisonOperator, value: FilterValue },
}

impl CompiledExpression {
    fn collect_required_topics(&self, indexed: &mut IndexedTopics) -> bool {
        match self {
            Self::And(items) => items.iter().all(|item| item.collect_required_topics(indexed)),
            Self::Compare {
                field: ResolvedField::IndexedParameter { position, .. },
                op: ComparisonOperator::Eq,
                value,
            } => {
                let Some(word) = value.topic_word() else { return true };
                let existing = indexed.0[*position].replace(word);
                existing.is_none_or(|old| old == word)
            }
            _ => true,
        }
    }

    fn evaluate(&self, context: FilterContext<'_>) -> Result<bool, FilterError> {
        match self {
            Self::And(expressions) => {
                for expression in expressions {
                    if !expression.evaluate(context)? {
                        return Ok(false);
                    }
                }
                Ok(true)
            }
            Self::Or(expressions) => {
                for expression in expressions {
                    if expression.evaluate(context)? {
                        return Ok(true);
                    }
                }
                Ok(false)
            }
            Self::Not(expression) => Ok(!expression.evaluate(context)?),
            Self::Activity(filter) => match context {
                FilterContext::Activity { address, activity, .. } => {
                    filter.matches(address, activity)
                }
                _ => Err(FilterError::at(
                    "/filter",
                    "activity condition requires an address monitor",
                )),
            },
            Self::Compare { field, op, value } => {
                compare(resolve_value(field, &context)?, *op, value)
            }
        }
    }
}

#[derive(Debug, Clone)]
pub enum ResolvedField {
    BlockNumber,
    TransactionHash,
    CallFrom,
    CallTo,
    EventEmitter,
    EventLogIndex,
    IndexedParameter { index: usize, position: usize },
    Parameter(usize),
}

#[derive(Debug, Clone)]
pub enum FilterValue {
    Sequence(Vec<DecodedValue>),
    Uint(U256),
    Int(I256),
    Bool(bool),
    Address(Address),
    String(String),
    Bytes(Bytes),
}

impl FilterValue {
    fn topic_word(&self) -> Option<B256> {
        match self {
            Self::Uint(n) => Some(B256::from(n.to_be_bytes::<32>())),
            Self::Int(n) => Some(B256::from(n.into_raw().to_be_bytes::<32>())),
            Self::Bool(b) => Some(B256::from(U256::from(u8::from(*b)).to_be_bytes::<32>())),
            Self::Address(address) => Some(address.into_word()),
            Self::Bytes(bytes) if bytes.len() <= 32 => {
                let mut word = B256::ZERO;
                word[..bytes.len()].copy_from_slice(bytes);
                Some(word)
            }
            _ => None,
        }
    }
}

#[derive(Debug, Clone)]
enum ValueType {
    Sequence(DynSolType),
    Uint(usize),
    Int(usize),
    Bool,
    Address,
    String,
    Bytes(Option<usize>),
}

#[derive(Clone, Copy)]
enum RuntimeValue<'a> {
    Sequence(&'a [DecodedValue]),
    Uint(U256),
    Int(I256),
    Bool(bool),
    Address(Address),
    String(&'a str),
    Bytes32(B256),
    Bytes(&'a [u8]),
}

fn validate_limits(expression: &FilterExpression) -> Result<(), FilterError> {
    fn visit(
        expression: &FilterExpression,
        depth: usize,
        nodes: &mut usize,
        path: &str,
    ) -> Result<(), FilterError> {
        *nodes += 1;
        if *nodes > MAX_NODES {
            return Err(FilterError::at(path, format!("filter exceeds {MAX_NODES} nodes")));
        }
        if depth > MAX_DEPTH {
            return Err(FilterError::at(path, format!("filter exceeds depth {MAX_DEPTH}")));
        }
        let children = match expression {
            FilterExpression::And(value) => Some((&value.and, "and")),
            FilterExpression::Or(value) => Some((&value.or, "or")),
            FilterExpression::Not(value) => {
                return visit(&value.not, depth + 1, nodes, &format!("{path}/not"));
            }
            FilterExpression::Compare(_) | FilterExpression::Activity(_) => None,
        };
        if let Some((children, key)) = children {
            if !(2..=MAX_CHILDREN).contains(&children.len()) {
                return Err(FilterError::at(
                    format!("{path}/{key}"),
                    format!("expected 2 to {MAX_CHILDREN} expressions"),
                ));
            }
            for (index, child) in children.iter().enumerate() {
                visit(child, depth + 1, nodes, &format!("{path}/{key}/{index}"))?;
            }
        }
        Ok(())
    }

    let bytes = serde_json::to_vec(expression)
        .map_err(|error| FilterError::at("/filter", error.to_string()))?
        .len();
    if bytes > MAX_BYTES {
        return Err(FilterError::at(
            "/filter",
            format!("canonical filter exceeds {MAX_BYTES} bytes"),
        ));
    }
    visit(expression, 1, &mut 0, "/filter")
}

fn compile_expression(
    expression: FilterExpression,
    target: &Target,
    path: &str,
) -> Result<(FilterExpression, CompiledExpression), FilterError> {
    Ok(match expression {
        FilterExpression::And(value) => {
            let values = value
                .and
                .into_iter()
                .enumerate()
                .map(|(index, expression)| {
                    compile_expression(expression, target, &format!("{path}/and/{index}"))
                })
                .collect::<Result<Vec<_>, _>>()?;
            (
                FilterExpression::And(AndExpression {
                    and: values.iter().map(|value| value.0.clone()).collect(),
                }),
                CompiledExpression::And(values.into_iter().map(|value| value.1).collect()),
            )
        }
        FilterExpression::Or(value) => {
            let values = value
                .or
                .into_iter()
                .enumerate()
                .map(|(index, expression)| {
                    compile_expression(expression, target, &format!("{path}/or/{index}"))
                })
                .collect::<Result<Vec<_>, _>>()?;
            (
                FilterExpression::Or(OrExpression {
                    or: values.iter().map(|value| value.0.clone()).collect(),
                }),
                CompiledExpression::Or(values.into_iter().map(|value| value.1).collect()),
            )
        }
        FilterExpression::Not(value) => {
            let (source, compiled) =
                compile_expression(*value.not, target, &format!("{path}/not"))?;
            (
                FilterExpression::Not(NotExpression { not: Box::new(source) }),
                CompiledExpression::Not(Box::new(compiled)),
            )
        }
        FilterExpression::Activity(value) => {
            let path = format!("{path}/activity");
            if !matches!(target, Target::AddressActivity(_)) {
                return Err(FilterError::at(
                    path,
                    "activity condition requires an address monitor",
                ));
            }
            let (activity, filter) = ActivityFilter::prepare(*value.activity, &path)?;
            (
                FilterExpression::Activity(ActivityExpression { activity: Box::new(activity) }),
                CompiledExpression::Activity(Box::new(filter)),
            )
        }
        FilterExpression::Compare(value) => {
            let (field, ty) = resolve_field(target, &value.field, &format!("{path}/field"))?;
            if value.op.ordered() && !matches!(&ty, ValueType::Uint(_) | ValueType::Int(_)) {
                return Err(FilterError::at(
                    format!("{path}/op"),
                    format!("operator {:?} requires an integer field", value.op)
                        .to_ascii_lowercase(),
                ));
            }
            let (literal, canonical) = parse_value(&ty, value.value, &format!("{path}/value"))?;
            let source = FilterExpression::Compare(Comparison {
                field: value.field,
                op: value.op,
                value: canonical,
            });
            (source, CompiledExpression::Compare { field, op: value.op, value: literal })
        }
    })
}

fn resolve_field(
    target: &Target,
    field: &str,
    path: &str,
) -> Result<(ResolvedField, ValueType), FilterError> {
    let common = match field {
        "block.number" => Some((ResolvedField::BlockNumber, ValueType::Uint(64))),
        "tx.hash" => Some((ResolvedField::TransactionHash, ValueType::Bytes(Some(32)))),
        _ => None,
    };
    if let Some(value) = common {
        return Ok(value);
    }
    match (target, field) {
        (Target::Call(_), "tx.from") => return Ok((ResolvedField::CallFrom, ValueType::Address)),
        (Target::Call(_), "tx.to") => return Ok((ResolvedField::CallTo, ValueType::Address)),
        (Target::Event(_), "event.emitter") => {
            return Ok((ResolvedField::EventEmitter, ValueType::Address));
        }
        (Target::Event(_), "event.log_index") => {
            return Ok((ResolvedField::EventLogIndex, ValueType::Uint(64)));
        }
        _ => {}
    }
    let name = field
        .strip_prefix("params.")
        .or_else(|| field.strip_prefix("topics."))
        .ok_or_else(|| FilterError::at(path, format!("unknown field `{field}`")))?;
    let params = match target {
        Target::AddressActivity(_) => {
            return Err(FilterError::at(path, "address activity has no ABI parameters"));
        }
        Target::Call(target) => &target.inputs,
        Target::Event(target) => &target.params,
    };
    let (index, param) = params
        .iter()
        .enumerate()
        .find(|(_, param)| param.name == name)
        .ok_or_else(|| FilterError::at(path, format!("unknown parameter `{name}`")))?;
    let resolved = if field.starts_with("topics.") {
        if !matches!(target, Target::Event(_)) || !param.indexed {
            return Err(FilterError::at(
                path,
                "topic field requires an ABI-indexed event parameter",
            ));
        }
        let position = params[..index].iter().filter(|param| param.indexed).count();
        if position >= 3 {
            return Err(FilterError::at(path, "indexed topic exceeds EVM limit"));
        }
        ResolvedField::IndexedParameter { index, position }
    } else {
        ResolvedField::Parameter(index)
    };
    Ok((resolved, value_type(param, matches!(target, Target::Event(_)))?))
}

fn value_type(param: &AbiParam, event: bool) -> Result<ValueType, FilterError> {
    if event
        && param.indexed
        && (crate::abi::composite(&param.ty)
            || matches!(&param.ty, DynSolType::String | DynSolType::Bytes))
    {
        return Ok(ValueType::Bytes(Some(32)));
    }
    value_type_for(&param.ty)
}

fn value_type_for(ty: &DynSolType) -> Result<ValueType, FilterError> {
    Ok(match ty {
        ty if crate::abi::composite(ty) => ValueType::Sequence(ty.clone()),
        DynSolType::Uint(bits) => ValueType::Uint(*bits),
        DynSolType::Int(bits) => ValueType::Int(*bits),
        DynSolType::Bool => ValueType::Bool,
        DynSolType::Address => ValueType::Address,
        DynSolType::String => ValueType::String,
        DynSolType::Bytes => ValueType::Bytes(None),
        DynSolType::FixedBytes(size) => ValueType::Bytes(Some(*size)),
        DynSolType::Function => ValueType::Bytes(Some(24)),
        ty => {
            return Err(FilterError::at("/filter", format!("unsupported parameter type `{ty}`")));
        }
    })
}

pub(crate) fn result_literal(
    param: &AbiParam,
    event: bool,
    input: &str,
) -> Result<serde_json::Value, FilterError> {
    if crate::abi::composite(&param.ty) {
        return Err(FilterError::at("/field", "result filtering requires a scalar ABI parameter"));
    }
    let ty = value_type(param, event)?;
    let value = match (&ty, input) {
        (ValueType::Bool, "true") => serde_json::Value::Bool(true),
        (ValueType::Bool, "false") => serde_json::Value::Bool(false),
        _ => serde_json::Value::String(input.to_owned()),
    };
    Ok(parse_value(&ty, value, "/value")?.1)
}

fn parse_sequence(
    ty: &DynSolType,
    value: serde_json::Value,
    path: &str,
) -> Result<(FilterValue, serde_json::Value), FilterError> {
    let serde_json::Value::Array(items) = value else {
        return Err(FilterError::at(path, "expected a positional array"));
    };
    if items.len() > 16_384 {
        return Err(FilterError::at(path, "ABI item limit exceeded"));
    }
    let mut values = Vec::with_capacity(items.len());
    let mut canonical = Vec::with_capacity(items.len());
    match ty {
        DynSolType::Tuple(fields) if fields.len() != items.len() => {
            return Err(FilterError::at(path, "tuple arity mismatch"));
        }
        DynSolType::FixedArray(_, len) if *len != items.len() => {
            return Err(FilterError::at(path, "fixed array length mismatch"));
        }
        _ => {}
    }
    for (index, item) in items.into_iter().enumerate() {
        let child = match ty {
            DynSolType::Array(child) | DynSolType::FixedArray(child, _) => child.as_ref(),
            DynSolType::Tuple(fields) => &fields[index],
            _ => return Err(FilterError::at(path, "expected a composite type")),
        };
        let (literal, json) =
            parse_value(&value_type_for(child)?, item, &format!("{path}/{index}"))?;
        values.push(literal.into());
        canonical.push(json);
    }
    Ok((FilterValue::Sequence(values), serde_json::Value::Array(canonical)))
}

fn parse_value(
    ty: &ValueType,
    value: serde_json::Value,
    path: &str,
) -> Result<(FilterValue, serde_json::Value), FilterError> {
    let string = |value: serde_json::Value, expected: &str| {
        value
            .as_str()
            .map(str::to_owned)
            .ok_or_else(|| FilterError::at(path, format!("expected {expected}")))
    };
    Ok(match ty {
        ValueType::Sequence(ty) => parse_sequence(ty, value, path)?,
        ValueType::Uint(bits) => {
            let value = string(value, "a decimal string")?;
            if value.is_empty() || !value.bytes().all(|byte| byte.is_ascii_digit()) {
                return Err(FilterError::at(path, "expected an unsigned decimal string"));
            }
            let DynSolValue::Uint(value, _) = DynSolType::Uint(*bits)
                .coerce_str(&value)
                .map_err(|error| FilterError::at(path, error.to_string()))?
            else {
                unreachable!()
            };
            (FilterValue::Uint(value), serde_json::Value::String(value.to_string()))
        }
        ValueType::Int(bits) => {
            let value = string(value, "a signed decimal string")?;
            let digits = value.strip_prefix('-').unwrap_or(&value);
            if digits.is_empty() || !digits.bytes().all(|byte| byte.is_ascii_digit()) {
                return Err(FilterError::at(path, "expected a signed decimal string"));
            }
            let DynSolValue::Int(value, _) = DynSolType::Int(*bits)
                .coerce_str(&value)
                .map_err(|error| FilterError::at(path, error.to_string()))?
            else {
                unreachable!()
            };
            (FilterValue::Int(value), serde_json::Value::String(value.to_string()))
        }
        ValueType::Bool => {
            let value =
                value.as_bool().ok_or_else(|| FilterError::at(path, "expected a boolean"))?;
            (FilterValue::Bool(value), serde_json::Value::Bool(value))
        }
        ValueType::Address => {
            let value = string(value, "a 20-byte 0x-prefixed address")?;
            if value.strip_prefix("0x").is_none_or(|hex| {
                hex.len() != 40 || !hex.bytes().all(|byte| byte.is_ascii_hexdigit())
            }) {
                return Err(FilterError::at(path, "expected a 20-byte 0x-prefixed address"));
            }
            let address = value
                .parse::<Address>()
                .map_err(|error| FilterError::at(path, error.to_string()))?;
            (FilterValue::Address(address), serde_json::Value::String(format!("{address:#x}")))
        }
        ValueType::String => {
            let value = string(value, "a string")?;
            (FilterValue::String(value.clone()), serde_json::Value::String(value))
        }
        ValueType::Bytes(size) => {
            let value = string(value, "0x-prefixed hexadecimal bytes")?;
            let hex = value
                .strip_prefix("0x")
                .ok_or_else(|| FilterError::at(path, "expected 0x-prefixed hexadecimal bytes"))?;
            if hex.len() % 2 != 0 || !hex.bytes().all(|byte| byte.is_ascii_hexdigit()) {
                return Err(FilterError::at(path, "expected even-length hexadecimal bytes"));
            }
            let bytes = alloy::hex::decode(hex)
                .map_err(|error| FilterError::at(path, error.to_string()))?;
            if let Some(size) = size
                && bytes.len() != *size
            {
                return Err(FilterError::at(path, format!("expected {size} bytes")));
            }
            let canonical = format!("0x{}", alloy::hex::encode(&bytes));
            (FilterValue::Bytes(bytes.into()), serde_json::Value::String(canonical))
        }
    })
}

impl From<FilterValue> for DecodedValue {
    fn from(value: FilterValue) -> Self {
        match value {
            FilterValue::Sequence(items) => Self::Sequence(items),
            FilterValue::Uint(value) => Self::Uint(value),
            FilterValue::Int(value) => Self::Int(value),
            FilterValue::Bool(value) => Self::Bool(value),
            FilterValue::Address(value) => Self::Address(value),
            FilterValue::String(value) => Self::String(value),
            FilterValue::Bytes(value) => Self::Bytes(value),
        }
    }
}

fn decode_sample_params(
    params: &[AbiParam],
    event: bool,
    mut values: serde_json::Map<String, serde_json::Value>,
) -> Result<Vec<DecodedValue>, FilterError> {
    if values.len() != params.len() {
        return Err(FilterError::at(
            "/sample/params",
            "sample parameters must exactly match the ABI schema",
        ));
    }
    params
        .iter()
        .map(|param| {
            let path = format!("/sample/params/{}", param.name);
            let value = values
                .remove(&param.name)
                .ok_or_else(|| FilterError::at(&path, "missing ABI parameter"))?;
            if event && param.indexed && crate::abi::composite(&param.ty) {
                let hash = value
                    .get("topic_hash")
                    .and_then(serde_json::Value::as_str)
                    .ok_or_else(|| FilterError::at(&path, "expected an indexed topic_hash"))?;
                return Ok(DecodedValue::TopicHash(
                    hash.parse().map_err(|_| FilterError::at(&path, "invalid topic hash"))?,
                ));
            }
            Ok(parse_value(&value_type(param, event)?, value, &path)?.0.into())
        })
        .collect()
}

fn resolve_value<'a>(
    field: &ResolvedField,
    context: &FilterContext<'a>,
) -> Result<RuntimeValue<'a>, FilterError> {
    Ok(match (field, context) {
        (
            ResolvedField::BlockNumber,
            FilterContext::Call { block_number, .. }
            | FilterContext::Event { block_number, .. }
            | FilterContext::Activity { block_number, .. },
        ) => RuntimeValue::Uint(U256::from(*block_number)),
        (
            ResolvedField::TransactionHash,
            FilterContext::Call { tx_hash, .. }
            | FilterContext::Event { tx_hash, .. }
            | FilterContext::Activity { tx_hash, .. },
        ) => RuntimeValue::Bytes32(*tx_hash),
        (ResolvedField::CallFrom, FilterContext::Call { from, .. }) => RuntimeValue::Address(*from),
        (ResolvedField::CallTo, FilterContext::Call { to, .. }) => RuntimeValue::Address(*to),
        (ResolvedField::EventEmitter, FilterContext::Event { emitter, .. }) => {
            RuntimeValue::Address(*emitter)
        }
        (ResolvedField::EventLogIndex, FilterContext::Event { log_index, .. }) => {
            RuntimeValue::Uint(U256::from(*log_index))
        }
        (
            ResolvedField::Parameter(index) | ResolvedField::IndexedParameter { index, .. },
            context,
        ) => match context
            .params()
            .get(*index)
            .ok_or_else(|| FilterError::at("/filter", "decoded parameter index is missing"))?
        {
            DecodedValue::Sequence(items) => RuntimeValue::Sequence(items),
            DecodedValue::TopicHash(hash) => RuntimeValue::Bytes32(*hash),
            DecodedValue::Uint(value) => RuntimeValue::Uint(*value),
            DecodedValue::Int(value) => RuntimeValue::Int(*value),
            DecodedValue::Bool(value) => RuntimeValue::Bool(*value),
            DecodedValue::Address(value) => RuntimeValue::Address(*value),
            DecodedValue::String(value) => RuntimeValue::String(value),
            DecodedValue::Bytes(value) => RuntimeValue::Bytes(&value[..]),
        },
        _ => {
            return Err(FilterError::at(
                "/filter",
                "field is unavailable in this evaluation context",
            ));
        }
    })
}

fn compare(
    left: RuntimeValue<'_>,
    op: ComparisonOperator,
    right: &FilterValue,
) -> Result<bool, FilterError> {
    fn apply<T: PartialOrd + ?Sized>(left: &T, op: ComparisonOperator, right: &T) -> bool {
        match op {
            ComparisonOperator::Eq => left == right,
            ComparisonOperator::Ne => left != right,
            ComparisonOperator::Gt => left > right,
            ComparisonOperator::Gte => left >= right,
            ComparisonOperator::Lt => left < right,
            ComparisonOperator::Lte => left <= right,
        }
    }
    Ok(match (left, right) {
        (RuntimeValue::Sequence(left), FilterValue::Sequence(right)) => match op {
            ComparisonOperator::Eq => left == right.as_slice(),
            ComparisonOperator::Ne => left != right.as_slice(),
            _ => {
                return Err(FilterError::at(
                    "/filter/op",
                    "ordered comparisons require an integer field",
                ));
            }
        },
        (RuntimeValue::Uint(left), FilterValue::Uint(right)) => apply(&left, op, right),
        (RuntimeValue::Int(left), FilterValue::Int(right)) => apply(&left, op, right),
        (RuntimeValue::Bool(left), FilterValue::Bool(right)) => apply(&left, op, right),
        (RuntimeValue::Address(left), FilterValue::Address(right)) => apply(&left, op, right),
        (RuntimeValue::String(left), FilterValue::String(right)) => apply(left, op, right.as_str()),
        (RuntimeValue::Bytes32(left), FilterValue::Bytes(right)) => {
            apply(&left[..], op, &right[..])
        }
        (RuntimeValue::Bytes(left), FilterValue::Bytes(right)) => apply(left, op, &right[..]),
        _ => {
            return Err(FilterError::at(
                "/filter",
                "resolved field type does not match compiled literal",
            ));
        }
    })
}

#[derive(Debug, Clone)]
pub struct FilterError {
    path: String,
    message: String,
}

impl FilterError {
    pub(crate) fn at(path: impl Into<String>, message: impl Into<String>) -> Self {
        Self { path: path.into(), message: message.into() }
    }
}

impl fmt::Display for FilterError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "{}: {}", self.path, self.message)
    }
}

impl std::error::Error for FilterError {}
