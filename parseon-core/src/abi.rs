mod limits;

use std::collections::HashSet;
use std::str::FromStr;

use alloy::dyn_abi::{DynSolEvent, DynSolType, DynSolValue, Specifier};
use alloy::json_abi::{AbiItem, Event, Function};
use alloy::primitives::{B256, Selector};

use super::DecodedValue;

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct AbiParam {
    pub name: String,
    pub ty: DynSolType,
    pub indexed: bool,
}

impl AbiParam {
    pub fn new(name: impl Into<String>, ty: DynSolType) -> Result<Self, AbiError> {
        limits::type_nodes(&ty, 0)?;
        Ok(Self { name: name.into(), ty, indexed: false })
    }

    #[must_use]
    pub fn sol_type(&self) -> String {
        self.ty.to_string()
    }

    #[must_use]
    pub fn with_indexed(mut self, indexed: bool) -> Self {
        self.indexed = indexed;
        self
    }
}

#[derive(Debug, Clone)]
pub struct MethodSpec {
    pub selector: Selector,
    pub params: Vec<AbiParam>,
}

#[derive(Debug, Clone)]
pub struct EventSpec {
    pub topic0: B256,
    pub params: Vec<AbiParam>,
}

#[derive(Debug, Clone)]
pub enum TargetSpec {
    Call(MethodSpec),
    Event(EventSpec),
}

#[derive(Debug, thiserror::Error)]
pub enum AbiError {
    #[error("failed to parse signature: {0}")]
    Parse(String),
    #[error("invalid solidity type: {0}")]
    Type(String),
    #[error("decode error: {0}")]
    Decode(String),
}

#[derive(Debug, Clone)]
pub struct CallDecoder {
    params: DynSolType,
}

impl CallDecoder {
    #[must_use]
    pub fn new(params: &[AbiParam]) -> Self {
        Self { params: DynSolType::Tuple(params.iter().map(|param| param.ty.clone()).collect()) }
    }

    pub fn decode(&self, data: &[u8]) -> Result<Vec<DecodedValue>, AbiError> {
        limits::validate(self.params.as_tuple().expect("call inputs are a tuple"), data)?;
        let decoded = self
            .params
            .abi_decode_params(data)
            .map_err(|error| AbiError::Decode(error.to_string()))?;
        let values = match decoded {
            DynSolValue::Tuple(values) => values,
            single => vec![single],
        };
        values.into_iter().map(decode_value).collect()
    }
}

#[derive(Debug, Clone)]
pub struct EventDecoder {
    event: DynSolEvent,
    indexed: Box<[bool]>,
    hashed_composites: Box<[bool]>,
}

impl EventDecoder {
    pub fn new(params: &[AbiParam], topic0: B256) -> Result<Self, AbiError> {
        let event = DynSolEvent::new(
            Some(topic0),
            params.iter().filter(|param| param.indexed).map(|param| param.ty.clone()).collect(),
            DynSolType::Tuple(
                params
                    .iter()
                    .filter(|param| !param.indexed)
                    .map(|param| param.ty.clone())
                    .collect(),
            ),
        )
        .ok_or_else(|| AbiError::Decode("event has too many indexed parameters".into()))?;
        let indexed = params.iter().map(|param| param.indexed).collect();
        let hashed_composites =
            params.iter().map(|param| param.indexed && composite(&param.ty)).collect();
        Ok(Self { event, indexed, hashed_composites })
    }

    pub fn decode(&self, topics: &[B256], data: &[u8]) -> Result<Vec<DecodedValue>, AbiError> {
        limits::validate(self.event.body(), data)?;
        let decoded = self
            .event
            .decode_log_parts(topics.iter().copied(), data)
            .map_err(|error| AbiError::Decode(error.to_string()))?;
        let mut indexed_values = decoded.indexed.into_iter();
        let mut body_values = decoded.body.into_iter();
        self.indexed
            .iter()
            .zip(self.hashed_composites.iter())
            .map(|(indexed, hashed)| {
                let value = if *indexed { indexed_values.next() } else { body_values.next() }
                    .ok_or_else(|| AbiError::Decode("decoded parameter count mismatch".into()))?;
                if *hashed {
                    let DynSolValue::FixedBytes(hash, 32) = value else {
                        return Err(AbiError::Decode("expected indexed topic hash".into()));
                    };
                    Ok(DecodedValue::TopicHash(hash))
                } else {
                    decode_value(value)
                }
            })
            .collect()
    }
}

pub fn parse_abi_type(value: &str) -> Result<DynSolType, AbiError> {
    limits::signature_size(value)?;
    let ty = DynSolType::from_str(value).map_err(|error| AbiError::Type(error.to_string()))?;
    limits::type_nodes(&ty, 0)?;
    Ok(ty)
}

#[must_use]
pub const fn composite(ty: &DynSolType) -> bool {
    matches!(ty, DynSolType::Tuple(_) | DynSolType::Array(_) | DynSolType::FixedArray(_, _))
}

fn check_layout(params: &[AbiParam]) -> Result<(), AbiError> {
    let count = params.iter().try_fold(0usize, |total, param| {
        limits::type_nodes(&param.ty, 0).map(|child| total.saturating_add(child))
    })?;
    if count > limits::MAX_ITEMS {
        return Err(AbiError::Type("ABI layout exceeds the item limit".into()));
    }
    Ok(())
}

fn method_spec(func: &Function) -> Result<MethodSpec, AbiError> {
    let mut names = HashSet::new();
    let params = func
        .inputs
        .iter()
        .enumerate()
        .map(|(idx, param)| -> Result<AbiParam, AbiError> {
            let ty = Specifier::<DynSolType>::resolve(param)
                .map_err(|error| AbiError::Type(format!("param `{}`: {error}", param.name)))?;
            let name = if param.name.is_empty() { format!("arg{idx}") } else { param.name.clone() };
            if !names.insert(name.clone()) {
                return Err(AbiError::Parse(format!("duplicate parameter name `{name}`")));
            }
            AbiParam::new(name, ty)
        })
        .collect::<Result<Vec<_>, _>>()?;

    check_layout(&params)?;
    Ok(MethodSpec { selector: func.selector(), params })
}

pub fn canonical_abi_item(fragment: &str) -> Result<Option<String>, AbiError> {
    limits::signature_size(fragment)?;
    let item: AbiItem<'_> =
        serde_json::from_str(fragment).map_err(|error| AbiError::Parse(error.to_string()))?;
    Ok(match item {
        AbiItem::Function(item) => Some(format!("function {}", item.signature())),
        AbiItem::Event(item) => Some(format!("event {}", item.signature())),
        _ => None,
    })
}

pub fn parse_target_signature(signature: &str) -> Result<TargetSpec, AbiError> {
    limits::signature_size(signature)?;
    let signature = signature.trim();
    let item = if signature.starts_with('{') || signature.starts_with('[') {
        let mut json: serde_json::Value =
            serde_json::from_str(signature).map_err(|error| AbiError::Parse(error.to_string()))?;
        if let serde_json::Value::Array(items) = &mut json {
            if items.len() != 1 {
                return Err(AbiError::Parse(
                    "select one function or event fragment from the JSON ABI".into(),
                ));
            }
            json = items.pop().expect("one fragment");
        }
        serde_json::from_value(json).map_err(|error| AbiError::Parse(error.to_string()))?
    } else {
        match AbiItem::parse(signature) {
            Ok(item) => item,
            Err(error) => {
                let function =
                    Function::parse(signature).map_err(|_| AbiError::Parse(error.to_string()))?;
                AbiItem::Function(std::borrow::Cow::Owned(function))
            }
        }
    };
    match item {
        AbiItem::Function(func) => method_spec(&func).map(TargetSpec::Call),
        AbiItem::Event(event) => event_spec(&event).map(TargetSpec::Event),
        _ => Err(AbiError::Parse(format!("invalid target signature: {signature}"))),
    }
}

fn event_spec(event: &Event) -> Result<EventSpec, AbiError> {
    if event.anonymous {
        return Err(AbiError::Parse("anonymous events are not supported".into()));
    }
    if event.inputs.iter().filter(|param| param.indexed).count() > 3 {
        return Err(AbiError::Parse(
            "non-anonymous events support at most three indexed parameters".into(),
        ));
    }
    let mut names = HashSet::new();
    let params = event
        .inputs
        .iter()
        .enumerate()
        .map(|(index, param)| {
            let ty = Specifier::<DynSolType>::resolve(param)
                .map_err(|error| AbiError::Type(format!("param `{}`: {error}", param.name)))?;
            let name =
                if param.name.is_empty() { format!("arg{index}") } else { param.name.clone() };
            if !names.insert(name.clone()) {
                return Err(AbiError::Parse(format!("duplicate parameter name `{name}`")));
            }

            Ok(AbiParam::new(name, ty)?.with_indexed(param.indexed))
        })
        .collect::<Result<Vec<_>, AbiError>>()?;
    check_layout(&params)?;
    Ok(EventSpec { topic0: event.selector(), params })
}

#[expect(
    clippy::similar_names,
    reason = "The event signature topic0 and log topics are standard EVM terms"
)]
pub fn decode_event(
    params: &[AbiParam],
    topic0: B256,
    topics: &[B256],
    data: &[u8],
) -> Result<Vec<DecodedValue>, AbiError> {
    EventDecoder::new(params, topic0)?.decode(topics, data)
}

pub fn decode_calldata(params: &[AbiParam], data: &[u8]) -> Result<Vec<DecodedValue>, AbiError> {
    CallDecoder::new(params).decode(data)
}

fn decode_value(value: DynSolValue) -> Result<DecodedValue, AbiError> {
    match value {
        DynSolValue::Bool(value) => Ok(DecodedValue::Bool(value)),
        DynSolValue::Address(value) => Ok(DecodedValue::Address(value)),
        DynSolValue::String(value) => Ok(DecodedValue::String(value)),
        DynSolValue::Bytes(value) => Ok(DecodedValue::Bytes(value.into())),
        DynSolValue::FixedBytes(word, size) => {
            Ok(DecodedValue::Bytes(word[..size].to_vec().into()))
        }
        DynSolValue::Function(value) => Ok(DecodedValue::Bytes(value.as_slice().to_vec().into())),
        DynSolValue::Uint(value, _) => Ok(DecodedValue::Uint(value)),
        DynSolValue::Int(value, _) => Ok(DecodedValue::Int(value)),
        DynSolValue::Array(items) | DynSolValue::FixedArray(items) | DynSolValue::Tuple(items) => {
            Ok(DecodedValue::Sequence(
                items.into_iter().map(decode_value).collect::<Result<_, _>>()?,
            ))
        }
    }
}

#[cfg(test)]
mod tests {
    use alloy::primitives::{U256, address, keccak256};
    use alloy::sol_types::{SolCall, SolEvent};

    use super::*;

    alloy::sol! {
        function transfer(address to, uint256 value) external returns (bool);
        function f_bytes32(bytes32 word) external returns (bool);

        event Transfer(address indexed from, address indexed to, uint256 value);
        event Message(string indexed key, string value);
    }

    #[test]
    fn infers_function_kind_and_rejects_other_abi_items() {
        let TargetSpec::Call(spec) =
            parse_target_signature("function transfer(address to, uint256 value)").unwrap()
        else {
            panic!("expected call")
        };
        assert_eq!(spec.selector, transferCall::SELECTOR);
        assert!(parse_target_signature("error Unauthorized(address caller)").is_err());
    }

    #[test]
    fn imports_json_and_canonical_zero_argument_calls() {
        for signature in [
            "claim()",
            "function claim()",
            r#"[{"type":"function","name":"claim","inputs":[],"outputs":[],"stateMutability":"nonpayable"}]"#,
        ] {
            let TargetSpec::Call(spec) = parse_target_signature(signature).unwrap() else {
                panic!("call")
            };
            assert_eq!(spec.selector.as_slice(), &keccak256("claim()")[..4]);
            assert_eq!(decode_calldata(&spec.params, &[]).unwrap(), Vec::new());
        }
    }

    #[test]
    fn decodes_router_tuples_and_transfer_batch_values() {
        use alloy::sol_types::SolValue;
        let json = r#"{"type":"function","name":"route","stateMutability":"payable","inputs":[{"name":"args","type":"tuple","components":[{"name":"recipient","type":"address"},{"name":"amounts","type":"uint256[2]"}]}],"outputs":[]}"#;
        let TargetSpec::Call(spec) = parse_target_signature(json).unwrap() else { panic!("call") };
        let recipient = alloy::primitives::Address::repeat_byte(3);
        let amounts = [U256::MAX, U256::from(1)];
        let encoded = ((recipient, amounts),).abi_encode_params();
        let decoded = decode_calldata(&spec.params, &encoded).unwrap();
        assert_eq!(
            decoded[0].canonical(),
            serde_json::json!([recipient, [U256::MAX.to_string(), "1"]])
        );
        let TargetSpec::Event(spec) = parse_target_signature("event TransferBatch(address indexed operator,address indexed from,address indexed to,uint256[] ids,uint256[] values)").unwrap() else { panic!("event") };
        let payload = (vec![U256::MAX], vec![U256::from(7)]).abi_encode_params();
        let decoded = decode_event(
            &spec.params,
            spec.topic0,
            &[spec.topic0, B256::ZERO, B256::ZERO, B256::ZERO],
            &payload,
        )
        .unwrap();
        assert_eq!(decoded[3].canonical(), serde_json::json!([U256::MAX.to_string()]));
        assert_eq!(decoded[4].canonical(), serde_json::json!(["7"]));
    }

    #[test]
    fn represents_indexed_composites_as_explicit_topic_hashes() {
        let TargetSpec::Event(spec) =
            parse_target_signature("event Stored(uint256[2] indexed pair)").unwrap()
        else {
            panic!("event")
        };
        let hash = B256::repeat_byte(7);
        let decoded = decode_event(&spec.params, spec.topic0, &[spec.topic0, hash], &[]).unwrap();
        assert_eq!(decoded, vec![DecodedValue::TopicHash(hash)]);
        assert_eq!(decoded[0].canonical(), serde_json::json!({"topic_hash": hash}));
    }

    #[test]
    fn bounds_recursive_layouts_and_dynamic_item_counts_before_decoding() {
        assert!(parse_target_signature("function f(uint256[100][10000] arg)").is_err());
        assert!(
            parse_target_signature(&format!("function f(uint256{} arg)", "[]".repeat(17))).is_err()
        );
        let TargetSpec::Call(spec) =
            parse_target_signature("function take(uint256[] ids)").unwrap()
        else {
            panic!("call")
        };
        let mut malformed = vec![0_u8; 64];
        malformed[31] = 32;
        malformed[32..64].fill(255);
        assert!(decode_calldata(&spec.params, &malformed).is_err());
        assert!(decode_calldata(&spec.params, &vec![0; limits::MAX_BYTES + 1]).is_err());
    }

    #[test]
    fn reuses_compiled_call_decoder() {
        let TargetSpec::Call(spec) =
            parse_target_signature("function transfer(address to, uint256 value)").unwrap()
        else {
            panic!("expected call")
        };
        let call = transferCall {
            to: address!("0000000000000000000000000000000000000001"),
            value: U256::from(42),
        };
        let calldata = call.abi_encode();
        let params = &calldata[transferCall::SELECTOR.len()..];
        let expected = vec![DecodedValue::Address(call.to), DecodedValue::Uint(call.value)];
        let decoder = CallDecoder::new(&spec.params);

        assert_eq!(decoder.decode(params).unwrap(), expected);
        assert_eq!(decoder.decode(params).unwrap(), expected);
        assert_eq!(decode_calldata(&spec.params, params).unwrap(), expected);
        assert!(decoder.decode(&[0; 31]).is_err());
    }

    #[test]
    fn reuses_compiled_event_decoder_and_preserves_parameter_order() {
        let TargetSpec::Event(spec) = parse_target_signature(
            "event Transfer(address indexed from, address indexed to, uint256 value)",
        )
        .unwrap() else {
            panic!("expected event")
        };
        let event = Transfer {
            from: address!("0000000000000000000000000000000000000001"),
            to: address!("0000000000000000000000000000000000000002"),
            value: U256::from(42),
        };
        let topics = event.encode_topics().into_iter().map(Into::into).collect::<Vec<B256>>();
        let data = event.encode_data();
        let expected = vec![
            DecodedValue::Address(event.from),
            DecodedValue::Address(event.to),
            DecodedValue::Uint(event.value),
        ];
        let decoder = EventDecoder::new(&spec.params, spec.topic0).unwrap();

        assert_eq!(decoder.decode(&topics, &data).unwrap(), expected);
        assert_eq!(decoder.decode(&topics, &data).unwrap(), expected);
        assert_eq!(decode_event(&spec.params, spec.topic0, &topics, &data).unwrap(), expected);

        let mut wrong_topics = topics;
        wrong_topics[0] = B256::ZERO;
        assert!(decoder.decode(&wrong_topics, &data).is_err());
    }

    #[test]
    fn decodes_dynamic_indexed_values_as_topic_hashes() {
        let TargetSpec::Event(spec) =
            parse_target_signature("event Message(string indexed key, string value)").unwrap()
        else {
            panic!("expected event")
        };
        let key = keccak256("indexed key");
        let event = Message { key, value: "body value".to_string() };
        let topics = event.encode_topics().into_iter().map(Into::into).collect::<Vec<B256>>();
        let decoder = EventDecoder::new(&spec.params, spec.topic0).unwrap();

        assert_eq!(
            decoder.decode(&topics, &event.encode_data()).unwrap(),
            vec![
                DecodedValue::Bytes(key.as_slice().to_vec().into()),
                DecodedValue::String(event.value),
            ]
        );
    }

    #[test]
    fn rejects_events_with_more_than_three_indexed_parameters() {
        let params = (0..4)
            .map(|index| {
                AbiParam::new(format!("arg{index}"), DynSolType::Address)
                    .unwrap()
                    .with_indexed(true)
            })
            .collect::<Vec<_>>();

        assert!(EventDecoder::new(&params, B256::ZERO).is_err());
        assert!(
            parse_target_signature(
                "event Invalid(address indexed a, address indexed b, address indexed c, address indexed d)"
            )
            .is_err()
        );
    }
}
