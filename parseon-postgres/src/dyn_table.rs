use std::fmt::{self, Display};
use std::str::FromStr;

use alloy::dyn_abi::DynSolType;
use sqlx::postgres::PgRow;
use sqlx::types::BigDecimal;
use sqlx::{PgConnection, PgPool, QueryBuilder, Row, Transaction};

use crate::{monitor_repo::StoredParam, pg_types};
use parseon_core::abi::parse_abi_type;
use parseon_core::commands::ResultQuery;
use parseon_core::ports::ResultRecord;
use parseon_core::{BlockNumber, DecodedValue, TxHash};
type AppResult<T> = anyhow::Result<T>;
const BIND_LIMIT: usize = u16::MAX as usize;

const CALL_COLUMNS: &[(&str, &str)] = &[
    ("tx_hash", "BYTEA NOT NULL PRIMARY KEY CHECK (octet_length(tx_hash) = 32)"),
    ("block_number", "BIGINT NOT NULL CHECK (block_number >= 0)"),
];
const EVENT_COLUMNS: &[(&str, &str)] = &[
    ("tx_hash", "BYTEA NOT NULL CHECK (octet_length(tx_hash) = 32)"),
    ("log_index", "BIGINT NOT NULL CHECK (log_index >= 0)"),
    ("block_number", "BIGINT NOT NULL CHECK (block_number >= 0)"),
    ("PRIMARY KEY", "(tx_hash, log_index)"),
];
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum PgColumnType {
    Numeric,
    Json,
    Bool,
    Text,
    Bytea,
}
impl PgColumnType {
    fn from_param(param: &StoredParam) -> AppResult<Self> {
        let ty = parse_abi_type(&param.sol_type)?;
        if param.indexed && matches!(ty, DynSolType::String | DynSolType::Bytes) {
            return Ok(Self::Bytea);
        }
        Ok(match ty {
            ref ty if parseon_core::abi::composite(ty) => Self::Json,
            DynSolType::Uint(_) | DynSolType::Int(_) => Self::Numeric,
            DynSolType::Bool => Self::Bool,
            DynSolType::String => Self::Text,
            DynSolType::Address
            | DynSolType::Bytes
            | DynSolType::FixedBytes(_)
            | DynSolType::Function => Self::Bytea,
            _ => unreachable!(),
        })
    }
    fn ddl(self) -> &'static str {
        match self {
            Self::Numeric => "NUMERIC",
            Self::Json => "JSONB",
            Self::Bool => "BOOLEAN",
            Self::Text => "TEXT",
            Self::Bytea => "BYTEA",
        }
    }
}
#[derive(Debug, Clone)]
struct PgParam {
    name: String,
    column: String,
    kind: PgColumnType,
}
fn postgres_params(kind: &str, params: &[StoredParam]) -> AppResult<Vec<PgParam>> {
    anyhow::ensure!(matches!(kind, "call" | "event" | "address_activity"), "invalid monitor kind");
    params
        .iter()
        .enumerate()
        .map(|(index, p)| {
            Ok(PgParam {
                name: p.name.clone(),
                column: format!("p{index}"),
                kind: PgColumnType::from_param(p)?,
            })
        })
        .collect()
}

pub(crate) fn result_table_name(id: i64) -> AppResult<String> {
    if id <= 0 {
        anyhow::bail!("invalid monitor id");
    }
    Ok(format!("monitor_{id}_results"))
}

pub(crate) async fn count_results(
    tx: &mut Transaction<'_, sqlx::Postgres>,
    id: i64,
) -> AppResult<u64> {
    let count: i64 = QueryBuilder::new("SELECT count(*) FROM ")
        .push(Identifier::new(result_table_name(id)?)?)
        .build_query_scalar()
        .fetch_one(&mut **tx)
        .await?;
    Ok(count.try_into()?)
}

pub(crate) async fn create_result_table(
    tx: &mut Transaction<'_, sqlx::Postgres>,
    id: i64,
    kind: &str,
    params: &[StoredParam],
) -> AppResult<()> {
    let table = Identifier::new(result_table_name(id)?)?;
    let params = postgres_params(kind, params)?;
    let cols = match kind {
        "call" | "address_activity" => CALL_COLUMNS,
        "event" => EVENT_COLUMNS,
        _ => anyhow::bail!("invalid monitor kind"),
    };
    let mut qb = QueryBuilder::new("CREATE TABLE ");
    qb.push(&table).push(" (");
    let mut separated = qb.separated(", ");
    for (name, ty) in cols {
        separated.push(*name).push_unseparated(" ").push_unseparated(*ty);
    }
    for column in [
        "block_hash BYTEA NOT NULL",
        "transaction_index BIGINT NOT NULL CHECK(transaction_index >= 0)",
        "generation BIGINT NOT NULL",
    ] {
        separated.push(column);
    }
    separated.push(if kind == "address_activity" {
        "activity JSONB NOT NULL"
    } else {
        "source_address BYTEA NOT NULL"
    });
    for p in &params {
        separated
            .push(Identifier::new(&p.column)?)
            .push_unseparated(" ")
            .push_unseparated(p.kind.ddl());
    }
    qb.push(")");
    qb.build().execute(&mut **tx).await?;
    QueryBuilder::new("CREATE INDEX ")
        .push(Identifier::new(format!("monitor_{id}_block_idx"))?)
        .push(" ON ")
        .push(table)
        .push(if kind == "event" {
            " (block_number, log_index, tx_hash)"
        } else {
            " (block_number, transaction_index, tx_hash)"
        })
        .build()
        .execute(&mut **tx)
        .await?;
    Ok(())
}
pub(crate) async fn drop_result_table(
    tx: &mut Transaction<'_, sqlx::Postgres>,
    id: i64,
) -> AppResult<()> {
    QueryBuilder::new("DROP TABLE IF EXISTS ")
        .push(Identifier::new(result_table_name(id)?)?)
        .push(" CASCADE")
        .build()
        .execute(&mut **tx)
        .await?;
    Ok(())
}

pub(crate) struct CallResultInput<'a> {
    pub block_hash: parseon_core::B256,
    pub transaction_index: u64,
    pub generation: i64,
    pub source_address: parseon_core::Address,
    pub tx_hash: TxHash,
    pub block_number: BlockNumber,
    pub params: &'a [DecodedValue],
}
pub(crate) struct EventResultInput<'a> {
    pub block_hash: parseon_core::B256,
    pub transaction_index: u64,
    pub generation: i64,
    pub source_address: parseon_core::Address,
    pub tx_hash: TxHash,
    pub log_index: u64,
    pub block_number: BlockNumber,
    pub params: &'a [DecodedValue],
}

fn push_values(qb: &mut QueryBuilder<sqlx::Postgres>, values: &[DecodedValue]) -> AppResult<()> {
    for v in values {
        qb.push(", ");
        match v {
            DecodedValue::Uint(v) => {
                qb.push_bind(BigDecimal::from_str(&v.to_string()).map_err(anyhow::Error::from)?)
            }
            DecodedValue::Int(v) => {
                qb.push_bind(BigDecimal::from_str(&v.to_string()).map_err(anyhow::Error::from)?)
            }
            DecodedValue::Sequence(_) | DecodedValue::TopicHash(_) => {
                qb.push_bind(sqlx::types::Json(v.canonical()))
            }
            DecodedValue::Bool(v) => qb.push_bind(*v),
            DecodedValue::Address(v) => qb.push_bind(v.as_slice()),
            DecodedValue::String(v) => qb.push_bind(v),
            DecodedValue::Bytes(v) => qb.push_bind(v.as_ref()),
        };
    }
    Ok(())
}
fn push_param_columns(qb: &mut QueryBuilder<sqlx::Postgres>, params: &[PgParam]) -> AppResult<()> {
    for p in params {
        qb.push(", ").push(Identifier::new(&p.column)?);
    }
    Ok(())
}

pub(crate) async fn insert_calls(
    conn: &mut PgConnection,
    id: i64,
    schema: &[StoredParam],
    inputs: &[CallResultInput<'_>],
) -> AppResult<()> {
    let params = postgres_params("call", schema)?;
    anyhow::ensure!(
        inputs.iter().all(|input| params.len() == input.params.len()),
        "parameter count mismatch"
    );
    let width = params.len() + 6;
    anyhow::ensure!(width <= BIND_LIMIT, "result row exceeds PostgreSQL bind limit");
    let table = Identifier::new(result_table_name(id)?)?;
    for chunk in inputs.chunks(BIND_LIMIT / width) {
        let mut qb = QueryBuilder::new("INSERT INTO ");
        qb.push(&table)
            .push(" (tx_hash,block_number,block_hash,transaction_index,generation,source_address");
        push_param_columns(&mut qb, &params)?;
        qb.push(") VALUES ");
        for (index, input) in chunk.iter().enumerate() {
            if index > 0 {
                qb.push(",");
            }
            qb.push("(")
                .push_bind(input.tx_hash.as_slice())
                .push(",")
                .push_bind(pg_types::to_i64(input.block_number, "block number")?)
                .push(",")
                .push_bind(input.block_hash.as_slice())
                .push(",")
                .push_bind(pg_types::to_i64(input.transaction_index, "transaction index")?)
                .push(",")
                .push_bind(input.generation)
                .push(",")
                .push_bind(input.source_address.as_slice());
            push_values(&mut qb, input.params)?;
            qb.push(")");
        }
        let inserted = qb.build().persistent(false).execute(&mut *conn).await?.rows_affected();
        anyhow::ensure!(inserted == u64::try_from(chunk.len())?, "result row count mismatch");
    }
    Ok(())
}
pub(crate) async fn insert_activity(
    conn: &mut PgConnection,
    id: i64,
    generation: i64,
    inputs: &[&parseon_core::activity::ActivityRecord],
) -> AppResult<()> {
    let table = Identifier::new(result_table_name(id)?)?;
    for chunk in inputs.chunks(BIND_LIMIT / 6) {
        let mut qb = QueryBuilder::new("INSERT INTO ");
        qb.push(&table).push(
            " (tx_hash,block_number,block_hash,transaction_index,generation,activity) VALUES ",
        );
        for (index, row) in chunk.iter().enumerate() {
            if index != 0 {
                qb.push(",");
            }
            qb.push("(")
                .push_bind(row.transaction_hash.as_slice())
                .push(",")
                .push_bind(pg_types::to_i64(row.block_number, "block number")?)
                .push(",")
                .push_bind(row.block_hash.as_slice())
                .push(",")
                .push_bind(pg_types::to_i64(row.transaction_index, "transaction index")?)
                .push(",")
                .push_bind(generation)
                .push(",")
                .push_bind(sqlx::types::Json(&row.activity))
                .push(")");
        }
        qb.build().persistent(false).execute(&mut *conn).await?;
    }
    Ok(())
}

pub(crate) async fn insert_events(
    conn: &mut PgConnection,
    id: i64,
    schema: &[StoredParam],
    inputs: &[EventResultInput<'_>],
) -> AppResult<()> {
    let params = postgres_params("event", schema)?;
    anyhow::ensure!(
        inputs.iter().all(|input| params.len() == input.params.len()),
        "parameter count mismatch"
    );
    let width = params.len() + 7;
    anyhow::ensure!(width <= BIND_LIMIT, "result row exceeds PostgreSQL bind limit");
    let table = Identifier::new(result_table_name(id)?)?;
    for chunk in inputs.chunks(BIND_LIMIT / width) {
        let mut qb = QueryBuilder::new("INSERT INTO ");
        qb.push(&table).push(" (tx_hash,log_index,block_number,block_hash,transaction_index,generation,source_address");
        push_param_columns(&mut qb, &params)?;
        qb.push(") VALUES ");
        for (index, input) in chunk.iter().enumerate() {
            if index > 0 {
                qb.push(",");
            }
            qb.push("(")
                .push_bind(input.tx_hash.as_slice())
                .push(",")
                .push_bind(pg_types::to_i64(input.log_index, "log index")?)
                .push(",")
                .push_bind(pg_types::to_i64(input.block_number, "block number")?)
                .push(",")
                .push_bind(input.block_hash.as_slice())
                .push(",")
                .push_bind(pg_types::to_i64(input.transaction_index, "transaction index")?)
                .push(",")
                .push_bind(input.generation)
                .push(",")
                .push_bind(input.source_address.as_slice());
            push_values(&mut qb, input.params)?;
            qb.push(")");
        }
        let inserted = qb.build().persistent(false).execute(&mut *conn).await?.rows_affected();
        anyhow::ensure!(inserted == u64::try_from(chunk.len())?, "result row count mismatch");
    }
    Ok(())
}

fn read_params(row: &PgRow, params: &[PgParam]) -> AppResult<serde_json::Value> {
    let mut map = serde_json::Map::new();
    for p in params {
        let value = match p.kind {
            PgColumnType::Json => {
                row.try_get::<sqlx::types::Json<serde_json::Value>, _>(p.column.as_str())?.0
            }
            PgColumnType::Numeric => row
                .try_get::<Option<BigDecimal>, _>(p.column.as_str())?
                .map_or(serde_json::Value::Null, |v| {
                    serde_json::Value::String(v.to_plain_string())
                }),
            PgColumnType::Bool => {
                serde_json::json!(row.try_get::<Option<bool>, _>(p.column.as_str())?)
            }
            PgColumnType::Text => {
                serde_json::json!(row.try_get::<Option<String>, _>(p.column.as_str())?)
            }
            PgColumnType::Bytea => row
                .try_get::<Option<Vec<u8>>, _>(p.column.as_str())?
                .map_or(serde_json::Value::Null, |v| {
                    serde_json::Value::String(format!("0x{}", alloy::hex::encode(v)))
                }),
        };
        map.insert(p.name.clone(), value);
    }
    Ok(serde_json::Value::Object(map))
}
pub(crate) async fn query_results(
    pool: &PgPool,
    id: i64,
    kind: &str,
    schema: &[StoredParam],
    query: ResultQuery,
) -> AppResult<Vec<ResultRecord>> {
    let params = postgres_params(kind, schema)?;
    let mut qb = QueryBuilder::new("SELECT * FROM ");
    qb.push(Identifier::new(result_table_name(id)?)?);
    qb.push(" WHERE block_number BETWEEN ")
        .push_bind(pg_types::to_i64(query.from_block, "from block")?)
        .push(" AND ")
        .push_bind(pg_types::to_i64(query.to_block, "to block")?);
    if let Some(tx_hash) = query.tx_hash {
        qb.push(" AND tx_hash = ").push_bind(tx_hash.to_vec());
    }
    let order = if kind == "event" { "log_index" } else { "transaction_index" };
    if let Some(after) = query.after {
        qb.push(" AND (block_number,")
            .push(order)
            .push(",tx_hash) < (")
            .push_bind(pg_types::to_i64(after.block_number, "after block")?)
            .push(",")
            .push_bind(after.index)
            .push(",")
            .push_bind(after.tx_hash.to_vec())
            .push(")");
    }
    if let Some(filter) = query.filter {
        use parseon_core::commands::ResultOperator;
        let index = filter.index;
        let value = filter.value;
        let p = params.get(index).ok_or_else(|| anyhow::anyhow!("unknown parameter index"))?;
        let op = match filter.op {
            ResultOperator::Eq => " = ",
            ResultOperator::Gt => " > ",
            ResultOperator::Gte => " >= ",
            ResultOperator::Lt => " < ",
            ResultOperator::Lte => " <= ",
        };
        qb.push(" AND ").push(Identifier::new(&p.column)?).push(op);
        let string = value.as_str().unwrap_or_default();
        match p.kind {
            PgColumnType::Bool => {
                qb.push_bind(value.as_bool().ok_or_else(|| anyhow::anyhow!("invalid boolean"))?);
            }
            PgColumnType::Numeric => {
                qb.push_bind(BigDecimal::from_str(string)?);
            }
            PgColumnType::Text => {
                qb.push_bind(string.to_owned());
            }
            PgColumnType::Bytea => {
                qb.push_bind(alloy::hex::decode(string)?);
            }
            PgColumnType::Json => anyhow::bail!("composite equality filters are unsupported"),
        }
    }
    qb.push(" ORDER BY block_number DESC,")
        .push(order)
        .push(" DESC,tx_hash DESC LIMIT ")
        .push_bind(i64::from(query.limit.get()) + 1);
    let rows = qb.build().fetch_all(pool).await?;
    rows.into_iter()
        .map(|row| {
            let params = read_params(&row, &params)?;
            let tx_hash = pg_types::b256(row.try_get("tx_hash")?, "transaction hash")?;
            let block_number = pg_types::from_i64(row.try_get("block_number")?, "block number")?;
            let identity = parseon_core::ports::storage::ResultIdentity {
                block_hash: row
                    .try_get::<Option<Vec<u8>>, _>("block_hash")?
                    .map(|v| pg_types::b256(&v, "block hash"))
                    .transpose()?,
                transaction_index: u64::try_from(row.try_get::<i64, _>("transaction_index")?).ok(),
                generation: row.try_get("generation")?,
            };
            if kind == "address_activity" {
                let activity = row.try_get::<sqlx::types::Json<_>, _>("activity")?.0;
                return Ok(ResultRecord::AddressActivity {
                    tx_hash,
                    block_number,
                    identity,
                    activity,
                });
            }
            let address = row
                .try_get::<Option<Vec<u8>>, _>("source_address")?
                .map(|v| pg_types::address(&v))
                .transpose()?;
            Ok(if kind == "call" {
                ResultRecord::Call { tx_hash, block_number, identity, from: address, params }
            } else {
                let log_index = pg_types::from_i64(row.try_get("log_index")?, "log index")?;
                ResultRecord::Event {
                    tx_hash,
                    log_index,
                    block_number,
                    identity,
                    emitter: address,
                    params,
                }
            })
        })
        .collect()
}

struct Identifier(String);
impl Identifier {
    fn new(v: impl Into<String>) -> AppResult<Self> {
        let v = v.into();
        if v.is_empty() || v.contains('\0') {
            anyhow::bail!("invalid SQL identifier");
        }
        Ok(Self(v))
    }
}
impl Display for Identifier {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "\"{}\"", self.0.replace('"', "\"\""))
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    #[test]
    fn table_name_uses_monitor_id() {
        assert_eq!(result_table_name(42).unwrap(), "monitor_42_results");
        assert!(result_table_name(0).is_err());
    }

    #[test]
    fn indexed_dynamic_params_store_topic_hashes_as_bytes() {
        let params = postgres_params(
            "event",
            &[StoredParam { name: "label".into(), sol_type: "string".into(), indexed: true }],
        )
        .unwrap();
        assert_eq!(params[0].kind, PgColumnType::Bytea);
    }

    #[test]
    fn long_and_reserved_abi_names_have_distinct_ordinal_columns() {
        let params = ["prefix".repeat(20), "prefix".repeat(21), "block_hash".into()]
            .map(|name| StoredParam { name, sol_type: "uint256".into(), indexed: false });
        let columns = postgres_params("call", &params).unwrap();
        assert_eq!(
            columns.iter().map(|p| p.column.as_str()).collect::<Vec<_>>(),
            ["p0", "p1", "p2"]
        );
    }
}
