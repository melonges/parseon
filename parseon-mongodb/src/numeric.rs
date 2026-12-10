use std::str::FromStr;

use alloy::dyn_abi::DynSolType;
use alloy::primitives::{I256, U256};
use anyhow::Context;
use futures_util::TryStreamExt;
use mongodb::Database;
use mongodb::bson::{Binary, Bson, Document, doc, spec::BinarySubtype};
use parseon_core::DecodedValue;
use parseon_core::abi::parse_abi_type;

fn binary(bytes: [u8; 32]) -> Bson {
    Bson::Binary(Binary { subtype: BinarySubtype::Generic, bytes: bytes.to_vec() })
}

fn signed_key(value: I256) -> Bson {
    let mut bytes = value.into_raw().to_be_bytes::<32>();
    bytes[0] ^= 0x80;
    binary(bytes)
}

pub(crate) fn key(ty: &DynSolType, decimal: &str) -> anyhow::Result<Bson> {
    match ty {
        DynSolType::Uint(_) => Ok(binary(U256::from_str_radix(decimal, 10)?.to_be_bytes())),
        DynSolType::Int(_) => Ok(signed_key(I256::from_str(decimal)?)),
        _ => anyhow::bail!("numeric sort key requires an integer ABI type"),
    }
}

pub(crate) fn keys(values: &[DecodedValue]) -> Document {
    values
        .iter()
        .enumerate()
        .filter_map(|(index, value)| {
            let value = match value {
                DecodedValue::Uint(value) => binary(value.to_be_bytes()),
                DecodedValue::Int(value) => signed_key(*value),
                _ => return None,
            };
            Some((format!("p{index}"), value))
        })
        .collect()
}

pub(crate) async fn migrate(db: &Database) -> anyhow::Result<()> {
    let monitors = db.collection::<Document>("monitors");
    let results = db.collection::<Document>("results");
    let pending = doc! {"numeric_keys":{"$exists":false}};
    let mut definitions =
        monitors.find(doc! {}).projection(doc! {"id":1,"kind":1,"param_schema":1}).await?;
    while let Some(monitor) = definitions.try_next().await? {
        let mut params = Vec::new();
        for (index, param) in monitor.get_array("param_schema")?.iter().enumerate() {
            let param = param.as_document().context("invalid stored ABI parameter")?;
            let ty = parse_abi_type(param.get_str("sol_type")?)?;
            if matches!(ty, DynSolType::Uint(_) | DynSolType::Int(_)) {
                params.push((format!("p{index}"), param.get_str("name")?.to_owned(), ty));
            }
        }
        let mut filter = pending.clone();
        filter.insert("monitor_id", monitor.get_i64("id")?);
        filter.insert("kind", monitor.get_str("kind")?);
        if params.is_empty() {
            results.update_many(filter, doc! {"$set":{"numeric_keys":{}}}).await?;
            continue;
        }
        let mut rows = results.find(filter).projection(doc! {"params":1}).batch_size(200).await?;
        let mut updates = Vec::new();
        while let Some(row) = rows.try_next().await? {
            let stored = row.get_document("params")?;
            let mut keys = Document::new();
            for (field, name, ty) in &params {
                keys.insert(field, key(ty, stored.get_str(name)?)?);
            }
            updates.push(doc!{"q":{"_id":row.get("_id").context("missing result id")?,"numeric_keys":{"$exists":false}},"u":{"$set":{"numeric_keys":keys}}});
            if updates.len() == 200 {
                flush(db, std::mem::take(&mut updates)).await?;
            }
        }
        if !updates.is_empty() {
            flush(db, updates).await?;
        }
    }
    anyhow::ensure!(
        results.find_one(pending).projection(doc! {"_id":1}).await?.is_none(),
        "numeric migration found results without a monitor definition"
    );
    Ok(())
}

async fn flush(db: &Database, updates: Vec<Document>) -> anyhow::Result<()> {
    let result = db.run_command(doc! {"update":"results","ordered":true,"updates":updates}).await?;
    anyhow::ensure!(
        !result.contains_key("writeErrors") && !result.contains_key("writeConcernError"),
        "MongoDB could not persist all numeric sort keys"
    );
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;
    #[test]
    fn sort_keys_preserve_unsigned_and_signed_256_bit_order() {
        for (ty, numbers) in [
            (
                DynSolType::Uint(256),
                vec![U256::ZERO.to_string(), "9".into(), "10".into(), U256::MAX.to_string()],
            ),
            (
                DynSolType::Int(256),
                vec![
                    I256::MIN.to_string(),
                    "-10".into(),
                    "-1".into(),
                    "0".into(),
                    "10".into(),
                    I256::MAX.to_string(),
                ],
            ),
        ] {
            let keys = numbers
                .iter()
                .map(|n| match key(&ty, n).unwrap() {
                    Bson::Binary(binary) => binary.bytes,
                    _ => unreachable!(),
                })
                .collect::<Vec<_>>();
            assert!(keys.iter().all(|key| key.len() == 32));
            assert!(keys.windows(2).all(|pair| pair[0] < pair[1]));
        }
    }
}
