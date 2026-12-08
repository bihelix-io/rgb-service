use anyhow::{ensure, Context, Result};
use bitcoin::{OutPoint, Transaction};
use std::collections::BTreeSet;

pub(crate) fn enforce(
    tx: &Transaction,
    max_fee_sats: u64,
    mut input_value: impl FnMut(usize, OutPoint) -> Result<u64>,
) -> Result<u64> {
    ensure!(
        !tx.input.is_empty() && !tx.output.is_empty(),
        "BTC_WITHDRAWAL_EMPTY_TRANSACTION"
    );
    let mut seen = BTreeSet::new();
    let mut input_total = 0u64;
    for (index, input) in tx.input.iter().enumerate() {
        let prevout = input.previous_output;
        ensure!(
            !prevout.is_null() && seen.insert(prevout),
            "BTC_WITHDRAWAL_INVALID_PREVOUT"
        );
        input_total = input_total
            .checked_add(input_value(index, prevout)?)
            .context("BTC_WITHDRAWAL_INPUT_VALUE_OVERFLOW")?;
    }
    let output_total = tx.output.iter().try_fold(0u64, |total, output| {
        total
            .checked_add(output.value.to_sat())
            .context("BTC_WITHDRAWAL_OUTPUT_VALUE_OVERFLOW")
    })?;
    let fee = input_total
        .checked_sub(output_total)
        .context("BTC_WITHDRAWAL_INVALID_FEE")?;
    ensure!(fee <= max_fee_sats, "BTC_WITHDRAWAL_FEE_EXCEEDS_RESERVE");
    Ok(fee)
}

pub(crate) fn verified_input_value(parent: &Transaction, prevout: OutPoint) -> Result<u64> {
    ensure!(
        parent.compute_txid() == prevout.txid,
        "BTC_WITHDRAWAL_PREVOUT_TXID_MISMATCH"
    );
    let output = parent
        .output
        .get(prevout.vout as usize)
        .context("BTC_WITHDRAWAL_PREVOUT_NOT_FOUND")?;
    Ok(output.value.to_sat())
}

#[cfg(test)]
mod tests {
    use super::*;
    use bitcoin::{
        absolute::LockTime, hashes::Hash, transaction::Version, Amount, ScriptBuf, TxIn, TxOut,
        Txid,
    };

    fn transaction(amounts: &[u64]) -> Transaction {
        Transaction {
            version: Version::TWO,
            lock_time: LockTime::ZERO,
            input: vec![TxIn {
                previous_output: OutPoint::new(Txid::from_byte_array([1; 32]), 1),
                ..TxIn::default()
            }],
            output: amounts
                .iter()
                .map(|amount| TxOut {
                    value: Amount::from_sat(*amount),
                    script_pubkey: ScriptBuf::new(),
                })
                .collect(),
        }
    }

    #[test]
    fn counts_change_and_rejects_a_fee_one_sat_over_the_cap() {
        let tx = transaction(&[8_000, 1_360]);
        assert_eq!(enforce(&tx, 640, |_, _| Ok(10_000)).unwrap(), 640);
        let err = enforce(&tx, 639, |_, _| Ok(10_000)).unwrap_err();
        assert_eq!(err.to_string(), "BTC_WITHDRAWAL_FEE_EXCEEDS_RESERVE");
    }

    #[test]
    fn rejects_unavailable_and_duplicate_inputs() {
        let mut tx = transaction(&[9_000]);
        assert!(enforce(&tx, 2_000, |_, _| anyhow::bail!("lookup failed")).is_err());
        tx.input.push(tx.input[0].clone());
        assert!(enforce(&tx, 2_000, |_, _| Ok(10_000)).is_err());
    }

    #[test]
    fn a_parent_must_match_the_spent_txid() {
        let parent = transaction(&[2_000, 8_000]);
        let prevout = OutPoint::new(parent.compute_txid(), 1);
        assert_eq!(verified_input_value(&parent, prevout).unwrap(), 8_000);
        assert!(verified_input_value(&transaction(&[2_000, 1]), prevout).is_err());
    }
}
