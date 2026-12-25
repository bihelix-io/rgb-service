use super::{run_legacy_blocking, LegacyHttpError, LegacyState};
use axum::{
    extract::{Query, State},
    http::StatusCode,
    response::{IntoResponse, Response},
    Json,
};
use bdk_electrum::electrum_client::{self, ElectrumApi};
use bdk_esplora::esplora_client::{self, BlockingClient};
use bitcoin::{Address, ScriptBuf, Transaction, Txid, Witness};
use fjall::{KeyspaceCreateOptions, PersistMode, Readable, SingleWriterTxKeyspace};
use rgb_service_api::{Result, RgbServiceError};
use rgb_service_local::{normalize_electrum_url, ChainSource};
use serde::{Deserialize, Serialize};
use std::collections::{BTreeMap, BTreeSet};

const CHAIN_TIMEOUT_SECS: u8 = 5;

fn backend(err: impl std::fmt::Display) -> RgbServiceError {
    RgbServiceError::Backend(format!("legacy outgoing transfers: {err}"))
}

fn index(service: &super::LocalDaemonService) -> Result<SingleWriterTxKeyspace> {
    service
        .db
        .keyspace("legacy_outgoing_transfers", KeyspaceCreateOptions::default)
        .map_err(backend)
}

pub(super) fn unsigned_txid(tx: &Transaction) -> Txid {
    let mut tx = tx.clone();
    for input in &mut tx.input {
        input.script_sig = ScriptBuf::new();
        input.witness = Witness::new();
    }
    tx.compute_txid()
}

pub(super) fn remember_prepared(
    service: &super::LocalDaemonService,
    txid: Txid,
    sender: &str,
) -> Result<()> {
    let index = index(service)?;
    let key = format!("prepared:{txid}");
    let mut tx = service.db.write_tx();
    if tx.get(&index, key.as_bytes()).map_err(backend)?.as_deref() == Some(sender.as_bytes()) {
        return Ok(());
    }
    tx.insert(&index, key.as_bytes(), sender.as_bytes());
    tx.commit().map_err(backend)?;
    service.db.persist(PersistMode::SyncAll).map_err(backend)
}

pub(super) fn prepared_sender(
    service: &super::LocalDaemonService,
    txid: Txid,
) -> Result<Option<String>> {
    let key = format!("prepared:{txid}");
    index(service)?
        .get(key.as_bytes())
        .map_err(backend)?
        .map(|value| String::from_utf8(value.to_vec()).map_err(backend))
        .transpose()
}

pub(super) fn watch_script(tx: &Transaction) -> Result<&bitcoin::Script> {
    tx.output
        .iter()
        .rev()
        .map(|out| out.script_pubkey.as_script())
        .find(|script| !script.is_empty() && !script.is_op_return())
        .ok_or_else(|| {
            RgbServiceError::InvalidRequest("legacy transfer has no trackable output".to_owned())
        })
}

pub(super) fn record_pending(
    service: &super::LocalDaemonService,
    senders: &BTreeSet<String>,
    txid: Txid,
    script: &bitcoin::Script,
) -> Result<()> {
    let index = index(service)?;
    let mut tx = service.db.write_tx();
    let mut changed = false;
    for sender in senders {
        let pending = format!("pending:{sender}:{txid}");
        let confirmed = format!("confirmed:{sender}:{txid}");
        if tx
            .get(&index, confirmed.as_bytes())
            .map_err(backend)?
            .is_none()
            && tx
                .get(&index, pending.as_bytes())
                .map_err(backend)?
                .is_none()
        {
            tx.insert(&index, pending.as_bytes(), script.as_bytes());
            changed = true;
        }
    }
    if changed {
        tx.commit().map_err(backend)?;
        service.db.persist(PersistMode::SyncAll).map_err(backend)?;
    }
    Ok(())
}

fn esplora(url: &str) -> BlockingClient {
    esplora_client::Builder::new(url)
        .timeout(u64::from(CHAIN_TIMEOUT_SECS))
        .max_retries(0)
        .build_blocking()
}

fn electrum(url: &str) -> Result<electrum_client::Client> {
    let config = electrum_client::ConfigBuilder::new()
        .timeout(Some(CHAIN_TIMEOUT_SECS))
        .retry(0)
        .build();
    electrum_client::Client::from_config(&normalize_electrum_url(url), config).map_err(backend)
}

fn chain_transactions(
    service: &super::LocalDaemonService,
    txids: &BTreeSet<Txid>,
) -> Result<BTreeMap<Txid, Transaction>> {
    let mut transactions = BTreeMap::new();
    if txids.is_empty() {
        return Ok(transactions);
    }
    match service.chain_source() {
        ChainSource::Electrum(config) => {
            let client = electrum(&config.url)?;
            let txids: Vec<_> = txids.iter().collect();
            for batch in txids.chunks(crate::ELECTRUM_UTXO_BATCH_SIZE) {
                let fetched = client
                    .batch_transaction_get(batch.iter().copied())
                    .map_err(backend)?;
                for tx in fetched {
                    transactions.insert(tx.compute_txid(), tx);
                }
            }
        }
        ChainSource::Esplora(config) => {
            let client = esplora(&config.url);
            for txid in txids {
                if let Some(tx) = client.get_tx(txid).map_err(backend)? {
                    transactions.insert(tx.compute_txid(), tx);
                }
            }
        }
    }
    if let Some(missing) = txids.iter().find(|txid| !transactions.contains_key(*txid)) {
        return Err(backend(format!("chain transaction {missing} not found")));
    }
    Ok(transactions)
}

// Callbacks without a prepared sender can only be attributed using the spent outputs,
// not the request's descriptor or the new transaction's recipients.
pub(super) fn registered_input_senders(
    service: &super::LocalDaemonService,
    tx: &Transaction,
) -> Result<BTreeSet<String>> {
    let prev_txs = chain_transactions(
        service,
        &tx.input
            .iter()
            .map(|input| input.previous_output.txid)
            .collect(),
    )?;
    let network = service.network()?;
    let mut senders = BTreeSet::new();
    for input in &tx.input {
        let prevout = input.previous_output;
        let output = prev_txs
            .get(&prevout.txid)
            .and_then(|tx| tx.output.get(prevout.vout as usize))
            .ok_or_else(|| backend(format!("missing previous output {prevout}")))?;
        if let Ok(address) = Address::from_script(&output.script_pubkey, network) {
            if let Some(sender) = registered_sender(service, &address.to_string())? {
                senders.insert(sender);
            }
        }
    }
    Ok(senders)
}

fn registered_sender(service: &super::LocalDaemonService, address: &str) -> Result<Option<String>> {
    let Some(account_id) = service.resolve_legacy_account_id_for_address(address)? else {
        return Ok(None);
    };
    let desc = service
        .resolve_legacy_desc_for_account_id(&account_id)?
        .ok_or_else(|| {
            backend(format!(
                "address mapping has no descriptor for {account_id}"
            ))
        })?;
    Ok(Some(super::legacy_account_id(&desc)))
}

fn chain_confirmed(
    service: &super::LocalDaemonService,
    pending: &BTreeMap<Txid, ScriptBuf>,
) -> Result<BTreeSet<Txid>> {
    let mut confirmed = BTreeSet::new();
    if pending.is_empty() {
        return Ok(confirmed);
    }
    match service.chain_source() {
        ChainSource::Electrum(config) => {
            return electrum_confirmed(&electrum(&config.url)?, pending);
        }
        ChainSource::Esplora(config) => {
            let client = esplora(&config.url);
            for txid in pending.keys() {
                match client.get_tx_status(txid) {
                    Ok(status) if status.confirmed => {
                        confirmed.insert(*txid);
                    }
                    Ok(_) | Err(esplora_client::Error::HttpResponse { status: 404, .. }) => {}
                    Err(err) => return Err(backend(err)),
                }
            }
        }
    }
    Ok(confirmed)
}

fn electrum_confirmed(
    client: &electrum_client::Client,
    pending: &BTreeMap<Txid, ScriptBuf>,
) -> Result<BTreeSet<Txid>> {
    let mut by_script = BTreeMap::<_, BTreeSet<_>>::new();
    for (txid, script) in pending {
        by_script
            .entry(script.as_script())
            .or_default()
            .insert(*txid);
    }
    let by_script: Vec<_> = by_script.into_iter().collect();
    let mut confirmed = BTreeSet::new();
    for batch in by_script.chunks(crate::ELECTRUM_UTXO_BATCH_SIZE) {
        let histories = client
            .batch_script_get_history(batch.iter().map(|(script, _)| *script))
            .map_err(backend)?;
        if histories.len() != batch.len() {
            return Err(backend("incomplete Electrum script history response"));
        }
        for ((_, txids), history) in batch.iter().zip(histories) {
            confirmed.extend(history.into_iter().filter_map(|entry| {
                (entry.height > 0 && txids.contains(&entry.tx_hash)).then_some(entry.tx_hash)
            }));
        }
    }
    Ok(confirmed)
}

fn wait_confirm(service: &super::LocalDaemonService, sender: &str) -> Result<bool> {
    let index = index(service)?;
    let prefix = format!("pending:{sender}:");
    let mut pending = BTreeMap::new();
    for item in index.as_ref().prefix(prefix.as_bytes()) {
        let (key, script) = item.into_inner().map_err(backend)?;
        let txid = std::str::from_utf8(&key[prefix.len()..])
            .map_err(backend)?
            .parse()
            .map_err(backend)?;
        pending.insert(txid, ScriptBuf::from_bytes(script.to_vec()));
    }
    let confirmed = chain_confirmed(service, &pending)?;
    if !confirmed.is_empty() {
        let mut tx = service.db.write_tx();
        for txid in &confirmed {
            tx.remove(&index, format!("pending:{sender}:{txid}").as_bytes());
            tx.insert(
                &index,
                format!("confirmed:{sender}:{txid}").as_bytes(),
                b"1",
            );
        }
        tx.commit().map_err(backend)?;
        service.db.persist(PersistMode::SyncAll).map_err(backend)?;
    }
    // Recheck the prefix after confirmation so a concurrent broadcast is visible.
    index
        .as_ref()
        .prefix(prefix.as_bytes())
        .next()
        .map(|item| item.key().map_err(backend))
        .transpose()
        .map(|key| key.is_some())
}

#[derive(Deserialize)]
pub(super) struct StatusQuery {
    addr: String,
}

#[derive(Serialize)]
struct WalletStatus {
    wait_confirm: bool,
}

pub(super) async fn status(
    State(state): State<LegacyState>,
    Query(query): Query<StatusQuery>,
) -> std::result::Result<Response, LegacyHttpError> {
    run_legacy_blocking("legacy status", move || {
        let network = state.service.network()?;
        let addr = query
            .addr
            .parse::<Address<bitcoin::address::NetworkUnchecked>>()
            .and_then(|addr| addr.require_network(network))
            .map_err(|err| RgbServiceError::InvalidRequest(err.to_string()))?
            .to_string();
        let Some(sender) = registered_sender(&state.service, &addr)? else {
            // wallet-service-v2's AddressUnregistered discriminant.
            return Ok((
                StatusCode::BAD_REQUEST,
                Json(serde_json::json!({
                    "code": 9,
                    "message": format!("address unregistered: {addr}"),
                })),
            )
                .into_response());
        };
        Ok(Json(WalletStatus {
            wait_confirm: wait_confirm(&state.service, &sender)?,
        })
        .into_response())
    })
    .await
}

pub(crate) fn import_pending(
    service: &super::LocalDaemonService,
    txids: BTreeSet<Txid>,
    apply: bool,
) -> Result<()> {
    let txs = chain_transactions(service, &txids)?;
    let watches = txs
        .iter()
        .map(|(id, tx)| Ok((*id, watch_script(tx)?.to_owned())))
        .collect::<Result<BTreeMap<_, _>>>()?;
    let confirmed = chain_confirmed(service, &watches)?;
    let mut verified = Vec::new();
    for (txid, tx) in &txs {
        if confirmed.contains(txid) {
            println!("legacy outgoing txid={txid} status=confirmed skipped");
            continue;
        }
        let senders = registered_input_senders(service, tx)?;
        if senders.is_empty() {
            return Err(RgbServiceError::NotFound(format!(
                "no registered sender for {txid}"
            )));
        }
        verified.push((*txid, senders));
    }
    for (txid, senders) in verified {
        if apply {
            record_pending(service, &senders, txid, watches[&txid].as_script())?;
        }
        println!(
            "legacy outgoing txid={txid} status=pending senders={} applied={apply}",
            senders.len()
        );
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;
    use axum::{
        body::{to_bytes, Body},
        extract::ConnectInfo,
        http::Request,
        routing::{get, post},
        Extension, Router,
    };
    use bitcoin::{
        absolute::LockTime, consensus::serialize, transaction::Version, Amount, Network, OutPoint,
        TxIn, TxOut,
    };
    use std::{
        net::SocketAddr,
        sync::{
            atomic::{AtomicU8, Ordering},
            Arc,
        },
    };
    use tower::ServiceExt;

    #[test]
    fn electrum_status_batches_and_matches_the_watched_txid() {
        use std::io::{BufRead, BufReader, Write};

        let first: Txid = "11".repeat(32).parse().unwrap();
        let second: Txid = "22".repeat(32).parse().unwrap();
        let unrelated: Txid = "33".repeat(32).parse().unwrap();
        let listener = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
        let url = format!("tcp://{}", listener.local_addr().unwrap());
        let server = std::thread::spawn(move || {
            let (socket, _) = listener.accept().unwrap();
            socket
                .set_read_timeout(Some(std::time::Duration::from_secs(2)))
                .unwrap();
            let mut stream = BufReader::new(socket);
            let mut requests = Vec::new();
            for _ in 0..2 {
                let mut line = String::new();
                stream.read_line(&mut line).unwrap();
                let req: serde_json::Value = serde_json::from_str(&line).unwrap();
                assert_eq!(req["method"], "blockchain.scripthash.get_history");
                requests.push(req);
            }
            let histories = [
                serde_json::json!([{"tx_hash": first, "height": 100}]),
                serde_json::json!([{"tx_hash": second, "height": 0}, {"tx_hash": unrelated, "height": 100}]),
            ];
            for (req, result) in requests.into_iter().zip(histories).rev() {
                writeln!(
                    stream.get_mut(),
                    "{}",
                    serde_json::json!({"id": req["id"], "result": result})
                )
                .unwrap();
            }
        });
        let watches = BTreeMap::from([
            (first, ScriptBuf::from_bytes(vec![0x51])),
            (second, ScriptBuf::from_bytes(vec![0x52])),
        ]);
        assert_eq!(
            electrum_confirmed(&electrum(&url).unwrap(), &watches).unwrap(),
            BTreeSet::from([first])
        );
        server.join().unwrap();
    }

    fn transaction(input: OutPoint, script_pubkey: ScriptBuf) -> Transaction {
        Transaction {
            version: Version::TWO,
            lock_time: LockTime::ZERO,
            input: vec![TxIn {
                previous_output: input,
                ..TxIn::default()
            }],
            output: vec![TxOut {
                value: Amount::from_sat(1_000),
                script_pubkey,
            }],
        }
    }

    async fn get_status(app: &Router, address: &Address) -> (StatusCode, serde_json::Value) {
        let response = app
            .clone()
            .oneshot(
                Request::builder()
                    .uri(format!("/v3/status?addr={address}"))
                    .body(Body::empty())
                    .unwrap(),
            )
            .await
            .unwrap();
        let status = response.status();
        let bytes = to_bytes(response.into_body(), 4096).await.unwrap();
        (status, serde_json::from_slice(&bytes).unwrap())
    }

    #[tokio::test]
    async fn legacy_status_follows_successful_outgoing_broadcasts_and_confirmation() {
        let owner = Address::p2wsh(&ScriptBuf::from_bytes(vec![0x51]), Network::Bitcoin);
        let recipient = Address::p2wsh(&ScriptBuf::from_bytes(vec![0x52]), Network::Bitcoin);
        let prev = transaction(OutPoint::null(), owner.script_pubkey());
        let tx = transaction(
            OutPoint::new(prev.compute_txid(), 0),
            recipient.script_pubkey(),
        );
        let txid = tx.compute_txid();
        let prev_bytes = serialize(&prev);
        let tx_bytes = serialize(&tx);
        let phase = Arc::new(AtomicU8::new(0));
        let mock = Router::new()
            .route(
                &format!("/tx/{}/raw", prev.compute_txid()),
                get(move || {
                    let bytes = prev_bytes.clone();
                    async move { bytes }
                }),
            )
            .route(
                "/tx",
                post({
                    let phase = phase.clone();
                    move || {
                        let phase = phase.clone();
                        async move {
                            if phase.load(Ordering::SeqCst) == 0 {
                                (StatusCode::BAD_REQUEST, "broadcast failed".to_string())
                            } else {
                                (StatusCode::OK, txid.to_string())
                            }
                        }
                    }
                }),
            )
            .route(
                &format!("/tx/{txid}/raw"),
                get(move || {
                    let bytes = tx_bytes.clone();
                    async move { bytes }
                }),
            )
            .route(
                &format!("/tx/{txid}/status"),
                get({
                    let phase = phase.clone();
                    move || {
                        let phase = phase.clone();
                        async move {
                            if phase.load(Ordering::SeqCst) == 2 {
                                return StatusCode::SERVICE_UNAVAILABLE.into_response();
                            }
                            if phase.load(Ordering::SeqCst) == 4 {
                                return StatusCode::NOT_FOUND.into_response();
                            }
                            Json(
                                serde_json::json!({"confirmed": phase.load(Ordering::SeqCst) == 3}),
                            )
                            .into_response()
                        }
                    }
                }),
            );
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let url = format!("http://{}", listener.local_addr().unwrap());
        let server = tokio::spawn(async move { axum::serve(listener, mock).await.unwrap() });
        let data_dir = std::env::temp_dir().join(format!(
            "rgb-service-legacy-outgoing-test-{}-{}",
            std::process::id(),
            crate::now_ms()
        ));
        let config = crate::LegacyConfig {
            enabled: true,
            ..Default::default()
        };
        let service = Arc::new(
            crate::LocalDaemonService::new(crate::DaemonConfig {
                service: crate::ServiceConfig {
                    external_rgb: Default::default(),
                    bind: "127.0.0.1:0".parse().unwrap(),
                    network: "mainnet".to_owned(),
                    data_dir: data_dir.clone(),
                    esplora_url: url,
                    recovery_scan_interval_secs: None,
                },
                legacy: config.clone(),
                daemon_rna: crate::DaemonRnaConfig {
                    issue_fee: 1_000,
                    transfer_fee: 100,
                    query_fee: 1,
                },
            })
            .await
            .unwrap(),
        );
        let sender = super::super::legacy_account_id("test-sender");
        for (address, desc) in [(&owner, "test-sender"), (&recipient, "test-recipient")] {
            let id = super::super::legacy_account_id(desc);
            service.put_legacy_account_desc(&id, desc).unwrap();
            service
                .put_legacy_address_account(&address.to_string(), &id)
                .unwrap();
        }

        let app = Router::new()
            .nest("/v3", super::super::router(service.clone(), config))
            .layer(Extension(ConnectInfo(
                "127.0.0.1:12345".parse::<SocketAddr>().unwrap(),
            )));
        let empty = (StatusCode::OK, serde_json::json!({"wait_confirm": false}));
        let pending = (StatusCode::OK, serde_json::json!({"wait_confirm": true}));
        let other_prepared = transaction(
            OutPoint::new(prev.compute_txid(), 1),
            recipient.script_pubkey(),
        );
        remember_prepared(&service, other_prepared.compute_txid(), &sender).unwrap();
        assert_eq!(get_status(&app, &owner).await, empty);

        let tx_hex = serialize(&tx)
            .iter()
            .map(|b| format!("{b:02x}"))
            .collect::<String>();
        let callback = || {
            Request::post("/v3/transfer/callback")
                .header("content-type", "application/json")
                .body(Body::from(serde_json::json!({"tx": tx_hex}).to_string()))
                .unwrap()
        };
        assert_eq!(
            app.clone().oneshot(callback()).await.unwrap().status(),
            StatusCode::INTERNAL_SERVER_ERROR
        );
        assert_eq!(get_status(&app, &owner).await, empty);

        phase.store(1, Ordering::SeqCst);
        let run_import = |apply| {
            let service = service.clone();
            tokio::task::spawn_blocking(move || {
                import_pending(&service, BTreeSet::from([txid]), apply)
            })
        };
        run_import(false).await.unwrap().unwrap();
        assert_eq!(get_status(&app, &owner).await, empty);
        run_import(true).await.unwrap().unwrap();
        assert_eq!(get_status(&app, &owner).await, pending);
        let mut clear_import = service.db.write_tx();
        clear_import.remove(
            &index(&service).unwrap(),
            format!("pending:{sender}:{txid}").as_bytes(),
        );
        clear_import.commit().unwrap();
        assert_eq!(
            app.clone().oneshot(callback()).await.unwrap().status(),
            StatusCode::OK
        );
        assert_eq!(get_status(&app, &owner).await, pending);
        assert_eq!(get_status(&app, &recipient).await, empty);

        phase.store(4, Ordering::SeqCst);
        assert_eq!(get_status(&app, &owner).await, pending);

        phase.store(2, Ordering::SeqCst);
        assert_eq!(
            get_status(&app, &owner).await.0,
            StatusCode::INTERNAL_SERVER_ERROR
        );
        phase.store(3, Ordering::SeqCst);
        assert_eq!(get_status(&app, &owner).await, empty);
        run_import(true).await.unwrap().unwrap();
        assert_eq!(get_status(&app, &owner).await, empty);

        // Replaying a callback must not turn a confirmed transfer into pending again.
        phase.store(1, Ordering::SeqCst);
        assert_eq!(
            app.clone().oneshot(callback()).await.unwrap().status(),
            StatusCode::OK
        );
        assert_eq!(get_status(&app, &owner).await, empty);
        let unregistered = Address::p2wsh(&ScriptBuf::from_bytes(vec![0x53]), Network::Bitcoin);
        let (status, error) = get_status(&app, &unregistered).await;
        assert_eq!(status, StatusCode::BAD_REQUEST);
        assert_eq!(error["code"], 9);

        server.abort();
        drop(app);
        drop(service);
        std::fs::remove_dir_all(data_dir).unwrap();
    }
}
