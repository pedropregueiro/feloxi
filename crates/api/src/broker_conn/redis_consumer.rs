use std::time::Duration;

use fred::prelude::*;
use tokio_util::sync::CancellationToken;
use uuid::Uuid;

use super::kombu;
use super::pipeline;
use crate::state::AppState;

/// Draining removes messages from the broker, so it's opt-in. Events normally
/// arrive over pub/sub and don't need it.
const DEFAULT_DRAIN_MAX_MESSAGES: usize = 0;

pub async fn run_redis_consumer(
    state: AppState,
    tenant_id: Uuid,
    config_id: Uuid,
    broker_url: String,
    cancel: CancellationToken,
) {
    tracing::info!(%tenant_id, %config_id, "Starting Redis broker consumer");

    let broker = RedisBrokerUrl::parse(&broker_url);
    let redis_config = match Config::from_url(&broker.url) {
        Ok(c) => c,
        Err(e) => {
            let err = common::redact::redact_url_credentials(&format!("Invalid Redis URL: {e}"));
            tracing::error!(%config_id, "{}", err);
            let _ = db::postgres::broker_configs::update_broker_config_status(
                &state.pg,
                config_id,
                "error",
                Some(&err),
            )
            .await;
            return;
        }
    };

    let mut builder = Builder::from_config(redis_config.clone());
    builder.set_policy(ReconnectPolicy::new_exponential(0, 100, 30_000, 2));
    let client = match builder.build_pool(3) {
        Ok(c) => c,
        Err(e) => {
            let err = format!("Failed to build Redis client: {e}");
            tracing::error!(%config_id, "{}", err);
            let _ = db::postgres::broker_configs::update_broker_config_status(
                &state.pg,
                config_id,
                "error",
                Some(&err),
            )
            .await;
            return;
        }
    };

    if let Err(e) = client.init().await {
        let err = common::redact::redact_url_credentials(&format!(
            "Failed to connect to Redis broker: {e}"
        ));
        tracing::error!(%config_id, "{}", err);
        let _ = db::postgres::broker_configs::update_broker_config_status(
            &state.pg,
            config_id,
            "error",
            Some(&err),
        )
        .await;
        return;
    }

    let subscriber = {
        let mut sub_builder = Builder::from_config(redis_config);
        sub_builder.set_policy(ReconnectPolicy::new_exponential(0, 100, 30_000, 2));
        let pubsub_capacity = std::env::var("FP_PUBSUB_CHANNEL_CAPACITY")
            .ok()
            .and_then(|v| v.parse().ok())
            .unwrap_or(10_000);
        sub_builder.set_performance_config(PerformanceConfig {
            broadcast_channel_capacity: pubsub_capacity,
            ..Default::default()
        });
        match sub_builder.build_subscriber_client() {
            Ok(s) => s,
            Err(e) => {
                let err = format!("Failed to build subscriber client: {e}");
                tracing::error!(%config_id, "{}", err);
                let _ = client.quit().await;
                let _ = db::postgres::broker_configs::update_broker_config_status(
                    &state.pg,
                    config_id,
                    "error",
                    Some(&err),
                )
                .await;
                return;
            }
        }
    };

    if let Err(e) = subscriber.init().await {
        let err =
            common::redact::redact_url_credentials(&format!("Failed to connect subscriber: {e}"));
        tracing::error!(%config_id, "{}", err);
        let _ = client.quit().await;
        let _ = db::postgres::broker_configs::update_broker_config_status(
            &state.pg,
            config_id,
            "error",
            Some(&err),
        )
        .await;
        return;
    }

    let _manage_handle = subscriber.manage_subscriptions();

    let db_number = parse_redis_db(&broker.url);
    let pattern_with_db = broker.key(&format!("/{db_number}.celeryev/*"));
    let pattern_plain = broker.key("/celeryev/*");

    if let Err(e) =
        subscriber.psubscribe::<Vec<String>>(vec![pattern_with_db.clone(), pattern_plain]).await
    {
        tracing::warn!(%config_id, "psubscribe failed: {e}");
    }

    tracing::info!(%config_id, %db_number, "Subscribed to celeryev pubsub channels");

    let _ = db::postgres::broker_configs::update_broker_config_status(
        &state.pg,
        config_id,
        "connected",
        None,
    )
    .await;

    tracing::info!(%config_id, "Connected to Redis broker");

    let mut message_rx = subscriber.message_rx();
    let flush_secs = env_or("FP_FLUSH_INTERVAL_SECS", 1u64);
    let drain_secs = env_or("FP_DRAIN_INTERVAL_SECS", 30u64);
    let drain_max: usize = env_or("FP_DRAIN_MAX_MESSAGES", DEFAULT_DRAIN_MAX_MESSAGES);
    tracing::info!(%config_id, enabled = drain_max > 0, drain_max, "List queue drain");
    let stats_secs = env_or("FP_STATS_INTERVAL_SECS", 30u64);
    let task_batch_cap: usize = env_or("FP_TASK_BATCH_SIZE", 100usize);
    let worker_batch_cap: usize = env_or("FP_WORKER_BATCH_SIZE", 20usize);
    let mut task_batch = Vec::with_capacity(task_batch_cap);
    let mut worker_batch = Vec::with_capacity(worker_batch_cap);
    let mut flush_interval = tokio::time::interval(Duration::from_secs(flush_secs));
    let mut events_since_log: u64 = 0;
    let mut last_stats = tokio::time::Instant::now();
    let mut last_drain = tokio::time::Instant::now();

    loop {
        tokio::select! {
            biased;

            _ = cancel.cancelled() => {
                tracing::info!(%config_id, "Redis consumer shutting down");
                break;
            }
            msg = message_rx.recv() => {
                match msg {
                    Ok(message) => {
                        let payload: String = match message.value.convert() {
                            Ok(s) => s,
                            Err(_) => continue,
                        };

                        let parse_fails = process_pubsub_payload(&payload, &mut task_batch, &mut worker_batch);
                        if parse_fails > 0 {
                            let _ = db::redis::cache::incr_pipeline_counter(&state.redis, "events_parse_failed", parse_fails).await;
                        }

                        if task_batch.len() >= task_batch_cap {
                            let events = std::mem::take(&mut task_batch);
                            events_since_log += events.len() as u64;
                            pipeline::ingest_raw_task_events(
                                &state, tenant_id, config_id, "celery", events,
                            ).await;
                        }
                        if worker_batch.len() >= worker_batch_cap {
                            let events = std::mem::take(&mut worker_batch);
                            events_since_log += events.len() as u64;
                            pipeline::ingest_raw_worker_events(
                                &state, tenant_id, config_id, events,
                            ).await;
                        }
                    }
                    Err(tokio::sync::broadcast::error::RecvError::Lagged(n)) => {
                        tracing::warn!(%config_id, skipped = n, "PubSub receiver lagged");
                    }
                    Err(tokio::sync::broadcast::error::RecvError::Closed) => {
                        tracing::warn!(%config_id, "PubSub message stream closed");
                        break;
                    }
                }
            }
            _ = flush_interval.tick() => {
                flush_batches(
                    &state, tenant_id, config_id,
                    &mut task_batch, &mut worker_batch,
                    &mut events_since_log,
                ).await;

                if last_drain.elapsed() >= Duration::from_secs(drain_secs) {
                    drain_list_queues(&client, &broker, &mut task_batch, &mut worker_batch, drain_max).await;
                    last_drain = tokio::time::Instant::now();
                }

                if last_stats.elapsed() >= Duration::from_secs(stats_secs) {
                    let rate = events_since_log as f64 / last_stats.elapsed().as_secs_f64();
                    tracing::info!(
                        %config_id,
                        events = events_since_log,
                        rate_per_sec = format!("{rate:.0}"),
                        "Consumer throughput"
                    );
                    events_since_log = 0;
                    last_stats = tokio::time::Instant::now();
                }
            }
        }
    }

    if !task_batch.is_empty() {
        pipeline::ingest_raw_task_events(&state, tenant_id, config_id, "celery", task_batch).await;
    }
    if !worker_batch.is_empty() {
        pipeline::ingest_raw_worker_events(&state, tenant_id, config_id, worker_batch).await;
    }

    let _ = subscriber.unsubscribe_all().await;
    // fred keeps clients with unlimited reconnects connected until QUIT,
    // even after they're dropped, so close them before a restart.
    let _ = subscriber.quit().await;
    let _ = client.quit().await;
    let _ = db::postgres::broker_configs::update_broker_config_status(
        &state.pg,
        config_id,
        "disconnected",
        None,
    )
    .await;
}

fn env_or<T: std::str::FromStr>(name: &str, default: T) -> T {
    std::env::var(name).ok().and_then(|v| v.parse().ok()).unwrap_or(default)
}

use super::commands::{binding_member_queue, parse_redis_db, RedisBrokerUrl};

async fn flush_batches(
    state: &AppState,
    tenant_id: Uuid,
    config_id: Uuid,
    task_batch: &mut Vec<common::RawTaskEvent>,
    worker_batch: &mut Vec<common::RawWorkerEvent>,
    events_since_log: &mut u64,
) {
    if !task_batch.is_empty() {
        let events = std::mem::take(task_batch);
        *events_since_log += events.len() as u64;
        pipeline::ingest_raw_task_events(state, tenant_id, config_id, "celery", events).await;
    }
    if !worker_batch.is_empty() {
        let events = std::mem::take(worker_batch);
        *events_since_log += events.len() as u64;
        pipeline::ingest_raw_worker_events(state, tenant_id, config_id, events).await;
    }
}

/// Returns the number of parse failures encountered.
fn process_pubsub_payload(
    raw: &str,
    task_batch: &mut Vec<common::RawTaskEvent>,
    worker_batch: &mut Vec<common::RawWorkerEvent>,
) -> u64 {
    let before = task_batch.len() + worker_batch.len();

    // Try Kombu envelope first (handles base64 body decoding)
    if let Some(body) = kombu::decode_kombu_body(raw) {
        let attempted = if let Some(arr) = body.as_array() {
            for item in arr {
                let event_val = if let Some(s) = item.as_str() {
                    serde_json::from_str::<serde_json::Value>(s).ok()
                } else {
                    Some(item.clone())
                };
                if let Some(val) = event_val {
                    if let Some(parsed) = classify_event(&val) {
                        route_parsed_event(parsed, task_batch, worker_batch);
                    }
                }
            }
            arr.len() as u64
        } else {
            if let Some(parsed) = classify_event(&body) {
                route_parsed_event(parsed, task_batch, worker_batch);
            }
            1
        };
        let routed = (task_batch.len() + worker_batch.len() - before) as u64;
        return attempted.saturating_sub(routed);
    }

    // Fallback: raw JSON array (non-Kombu format)
    if let Ok(serde_json::Value::Array(items)) = serde_json::from_str::<serde_json::Value>(raw) {
        let attempted = items.len() as u64;
        for item in &items {
            let item_str =
                if let Some(s) = item.as_str() { s.to_string() } else { item.to_string() };
            if let Some(parsed) = parse_raw_message(&item_str) {
                route_parsed_event(parsed, task_batch, worker_batch);
            }
        }
        let routed = (task_batch.len() + worker_batch.len() - before) as u64;
        return attempted.saturating_sub(routed);
    }

    // Fallback: single raw JSON event
    if let Some(parsed) = parse_raw_message(raw) {
        route_parsed_event(parsed, task_batch, worker_batch);
        0
    } else {
        1
    }
}

enum ParsedEvent {
    Task(common::RawTaskEvent),
    Worker(common::RawWorkerEvent),
}

fn route_parsed_event(
    event: ParsedEvent,
    task_batch: &mut Vec<common::RawTaskEvent>,
    worker_batch: &mut Vec<common::RawWorkerEvent>,
) {
    match event {
        ParsedEvent::Task(e) => task_batch.push(e),
        ParsedEvent::Worker(e) => worker_batch.push(e),
    }
}

fn classify_event(body: &serde_json::Value) -> Option<ParsedEvent> {
    let event_type = body.get("type").and_then(|v| v.as_str()).unwrap_or("unknown");

    if event_type.starts_with("task-") {
        common::parse_celery_event(event_type, body).map(ParsedEvent::Task)
    } else if event_type.starts_with("worker-") {
        common::parse_celery_worker_event(event_type, body).map(ParsedEvent::Worker)
    } else {
        tracing::debug!("Unknown event type: {event_type}");
        None
    }
}

fn parse_raw_message(raw_msg: &str) -> Option<ParsedEvent> {
    let (event_type, body) = if let Some(body) = kombu::decode_kombu_body(raw_msg) {
        let et = body
            .get("type")
            .and_then(|v| v.as_str())
            .map(String::from)
            .or_else(|| kombu::extract_event_type(raw_msg))
            .unwrap_or_else(|| "unknown".to_string());
        (et, body)
    } else {
        let body: serde_json::Value = match serde_json::from_str(raw_msg) {
            Ok(v) => v,
            Err(e) => {
                tracing::debug!(
                    "Failed to parse raw message as JSON: {e}, raw: {}",
                    raw_msg.chars().take(200).collect::<String>()
                );
                return None;
            }
        };
        let et = body.get("type").and_then(|v| v.as_str()).unwrap_or("unknown").to_string();
        (et, body)
    };

    if event_type.starts_with("task-") {
        let result = common::parse_celery_event(&event_type, &body);
        if result.is_none() {
            tracing::debug!(
                "parse_celery_event returned None for type={event_type}, body keys: {:?}",
                body.as_object().map(|o| o.keys().collect::<Vec<_>>())
            );
        }
        result.map(ParsedEvent::Task)
    } else if event_type.starts_with("worker-") {
        let result = common::parse_celery_worker_event(&event_type, &body);
        if result.is_none() {
            tracing::debug!("parse_celery_worker_event returned None for type={event_type}");
        }
        result.map(ParsedEvent::Worker)
    } else {
        tracing::debug!("Unknown event type: {event_type}");
        None
    }
}

async fn drain_list_queues(
    client: &Pool,
    broker: &RedisBrokerUrl,
    task_batch: &mut Vec<common::RawTaskEvent>,
    worker_batch: &mut Vec<common::RawWorkerEvent>,
    max_drain: usize,
) {
    if max_drain == 0 {
        return;
    }

    let queues = discover_celery_queues(client, broker).await;
    if queues.is_empty() {
        return;
    }

    let mut drained = 0;
    for key in &queues {
        while drained < max_drain {
            let result: Result<Option<String>, _> = client.rpop(broker.key(key), None).await;
            match result {
                Ok(Some(raw_msg)) => {
                    if let Some(parsed) = parse_raw_message(&raw_msg) {
                        route_parsed_event(parsed, task_batch, worker_batch);
                    }
                    drained += 1;
                }
                _ => break,
            }
        }
        if drained >= max_drain {
            break;
        }
    }
}

async fn discover_celery_queues(client: &Pool, broker: &RedisBrokerUrl) -> Vec<String> {
    let binding_key = broker.key("_kombu.binding.celeryev");

    let members: Vec<String> = match client.smembers(&binding_key).await {
        Ok(m) => m,
        Err(_) => return vec![],
    };

    let mut queues = Vec::new();
    for member in &members {
        if let Some(queue_name) = binding_member_queue(member) {
            queues.push(queue_name.to_string());
        }
    }

    if queues.is_empty() {
        queues.push("celeryev".to_string());
    }

    queues.sort();
    queues.dedup();
    queues
}

pub async fn test_redis_connection(url: &str) -> Result<(), String> {
    let config = Config::from_url(&RedisBrokerUrl::parse(url).url)
        .map_err(|e| common::redact::redact_url_credentials(&format!("Invalid Redis URL: {e}")))?;
    let mut builder = Builder::from_config(config);
    builder.set_policy(ReconnectPolicy::new_constant(0, 3000));
    let client = builder.build_pool(1).map_err(|e| format!("Failed to build client: {e}"))?;

    let result: Result<(), String> = async {
        tokio::time::timeout(Duration::from_secs(5), client.init())
            .await
            .map_err(|_| "Connection timed out after 5 seconds".to_string())?
            .map_err(|e| {
                common::redact::redact_url_credentials(&format!("Failed to connect: {e}"))
            })?;

        let _: String =
            client.ping::<String>(None).await.map_err(|e| format!("PING failed: {e}"))?;

        Ok(())
    }
    .await;
    let _ = tokio::time::timeout(Duration::from_secs(1), client.quit()).await;

    result
}

#[cfg(test)]
mod tests {
    use std::sync::Arc;

    use fred::mocks::{Buffer, Mocks};

    use super::*;

    /// Runs one drain cycle and returns the names of the commands sent to the broker.
    async fn commands_sent_by_drain(max_drain: usize) -> Vec<String> {
        let buffer = Arc::new(Buffer::new());
        let mocks: Arc<dyn Mocks> = buffer.clone();
        let client = Builder::from_config(Config { mocks: Some(mocks), ..Default::default() })
            .build_pool(1)
            .unwrap();
        client.init().await.unwrap();
        buffer.clear();

        let broker = RedisBrokerUrl::parse("redis://localhost:6379/0");
        drain_list_queues(&client, &broker, &mut Vec::new(), &mut Vec::new(), max_drain).await;

        buffer.take().iter().map(|c| c.cmd.to_string()).collect()
    }

    #[tokio::test]
    async fn drain_sends_nothing_to_the_broker_by_default() {
        let sent = commands_sent_by_drain(DEFAULT_DRAIN_MAX_MESSAGES).await;
        assert!(sent.is_empty(), "sent {sent:?}");
    }

    #[tokio::test]
    async fn drain_reads_the_broker_when_enabled() {
        assert!(!commands_sent_by_drain(1).await.is_empty());
    }
}
