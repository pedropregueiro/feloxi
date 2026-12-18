use std::time::Duration;

use clickhouse::{error::Error, Client};
use tokio::time::Instant;

/// How long startup waits for ClickHouse to accept connections.
const STARTUP_TIMEOUT: Duration = Duration::from_secs(120);
const ATTEMPT_TIMEOUT: Duration = Duration::from_secs(10);
const MAX_BACKOFF: Duration = Duration::from_secs(10);

const TABLE_STATEMENTS: &[(&str, &str)] = &[
    (
        "task_events",
        "CREATE TABLE IF NOT EXISTS feloxi.task_events (
            tenant_id       UUID,
            event_id        UUID,
            task_id         String,
            task_name       LowCardinality(String),
            queue           LowCardinality(String),
            worker_id       String,
            state           LowCardinality(String),
            event_type      LowCardinality(String),
            timestamp       DateTime64(3, 'UTC') CODEC(DoubleDelta),
            args            String DEFAULT '',
            kwargs          String DEFAULT '',
            result          String DEFAULT '',
            exception       String DEFAULT '',
            traceback       String DEFAULT '',
            runtime         Float64 DEFAULT 0 CODEC(Gorilla),
            retries         UInt32 DEFAULT 0,
            root_id         Nullable(String),
            parent_id       Nullable(String),
            group_id        Nullable(String),
            chord_id        Nullable(String),
            queued_at       Nullable(DateTime64(3, 'UTC')),
            started_at      Nullable(DateTime64(3, 'UTC')),
            agent_id        UUID,
            broker_type     LowCardinality(String),
            ingested_at     DateTime64(3, 'UTC') DEFAULT now64(3)
        )
        ENGINE = MergeTree()
        PARTITION BY (tenant_id, toYYYYMM(timestamp))
        ORDER BY (tenant_id, task_name, timestamp, task_id)
        TTL toDateTime(timestamp) + INTERVAL 90 DAY
        SETTINGS index_granularity = 8192",
    ),
    (
        "worker_events",
        "CREATE TABLE IF NOT EXISTS feloxi.worker_events (
            tenant_id       UUID,
            event_id        UUID,
            worker_id       String,
            hostname        LowCardinality(String),
            event_type      LowCardinality(String),
            timestamp       DateTime64(3, 'UTC') CODEC(DoubleDelta),
            active_tasks    UInt32 DEFAULT 0,
            processed       UInt64 DEFAULT 0,
            load_avg        Array(Float64),
            cpu_percent     Float64 DEFAULT 0 CODEC(Gorilla),
            memory_mb       Float64 DEFAULT 0 CODEC(Gorilla),
            pool_size       UInt32 DEFAULT 0,
            pool_type       LowCardinality(String),
            sw_ident        LowCardinality(String),
            sw_ver          LowCardinality(String),
            agent_id        UUID,
            ingested_at     DateTime64(3, 'UTC') DEFAULT now64(3)
        )
        ENGINE = MergeTree()
        PARTITION BY (tenant_id, toYYYYMM(timestamp))
        ORDER BY (tenant_id, worker_id, timestamp)
        TTL toDateTime(timestamp) + INTERVAL 30 DAY
        SETTINGS index_granularity = 8192",
    ),
    (
        "task_metrics_mv",
        "CREATE MATERIALIZED VIEW IF NOT EXISTS feloxi.task_metrics_mv
        ENGINE = SummingMergeTree()
        PARTITION BY (tenant_id, toYYYYMM(minute))
        ORDER BY (tenant_id, task_name, queue, minute)
        AS SELECT
            tenant_id,
            task_name,
            queue,
            toStartOfMinute(timestamp) AS minute,
            countIf(state = 'SUCCESS')  AS success_count,
            countIf(state = 'FAILURE')  AS failure_count,
            countIf(state = 'RETRY')    AS retry_count,
            countIf(state = 'REVOKED')  AS revoked_count,
            count()                     AS total_count,
            sumIf(runtime, runtime > 0) AS total_runtime,
            maxIf(runtime, runtime > 0) AS max_runtime,
            sumIf(
                dateDiff('millisecond', queued_at, started_at) / 1000.0,
                queued_at IS NOT NULL AND started_at IS NOT NULL
            ) AS total_wait_time,
            countIf(queued_at IS NOT NULL AND started_at IS NOT NULL) AS wait_time_samples
        FROM feloxi.task_events
        WHERE state IN ('SUCCESS', 'FAILURE', 'RETRY', 'REVOKED')
        GROUP BY tenant_id, task_name, queue, minute",
    ),
    (
        "queue_metrics_mv",
        "CREATE MATERIALIZED VIEW IF NOT EXISTS feloxi.queue_metrics_mv
        ENGINE = SummingMergeTree()
        PARTITION BY (tenant_id, toYYYYMM(minute))
        ORDER BY (tenant_id, queue, minute)
        AS SELECT
            tenant_id,
            queue,
            toStartOfMinute(timestamp) AS minute,
            countIf(event_type = 'task-sent')     AS enqueued,
            countIf(event_type = 'task-started')  AS dequeued,
            countIf(event_type = 'task-succeeded') AS completed,
            countIf(event_type = 'task-failed')   AS failed
        FROM feloxi.task_events
        GROUP BY tenant_id, queue, minute",
    ),
    (
        "events_dead_letter",
        "CREATE TABLE IF NOT EXISTS feloxi.events_dead_letter (
            id              UUID DEFAULT generateUUIDv4(),
            tenant_id       UUID,
            event_type      LowCardinality(String),
            error_code      LowCardinality(String),
            error_message   String,
            retryable       Bool DEFAULT false,
            event_count     UInt32 DEFAULT 1,
            sample_payload  String DEFAULT '',
            failed_at       DateTime64(3, 'UTC') DEFAULT now64(3),
            agent_id        UUID
        )
        ENGINE = MergeTree()
        PARTITION BY toYYYYMM(failed_at)
        ORDER BY (tenant_id, failed_at)
        TTL toDateTime(failed_at) + INTERVAL 30 DAY
        SETTINGS index_granularity = 8192",
    ),
];

pub async fn run_schema_init(
    url: &str,
    user: Option<&str>,
    password: Option<&str>,
) -> Result<(), String> {
    let mut bootstrap = Client::default().with_url(url);
    if let Some(u) = user {
        bootstrap = bootstrap.with_user(u);
    }
    if let Some(p) = password {
        bootstrap = bootstrap.with_password(p);
    }
    create_database(&bootstrap, STARTUP_TIMEOUT)
        .await
        .map_err(|e| format!("ClickHouse schema init failed on database: {e}"))?;

    // Cap ClickHouse system log tables to prevent disk fill.
    // These tables store internal profiling/logging data and can grow to
    // gigabytes quickly. Best-effort — don't fail startup if this fails
    // (e.g., older CH versions or restricted permissions).
    cap_system_log_tables(&bootstrap).await;

    let client = bootstrap.with_database("feloxi");
    for (name, ddl) in TABLE_STATEMENTS {
        client
            .query(ddl)
            .execute()
            .await
            .map_err(|e| format!("ClickHouse schema init failed on {name}: {e}"))?;
    }

    Ok(())
}

/// Creates the database, retrying while ClickHouse is unreachable. Not every
/// platform can start the API after ClickHouse is ready.
async fn create_database(client: &Client, timeout: Duration) -> Result<(), Error> {
    let deadline = Instant::now() + timeout;
    let mut backoff = Duration::from_secs(1);
    let mut attempt = 1u32;

    loop {
        let query = client.query("CREATE DATABASE IF NOT EXISTS feloxi").execute();
        let error = match tokio::time::timeout(ATTEMPT_TIMEOUT, query).await {
            Ok(Ok(())) => return Ok(()),
            Ok(Err(e)) => e,
            Err(_) => Error::TimedOut,
        };
        if !is_unreachable(&error) || Instant::now() + backoff >= deadline {
            return Err(error);
        }

        tracing::warn!(
            attempt,
            error = %error,
            retry_in_secs = backoff.as_secs(),
            "ClickHouse not reachable yet, retrying"
        );
        tokio::time::sleep(backoff).await;
        backoff = (backoff * 2).min(MAX_BACKOFF);
        attempt += 1;
    }
}

/// Errors ClickHouse itself returns (bad SQL, wrong password) won't fix themselves.
fn is_unreachable(error: &Error) -> bool {
    matches!(error, Error::Network(_) | Error::TimedOut)
}

/// Apply 3-day TTLs to ClickHouse system log tables.
/// Silently ignores errors — some CH deployments may restrict ALTER on system tables.
async fn cap_system_log_tables(client: &Client) {
    const SYSTEM_LOG_TABLES: &[&str] = &[
        "text_log",
        "trace_log",
        "query_log",
        "metric_log",
        "asynchronous_metric_log",
        "part_log",
        "processors_profile_log",
        "query_views_log",
    ];

    for table in SYSTEM_LOG_TABLES {
        let ddl = format!("ALTER TABLE system.{table} MODIFY TTL event_date + INTERVAL 3 DAY");
        if let Err(e) = client.query(&ddl).execute().await {
            tracing::debug!(
                table,
                error = %e,
                "Could not set TTL on system log table (non-fatal)"
            );
        }
    }
}

#[cfg(test)]
mod tests {
    use std::net::SocketAddr;

    use tokio::io::{AsyncReadExt, AsyncWriteExt};
    use tokio::net::TcpListener;

    use super::*;

    async fn unused_addr() -> SocketAddr {
        TcpListener::bind("127.0.0.1:0").await.unwrap().local_addr().unwrap()
    }

    /// Answers a single request, then stops listening.
    async fn respond_once(addr: SocketAddr, response: &'static str) {
        let listener = TcpListener::bind(addr).await.unwrap();
        let (mut socket, _) = listener.accept().await.unwrap();
        drop(listener);
        let _ = socket.read(&mut [0u8; 4096]).await.unwrap();
        socket.write_all(response.as_bytes()).await.unwrap();
    }

    fn client(addr: SocketAddr) -> Client {
        Client::default().with_url(format!("http://{addr}"))
    }

    #[tokio::test]
    async fn waits_for_clickhouse_to_start() {
        let addr = unused_addr().await;
        let server = tokio::spawn(async move {
            tokio::time::sleep(Duration::from_millis(500)).await;
            respond_once(addr, "HTTP/1.1 200 OK\r\ncontent-length: 0\r\n\r\n").await;
        });

        create_database(&client(addr), Duration::from_secs(10)).await.unwrap();
        server.await.unwrap();
    }

    #[tokio::test]
    async fn gives_up_after_the_timeout() {
        let addr = unused_addr().await;
        let error = create_database(&client(addr), Duration::from_millis(1500)).await.unwrap_err();
        assert!(is_unreachable(&error), "{error}");
    }

    #[tokio::test]
    async fn does_not_retry_errors_from_clickhouse() {
        let addr = unused_addr().await;
        let server = tokio::spawn(respond_once(
            addr,
            "HTTP/1.1 403 Forbidden\r\ncontent-length: 11\r\n\r\nAuth failed",
        ));
        tokio::time::sleep(Duration::from_millis(100)).await;

        let started = Instant::now();
        let error = create_database(&client(addr), Duration::from_secs(10)).await.unwrap_err();
        assert!(matches!(error, Error::BadResponse(_)), "{error}");
        assert!(started.elapsed() < Duration::from_secs(1));
        server.await.unwrap();
    }
}
