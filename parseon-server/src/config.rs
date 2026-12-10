use std::net::SocketAddr;
use std::num::{NonZeroU64, NonZeroUsize};
use std::time::Duration;

use clap::{Args, CommandFactory, FromArgMatches, Parser, Subcommand};
use parseon_core::Url;

#[derive(Clone, Parser)]
#[command(name = "parseon", about = "Parseon — EVM indexer with runtime ABI decoding")]
pub(crate) struct Config {
    #[command(flatten)]
    pub storage: StorageConfig,
    #[command(flatten)]
    pub server: ServerConfig,
    #[command(flatten)]
    pub management: ManagementConfig,
    #[command(flatten)]
    pub indexing: IndexingConfig,
    #[command(flatten)]
    pub rpc: RpcConfig,
    #[cfg(feature = "webhook-sink")]
    #[command(flatten)]
    pub webhook: WebhookConfig,
}

#[derive(Debug, Clone, Args)]
pub(crate) struct StorageConfig {
    #[arg(help = "Selected storage adapter connection string", long, env = "STORAGE_URL")]
    pub storage_url: Url,
    #[cfg(feature = "mongodb-storage")]
    #[arg(
        help = "MongoDB database name",
        long,
        env = "STORAGE_DATABASE",
        default_value = "parseon"
    )]
    pub storage_database: String,
}

#[derive(Debug, Clone, Args)]
pub(crate) struct ServerConfig {
    #[arg(
        help = "HTTP listen address for the API",
        long,
        env = "HTTP_LISTEN",
        default_value = "127.0.0.1:8080"
    )]
    pub http_listen: SocketAddr,
    #[arg(
        help = "Log filter directive (e.g. `info,parseon=debug`)",
        long,
        env = "RUST_LOG",
        default_value = "info"
    )]
    pub rust_log: String,
}

#[derive(Clone, Default, Args)]
pub(crate) struct ManagementConfig {
    #[arg(
        long,
        env = "ADMIN_TOKEN",
        hide_env_values = true,
        help = "Bearer credential for chain administration and destructive operations"
    )]
    pub admin_token: Option<String>,
    #[arg(
        long,
        env = "OPERATOR_TOKEN",
        hide_env_values = true,
        help = "Bearer credential for creating and pausing monitors"
    )]
    pub operator_token: Option<String>,
    #[arg(
        long,
        env = "READER_TOKEN",
        hide_env_values = true,
        help = "Bearer credential for queries, metrics and filter previews"
    )]
    pub reader_token: Option<String>,
    #[arg(long, env = "CORS_ORIGINS", value_delimiter = ',', value_parser = origin, help = "Comma-separated browser origins allowed to call the API")]
    pub cors_origins: Vec<String>,
    #[arg(long, env = "RPC_ALLOWED_ORIGINS", value_delimiter = ',', value_parser = origin, help = "Comma-separated RPC origins available for registered chains")]
    pub rpc_allowed_origins: Vec<String>,
    #[arg(
        long,
        env = "MAX_OPERATOR_BACKFILL",
        default_value = "100000",
        help = "Maximum historical heights in one operator-created monitor at registration"
    )]
    pub max_operator_backfill: u64,
}

fn origin(value: &str) -> Result<String, &'static str> {
    let url = Url::parse(value).map_err(|_| "expected an absolute HTTP(S) origin")?;
    if !matches!(url.scheme(), "http" | "https")
        || !url.username().is_empty()
        || url.password().is_some()
        || url.query().is_some()
        || url.fragment().is_some()
        || url.path() != "/"
        || url.host().is_none()
    {
        return Err("expected a bare HTTP(S) origin");
    }
    Ok(url.origin().ascii_serialization())
}

#[derive(Debug, Clone, Args)]
pub(crate) struct IndexingConfig {
    #[arg(
        long,
        env = "MAX_COMMIT_ROWS",
        default_value = "1000",
        help = "Maximum decoded result and exception rows per indexing transaction"
    )]
    pub max_commit_rows: NonZeroUsize,
    #[arg(
        long,
        env = "PREPARED_BYTES",
        default_value = "67108864",
        help = "Estimated byte ceiling for queued indexing data per chain"
    )]
    pub prepared_bytes: NonZeroUsize,
    #[arg(help = "Global poll interval used by the chain worker", long, env = "POLL_INTERVAL_MS", default_value = "2000", value_parser = parse_poll_interval)]
    pub poll_interval: Duration,
    #[arg(
        help = "Default batch size applied to each chain",
        long,
        env = "DEFAULT_BATCH_SIZE",
        default_value = "1024"
    )]
    pub default_batch_size: NonZeroU64,
    #[arg(
        help = "Block cache capacity per chain worker; zero disables caching",
        long,
        env = "BLOCK_CACHE_SIZE",
        default_value = "512"
    )]
    pub block_cache_size: usize,
    #[arg(
        help = "Maximum estimated bytes retained by each chain block cache",
        long,
        env = "BLOCK_CACHE_BYTES",
        default_value = "67108864"
    )]
    pub block_cache_bytes: usize,
    #[arg(
        help = "Blocks prepared concurrently by each chain worker",
        long,
        env = "BLOCK_CONCURRENCY",
        default_value = "4"
    )]
    pub block_concurrency: NonZeroUsize,
    #[arg(
        help = "Maximum concurrent atomic storage commits across all chains",
        long,
        env = "STORAGE_WRITE_CONCURRENCY",
        default_value = "4"
    )]
    pub storage_write_concurrency: NonZeroUsize,
}

#[cfg(feature = "webhook-sink")]
#[derive(Debug, Clone, Args)]
pub(crate) struct WebhookConfig {
    #[arg(
        help = "Destination for durable, signed webhook deliveries",
        long = "webhook-url",
        env = "WEBHOOK_URL"
    )]
    pub url: Url,
    #[arg(
        long = "webhook-secret",
        env = "WEBHOOK_SECRET",
        hide_env_values = true,
        help = "HMAC-SHA256 signing secret"
    )]
    pub secret: String,
    #[arg(
        long = "webhook-retention-bytes",
        env = "WEBHOOK_RETENTION_BYTES",
        default_value_t = 268_435_456,
        help = "Maximum outstanding payload bytes per monitor subscription"
    )]
    pub retention_bytes: i64,
    #[arg(
        help = "Maximum concurrent webhook deliveries across monitor subscriptions",
        long = "webhook-concurrency",
        env = "WEBHOOK_CONCURRENCY",
        default_value = "16"
    )]
    pub concurrency: NonZeroUsize,
}

#[derive(Debug, Clone, Args)]
pub(crate) struct RpcConfig {
    #[arg(
        long = "rpc-credit-count-header",
        env = "RPC_CREDIT_COUNT_HEADER",
        help = "Optional response header containing whole credits charged for this physical RPC request"
    )]
    pub credit_count_header: Option<axum::http::HeaderName>,
    #[arg(
        long,
        env = "SQD_ARCHIVE",
        default_value_t = false,
        help = "Use the SQD historical event archive for Ethereum and Base"
    )]
    pub sqd_archive: bool,
    #[arg(
        long,
        env = "SQD_OVERLAP_BLOCKS",
        default_value = "4",
        help = "Number of trailing archive heights verified through RPC per page"
    )]
    pub sqd_overlap_blocks: NonZeroU64,
    #[arg(
        help = "Maximum concurrent RPC requests per registered chain",
        long,
        env = "RPC_REQUEST_CONCURRENCY",
        default_value = "16"
    )]
    pub request_concurrency: NonZeroUsize,
    #[arg(
        help = "Maximum JSON-RPC calls grouped into one receipt batch",
        long,
        env = "RPC_BATCH_SIZE",
        default_value = "20"
    )]
    pub batch_size: NonZeroUsize,
}

fn parse_poll_interval(value: &str) -> Result<Duration, String> {
    let milliseconds =
        value.parse::<u64>().map_err(|error| format!("invalid poll interval: {error}"))?;
    if milliseconds < 100 {
        return Err("poll interval must be at least 100 ms".into());
    }
    Ok(Duration::from_millis(milliseconds))
}

pub(crate) enum Invocation {
    Server(Box<Config>),
    Manifest(crate::manifest_cli::ManifestCommand),
}

impl Config {
    pub(crate) fn load() -> anyhow::Result<Invocation> {
        drop(dotenvy::dotenv());
        let matches = crate::manifest_cli::ManifestCommand::augment_subcommands(Self::command())
            .subcommand_negates_reqs(true)
            .get_matches();
        if matches.subcommand().is_some() {
            Ok(Invocation::Manifest(crate::manifest_cli::ManifestCommand::from_arg_matches(
                &matches,
            )?))
        } else {
            Ok(Invocation::Server(Box::new(Self::from_arg_matches(&matches)?)))
        }
    }
}

#[cfg(test)]
mod tests {
    use super::{Config, parse_poll_interval};
    use clap::Parser;
    use std::time::Duration;

    #[cfg(feature = "webhook-sink")]
    fn with_webhook(mut args: Vec<&'static str>) -> Vec<&'static str> {
        args.extend(["--webhook-url", "http://localhost/hook", "--webhook-secret", "test-secret"]);
        args
    }

    #[cfg(not(feature = "webhook-sink"))]
    fn with_webhook(args: Vec<&'static str>) -> Vec<&'static str> {
        args
    }

    #[test]
    fn poll_interval_is_validated_once() {
        assert_eq!(
            parse_poll_interval("100").expect("valid poll interval"),
            Duration::from_millis(100)
        );
        assert!(parse_poll_interval("99").is_err());
        assert!(parse_poll_interval("invalid").is_err());
    }

    #[test]
    fn accepts_storage_url() {
        let args = with_webhook(vec!["parseon", "--storage-url", "postgres://localhost/parseon"]);
        assert_eq!(
            Config::try_parse_from(args).unwrap().storage.storage_url.as_str(),
            "postgres://localhost/parseon"
        );
    }

    #[test]
    fn accepts_zero_block_cache_size() {
        let args = with_webhook(vec![
            "parseon",
            "--storage-url",
            "postgres://localhost/parseon",
            "--block-cache-size",
            "0",
        ]);
        assert_eq!(Config::try_parse_from(args).unwrap().indexing.block_cache_size, 0);
    }

    #[test]
    fn rejects_removed_database_configuration_names() {
        let args = with_webhook(vec![
            "parseon",
            "--storage-url",
            "postgres://localhost/parseon",
            "--database-url",
            "postgres://localhost/legacy",
        ]);
        assert!(Config::try_parse_from(args).is_err());

        let args = with_webhook(vec![
            "parseon",
            "--storage-url",
            "postgres://localhost/parseon",
            "--db-write-concurrency",
            "1",
        ]);
        assert!(Config::try_parse_from(args).is_err());
    }
}
