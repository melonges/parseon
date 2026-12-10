use std::io::Write;
use std::path::PathBuf;
use std::time::Duration;

use anyhow::Context;
use clap::{Args, Subcommand};
use parseon_core::Url;

#[derive(Clone, Subcommand)]
pub(crate) enum ManifestCommand {
    #[command(
        about = "Estimate finalized history and inspect changes for a versioned monitor manifest"
    )]
    Plan(ManifestArgs),
    #[command(about = "Idempotently register the named monitor in a versioned manifest")]
    Apply(ManifestArgs),
    #[command(about = "Replay a paused or completed monitor and compare a rebuilt revision")]
    Rebuild(RebuildArgs),
}

#[derive(Clone, Args)]
pub(crate) struct ManifestArgs {
    #[arg(value_name = "MANIFEST.json")]
    file: PathBuf,
    #[command(flatten)]
    connection: ApiConnection,
}

#[derive(Clone, Args)]
pub(crate) struct RebuildArgs {
    #[arg(value_name = "MONITOR_ID")]
    monitor_id: u64,
    #[arg(
        long,
        value_name = "MANIFEST.json",
        conflicts_with = "revision",
        help = "Stage a replacement definition under the same name and chain range"
    )]
    manifest: Option<PathBuf>,
    #[arg(
        long,
        requires = "publish",
        help = "Accept the exact comparison digest for a deliberate definition change"
    )]
    accept_comparison: Option<parseon_core::B256>,
    #[arg(long, help = "Compare a completed shadow revision with the original export")]
    revision: Option<u64>,
    #[arg(
        long,
        requires = "revision",
        help = "Publish a verified shadow for a paused or completed monitor"
    )]
    publish: bool,
    #[command(flatten)]
    connection: ApiConnection,
}

#[derive(Clone, Args)]
struct ApiConnection {
    #[arg(long, env = "PARSEON_API_URL", default_value = "http://127.0.0.1:8080")]
    api_url: Url,
    #[arg(long, env = "PARSEON_API_TOKEN", hide_env_values = true)]
    token: Option<String>,
}

impl ManifestCommand {
    pub(crate) async fn run(self) -> anyhow::Result<()> {
        let (path, connection, manifest) = match self {
            Self::Rebuild(RebuildArgs { monitor_id, manifest: Some(file), connection, .. }) => {
                let manifest = read_manifest(&file).await?;
                (format!("/monitors/{monitor_id}/revisions"), connection, Some(manifest))
            }
            Self::Rebuild(args) => {
                let mut path = args.revision.map_or_else(
                    || format!("/monitors/{}/rebuild", args.monitor_id),
                    |revision| {
                        let action = if args.publish { "publish" } else { "compare" };
                        format!("/monitors/{}/revisions/{revision}/{action}", args.monitor_id)
                    },
                );
                if let Some(digest) = args.accept_comparison {
                    use std::fmt::Write as _;
                    write!(path, "?accept_comparison={digest:#x}")?;
                }
                (path, args.connection, None)
            }
            command => {
                let (action, args) = match command {
                    Self::Plan(args) => ("plan", args),
                    Self::Apply(args) => ("apply", args),
                    Self::Rebuild(_) => unreachable!(),
                };
                let manifest = read_manifest(&args.file).await?;
                (format!("/manifests/{action}"), args.connection, Some(manifest))
            }
        };
        let url = connection.api_url.join(&path)?;
        let client = reqwest::Client::builder()
            .timeout(Duration::from_hours(1))
            .redirect(reqwest::redirect::Policy::none())
            .build()?;
        let mut request = client.post(url);
        if let Some(manifest) = manifest {
            request =
                request.header(reqwest::header::CONTENT_TYPE, "application/json").body(manifest);
        }
        if let Some(token) = connection.token {
            request = request.bearer_auth(token);
        }
        let response = request.send().await.context("contact Parseon management API")?;
        let status = response.status();
        let body: serde_json::Value = response.json().await.context("parse API response")?;
        anyhow::ensure!(status.is_success(), "Parseon API {status}: {body}");
        let mut stdout = std::io::stdout().lock();
        serde_json::to_writer_pretty(&mut stdout, &body)?;
        writeln!(stdout)?;
        Ok(())
    }
}

async fn read_manifest(path: &std::path::Path) -> anyhow::Result<String> {
    let json = tokio::fs::read_to_string(path).await.context("read monitor manifest")?;
    serde_json::from_str::<&serde_json::value::RawValue>(&json)
        .context("parse monitor manifest JSON")?;
    Ok(json)
}
