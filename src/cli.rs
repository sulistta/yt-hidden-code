use clap::{Parser, Subcommand};

use crate::{Result, app::App};

#[derive(Debug, Parser)]
#[command(name = "yt-hidden-code-watcher")]
#[command(about = "Monitor YouTube channels, detect hidden codes, and notify Discord.")]
pub struct Cli {
    #[command(subcommand)]
    command: Commands,
}

#[derive(Debug, Subcommand)]
enum Commands {
    Service {
        #[command(subcommand)]
        command: ServiceCommand,
    },
    Ingest {
        #[command(subcommand)]
        command: IngestCommand,
    },
    Jobs {
        #[command(subcommand)]
        command: JobsCommand,
    },
    Db {
        #[command(subcommand)]
        command: DbCommand,
    },
    Video {
        #[command(subcommand)]
        command: VideoCommand,
    },
    Models {
        #[command(subcommand)]
        command: ModelsCommand,
    },
    Doctor,
}

#[derive(Debug, Subcommand)]
enum ServiceCommand {
    Run,
}

#[derive(Debug, Subcommand)]
enum IngestCommand {
    Once,
}

#[derive(Debug, Subcommand)]
enum JobsCommand {
    RunPending {
        #[arg(long)]
        limit: Option<usize>,
    },
}

#[derive(Debug, Subcommand)]
enum DbCommand {
    Migrate,
}

#[derive(Debug, Subcommand)]
enum VideoCommand {
    Process { video_id: i64 },
}

#[derive(Debug, Subcommand)]
enum ModelsCommand {
    Fetch,
}

pub async fn run() -> Result<()> {
    let cli = Cli::parse();
    let app = App::bootstrap().await?;

    match cli.command {
        Commands::Service {
            command: ServiceCommand::Run,
        } => app.run_service().await,
        Commands::Ingest {
            command: IngestCommand::Once,
        } => app.ingest_once().await,
        Commands::Jobs {
            command: JobsCommand::RunPending { limit },
        } => {
            app.run_pending_jobs(limit).await?;
            Ok(())
        }
        Commands::Db {
            command: DbCommand::Migrate,
        } => app.migrate().await,
        Commands::Video {
            command: VideoCommand::Process { video_id },
        } => app.process_video_immediately(video_id).await,
        Commands::Models {
            command: ModelsCommand::Fetch,
        } => app.fetch_models().await,
        Commands::Doctor => app.doctor().await,
    }
}
