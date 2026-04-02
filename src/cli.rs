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
    Tools {
        #[command(subcommand)]
        command: ToolsCommand,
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
    ProcessUrl { url: String },
    Status { video_id: i64 },
    StatusUrl { url: String },
}

#[derive(Debug, Subcommand)]
enum ModelsCommand {
    Fetch,
}

#[derive(Debug, Subcommand)]
enum ToolsCommand {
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
        Commands::Video {
            command: VideoCommand::ProcessUrl { url },
        } => app.process_video_url(&url).await,
        Commands::Video {
            command: VideoCommand::Status { video_id },
        } => app.print_video_status(video_id).await,
        Commands::Video {
            command: VideoCommand::StatusUrl { url },
        } => app.print_video_status_url(&url).await,
        Commands::Models {
            command: ModelsCommand::Fetch,
        } => app.fetch_models().await,
        Commands::Tools {
            command: ToolsCommand::Fetch,
        } => app.fetch_tools().await,
        Commands::Doctor => app.doctor().await,
    }
}
