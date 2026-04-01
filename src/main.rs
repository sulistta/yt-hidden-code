#[tokio::main]
async fn main() {
    if let Err(error) = yt_hidden_code_watcher::cli::run().await {
        eprintln!("{error}");
        std::process::exit(1);
    }
}
