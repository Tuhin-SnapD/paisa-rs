#[tokio::main]
async fn main() {
    if let Err(err) = paisa_cli::run_cli().await {
        eprintln!("paisa error: {err}");
        std::process::exit(1);
    }
}
