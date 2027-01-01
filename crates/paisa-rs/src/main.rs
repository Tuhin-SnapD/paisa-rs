#[tokio::main]
async fn main() {
    std::process::exit(paisa::run().await);
}
