use clap::Parser;

/// Upload a directory to Cloud Storage.
#[derive(Parser)]
#[command(version)]
struct Cli {}

fn main() {
    Cli::parse();
}
