use clap::Parser;

/// Runs a Minecraft server and BlueMap, and relays chat with Discord.
#[derive(Parser)]
#[command(version)]
struct Cli {}

fn main() {
    Cli::parse();
}
