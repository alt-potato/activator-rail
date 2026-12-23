use std::process::ExitCode;

use activator_rail::session::{SERVER_SESSION, Session, TMUX_LABEL};
use anyhow::{Result, ensure};
use clap::{Parser, Subcommand};

/// Runs a Minecraft server and BlueMap, and relays chat with Discord.
#[derive(Parser)]
#[command(version)]
struct Cli {
    #[command(subcommand)]
    command: Command,
}

#[derive(Subcommand)]
enum Command {
    /// Open the server console; detach with Ctrl-b d.
    Attach,
}

fn main() -> ExitCode {
    let result = match Cli::parse().command {
        Command::Attach => attach(),
    };
    match result {
        Ok(()) => ExitCode::SUCCESS,
        Err(error) => {
            eprintln!("error: {error:#}");
            ExitCode::FAILURE
        }
    }
}

fn attach() -> Result<()> {
    let session = Session::new(TMUX_LABEL, SERVER_SESSION);
    let runtime = tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .build()?;
    ensure!(
        runtime.block_on(session.exists())?,
        "the server is not running"
    );
    Err(session.exec_attach())
}
