use std::process::ExitCode;

use activator_rail::config::{Config, Paths, Secrets};
use activator_rail::session::{SERVER_SESSION, Session, TMUX_LABEL};
use activator_rail::{control, daemon};
use anyhow::{Result, ensure};
use clap::{Parser, Subcommand};
use tokio::runtime::{Builder, Runtime};
use tracing_subscriber::filter::{EnvFilter, LevelFilter};

/// Runs a Minecraft server and BlueMap, and relays chat with Discord.
#[derive(Parser)]
#[command(version)]
struct Cli {
    #[command(subcommand)]
    command: Command,
}

#[derive(Subcommand)]
enum Command {
    /// Run the service until SIGTERM or SIGINT.
    Daemon,
    /// Send a command to the daemon and print its reply.
    // Help is handled here, so that a command's text can contain `--help`.
    #[command(disable_help_flag = true, override_help = control::help())]
    Msg {
        #[arg(trailing_var_arg = true, allow_hyphen_values = true)]
        words: Vec<String>,
    },
    /// Open the server console; detach with Ctrl-b d.
    Attach,
}

fn main() -> ExitCode {
    let result = match Cli::parse().command {
        Command::Daemon => run_daemon(),
        Command::Msg { words } => msg(&words),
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

fn run_daemon() -> Result<()> {
    let filter = EnvFilter::builder()
        .with_default_directive(LevelFilter::INFO.into())
        .from_env_lossy();
    tracing_subscriber::fmt()
        .with_env_filter(filter)
        .with_writer(std::io::stderr)
        .init();
    let paths = Paths::from_env()?;
    let config = Config::load(&paths.config_file())?;
    let secrets = Secrets::load(&paths.secrets_file())?;
    let runtime = runtime()?;
    let outcome = runtime.block_on(daemon::run(config, secrets, paths, TMUX_LABEL));
    // A name lookup that hangs would otherwise delay the exit.
    runtime.shutdown_background();
    outcome
}

fn msg(words: &[String]) -> Result<()> {
    let wants_help = match words {
        [] => true,
        [word] => word == "--help" || word == "-h",
        _ => false,
    };
    if wants_help {
        println!("{}", control::help());
        return Ok(());
    }
    let socket = Paths::from_env()?.control_socket();
    let reply = runtime()?.block_on(control::send(&socket, &words.join(" ")))?;
    println!("{reply}");
    Ok(())
}

fn attach() -> Result<()> {
    let session = Session::new(TMUX_LABEL, SERVER_SESSION);
    ensure!(
        runtime()?.block_on(session.exists())?,
        "the server is not running"
    );
    Err(session.exec_attach())
}

fn runtime() -> std::io::Result<Runtime> {
    Builder::new_current_thread().enable_all().build()
}
