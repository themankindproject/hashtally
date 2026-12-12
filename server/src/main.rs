//! `hashtally-server`: see `--help` and the crate docs.

use std::process::ExitCode;

use hashtally_server::{Config, USAGE, import};

fn main() -> ExitCode {
    let mut args = std::env::args().skip(1).peekable();
    if args.next_if(|first| first == "import").is_some() {
        return run_import(args);
    }
    let config = match Config::from_args(args) {
        Ok(Some(config)) => config,
        Ok(None) => {
            print!("{USAGE}");
            return ExitCode::SUCCESS;
        }
        Err(e) => {
            eprintln!("hashtally-server: {e}\n\n{USAGE}");
            return ExitCode::from(2);
        }
    };
    let runtime = tokio::runtime::Builder::new_multi_thread()
        .worker_threads(config.io_threads)
        .thread_name("io")
        .enable_all()
        .build();
    let runtime = match runtime {
        Ok(runtime) => runtime,
        Err(e) => {
            eprintln!("hashtally-server: runtime: {e}");
            return ExitCode::FAILURE;
        }
    };
    // A failure is in the log, as a line of JSON, before it gets here.
    match runtime.block_on(hashtally_server::run(config)) {
        Ok(()) => ExitCode::SUCCESS,
        Err(_) => ExitCode::FAILURE,
    }
}

/// `hashtally-server import`: a catalog directory built offline from an export.
/// Exit code 2 for a command line it cannot read, 1 for an import that failed
/// (also logged, as a line of JSON, with the progress and the end).
fn run_import(args: impl Iterator<Item = String>) -> ExitCode {
    let config = match import::Config::from_args(args) {
        Ok(Some(config)) => config,
        Ok(None) => {
            print!("{}", import::USAGE);
            return ExitCode::SUCCESS;
        }
        Err(e) => {
            eprintln!("hashtally-server import: {e}\n\n{}", import::USAGE);
            return ExitCode::from(2);
        }
    };
    match import::run(&config) {
        Ok(_) => ExitCode::SUCCESS,
        Err(e) => {
            eprintln!("hashtally-server import: {e}");
            ExitCode::FAILURE
        }
    }
}
