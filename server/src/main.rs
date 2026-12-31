//! `hashtally-server`: see `--help` and the crate docs.

use std::process::ExitCode;
use std::time::Duration;

use hashtally_server::{Config, Log, USAGE, compact, import};

/// How long a node that ends waits for its last log lines to be read.
const LAST_LINES: Duration = Duration::from_secs(1);

fn main() -> ExitCode {
    let mut args = std::env::args().skip(1).peekable();
    if args.next_if(|first| first == "import").is_some() {
        return run_import(args);
    }
    if args.next_if(|first| first == "compact").is_some() {
        return run_compact(args);
    }
    if args.next_if(|first| first == "seed").is_some() {
        return run_seed(args);
    }
    if args.next_if(|first| first == "restore").is_some() {
        return run_restore(args);
    }
    if args.next_if(|first| first == "drill").is_some() {
        return run_drill(args);
    }
    let mut config = match Config::from_args(args) {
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
    // The node's threads do not wait for whoever reads its log.
    let log = match Log::queued(std::io::stdout()) {
        Ok(log) => log,
        Err(e) => {
            eprintln!("hashtally-server: the log's thread: {e}");
            return ExitCode::FAILURE;
        }
    };
    config.log = log.clone();
    // A failure is in the log, as a line of JSON, before it gets here.
    let served = runtime.block_on(hashtally_server::run(config));
    // A node stopped while it recovers leaves the recovery on a blocking
    // thread, which dropping the runtime would wait for.
    runtime.shutdown_background();
    log.flush(LAST_LINES);
    match served {
        Ok(()) => ExitCode::SUCCESS,
        Err(_) => ExitCode::FAILURE,
    }
}

/// `hashtally-server seed`: the directories of a node that starts from a
/// checkpoint. Exit code 2 for a command line it cannot read, 1 for a seed that
/// failed.
#[cfg(unix)]
fn run_seed(args: impl Iterator<Item = String>) -> ExitCode {
    use hashtally_server::Log;
    use hashtally_server::raft::seed;

    let config = match seed::Config::from_args(args) {
        Ok(Some(config)) => config,
        Ok(None) => {
            print!("{}", seed::USAGE);
            return ExitCode::SUCCESS;
        }
        Err(e) => {
            eprintln!("hashtally-server seed: {e}\n\n{}", seed::USAGE);
            return ExitCode::from(2);
        }
    };
    match seed::run(&config) {
        Ok(summary) => {
            seed::log_seeded(&Log::stdout(), &config, &summary);
            ExitCode::SUCCESS
        }
        Err(e) => {
            eprintln!("hashtally-server seed: {e}");
            ExitCode::FAILURE
        }
    }
}

#[cfg(not(unix))]
fn run_seed(_args: impl Iterator<Item = String>) -> ExitCode {
    eprintln!("hashtally-server seed: a node of a group needs a Unix host");
    ExitCode::FAILURE
}

/// `hashtally-server restore`: a catalog, and the directories of a node or a
/// group, made from the archive. Exit code 2 for a command line it cannot read,
/// 1 for a restore that did not happen.
#[cfg(unix)]
fn run_restore(args: impl Iterator<Item = String>) -> ExitCode {
    use hashtally_server::restore;

    let config = match restore::Config::from_args(args) {
        Ok(Some(config)) => config,
        Ok(None) => {
            print!("{}", restore::USAGE);
            return ExitCode::SUCCESS;
        }
        Err(e) => {
            eprintln!("hashtally-server restore: {e}\n\n{}", restore::USAGE);
            return ExitCode::from(2);
        }
    };
    let runtime = tokio::runtime::Builder::new_multi_thread()
        .worker_threads(4)
        .thread_name("restore")
        .enable_all()
        .build();
    let runtime = match runtime {
        Ok(runtime) => runtime,
        Err(e) => {
            eprintln!("hashtally-server restore: runtime: {e}");
            return ExitCode::FAILURE;
        }
    };
    match runtime.block_on(restore::run(&config)) {
        Ok(_) => ExitCode::SUCCESS,
        Err(e) => {
            eprintln!("hashtally-server restore: {e}");
            ExitCode::FAILURE
        }
    }
}

#[cfg(not(unix))]
fn run_restore(_args: impl Iterator<Item = String>) -> ExitCode {
    eprintln!("hashtally-server restore: a restore needs a Unix host");
    ExitCode::FAILURE
}

/// `hashtally-server drill`: the weekly restore drill, with one line of JSON
/// for its verdict. Exit code 0 when every condition held, 1 when one did not,
/// 2 for a command line it cannot read.
#[cfg(unix)]
fn run_drill(args: impl Iterator<Item = String>) -> ExitCode {
    use hashtally_server::drill;

    let config = match drill::Config::from_args(args) {
        Ok(Some(config)) => config,
        Ok(None) => {
            print!("{}", drill::USAGE);
            return ExitCode::SUCCESS;
        }
        Err(e) => {
            eprintln!("hashtally-server drill: {e}\n\n{}", drill::USAGE);
            return ExitCode::from(2);
        }
    };
    let runtime = tokio::runtime::Builder::new_multi_thread()
        .worker_threads(4)
        .thread_name("drill")
        .enable_all()
        .build();
    let runtime = match runtime {
        Ok(runtime) => runtime,
        Err(e) => {
            eprintln!("hashtally-server drill: runtime: {e}");
            return ExitCode::FAILURE;
        }
    };
    let began = std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .map_or(0, |since| since.as_secs());
    let verdict = runtime.block_on(drill::run(&config));
    match serde_json::to_string(&verdict) {
        Ok(line) => println!("{line}"),
        Err(e) => {
            eprintln!("hashtally-server drill: the verdict: {e}");
            return ExitCode::FAILURE;
        }
    }
    // The verdict is out first: a failure to record it does not hide it.
    let recorded = if config.record {
        runtime.block_on(drill::publish(&config, &verdict, began))
    } else {
        Ok(())
    };
    if let Err(e) = &recorded {
        eprintln!("hashtally-server drill: recording the verdict in the archive: {e}");
    }
    if verdict.pass && recorded.is_ok() {
        ExitCode::SUCCESS
    } else {
        ExitCode::FAILURE
    }
}

#[cfg(not(unix))]
fn run_drill(_args: impl Iterator<Item = String>) -> ExitCode {
    eprintln!("hashtally-server drill: a drill needs a Unix host");
    ExitCode::FAILURE
}

/// `hashtally-server compact`: a single node's store merged into one segment.
/// Exit code 2 for a command line it cannot read, 1 for a store it did not
/// compact.
fn run_compact(args: impl Iterator<Item = String>) -> ExitCode {
    let config = match compact::Config::from_args(args) {
        Ok(Some(config)) => config,
        Ok(None) => {
            print!("{}", compact::USAGE);
            return ExitCode::SUCCESS;
        }
        Err(e) => {
            eprintln!("hashtally-server compact: {e}\n\n{}", compact::USAGE);
            return ExitCode::from(2);
        }
    };
    match compact::run(&config) {
        Ok(_) => ExitCode::SUCCESS,
        Err(e) => {
            eprintln!("hashtally-server compact: {e}");
            ExitCode::FAILURE
        }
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
