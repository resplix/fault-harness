use std::{
    env,
    io::{self, Write},
    path::{Path, PathBuf},
    time::Duration,
};

use fault_harness::{CampaignOptions, DEFAULT_STEP_TIMEOUT, run_wal_campaign, worker};

const USAGE: &str = "Usage: fault-harness wal-crash [--worker PATH] [--timeout-ms N]";

pub(crate) fn run() -> io::Result<()> {
    let mut args = env::args_os().skip(1);
    match args.next().as_deref().and_then(|arg| arg.to_str()) {
        Some("__wal-worker") => {
            let mode = args.next().ok_or_else(invalid_args)?;
            let dir = args.next().ok_or_else(invalid_args)?;
            if args.next().is_some() {
                return Err(invalid_args());
            }
            worker::run_reference_worker(mode.to_str().ok_or_else(invalid_args)?, Path::new(&dir))
        }
        Some("wal-crash") => {
            let mut options = CampaignOptions {
                worker: env::current_exe()?,
                step_timeout: DEFAULT_STEP_TIMEOUT,
            };
            while let Some(flag) = args.next() {
                match flag.to_str() {
                    Some("--worker") => {
                        options.worker = PathBuf::from(args.next().ok_or_else(invalid_args)?);
                    }
                    Some("--timeout-ms") => {
                        let raw = args.next().ok_or_else(invalid_args)?;
                        let millis = raw
                            .to_str()
                            .and_then(|value| value.parse::<u64>().ok())
                            .ok_or_else(invalid_args)?;
                        options.step_timeout = Duration::from_millis(millis);
                    }
                    Some("--help" | "-h") => return print_help(),
                    _ => return Err(invalid_args()),
                }
            }

            let report = run_wal_campaign(&options)?;
            let mut output = io::stdout().lock();
            serde_json::to_writer_pretty(&mut output, &report)?;
            output.write_all(b"\n")
        }
        Some("--help" | "-h") => print_help(),
        _ => Err(invalid_args()),
    }
}

fn print_help() -> io::Result<()> {
    writeln!(io::stdout().lock(), "{USAGE}")
}

fn invalid_args() -> io::Error {
    io::Error::new(io::ErrorKind::InvalidInput, USAGE)
}
