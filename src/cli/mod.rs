//! Command-line front end.

mod args;
mod serve;
mod simulate;

use std::process::ExitCode;

const USAGE: &str = "\
castor: a replicated key-value store that speaks RESP, and a simulator that tries to break it

usage:
  castor serve --id N --node ID=CLIENT_ADDR,PEER_ADDR [--node ...] --data-dir DIR --key-file FILE [--snapshot-every N] [--election-ms N]
  castor keygen --out FILE
  castor sim  --seed N [--nodes N] [--width COLS] [--svg FILE] [--no-color] [--no-faults] [--bug NAME]
  castor soak --from N --count N [--jobs N] [--bug NAME]
  castor help

A follower that hears nothing from the leader for `--election-ms` (default 300) to twice that long
starts an election. It must be longer than the slowest `fsync` of the disks. `--snapshot-every`
counts log entries (default 50000).

`sim` replays one seed and draws it as a timeline. `soak` runs many seeds and reports
the first one that breaks a property.";

pub(crate) fn run(args: &[String]) -> Result<ExitCode, String> {
    let Some((cmd, rest)) = args.split_first() else {
        println!("{USAGE}");
        return Ok(ExitCode::SUCCESS);
    };
    if rest.iter().any(|a| a == "--help" || a == "-h") {
        println!("{USAGE}");
        return Ok(ExitCode::SUCCESS);
    }
    match cmd.as_str() {
        "serve" => serve::serve(rest),
        "keygen" => serve::keygen(rest),
        "sim" => simulate::sim(rest),
        "soak" => simulate::soak(rest),
        "help" | "--help" | "-h" => {
            println!("{USAGE}");
            Ok(ExitCode::SUCCESS)
        }
        other => Err(format!("unknown command `{other}`; try `castor help`")),
    }
}
