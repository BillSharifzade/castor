//! Command-line front end.

mod args;
mod simulate;

use std::process::ExitCode;

const USAGE: &str = "\
castor: a replicated key-value store that speaks RESP, and a simulator that tries to break it

usage:
  castor sim  --seed N [--nodes N] [--width COLS] [--svg FILE] [--no-color] [--no-faults] [--bug NAME]
  castor soak --from N --count N [--jobs N] [--bug NAME]
  castor help

`sim` replays one seed and draws it as a timeline. `soak` runs many seeds and reports
the first one that breaks a property.";

pub(crate) fn run(args: &[String]) -> Result<ExitCode, String> {
    let Some((cmd, rest)) = args.split_first() else {
        println!("{USAGE}");
        return Ok(ExitCode::SUCCESS);
    };
    match cmd.as_str() {
        "sim" => simulate::sim(rest),
        "soak" => simulate::soak(rest),
        "help" | "--help" | "-h" => {
            println!("{USAGE}");
            Ok(ExitCode::SUCCESS)
        }
        other => Err(format!("unknown command `{other}`; try `castor help`")),
    }
}
