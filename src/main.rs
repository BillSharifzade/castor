//! The `castor` command: `serve`, `sim`, `soak`.

#![forbid(unsafe_code)]

mod cli;

use std::process::ExitCode;

fn main() -> ExitCode {
    let args: Vec<String> = std::env::args().skip(1).collect();
    match cli::run(&args) {
        Ok(code) => code,
        Err(msg) => {
            eprintln!("castor: {msg}");
            ExitCode::from(2)
        }
    }
}
