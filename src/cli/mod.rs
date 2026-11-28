//! CLI command definitions and handlers for the `mempalace` binary.

pub mod closet_llm;
mod command;
pub mod compress;
pub mod dedup;
pub mod diary_ingest;
pub mod export;
pub mod hook;
pub mod init;
pub mod instructions;
pub mod onboarding;
pub mod repair;
pub mod search;
pub mod split;
pub mod status;
pub mod sweep;
pub mod sync;
pub mod wakeup;

use std::path::PathBuf;

use clap::Parser;

pub use command::Command;

#[derive(Parser)]
#[command(
    name = "mempalace",
    version = concat!(env!("CARGO_PKG_VERSION"), "-", env!("GIT_SHORT_SHA")),
    about = "A memory palace for AI assistants"
)]
pub struct Cli {
    /// Path to the palace database file (overrides `MEMPALACE_PALACE_PATH` and config)
    #[arg(long, global = true)]
    pub palace: Option<PathBuf>,

    #[command(subcommand)]
    pub command: Command,
}

/// Parse `--results` for `WakeUp`, rejecting zero as invalid.
fn parse_results_nonzero(raw: &str) -> Result<usize, String> {
    let count: usize = raw
        .parse()
        .map_err(|_| format!("'{raw}' is not a valid number of results"))?;
    if count == 0 {
        return Err("--results must be at least 1".to_string());
    }
    Ok(count)
}

#[cfg(test)]
// Test code — .expect() with a descriptive message is acceptable; panics are the correct failure mode.
#[allow(clippy::expect_used)]
mod tests {
    use super::parse_results_nonzero;

    #[test]
    fn parse_results_nonzero_accepts_positive_number() {
        // A valid positive string must parse to its numeric value without error.
        let result = parse_results_nonzero("5");
        assert!(result.is_ok(), "positive number '5' must be accepted");
        assert_eq!(
            result.expect("already asserted Ok"),
            5,
            "parsed value must equal 5"
        );
    }

    #[test]
    fn parse_results_nonzero_rejects_zero() {
        // Zero is explicitly forbidden — the flag requires at least one result.
        let result = parse_results_nonzero("0");
        assert!(
            result.is_err(),
            "zero must be rejected by parse_results_nonzero"
        );
        let error_message = result.err().unwrap_or_default();
        assert!(
            error_message.contains("at least 1"),
            "error message must mention 'at least 1'; got: {error_message}"
        );
    }

    #[test]
    fn parse_results_nonzero_rejects_non_numeric_input() {
        // Non-numeric strings must produce a parse error with the raw input echoed.
        let result = parse_results_nonzero("abc");
        assert!(result.is_err(), "non-numeric input must be rejected");
        let error_message = result.err().unwrap_or_default();
        assert!(
            error_message.contains("abc"),
            "error message must echo the invalid input; got: {error_message}"
        );
    }
}
