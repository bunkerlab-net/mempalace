//! Clap's derived subcommand definitions.

// Applies only to the generated subcommand implementation. Nightly Clippy
// reports its unoptimized stack frame at the derive; older toolchains do not
// know the renamed lint. Keep the rest of the CLI and the crate checked.
#![allow(unknown_lints, clippy::large_unopt_stack_frames)]

use std::path::PathBuf;

use clap::Subcommand;

use super::parse_results_nonzero;

#[derive(Subcommand)]
pub enum Command {
    /// Initialize a new palace from a project directory
    Init {
        /// Path to project directory
        directory: PathBuf,

        /// Auto-accept detected rooms without prompting (non-interactive / CI mode)
        #[arg(long, short = 'y')]
        yes: bool,

        /// Disable .gitignore filtering (include all files regardless of gitignore rules)
        #[arg(long)]
        no_gitignore: bool,

        /// BCP-47 language codes for entity detection (comma-separated; default: en)
        #[arg(long, value_delimiter = ',')]
        lang: Vec<String>,

        /// Enable LLM-assisted entity refinement
        #[arg(long)]
        llm: bool,

        /// LLM provider: ollama, openai-compat, or anthropic
        #[arg(long, default_value = "ollama")]
        llm_provider: String,

        /// LLM model name (e.g. gemma3:4b for Ollama, claude-haiku-4-5-20251001 for Anthropic)
        #[arg(long, default_value = "gemma3:4b")]
        llm_model: String,

        /// LLM API endpoint URL (required for openai-compat, optional for others)
        #[arg(long)]
        llm_endpoint: Option<String>,

        /// LLM API key (for anthropic or authenticated openai-compat endpoints)
        #[arg(long)]
        llm_api_key: Option<String>,

        /// Bypass the consent prompt when an external LLM is configured via an
        /// environment-variable API key (use in CI / non-interactive runs)
        #[arg(long)]
        accept_external_llm: bool,

        /// Automatically start mining after init without prompting
        /// (separate from --yes which only auto-accepts the init summary)
        #[arg(long)]
        auto_mine: bool,
    },

    /// Mine files into the palace
    Mine {
        /// Path to project directory
        directory: PathBuf,

        /// Mining mode: projects or convos
        #[arg(long, default_value = "projects")]
        mode: String,

        /// Extraction mode for convos: exchange or general
        #[arg(long, default_value = "exchange", alias = "extract")]
        extract_mode: String,

        /// Override the wing name (default: from mempalace.yaml or directory name)
        #[arg(long)]
        wing: Option<String>,

        /// Agent name recorded on each drawer (default: mempalace)
        #[arg(long, default_value = "mempalace")]
        agent: String,

        /// Maximum number of files to process; 0 means no limit
        #[arg(long, default_value = "0")]
        limit: usize,

        /// Preview what would be filed without writing to the palace
        #[arg(long)]
        dry_run: bool,

        /// Disable .gitignore filtering (include all files regardless of gitignore rules)
        #[arg(long)]
        no_gitignore: bool,

        /// Paths to include even when gitignore filtering is active (repeatable)
        #[arg(long)]
        include_ignored: Vec<PathBuf>,
    },

    /// Search the palace
    Search {
        /// Search query
        query: String,

        /// Filter by wing
        #[arg(long)]
        wing: Option<String>,

        /// Filter by room
        #[arg(long)]
        room: Option<String>,

        /// Number of results
        #[arg(long, default_value = "5")]
        results: usize,
    },

    /// Generate wake-up context (L0 + L1; L2 when --wing/--room is given; L3 with --query)
    WakeUp {
        /// Filter by wing (also enables L2 on-demand recall for that wing)
        #[arg(long)]
        wing: Option<String>,

        /// Filter by room within the wing (requires --wing; enables L2 room-scoped recall)
        #[arg(long)]
        room: Option<String>,

        /// Run a keyword search query and append L3 deep-search results
        #[arg(long)]
        query: Option<String>,

        /// Number of results for L2 recall and L3 search
        #[arg(long, default_value = "20", value_parser = parse_results_nonzero)]
        results: usize,
    },

    /// Compress drawers using AAAK dialect
    Compress {
        /// Filter by wing
        #[arg(long)]
        wing: Option<String>,

        /// Dry run — show stats without writing
        #[arg(long)]
        dry_run: bool,

        /// Path to dialect config
        #[arg(long)]
        config: Option<PathBuf>,
    },

    /// Split concatenated mega-files into per-session files
    Split {
        /// Path to directory containing files to split
        directory: PathBuf,

        /// Output directory
        #[arg(long)]
        output_dir: Option<PathBuf>,

        /// Dry run — preview without writing
        #[arg(long)]
        dry_run: bool,

        /// Minimum sessions to trigger split
        #[arg(long, default_value = "2", alias = "min-sessions")]
        sessions_min: usize,

        /// Disable .gitignore filtering (include all files regardless of gitignore rules)
        #[arg(long)]
        no_gitignore: bool,
    },

    /// Tandem miner: catch messages the primary miner missed
    ///
    /// Sweeps a `.jsonl` transcript file or directory, inserting one drawer
    /// per user/assistant message not already present.  Idempotent: re-running
    /// the same target is a safe no-op.
    Sweep {
        /// Path to a `.jsonl` transcript file or a directory to scan recursively
        target: PathBuf,

        /// Wing to file drawers under
        #[arg(long, default_value = "conversations")]
        wing: String,
    },

    /// Show palace overview and stats
    Status,

    /// Detect and remove near-duplicate drawers using Jaccard similarity
    Dedup {
        /// Only deduplicate drawers in this wing
        #[arg(long)]
        wing: Option<String>,

        /// Jaccard similarity threshold; pairs above this are considered duplicates
        #[arg(long, default_value = "0.85")]
        threshold: f64,

        /// Show what would be deleted without actually deleting
        #[arg(long)]
        dry_run: bool,

        /// Print stats only without deleting
        #[arg(long)]
        stats: bool,
    },

    /// Rebuild the inverted index (repair corrupted palace)
    Repair {
        /// Skip the confirmation prompt (non-interactive / CI mode)
        #[arg(long, short = 'y')]
        skip_confirm: bool,
        /// Override an aborting truncation safety guard after independently verifying the palace size.
        ///
        /// Use only when the guard actually aborts — e.g. the database count exceeds the
        /// extracted 10,000 drawers, or the database count cannot be read at the 10,000
        /// extraction limit. Pass this flag only after confirming the palace genuinely
        /// holds the reported count; it does not need to be set when the guard is silent.
        #[arg(long)]
        confirm_truncation_ok: bool,
    },

    /// Run as MCP server (JSON-RPC over stdio)
    Mcp {
        /// Print the `claude mcp add` install command and exit without starting the server
        #[arg(long)]
        setup: bool,
    },

    /// Export palace drawers to markdown files on disk
    Export {
        /// Output directory (default: ./palace-export)
        #[arg(long, default_value = "palace-export")]
        output: std::path::PathBuf,

        /// Filter by wing
        #[arg(long)]
        wing: Option<String>,

        /// Preview what would be exported without writing files
        #[arg(long)]
        dry_run: bool,
    },

    /// Print packaged skill instructions for a named `MemPalace` command
    Instructions {
        /// Instruction name: help, init, mine, search, or status
        name: String,
    },

    /// First-run interactive setup wizard — seeds your entity registry
    Onboard {
        /// Directory to scan for additional entity candidates (default: current dir)
        #[arg(long, short = 'd', default_value = ".")]
        directory: PathBuf,
    },

    /// Run a hook handler (session-start, stop, or precompact)
    Hook {
        /// Hook name: session-start, stop, or precompact
        #[arg(long)]
        hook: String,

        /// Harness name: claude-code or codex
        #[arg(long, default_value = "claude-code")]
        harness: String,
    },

    /// Prune drawers whose source files are gitignored, deleted, or moved
    ///
    /// Reuses the same gitignore rules that block ingest, so cleanup and ingest
    /// stay in sync. By default runs in dry-run mode; pass `--apply` to commit
    /// deletions.
    Sync {
        /// Project directories to scope the scan to. Drawers whose `source_file`
        /// lives outside every supplied root are classified as out-of-scope
        /// and left alone.
        #[arg(long = "dir", short = 'd')]
        dirs: Vec<PathBuf>,

        /// Restrict the scan to a single wing
        #[arg(long)]
        wing: Option<String>,

        /// Commit deletions. Without this flag, sync runs in dry-run mode
        /// and only reports what would be removed.
        #[arg(long)]
        apply: bool,
    },

    /// Ingest on-disk markdown diary files (`YYYY-MM-DD*.md`) into the palace
    DiaryIngest {
        /// Path to the directory containing diary markdown files
        directory: PathBuf,

        /// Wing to file diary drawers under
        #[arg(long, default_value = "diary")]
        wing: String,

        /// Agent name recorded on each drawer
        #[arg(long, default_value = "mempalace")]
        agent: String,

        /// Re-ingest all sections even if already filed
        #[arg(long)]
        force: bool,
    },

    /// Regenerate compressed closets using a configured LLM for richer topic extraction
    ClosetLlm {
        /// Limit regeneration to a specific wing (default: all wings)
        #[arg(long)]
        wing: Option<String>,

        /// Only process the first N drawers; 0 means all
        #[arg(long, default_value = "0")]
        sample: usize,

        /// Preview work without calling the LLM or writing to the palace
        #[arg(long)]
        dry_run: bool,

        /// Enable LLM (required)
        #[arg(long)]
        llm: bool,

        /// LLM provider: ollama, openai-compat, or anthropic
        #[arg(long, default_value = "ollama")]
        llm_provider: String,

        /// LLM model name (e.g. llama3:8b, gpt-4o-mini, claude-haiku-4-5-20251001)
        #[arg(long, default_value = "llama3:8b")]
        llm_model: String,

        /// LLM API endpoint URL (required for openai-compat, optional for others)
        #[arg(long)]
        llm_endpoint: Option<String>,

        /// LLM API key (for anthropic or authenticated openai-compat endpoints)
        #[arg(long)]
        llm_api_key: Option<String>,
    },
}
