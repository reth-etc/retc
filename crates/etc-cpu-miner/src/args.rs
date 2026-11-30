//! The CPU miner flags, flattened into the node's arguments.

use clap::Args;
use std::path::PathBuf;

/// CPU miner and dataset-store flags.
#[derive(Debug, Clone, PartialEq, Eq, Args)]
pub struct CpuMinerArgs {
    /// CPU mining threads (0 disables the CPU miner)
    #[arg(long = "miner.threads", value_name = "N", default_value_t = 0)]
    pub threads: usize,

    /// Directory for Etchash datasets (default: ~/.etchash on Linux, ~/Library/Etchash on macOS,
    /// %LOCALAPPDATA%\Etchash on Windows)
    #[arg(long = "ethash.dagdir", value_name = "PATH", default_value_os_t = default_dagdir())]
    pub dagdir: PathBuf,

    /// Datasets kept in memory
    #[arg(long = "ethash.dagsinmem", value_name = "N", default_value_t = 1)]
    pub dags_in_mem: usize,

    /// Datasets kept on disk
    #[arg(long = "ethash.dagsondisk", value_name = "N", default_value_t = 2)]
    pub dags_on_disk: usize,
}

/// The platform default of `--ethash.dagdir`; a relative path when the home directory is unknown.
fn default_dagdir() -> PathBuf {
    if cfg!(target_os = "windows") {
        dirs_next::data_local_dir().unwrap_or_default().join("Etchash")
    } else {
        let name = if cfg!(target_os = "macos") { "Library/Etchash" } else { ".etchash" };
        dirs_next::home_dir().unwrap_or_default().join(name)
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use clap::Parser;

    #[derive(Debug, Parser)]
    struct Cli {
        #[command(flatten)]
        args: CpuMinerArgs,
    }

    fn parse(flags: &[&str]) -> CpuMinerArgs {
        Cli::try_parse_from(std::iter::once("retc").chain(flags.iter().copied())).unwrap().args
    }

    #[test]
    fn defaults_without_flags() {
        let args = parse(&[]);
        assert_eq!(args.threads, 0);
        assert_eq!(args.dagdir, default_dagdir());
        assert_eq!(args.dags_in_mem, 1);
        assert_eq!(args.dags_on_disk, 2);
    }

    #[test]
    fn threads_parse() {
        assert_eq!(parse(&["--miner.threads", "4"]).threads, 4);
        assert_eq!(parse(&["--miner.threads=8"]).threads, 8);
        assert!(Cli::try_parse_from(["retc", "--miner.threads", "-1"]).is_err());
    }

    #[test]
    #[cfg(target_os = "linux")]
    fn dagdir_defaults_per_platform() {
        let home = dirs_next::home_dir().unwrap();
        assert_eq!(parse(&[]).dagdir, home.join(".etchash"));
    }

    #[test]
    #[cfg(target_os = "macos")]
    fn dagdir_defaults_per_platform() {
        let home = dirs_next::home_dir().unwrap();
        assert_eq!(parse(&[]).dagdir, home.join("Library/Etchash"));
    }

    #[test]
    #[cfg(target_os = "windows")]
    fn dagdir_defaults_per_platform() {
        let local = dirs_next::data_local_dir().unwrap();
        assert_eq!(parse(&[]).dagdir, local.join("Etchash"));
    }

    #[test]
    fn dagsinmem_and_dagsondisk_parse() {
        let args = parse(&["--ethash.dagsinmem", "3", "--ethash.dagsondisk=5"]);
        assert_eq!((args.dags_in_mem, args.dags_on_disk), (3, 5));
        assert_eq!(parse(&["--ethash.dagdir", "/tmp/dags"]).dagdir, PathBuf::from("/tmp/dags"));
    }
}
