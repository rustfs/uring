// Copyright 2024 RustFS Team
// SPDX-License-Identifier: Apache-2.0

#[path = "evidence.rs"]
mod evidence;
#[cfg(test)]
#[path = "tests.rs"]
mod tests;

use std::error::Error;
use std::fmt::Write as _;
use std::fs::{self, DirBuilder, File};
use std::io::{self, BufRead, BufReader, Write};
use std::os::unix::fs::{DirBuilderExt, MetadataExt};
use std::os::unix::process::CommandExt;
use std::path::{Path, PathBuf};
use std::process::{Command, ExitCode, Stdio};
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, Ordering};
use std::thread;
use std::time::{Duration, Instant};

use clap::{CommandFactory, Parser, error::ErrorKind};
use rustix::process::{Pid, Signal, kill_process_group};
use serde_json::{Value, json};
use sha2::{Digest, Sha256};

use self::evidence::{LEGS, evaluate_round, metric, parse_resources, parse_row};

type Result<T> = std::result::Result<T, Box<dyn Error>>;
type DataIdentity = (u64, u64, u64, i128, i128);

#[derive(Parser)]
#[command(about = "Run warm-cache driver ABBA rounds on a reserved Linux host")]
struct Args {
    #[arg(long)]
    baseline: PathBuf,
    #[arg(long)]
    candidate: PathBuf,
    /// Pre-created, byte-verified benchmark dataset
    #[arg(long)]
    data_file: PathBuf,
    /// New output directory; existing paths are refused
    #[arg(long)]
    run_dir: PathBuf,
    #[arg(long)]
    source_revision: String,
    #[arg(long)]
    reservation_note: String,
    #[arg(long)]
    require_inactive_unit: Option<String>,
    #[arg(long, default_value = "0-7")]
    cpus: String,
    #[arg(long, default_value_t = 32768)]
    read_size: u64,
    #[arg(long, default_value_t = 32)]
    concurrency: u64,
    #[arg(long, default_value_t = 2)]
    shards: u64,
    #[arg(long, default_value_t = 4)]
    workers: u64,
    #[arg(long, default_value_t = 64)]
    entries: u64,
    #[arg(long, default_value_t = 1_000_000)]
    ops: u64,
    #[arg(long, default_value_t = 10_000)]
    warmup_ops: u64,
    #[arg(long, default_value_t = 3)]
    rounds: usize,
    /// Same-binary A/A calibration; gate each middle leg and require interval 0
    #[arg(long)]
    calibration: bool,
    /// 0 compares feature-off artifacts; 64 compares diagnostics on against off
    #[arg(long, default_value_t = 64)]
    candidate_interval: u64,
    #[arg(long, default_value_t = 3.0)]
    throughput_drift_pct: f64,
    #[arg(long, default_value_t = 5.0)]
    p99_drift_pct: f64,
    /// Per-leg deadline in seconds
    #[arg(long, default_value_t = 300.0)]
    timeout: f64,
    #[arg(long, default_value_t = 1.0)]
    cooldown: f64,
    #[arg(long, default_value_t = 5.0)]
    min_seconds: f64,
    #[arg(long)]
    dry_run: bool,
}

impl Args {
    fn validate(&self) -> Result<()> {
        if !matches!(self.candidate_interval, 0 | 64) {
            return Err("candidate interval must be 0 or 64".into());
        }
        if self.calibration && self.candidate_interval != 0 {
            return Err("calibration requires --candidate-interval 0 so every leg has the same diagnostics configuration".into());
        }
        if !(100_000..=10_000_000).contains(&self.ops) || self.rounds < 3 {
            return Err("acceptance requires 100000..10000000 operations and at least three rounds".into());
        }
        let gates = [self.throughput_drift_pct, self.p99_drift_pct, self.min_seconds];
        if gates.into_iter().any(|value| !value.is_finite() || value < 0.0)
            || self.min_seconds == 0.0
            || Duration::try_from_secs_f64(self.timeout).is_err()
            || self.timeout <= 0.0
            || Duration::try_from_secs_f64(self.cooldown).is_err()
        {
            return Err("invalid gate or duration".into());
        }
        if !(1..=1024).contains(&self.workers) || !(1..=64).contains(&self.shards) || !(1..=4096).contains(&self.concurrency) {
            return Err("invalid worker/shard/concurrency count".into());
        }
        if !self.entries.is_power_of_two() || self.entries > 32768 {
            return Err("entries must be a power of two in 1..32768".into());
        }
        if !(1..=(1 << 30)).contains(&self.read_size) || self.warmup_ops > 10_000_000 {
            return Err("invalid read size or warmup count".into());
        }
        if data_identity(&self.data_file)?.2 < self.read_size + 4096 {
            return Err("dataset is too small".into());
        }
        Ok(())
    }

    fn geometry(&self, file_size: u64) -> [(&'static str, u64); 8] {
        [
            ("shards", self.shards),
            ("file_size", file_size),
            ("read_size", self.read_size),
            ("concurrency", self.concurrency),
            ("ops", self.ops),
            ("workers", self.workers),
            ("ring_entries", self.entries),
            ("warmup_ops", self.warmup_ops),
        ]
    }

    fn plan(&self) -> impl Iterator<Item = (usize, &'static str)> {
        (1..=self.rounds).flat_map(|round| LEGS.map(|leg| (round, leg)))
    }
}

fn environment_guard(unit: Option<&str>) -> Result<()> {
    if let Some(unit) = unit {
        let state = Command::new("systemctl").args(["is-active", "--", unit]).output()?;
        if String::from_utf8_lossy(&state.stdout).trim() != "inactive" {
            return Err("required service is not inactive; no service state was changed".into());
        }
    }
    let processes = Command::new("ps").args(["-eo", "comm="]).output()?;
    if !processes.status.success() {
        return Err("could not inspect running processes".into());
    }
    let conflicts = ["rustfs", "warp", "cargo", "rustc", "fio", "samply", "perf", "Runner.Worker"];
    if String::from_utf8_lossy(&processes.stdout)
        .lines()
        .any(|name| conflicts.contains(&name.trim()))
    {
        return Err("another build, load generator, service or CI worker is active".into());
    }
    Ok(())
}

fn execute(command: &mut Command, prefix: &Path, timeout: Duration, guard: &impl Fn() -> Result<()>) -> Result<()> {
    guard()?;
    command
        .stdout(File::create(prefix.with_extension("csv"))?)
        .stderr(File::create(prefix.with_extension("stderr"))?);
    wait_for_process(command, timeout, guard)
}

fn wait_for_process(command: &mut Command, timeout: Duration, guard: &impl Fn() -> Result<()>) -> Result<()> {
    let mut child = command.stdin(Stdio::null()).process_group(0).spawn()?;
    let group = Pid::from_child(&child);
    let started = Instant::now();
    let result = (|| {
        loop {
            if let Some(status) = child.try_wait()? {
                guard()?;
                if !status.success() {
                    return Err(format!("benchmark failed with {status}; inspect the leg stderr").into());
                }
                return Ok(());
            }
            let remaining = timeout.saturating_sub(started.elapsed());
            if remaining.is_zero() {
                return Err("benchmark exceeded the per-leg deadline".into());
            }
            thread::sleep(remaining.min(Duration::from_millis(500)));
            guard()?;
        }
    })();
    if result.is_err() {
        // The time wrapper can exit before its benchmark child. Keep the group ID
        // and signal the group even after try_wait has reaped its leader.
        if let Err(error) = kill_process_group(group, Signal::KILL)
            && error != rustix::io::Errno::SRCH
        {
            eprintln!("could not clean up the benchmark process group: {error}");
        }
        child.wait()?;
    }
    result
}

fn sha256(path: &Path) -> Result<String> {
    let mut reader = BufReader::new(File::open(path)?);
    let mut hash = Sha256::new();
    loop {
        let bytes = reader.fill_buf()?;
        if bytes.is_empty() {
            let mut hex = String::with_capacity(64);
            for byte in hash.finalize() {
                write!(hex, "{byte:02x}")?;
            }
            return Ok(hex);
        }
        hash.update(bytes);
        let len = bytes.len();
        reader.consume(len);
    }
}

fn data_identity(path: &Path) -> Result<DataIdentity> {
    let stat = fs::symlink_metadata(path)?;
    if !stat.is_file() {
        return Err("data-file must be a regular, pre-created file, not a symlink".into());
    }
    let nanos = |seconds: i64, nanoseconds: i64| i128::from(seconds) * 1_000_000_000 + i128::from(nanoseconds);
    Ok((
        stat.dev(),
        stat.ino(),
        stat.size(),
        nanos(stat.mtime(), stat.mtime_nsec()),
        nanos(stat.ctime(), stat.ctime_nsec()),
    ))
}

fn preload(path: &Path, timeout: Duration) -> Result<()> {
    let started = Instant::now();
    let mut file = BufReader::with_capacity(8 << 20, File::open(path)?);
    loop {
        let length = file.fill_buf()?.len();
        if length == 0 {
            return Ok(());
        }
        if started.elapsed() >= timeout {
            return Err("dataset preload exceeded the deadline".into());
        }
        file.consume(length);
    }
}

fn write_json(path: &Path, value: &Value) -> Result<()> {
    let mut encoded = serde_json::to_string_pretty(value)?;
    encoded.push('\n');
    fs::write(path, encoded)?;
    Ok(())
}

fn run(
    args: &Args,
    output: &mut impl Write,
    guard: &impl Fn() -> Result<()>,
    mut execute_leg: impl FnMut(&mut Command, &Path) -> Result<()>,
) -> Result<()> {
    let mode = if args.calibration { "calibration" } else { "comparison" };
    let binaries = [args.baseline.canonicalize()?, args.candidate.canonicalize()?];
    let hashes = [sha256(&binaries[0])?, sha256(&binaries[1])?];
    if args.calibration && hashes[0] != hashes[1] {
        return Err("calibration requires the same binary content for baseline and candidate".into());
    }
    let header = |path: &Path| -> Result<String> {
        let output = Command::new(path).arg("--header").output()?;
        if !output.status.success() {
            return Err(format!("{} --header failed with {}", path.display(), output.status).into());
        }
        Ok(String::from_utf8(output.stdout)?.trim().to_owned())
    };
    let header_a = header(&binaries[0])?;
    if header_a != header(&binaries[1])? {
        return Err("baseline and candidate schema differ".into());
    }
    let identity = data_identity(&args.data_file)?;
    let geometry = args.geometry(identity.2);
    let geometry_json = geometry.into_iter().collect::<std::collections::BTreeMap<_, _>>();
    if args.dry_run {
        let plan = args.plan().collect::<Vec<_>>();
        writeln!(
            output,
            "{}",
            json!({"mode": mode, "plan": plan, "geometry": geometry_json, "candidate_interval": args.candidate_interval})
        )?;
        return Ok(());
    }
    guard()?;
    DirBuilder::new().mode(0o700).create(&args.run_dir)?;
    let provenance = json!({
        "mode": mode, "source_revision": args.source_revision, "reservation": args.reservation_note,
        "cache": "warm-preload", "geometry": geometry_json, "cpus": args.cpus,
        "data_identity": serde_json::to_value(identity)?,
        "binaries": {
            "A": {"path": serde_json::to_value(&binaries[0])?, "sha256": hashes[0]},
            "B": {"path": serde_json::to_value(&binaries[1])?, "sha256": hashes[1]},
        },
        "gates": {"throughput_drift_pct": args.throughput_drift_pct, "p99_drift_pct": args.p99_drift_pct, "min_seconds": args.min_seconds},
        "candidate_interval": args.candidate_interval,
    });
    write_json(&args.run_dir.join("provenance.json"), &provenance)?;
    let mut rounds = Vec::new();
    let measurement: Result<()> = (|| {
        let mut current_round = Vec::with_capacity(LEGS.len());
        for (round, leg) in args.plan() {
            guard()?;
            let index = usize::from(leg.starts_with('B'));
            let binary = &binaries[index];
            if sha256(binary)? != hashes[index] {
                return Err("binary changed during the experiment".into());
            }
            if data_identity(&args.data_file)? != identity {
                return Err("dataset changed during the experiment".into());
            }
            thread::sleep(Duration::from_secs_f64(args.cooldown));
            preload(&args.data_file, Duration::from_secs_f64(args.timeout))?;
            let prefix = args.run_dir.join(format!("round-{round}-{leg}"));
            let interval = if index == 1 { args.candidate_interval } else { 0 };
            let mut command = Command::new("/usr/bin/time");
            command
                .args(["-f", "%U,%S,%e,%M,%w,%c", "-o"])
                .arg(prefix.with_extension("resources.csv"))
                .args(["taskset", "-c", &args.cpus])
                .arg(binary)
                .arg("uring_cached_read")
                .arg(&args.data_file)
                .args([identity.2, args.read_size, args.concurrency, args.ops, args.shards].map(|n| n.to_string()))
                .env("LC_ALL", "C")
                .env("BENCH_WORKERS", args.workers.to_string())
                .env("BENCH_RING_ENTRIES", args.entries.to_string())
                .env("BENCH_WARMUP_OPS", args.warmup_ops.to_string())
                .env("BENCH_VERIFY", "0")
                .env("BENCH_DIAGNOSTICS", if interval == 0 { "0" } else { "1" });
            execute_leg(&mut command, &prefix)?;
            let row = parse_row(&header_a, &fs::read_to_string(prefix.with_extension("csv"))?, &geometry, interval)?;
            let resources = parse_resources(&fs::read_to_string(prefix.with_extension("resources.csv"))?)?;
            if data_identity(&args.data_file)? != identity {
                return Err("dataset changed during measurement".into());
            }
            let secs = metric(&row, "secs");
            if secs < args.min_seconds {
                return Err("measurement too short; increase operations in a new experiment".into());
            }
            if secs > metric(&resources, "wall_seconds") + 0.02 {
                return Err("workload duration exceeds the process resource interval".into());
            }
            let record = json!({"round": round, "leg": leg, "measurement": row, "resources": resources});
            write_json(&prefix.with_extension("json"), &record)?;
            writeln!(
                output,
                "round={round} leg={leg} IOPS={:.0} p99_us={:.0}",
                metric(&row, "IOPS"),
                metric(&row, "p99_us")
            )?;
            output.flush()?;
            current_round.push((leg, row));
            if leg == "A2" {
                let result = evaluate_round(&current_round, args.throughput_drift_pct, args.p99_drift_pct, args.calibration)?;
                let valid = result["valid"] == true;
                rounds.push(result);
                current_round.clear();
                if !valid {
                    let gate = if args.calibration {
                        "calibration drift"
                    } else {
                        "baseline drift"
                    };
                    return Err(format!("{gate} failed; stopped before expanding the experiment").into());
                }
            }
        }
        Ok(())
    })();
    let summary = match &measurement {
        Ok(()) => json!({"mode": mode, "status": format!("valid-{mode}"), "rounds": rounds,
            "scope": "driver-only; resource CSV is whole-process CPU/RSS, not steady-state-only"}),
        Err(error) => json!({"mode": mode, "status": "invalid", "rounds": rounds, "reason": error.to_string()}),
    };
    write_json(&args.run_dir.join("summary.json"), &summary)?;
    measurement
}

pub(super) fn main() -> ExitCode {
    let args = Args::parse();
    if let Err(error) = args.validate() {
        Args::command().error(ErrorKind::ValueValidation, error.to_string()).exit();
    }
    if !cfg!(target_os = "linux") && !args.dry_run {
        eprintln!("bench_abba measurements require Linux, GNU time and taskset");
        return ExitCode::from(2);
    }
    let timeout = Duration::from_secs_f64(args.timeout);
    let interrupted = Arc::new(AtomicBool::new(false));
    if let Err(error) = signal_hook::flag::register(signal_hook::consts::SIGINT, Arc::clone(&interrupted)) {
        eprintln!("could not install the benchmark interrupt handler: {error}");
        return ExitCode::FAILURE;
    }
    let guard = || {
        if interrupted.load(Ordering::Relaxed) {
            return Err("benchmark interrupted".into());
        }
        environment_guard(args.require_inactive_unit.as_deref())
    };
    match run(&args, &mut io::stdout().lock(), &guard, |command, prefix| {
        execute(command, prefix, timeout, &guard)
    }) {
        Ok(()) => ExitCode::SUCCESS,
        Err(error) => {
            eprintln!("{error}");
            if interrupted.load(Ordering::Relaxed) {
                ExitCode::from(130)
            } else {
                ExitCode::FAILURE
            }
        }
    }
}
