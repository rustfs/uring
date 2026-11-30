// Copyright 2024 RustFS Team
// SPDX-License-Identifier: Apache-2.0

use std::io::Read;
use std::os::fd::OwnedFd;
use std::os::unix::fs::PermissionsExt;
use std::os::unix::net::UnixStream;

use tempfile::TempDir;

use super::evidence::percent_change;
use super::*;

const HEADER: &str = concat!(
    "schema_version,mode,strategy,shards,file_size,read_size,concurrency,ops,secs,IOPS,MBps,",
    "p50_us,p99_us,p999_us,startup_secs,shutdown_secs,workers,ring_entries,warmup_ops,diagnostics_interval"
);

fn no_conflicts() -> Result<()> {
    Ok(())
}

fn rows(iops: [f64; 4], p99: [f64; 4]) -> Vec<(&'static str, serde_json::Map<String, Value>)> {
    LEGS.into_iter()
        .enumerate()
        .map(|(index, leg)| {
            let row = [
                ("IOPS".into(), json!(iops[index])),
                ("p99_us".into(), json!(p99[index])),
                ("p999_us".into(), json!(30.0)),
            ]
            .into_iter()
            .collect();
            (leg, row)
        })
        .collect()
}

#[test]
fn stable_baseline_reports_signed_candidate_change() {
    let result = evaluate_round(&rows([100.0, 90.0, 90.0, 100.0], [20.0, 22.0, 22.0, 20.0]), 3.0, 5.0, false).unwrap();
    assert_eq!(result["valid"], true);
    assert!((result["candidate_change_pct"]["IOPS"].as_f64().unwrap() + 10.0).abs() < 1e-9);
    assert!((result["candidate_change_pct"]["p99_us"].as_f64().unwrap() - 10.0).abs() < 1e-9);
}

#[test]
fn endpoint_drift_blocks_comparison_and_calibration_in_both_directions() {
    for (iops, p99) in [(90.0, 20.0), (110.0, 20.0), (100.0, 18.0), (100.0, 22.0)] {
        let round = rows([100.0, 100.0, 100.0, iops], [20.0, 20.0, 20.0, p99]);
        for calibration in [false, true] {
            let result = evaluate_round(&round, 3.0, 5.0, calibration).unwrap();
            assert_eq!(result["valid"], false);
            assert!(result.get("candidate_change_pct").is_none());
        }
    }
}

#[test]
fn incomplete_or_reordered_round_and_nonzero_change_from_zero_are_rejected() {
    let mut round = rows([100.0; 4], [20.0; 4]);
    assert!(evaluate_round(&round[..3], 3.0, 5.0, false).is_err());
    round.reverse();
    assert!(evaluate_round(&round, 3.0, 5.0, false).is_err());
    assert!(percent_change(1.0, 0.0).is_err());
    assert_eq!(percent_change(0.0, 0.0).unwrap(), 0.0);
}

#[test]
fn calibration_uses_endpoint_mean_and_checks_both_middle_legs() {
    let round = rows([100.0, 103.0, 103.0, 102.0], [20.0; 4]);
    let result = evaluate_round(&round, 3.0, 5.0, true).unwrap();
    assert_eq!(result["valid"], true);
    for leg in ["B1", "B2"] {
        let drift = result["middle_drift"][leg]["iops_pct"].as_f64().unwrap();
        assert!((drift - 100.0 * (103.0 / 101.0 - 1.0)).abs() < 1e-9);
    }
    assert!(result.get("candidate_change_pct").is_none());
    for round in [
        rows([100.0, 90.0, 110.0, 100.0], [20.0; 4]),
        rows([100.0; 4], [20.0, 18.0, 22.0, 20.0]),
    ] {
        let result = evaluate_round(&round, 3.0, 5.0, true).unwrap();
        assert_eq!(result["valid"], false);
        assert!(result.get("candidate_change_pct").is_none());
    }
}

#[test]
fn missing_or_invalid_resource_reports_are_rejected() {
    assert_eq!(parse_resources("1,2,5,1000,3,4\n").unwrap()["max_rss_kib"], 1000.0);
    for invalid in ["1,2", "1,2,nan,3,4,5", "1,2,3,0,0,0", "1,2,5,1000,3,4\n1,2,5,1000,3,4"] {
        assert!(parse_resources(invalid).is_err(), "accepted {invalid}");
    }
}

fn fixture() -> (TempDir, Args) {
    let dir = tempfile::tempdir().unwrap();
    let file = |name: &str| dir.path().join(name).into_os_string();
    let args = Args::try_parse_from([
        "bench_abba".into(),
        "--baseline".into(),
        file("baseline"),
        "--candidate".into(),
        file("candidate"),
        "--data-file".into(),
        file("data"),
        "--run-dir".into(),
        file("results"),
        "--source-revision".into(),
        "test-revision".into(),
        "--reservation-note".into(),
        "synthetic measurements".into(),
        "--cooldown".into(),
        "0".into(),
    ])
    .unwrap();
    for executable in [&args.baseline, &args.candidate] {
        fs::write(
            executable,
            format!("#!/bin/sh\n[ \"$1\" = --header ] || exit 7\nprintf '%s\\n' '{HEADER}'\n"),
        )
        .unwrap();
        fs::set_permissions(executable, fs::Permissions::from_mode(0o700)).unwrap();
    }
    File::create(&args.data_file).unwrap().set_len(36_864).unwrap();
    (dir, args)
}

fn csv_row(iops: u64, interval: u64) -> String {
    let secs = 1_000_000.0 / iops as f64;
    let throughput = iops as f64 / 32.0;
    format!(
        "2,measure,uring_cached_read,2,36864,32768,32,1000000,{secs:.6},{iops},{throughput:.1},10,20,30,0.1,0.1,4,64,10000,{interval}\n"
    )
}

#[test]
fn schema_geometry_and_derived_metrics_are_validated() {
    let (_dir, args) = fixture();
    let expected = args.geometry(36_864);
    let valid = csv_row(100_000, 64);
    let row = parse_row(HEADER, &valid, &expected, 64).unwrap();
    assert_eq!(row["IOPS"], 100_000.0);
    assert_eq!(row["ops"], "1000000");
    assert!(parse_row("schema_version,mode", "2,measure", &expected, 64).is_err());
    for (key, replacement) in [
        ("mode", "verify"),
        ("shards", "3"),
        ("IOPS", "nan"),
        ("IOPS", "100"),
        ("diagnostics_interval", "0"),
        ("MBps", "1.0"),
        ("strategy", "std"),
    ] {
        let column = HEADER.split(',').position(|name| name == key).unwrap();
        let mut fields: Vec<_> = valid.trim().split(',').collect();
        fields[column] = replacement;
        assert!(parse_row(HEADER, &fields.join(","), &expected, 64).is_err(), "accepted invalid {key}");
    }
    assert!(parse_row(HEADER, &valid.repeat(2), &expected, 64).is_err());
    assert!(parse_row(&format!("{HEADER},IOPS"), &format!("{},100000", valid.trim()), &expected, 64).is_err());
}

#[test]
fn checks_cli_defaults_and_calibration_constraints() {
    let (_dir, mut args) = fixture();
    assert!(!args.calibration);
    assert_eq!(args.candidate_interval, 64);
    args.validate().unwrap();
    args.calibration = true;
    assert!(args.validate().unwrap_err().to_string().contains("--candidate-interval 0"));
    args.candidate_interval = 0;
    args.rounds = 2;
    assert!(args.validate().unwrap_err().to_string().contains("at least three rounds"));
    args.rounds = 3;
    args.timeout = f64::MAX;
    assert!(args.validate().unwrap_err().to_string().contains("duration"));
}

#[test]
fn dry_run_checks_binary_identity_before_running_headers_and_writes_no_files() {
    let (_dir, mut args) = fixture();
    args.calibration = true;
    args.candidate_interval = 0;
    args.dry_run = true;
    args.validate().unwrap();
    let mut output = Vec::new();
    run(&args, &mut output, &|| panic!("dry run environment guard"), |_, _| {
        panic!("dry run executed a leg")
    })
    .unwrap();
    let plan: Value = serde_json::from_slice(&output).unwrap();
    assert_eq!(plan["mode"], "calibration");
    assert_eq!(plan["plan"].as_array().unwrap().len(), 12);
    assert_eq!(plan["plan"][0], json!([1, "A1"]));
    assert_eq!(plan["plan"][11], json!([3, "A2"]));
    assert!(!args.run_dir.exists());
    // Unexecutable baseline proves hash mismatch is reported before either header command.
    fs::set_permissions(&args.baseline, fs::Permissions::from_mode(0o600)).unwrap();
    fs::write(&args.candidate, "different executable content").unwrap();
    let error = run(&args, &mut Vec::new(), &no_conflicts, |_, _| panic!("unexpected leg")).unwrap_err();
    assert!(error.to_string().contains("same binary content"));
    assert!(!args.run_dir.exists());
}

fn synthetic_leg(command: &Command, prefix: &Path, iops: u64, interval: u64) -> Result<()> {
    let diagnostics = command
        .get_envs()
        .find(|(key, _)| *key == "BENCH_DIAGNOSTICS")
        .unwrap()
        .1
        .unwrap();
    assert_eq!(diagnostics, if interval == 0 { "0" } else { "1" });
    fs::write(prefix.with_extension("csv"), csv_row(iops, interval))?;
    fs::write(prefix.with_extension("stderr"), "")?;
    fs::write(
        prefix.with_extension("resources.csv"),
        format!("1,1,{},1000,3,4\n", 1_000_000.0 / iops as f64 + 1.0),
    )?;
    Ok(())
}

fn read_json(path: PathBuf) -> Value {
    serde_json::from_slice(&fs::read(path).unwrap()).unwrap()
}

#[test]
fn rounds_emit_compatible_provenance_and_stop_on_first_calibration_failure() {
    for failed in [false, true] {
        let (_dir, mut args) = fixture();
        args.calibration = true;
        args.candidate_interval = 0;
        args.validate().unwrap();
        let mut legs = 0;
        let result = run(&args, &mut Vec::new(), &no_conflicts, |command, prefix| {
            legs += 1;
            let iops = if failed && prefix.ends_with("round-2-B1") {
                90_000
            } else {
                100_000
            };
            synthetic_leg(command, prefix, iops, 0)
        });
        assert_eq!(result.is_err(), failed);
        assert_eq!(legs, if failed { 8 } else { 12 });
        let provenance = read_json(args.run_dir.join("provenance.json"));
        assert_eq!(provenance["mode"], "calibration");
        assert_eq!(provenance["binaries"]["A"]["sha256"], provenance["binaries"]["B"]["sha256"]);
        assert_eq!(provenance["binaries"]["A"]["sha256"].as_str().unwrap().len(), 64);
        assert_eq!(provenance["data_identity"].as_array().unwrap().len(), 5);
        let summary = read_json(args.run_dir.join("summary.json"));
        assert_eq!(summary["status"], if failed { "invalid" } else { "valid-calibration" });
        let rounds = summary["rounds"].as_array().unwrap();
        assert_eq!(rounds.len(), if failed { 2 } else { 3 });
        assert!(rounds.iter().all(|round| round.get("candidate_change_pct").is_none()));
        if failed {
            assert!(summary["reason"].as_str().unwrap().contains("calibration drift failed"));
            assert!(!args.run_dir.join("round-3-A1.csv").exists());
        }
        let leg = read_json(args.run_dir.join("round-1-A1.json"));
        assert_eq!(leg["measurement"]["diagnostics_interval"], "0");
        assert_eq!(leg["resources"]["wall_seconds"], 11.0);
    }
}

#[test]
fn comparison_applies_candidate_diagnostics_and_rejects_an_existing_output_directory() {
    let (_dir, args) = fixture();
    args.validate().unwrap();
    run(&args, &mut Vec::new(), &no_conflicts, |command, prefix| {
        let candidate = prefix.to_str().unwrap().contains("-B");
        synthetic_leg(command, prefix, if candidate { 90_000 } else { 100_000 }, if candidate { 64 } else { 0 })
    })
    .unwrap();
    let summary = read_json(args.run_dir.join("summary.json"));
    assert_eq!(summary["status"], "valid-comparison");
    assert!(summary["rounds"][0]["candidate_change_pct"]["IOPS"].as_f64().unwrap() < 0.0);
    assert!(run(&args, &mut Vec::new(), &no_conflicts, |_, _| panic!("must not overwrite results")).is_err());
    assert_eq!(summary, read_json(args.run_dir.join("summary.json")));
}

#[test]
fn changed_dataset_invalidates_the_run_before_next_leg() {
    let (_dir, args) = fixture();
    let error = run(&args, &mut Vec::new(), &no_conflicts, |command, prefix| {
        assert!(prefix.ends_with("round-1-A1"));
        synthetic_leg(command, prefix, 100_000, 0)?;
        File::options().write(true).open(&args.data_file)?.set_len(36_865)?;
        Ok(())
    })
    .unwrap_err();
    assert!(error.to_string().contains("dataset changed during measurement"));
    assert_eq!(read_json(args.run_dir.join("summary.json"))["status"], "invalid");
}

#[test]
fn timeout_and_failed_wrapper_reap_the_owned_process_group() {
    for (script, timeout, expected_error) in [
        ("sleep 30 & wait", Duration::from_millis(100), "deadline"),
        ("sleep 30 & exit 7", Duration::from_secs(5), "exit status: 7"),
    ] {
        let (mut reader, writer) = UnixStream::pair().unwrap();
        reader.set_read_timeout(Some(Duration::from_secs(2))).unwrap();
        let mut command = Command::new("/bin/sh");
        command.args(["-c", script]).stdout(Stdio::from(OwnedFd::from(writer)));
        let error = wait_for_process(&mut command, timeout, &no_conflicts).unwrap_err();
        drop(command);
        assert!(error.to_string().contains(expected_error), "{error}");
        // A surviving descendant still owns stdout, so the stream cannot reach EOF.
        assert_eq!(reader.read(&mut [0u8; 1]).unwrap(), 0);
    }
}

#[test]
fn absent_process_group_preserves_wrapper_error() {
    let mut command = Command::new("/bin/sh");
    command.args(["-c", "exit 7"]);
    let error = wait_for_process(&mut command, Duration::from_secs(5), &no_conflicts).unwrap_err();
    assert!(error.to_string().contains("exit status: 7"), "{error}");
}
