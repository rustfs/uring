// Copyright 2024 RustFS Team
// SPDX-License-Identifier: Apache-2.0

use std::collections::HashSet;

use csv::{ReaderBuilder, StringRecord};
use serde_json::{Map, Value, json};

use super::Result;

pub(super) const LEGS: [&str; 4] = ["A1", "B1", "B2", "A2"];
const METRICS: [&str; 8] = [
    "secs",
    "IOPS",
    "MBps",
    "p50_us",
    "p99_us",
    "p999_us",
    "startup_secs",
    "shutdown_secs",
];
const RESOURCES: [&str; 6] = [
    "user_seconds",
    "system_seconds",
    "wall_seconds",
    "max_rss_kib",
    "voluntary_switches",
    "involuntary_switches",
];

fn single_record(input: &str) -> Result<StringRecord> {
    let mut reader = ReaderBuilder::new().has_headers(false).from_reader(input.as_bytes());
    let mut records = reader.records();
    let record = records.next().transpose()?.ok_or("expected one CSV record")?;
    if records.next().is_some() {
        return Err("expected exactly one CSV record".into());
    }
    Ok(record)
}

fn finite_measurement(value: &str, key: &str) -> Result<f64> {
    match value.trim().parse::<f64>() {
        Ok(value) if value.is_finite() && value >= 0.0 => Ok(value),
        _ => Err(format!("invalid numeric field: {key}").into()),
    }
}

pub(super) fn parse_row(header: &str, output: &str, expected: &[(&str, u64)], interval: u64) -> Result<Map<String, Value>> {
    let names = single_record(header)?;
    if names.iter().collect::<HashSet<_>>().len() != names.len() {
        return Err("duplicate CSV column".into());
    }
    let values = single_record(output)?;
    if values.len() != names.len() {
        return Err("expected exactly one row matching the executable header".into());
    }
    let mut row: Map<String, Value> = names
        .iter()
        .zip(values.iter())
        .map(|(key, value)| (key.into(), value.into()))
        .collect();
    let field = |key: &str| -> Result<&str> {
        row.get(key)
            .and_then(Value::as_str)
            .ok_or_else(|| format!("missing required CSV column: {key}").into())
    };
    if field("schema_version")? != "2" || field("mode")? != "measure" {
        return Err("not a schema-v2 measurement".into());
    }
    if field("strategy")? != "uring_cached_read" {
        return Err("unexpected backend".into());
    }
    for (key, wanted) in expected.iter().copied().chain([("diagnostics_interval", interval)]) {
        if field(key)?.trim().parse::<u64>().ok() != Some(wanted) {
            return Err(format!("configuration mismatch: {key}").into());
        }
    }
    for key in METRICS {
        let value = finite_measurement(
            row.get(key)
                .and_then(Value::as_str)
                .ok_or_else(|| format!("missing required CSV column: {key}"))?,
            key,
        )?;
        row.insert(key.into(), json!(value));
    }
    let secs = metric(&row, "secs");
    let iops = metric(&row, "IOPS");
    if secs <= 0.0 || iops <= 0.0 {
        return Err("empty measurement".into());
    }
    let geometry = |name| expected.iter().find(|(key, _)| *key == name).expect("complete geometry").1 as f64;
    let computed_iops = geometry("ops") / secs;
    if !computed_iops.is_finite() || (iops - computed_iops).abs() > (computed_iops * 0.00001).max(1.0) {
        return Err("IOPS does not match operation count and workload duration".into());
    }
    if (metric(&row, "MBps") - computed_iops * geometry("read_size") / (1024.0 * 1024.0)).abs() > 0.1 {
        return Err("throughput does not match read geometry".into());
    }
    Ok(row)
}

pub(super) fn parse_resources(output: &str) -> Result<Map<String, Value>> {
    let values = single_record(output.trim())?;
    if values.len() != RESOURCES.len() {
        return Err("incomplete process resource report".into());
    }
    let resources = RESOURCES
        .into_iter()
        .zip(values.iter())
        .map(|(key, value)| Ok((key.into(), json!(finite_measurement(value, key)?))))
        .collect::<Result<Map<String, Value>>>()?;
    if metric(&resources, "wall_seconds") <= 0.0 || metric(&resources, "max_rss_kib") <= 0.0 {
        return Err("empty process resource report".into());
    }
    Ok(resources)
}

pub(super) fn metric(row: &Map<String, Value>, key: &str) -> f64 {
    row[key].as_f64().expect("validated numeric CSV field")
}

pub(super) fn percent_change(after: f64, before: f64) -> Result<f64> {
    if before == 0.0 {
        return if after == 0.0 {
            Ok(0.0)
        } else {
            Err("zero baseline prevents percentage attribution".into())
        };
    }
    let change = 100.0 * (after / before - 1.0);
    if !change.is_finite() {
        return Err("non-finite percentage change".into());
    }
    Ok(change)
}

pub(super) fn evaluate_round(
    rows: &[(&str, Map<String, Value>)],
    throughput: f64,
    tail: f64,
    calibration: bool,
) -> Result<Value> {
    if !rows.iter().map(|(leg, _)| *leg).eq(LEGS) {
        return Err("incomplete or reordered ABBA round".into());
    }
    let [a1, b1, b2, a2] = std::array::from_fn(|index| &rows[index].1);
    let mean = |left, right, key| f64::midpoint(metric(left, key), metric(right, key));
    let iops = percent_change(metric(a2, "IOPS"), metric(a1, "IOPS"))?;
    let p99 = percent_change(metric(a2, "p99_us"), metric(a1, "p99_us"))?;
    let within_gate = |iops: f64, p99: f64| iops.abs() <= throughput && p99.abs() <= tail;
    let mut valid = within_gate(iops, p99);
    let mut result = json!({"valid": valid, "baseline_drift": {"iops_pct": iops, "p99_pct": p99}});
    if calibration {
        let mut middle = Map::new();
        for (leg, row) in [("B1", b1), ("B2", b2)] {
            let iops = percent_change(metric(row, "IOPS"), mean(a1, a2, "IOPS"))?;
            let p99 = percent_change(metric(row, "p99_us"), mean(a1, a2, "p99_us"))?;
            valid &= within_gate(iops, p99);
            middle.insert(leg.into(), json!({"iops_pct": iops, "p99_pct": p99}));
        }
        result["middle_drift"] = json!(middle);
        result["valid"] = json!(valid);
    } else if valid {
        let changes = ["IOPS", "p99_us", "p999_us"]
            .into_iter()
            .map(|key| Ok((key.into(), json!(percent_change(mean(b1, b2, key), mean(a1, a2, key))?))))
            .collect::<Result<Map<String, Value>>>()?;
        result["candidate_change_pct"] = json!(changes);
    }
    Ok(result)
}
