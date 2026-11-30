// Copyright 2024 RustFS Team
// SPDX-License-Identifier: Apache-2.0

#![forbid(unsafe_code)]

#[cfg(unix)]
#[path = "bench_abba/runner.rs"]
mod runner;

fn main() -> std::process::ExitCode {
    #[cfg(unix)]
    return runner::main();

    #[cfg(not(unix))]
    {
        eprintln!("bench_abba measurements require Linux, GNU time and taskset");
        std::process::ExitCode::from(2)
    }
}
