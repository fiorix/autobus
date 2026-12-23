mod check;
mod model;
mod registry;
mod schedule;
mod storage;

#[cfg(test)]
mod tests;

use std::process::ExitCode;

fn number(s: &str) -> Result<u64, String> {
    s.parse()
        .map_err(|_| format!("expected an unsigned integer, got {s:?}"))
}

fn run(args: &[String]) -> Result<(), String> {
    let seeds = match args {
        [] => 100,
        [cmd] if cmd == "witness" => {
            print!("{}", schedule::witness()?);
            return Ok(());
        }
        [cmd, seed] if cmd == "replay" => {
            let run = schedule::fault_run(number(seed)?)?;
            print!("{}", run.trace());
            return Ok(());
        }
        [cmd, count] if cmd == "check" => number(count)?,
        _ => return Err("usage: autobus-sim [witness | replay SEED | check COUNT]".into()),
    };
    let counts = schedule::explore()?;
    println!(
        "{} handoff schedules, {} fence-only inversions, 0 decided-end inversions, {} decided-end events",
        counts.schedules, counts.inversions, counts.events
    );
    let (mut events, mut acks, mut accepted) = (0, 0, 0);
    for seed in 0..seeds {
        let run = schedule::fault_run(seed).map_err(|err| format!("replay {seed}\n{err}"))?;
        let stats = run.stats();
        events += stats.0;
        acks += stats.1;
        accepted += stats.2;
    }
    println!(
        "{seeds} fault schedules, {events} events, {acks} acknowledged, {accepted} accepted, all converged"
    );
    Ok(())
}

fn main() -> ExitCode {
    match run(&std::env::args().skip(1).collect::<Vec<_>>()) {
        Ok(()) => ExitCode::SUCCESS,
        Err(error) => {
            eprintln!("{error}");
            ExitCode::FAILURE
        }
    }
}
