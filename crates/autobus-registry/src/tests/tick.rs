//! The tick timer against a registry it drives.

use std::collections::BTreeSet;
use std::time::Duration;

use autobus_core::registry::{Applied, Command};
use autobus_core::time::MonoTime;

use super::*;
use crate::TickTimer;
use crate::testing::Random;

const SECOND: u64 = 1_000;

fn at(ms: u64) -> MonoTime {
    MonoTime::from_millis(ms)
}

#[test]
fn time_excludes_what_a_commit_takes_and_never_runs_ahead() {
    let mut rig = Rig::new(1, 1, 1);
    let mut now = 5_000;
    let mut timer = TickTimer::new(at(now), &rig.view());
    for round in 1..=100 {
        assert_eq!(timer.deadline(true), at(now + SECOND));
        assert_eq!(timer.poll(at(now + SECOND - 1), true), None);
        now += SECOND;
        // Nobody else is due yet.
        assert_eq!(timer.poll(at(now), false), None);
        let tick = timer.poll(at(now), true).expect("due");
        assert_eq!(timer.poll(at(now), true), None, "one per base");
        now += 50;
        let time_ms = round * SECOND;
        assert_eq!(
            rig.run(tick),
            Ok(Applied::Tick {
                time_ms,
                seq: round
            })
        );
        timer.observe(at(now), &rig.view());
    }
    // 105 s have passed.
    assert_eq!((now, rig.view().time_ms), (110_000, 100_000));

    // A long silence is carried by one tick up to the cap.
    now += 80_000;
    let tick = timer.poll(at(now), false).expect("due for anyone");
    assert_eq!(
        tick,
        Command::Tick {
            base_seq: 100,
            delta_ms: 80_000
        }
    );
    rig.run(tick).expect("applies");
    assert_eq!(rig.view().time_ms, 160_000);
}

#[test]
fn a_lost_tick_is_proposed_again_with_the_time_that_passed() {
    let mut rig = Rig::new(1, 1, 1);
    let mut timer = TickTimer::new(at(0), &rig.view());
    timer.poll(at(1_000), true).expect("due");
    // Another slot applies, but no tick.
    rig.boot(1);
    timer.observe(at(1_500), &rig.view());
    assert_eq!(timer.deadline(true), at(3_000));
    let tick = |delta_ms| {
        Some(Command::Tick {
            base_seq: 0,
            delta_ms,
        })
    };
    assert_eq!(timer.poll(at(2_999), true), None);
    assert_eq!(timer.poll(at(3_000), true), tick(3_000));
    // The first one arrives after all. The repeat then names an old base.
    rig.run(tick(1_000).expect("a tick")).expect("applies");
    assert!(rig.run(tick(3_000).expect("a tick")).is_err());
    timer.observe(at(3_100), &rig.view());
    assert_eq!(timer.deadline(true), at(4_100));
}

/// A voter with a clock of its own, and how much of the log it has applied.
struct Voter {
    /// How far its clock goes while a million microseconds pass.
    rate: u64,
    /// What its clock showed at the start of the run.
    from: u64,
    /// `None` while it is not running.
    timer: Option<TickTimer>,
    applied: usize,
    leads: bool,
}

impl Voter {
    fn clock(&self, now_us: u64) -> MonoTime {
        let passed = u128::from(now_us) * u128::from(self.rate) / 1_000_000;
        MonoTime::ZERO + Duration::from_micros(self.from + passed as u64)
    }
}

/// Voters that all propose ticks over a network that loses, delays and
/// repeats them, while who leads changes. Returns how often a tick was
/// accepted and how often one came too late.
fn tick_together(seed: u64) -> (u64, u64) {
    const STEP_US: u64 = 10_000;
    let mut random = Random(seed);
    let mut rig = Rig::new(1, 1, 3);
    let interval_us = rig.view().cluster.settings.tick_interval_ms * 1_000;
    // Far more apart than clocks are, so that a mistake is more than what
    // rounding hides.
    let rates = [900_000, 1_000_000, 1_100_000];
    let fastest = rates[2];
    // Every state so far, as each voter gets to see it in its turn.
    let mut log = vec![rig.view()];
    let mut voters = rates.map(|rate| Voter {
        rate,
        from: random.below(1 << 40),
        timer: None,
        applied: 0,
        leads: false,
    });
    let mut flying: Vec<(u64, u64, Command)> = Vec::new();
    let mut advanced = BTreeSet::new();
    let (mut accepted, mut late) = (0, 0);
    // When the last base applied, which is what a delta starts from.
    let mut base_us = 0;
    let calm_from = 300_000_000;
    let end = 400_000_000;
    let mut at_calm = 0;
    let mut now = 0;
    while now < end {
        now += STEP_US;
        let calm = now > calm_from;
        if now == calm_from {
            at_calm = rig.view().time_ms;
        }
        // Whoever thinks that it leads may be wrong, and so may everybody.
        if calm {
            for (voter, leads) in voters.iter_mut().zip([true, false, false]) {
                voter.leads = leads;
            }
        } else if random.below(100) == 0 {
            let voter = random.below(3) as usize;
            voters[voter].leads = !voters[voter].leads;
        }
        for (id, voter) in (1..).zip(&mut voters) {
            let clock = voter.clock(now);
            let Some(timer) = &mut voter.timer else {
                // It starts from whatever it has caught up to.
                if calm || random.below(200) == 0 {
                    voter.applied = log.len() - 1;
                    voter.timer = Some(TickTimer::new(clock, &log[voter.applied]));
                }
                continue;
            };
            if !calm && random.below(3_000) == 0 {
                voter.timer = None;
                continue;
            }
            while voter.applied + 1 < log.len() && (calm || random.below(4) == 0) {
                voter.applied += 1;
                timer.observe(clock, &log[voter.applied]);
            }
            let Some(tick) = timer.poll(clock, voter.leads) else {
                continue;
            };
            let copies = if calm { 1 } else { random.below(3) };
            for _ in 0..copies {
                let takes = if calm {
                    STEP_US
                } else {
                    random.below(4 * interval_us)
                };
                flying.push((now + takes, id, tick.clone()));
            }
        }
        flying.sort_by_key(|(lands, ..)| *lands);
        let landed = flying.partition_point(|(lands, ..)| *lands <= now);
        for (_, id, tick) in flying.drain(..landed).collect::<Vec<_>>() {
            let before = rig.view();
            let Command::Tick { base_seq, .. } = tick else {
                panic!("{tick:?}");
            };
            let outcome = rig.by(id, tick);
            let after = rig.view();
            if outcome.is_ok() {
                accepted += 1;
                assert_eq!(base_seq, before.tick_seq, "seed {seed}");
                assert!(advanced.insert(base_seq), "seed {seed}: {base_seq} twice");
                // No more than went by on the fastest of the clocks since
                // the base was decided.
                let most = (now - base_us) as u128 * fastest as u128 / 1_000_000_000;
                let delta = after.time_ms - before.time_ms;
                assert!(
                    delta > 0 && u128::from(delta) <= most + 1,
                    "seed {seed}: {delta} ms in {most}"
                );
                base_us = now;
            } else {
                late += 1;
                assert_eq!(after.time_ms, before.time_ms, "seed {seed}");
                assert!(advanced.contains(&base_seq), "seed {seed}: {outcome:?}");
            }
            let most = u128::from(now) * fastest as u128 / 1_000_000_000;
            assert!(u128::from(after.time_ms) <= most, "seed {seed}");
            log.push(after);
        }
    }
    // Once ticks arrive again, the time goes on with the clock of the node
    // that leads, less what a commit takes.
    let gained = rig.view().time_ms - at_calm;
    assert!(
        (85_000..=110_000).contains(&gained),
        "seed {seed}: {gained}"
    );
    (accepted, late)
}

#[test]
fn time_follows_the_clocks_whoever_leads_and_whatever_happens_to_ticks() {
    let (mut accepted, mut late) = (0, 0);
    for seed in 0..4 {
        let (a, l) = tick_together(seed);
        accepted += a;
        late += l;
    }
    assert!(accepted > 400 && late > 100, "{accepted}, {late}");
}
