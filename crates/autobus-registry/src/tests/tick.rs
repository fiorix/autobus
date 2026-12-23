//! The tick timer against a registry it drives.

use autobus_core::registry::{Applied, Command};
use autobus_core::time::MonoTime;

use super::*;
use crate::TickTimer;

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
