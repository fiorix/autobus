use crate::check::Run;
use crate::model::{Event, Event::*, Model, Outcome, Phase, Rule};
use crate::registry::{Candidate, NODES, Node, Node::*, place};

const X: [Event; 7] = [
    Publish(1, None),
    Store(1, A),
    Store(1, C),
    Store(1, D),
    Reply(1, A, 1),
    Reply(1, C, 1),
    Reply(1, D, 1),
];
const Y: [Event; 2] = [Publish(0, None), Store(0, B)];
const END: [Event; 3] = [Fence(0, B), Seal(0, B, false), Decide(0)];
const CHAINS: [&[Event]; 3] = [&X, &Y, &END];

fn handoff(rule: Rule, schedule: &[Event]) -> Result<Run, String> {
    let mut run = Run::new(Model::new(rule, vec![A, B, C]));
    run.step(Rotate([A, C, D], 3))?;
    run.step(Fence(0, A))?;
    for &event in schedule {
        run.step(event)?;
    }
    // Retry a publish refused by the gate. Completion is required even
    // when the attempted early publish never reached a replica.
    if run.model.epochs[1].log.is_empty() {
        for event in X {
            run.step(event)?;
        }
    }
    for event in [
        Seal(0, A, false),
        Repair(0, A),
        Repair(0, D),
        Recover(0),
        Rebuild,
    ] {
        run.step(event)?;
    }
    if !run.model.read().1 || run.model.epochs[1].committed != 1 {
        return Err(format!("handoff failed to converge\n{}", run.trace()));
    }
    Ok(run)
}

pub(crate) fn witness() -> Result<String, String> {
    let schedule = CHAINS.concat();
    let inversion = match handoff(Rule::FenceOnly, &schedule) {
        Err(err) if err.starts_with("order inversion") => err,
        Err(err) => return Err(err),
        Ok(_) => return Err("negative control did not find the stale-writer inversion".into()),
    };
    let safe = handoff(Rule::Decided, &schedule)?;
    Ok(format!(
        "Fence-only control\n{inversion}\nDecided-end gate\n{}released {:?}\n",
        safe.trace(),
        safe.model.read().0
    ))
}

#[derive(Default, Debug, PartialEq, Eq)]
pub(crate) struct Counts {
    pub schedules: usize,
    pub inversions: usize,
    pub events: usize,
}

pub(crate) fn explore() -> Result<Counts, String> {
    fn visit(
        schedule: &mut Vec<Event>,
        next: [usize; 3],
        counts: &mut Counts,
    ) -> Result<(), String> {
        let mut leaf = true;
        for (i, chain) in CHAINS.iter().enumerate() {
            if let Some(&event) = chain.get(next[i]) {
                leaf = false;
                let mut after = next;
                after[i] += 1;
                schedule.push(event);
                visit(schedule, after, counts)?;
                schedule.pop();
            }
        }
        if leaf {
            counts.schedules += 1;
            if let Err(err) = handoff(Rule::FenceOnly, schedule) {
                if !err.starts_with("order inversion") {
                    return Err(err);
                }
                counts.inversions += 1;
            }
            counts.events += handoff(Rule::Decided, schedule)?.stats().0;
        }
        Ok(())
    }
    let mut counts = Counts::default();
    visit(&mut Vec::new(), [0; 3], &mut counts)?;
    if counts.inversions == 0 {
        return Err("negative control found no inversions".into());
    }
    Ok(counts)
}

// Specify the generator and sample from its high bits so a seed describes
// the same schedule on 32- and 64-bit hosts.
struct Rng(u64);

impl Rng {
    fn index(&mut self, n: usize) -> usize {
        self.0 = self
            .0
            .wrapping_mul(6364136223846793005)
            .wrapping_add(1442695040888963407);
        ((self.0 >> 32) % n as u64) as usize
    }

    fn node(&mut self) -> Node {
        NODES[self.index(4)]
    }

    fn assignment(&mut self, r: usize, up: [bool; 4]) -> Option<[Node; 3]> {
        let candidates: Vec<_> = NODES
            .into_iter()
            .filter(|n| up[*n as usize])
            .map(|node| Candidate {
                node,
                zone: node as u8 % 3,
                weight: (1 + self.index(4)) as u32,
            })
            .collect();
        let chosen = place(0, &candidates, r)?;
        let mut members = [A, B, C];
        members[..r].copy_from_slice(&chosen);
        Some(members)
    }
}

fn refresh(run: &mut Run) -> Result<(), String> {
    run.step(SampleRelease)?;
    run.step(StartBarrier)?;
    run.step(FinishBarrier)?;
    Ok(())
}

fn deliver(run: &mut Run, e: usize, id: Option<u8>) -> Result<bool, String> {
    let p = match run.step(Publish(e, id))? {
        Outcome::Assigned(p) => p,
        Outcome::Duplicate(_) => return Ok(true),
        _ => return Ok(false),
    };
    for node in run.model.epochs[e].members.clone() {
        while run.model.epochs[e].stores[node as usize].highest_stored < p.offset {
            if run.step(Store(e, node))? == Outcome::Refused {
                break;
            }
        }
        run.step(Reply(e, node, p.offset))?;
    }
    Ok(run.model.epochs[e].committed >= p.offset)
}

// Stop injecting faults. Restore links, replay outstanding requests and
// verify that the surviving data suffice for a full read and another write.
fn converge(run: &mut Run) -> Result<(), String> {
    for node in NODES {
        run.step(Restart(node))?;
    }
    let live: Vec<Node> = NODES
        .into_iter()
        .filter(|n| run.model.up[*n as usize])
        .collect();
    let r = if live.len() >= 3 { 3 } else { 1 };
    let mut target = [A, B, C];
    target[..r].copy_from_slice(&live[..r]);
    run.step(Rotate(target, r))?;
    for e in 0..run.model.active() {
        if run.model.epochs[e].forgotten || run.model.epochs[e].phase == Phase::Recovered {
            continue;
        }
        for n in run.model.epochs[e].members.clone() {
            run.step(Fence(e, n))?;
            run.step(Seal(e, n, false))?;
        }
        run.step(SealClean(e))?;
        if run.model.epochs[e].phase != Phase::Recovered {
            run.step(StopSequencer(e))?;
            if run.model.epochs[e].phase == Phase::Closing {
                run.step(Abandon {
                    epoch: e,
                    externally_fenced: true,
                })?;
                continue;
            }
            run.step(Decide(e))?;
            if run.model.epochs[e].phase == Phase::Fenced {
                run.step(ForceEnd(e))?;
            }
            for _ in 0..2 {
                for &n in &live {
                    run.step(Repair(e, n))?;
                }
                if run.step(Recover(e))? == Outcome::Applied {
                    break;
                }
                run.step(ForceEnd(e))?;
            }
        }
    }
    // If an earlier Recovered epoch's sole surviving copy was permanently banned
    // (e.g. via Abandon on a later epoch), declare its unavailable range lost.
    if !run.model.read().1 {
        for e in 0..run.model.active() {
            if !run.model.epochs[e].forgotten && run.model.epochs[e].phase == Phase::Recovered {
                run.step(StopSequencer(e))?;
                run.step(ForceEnd(e))?;
            }
        }
    }
    run.step(Rebuild)?;
    refresh(run)?;
    let active = run.model.active();
    deliver(run, active, None)?;
    if run.model.clock.now < run.model.hold_until {
        let wait = run.model.hold_until - run.model.clock.now;
        run.step(Wait(wait))?;
        refresh(run)?;
    }
    deliver(run, active, Some(99))?;
    if !run.model.read().1 || run.model.epochs[active].committed != 2 || !run.model.ids_ready {
        return Err(format!("no progress after healing\n{}", run.trace()));
    }
    // Exercise the same keys that may have been lost during the handoff.
    for key in 0..3 {
        if !deliver(run, active, Some(key))? {
            return Err(format!("ID {key} stalled after healing\n{}", run.trace()));
        }
    }
    Ok(())
}

pub(crate) fn fault_run(seed: u64) -> Result<Run, String> {
    let mut rng = Rng(seed);
    let mut run = Run::new(Model::new(Rule::Decided, vec![A, B, C]));
    deliver(&mut run, 0, Some(0))?;
    let mut ticks = 0;
    let mut abandoned = false;
    for round in 0..4 {
        let active = run.model.active();
        for _ in 0..32 {
            let n = rng.node();
            let e = if rng.index(3) == 0 {
                rng.index(active + 1)
            } else {
                active
            };
            let old = rng.index(active.max(1));
            let offset = run.model.epochs[e].stores[n as usize].highest_stored;
            let event = match rng.index(32) {
                0 => Wait([250, 1_000, 5_000, 30_000, 120_000][rng.index(5)]),
                1 => StartBarrier,
                2 => FinishBarrier,
                3 => ProposeTick(rng.index(2) == 1),
                4 => ApplyTick(rng.index(ticks.max(1))),
                5 => Crash(n),
                6 => Restart(n),
                7 => Quiesce(e, n),
                8 => ReportSync(e, n),
                9 => Commit(e, n),
                10 | 11 => Flush(e, n, rng.index(10) == 0),
                12 | 13 => Publish(e, None),
                14 => Publish(e, Some(rng.index(3) as u8)),
                15..=18 => Store(e, n),
                19 | 20 => Reply(e, n, offset),
                21 | 22 => Fence(old, n),
                23 => Seal(old, n, rng.index(5) == 0),
                24 => SealClean(old),
                25 => Decide(old),
                26 => Repair(old, n),
                27 => Recover(old),
                28 => Rebuild,
                29 if run.model.epochs[old].phase == Phase::Closing => {
                    let allow_real = !abandoned && run.model.epochs[old].members.len() == 1;
                    Abandon {
                        epoch: old,
                        externally_fenced: allow_real && rng.index(2) == 0,
                    }
                }
                29 => ForceEnd(old),
                _ => {
                    deliver(&mut run, e, None)?;
                    continue;
                }
            };
            if let ForceEnd(e) = event
                && run.model.epochs[e].phase == Phase::Recovered
            {
                run.step(StopSequencer(e))?;
            }
            if let Recover(e) = event
                && !run.model.epochs[e].losses.is_empty()
            {
                run.step(StopSequencer(e))?;
            }
            let outcome = run.step(event)?;
            if outcome == Outcome::Applied {
                match event {
                    ProposeTick(_) => ticks += 1,
                    Abandon { .. } => abandoned = true,
                    _ => {}
                }
            }
        }
        let leave_down = (rng.index(2) == 0).then(|| rng.node());
        for n in NODES {
            if Some(n) != leave_down {
                run.step(Restart(n))?;
            }
        }
        if round == 2 && rng.index(4) == 0 {
            let generation = run.model.epochs[run.model.active()].generation;
            let resolved = run
                .model
                .epochs
                .iter()
                .take_while(|ep| ep.forgotten || ep.phase == Phase::Recovered)
                .count();
            let first_in_gen = run
                .model
                .epochs
                .iter()
                .position(|ep| ep.generation == generation)
                .unwrap_or(0);
            let forgotten_from =
                if resolved > first_in_gen && resolved <= run.model.active() && rng.index(2) == 0 {
                    resolved
                } else {
                    first_in_gen
                };
            if run.step(Disaster { forgotten_from })? == Outcome::Applied {
                ticks = 0;
                abandoned = false;
            }
        } else {
            let live_count = run.model.up.iter().filter(|&&u| u).count();
            let r = if live_count < 3 || rng.index(3) == 0 {
                1
            } else {
                3
            };
            if let Some(members) = rng.assignment(r, run.model.up) {
                let prev = run.model.active();
                if run.step(Rotate(members, r))? == Outcome::Applied && rng.index(2) == 0 {
                    // Sometimes let one clean source race the remaining reports and repairs;
                    // other rounds leave predecessors undecided across rotations.
                    let first = run.model.epochs[prev].members[0];
                    run.step(Fence(prev, first))?;
                    run.step(Seal(prev, first, rng.index(8) == 0))?;
                    run.step(Decide(prev))?;
                }
            }
        }
        refresh(&mut run)?;
        let tip = run.model.active();
        deliver(&mut run, tip, None)?;
    }
    converge(&mut run)?;
    Ok(run)
}
