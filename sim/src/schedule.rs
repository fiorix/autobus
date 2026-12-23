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
        "Fence-only control\n{inversion}\nV7\n{}released {:?}\n",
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

    fn assignment(&mut self, r: usize) -> [Node; 3] {
        let candidates = NODES.map(|node| Candidate {
            node,
            zone: node as u8 % 3,
            weight: (1 + self.index(4)) as u32,
        });
        let mut members = [A, B, C];
        let chosen = place(0, &candidates, r).expect("four eligible stores");
        members[..r].copy_from_slice(&chosen);
        members
    }
}

fn refresh(run: &mut Run) -> Result<(), String> {
    run.step(SampleRelease)?;
    run.step(StartBarrier)?;
    run.step(FinishBarrier)?;
    Ok(())
}

fn deliver(run: &mut Run, e: usize, id: Option<u8>) -> Result<(), String> {
    if let Outcome::Assigned(p) = run.step(Publish(e, id))? {
        for node in run.model.epochs[e].members.clone() {
            while run.model.epochs[e].stores[node as usize].highest_stored < p.offset {
                if run.step(Store(e, node))? == Outcome::Refused {
                    break;
                }
            }
            run.step(Reply(e, node, p.offset))?;
        }
    }
    Ok(())
}

// Stop injecting faults. Restore links, replay outstanding requests and
// verify that the surviving data suffice for a full read and another write.
fn converge(run: &mut Run) -> Result<(), String> {
    for node in NODES {
        run.step(Restart(node))?;
    }
    run.step(Rotate([A, B, C], 3))?;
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
            run.step(Decide(e))?;
            for n in NODES {
                run.step(Repair(e, n))?;
            }
            run.step(Recover(e))?;
        }
    }
    run.step(Rebuild)?;
    refresh(run)?;
    let active = run.model.active();
    deliver(run, active, None)?;
    if !run.model.read().1 || run.model.epochs[active].committed != 1 || !run.model.ids_ready {
        return Err(format!("no progress after healing\n{}", run.trace()));
    }
    Ok(())
}

pub(crate) fn fault_run(seed: u64) -> Result<Run, String> {
    let mut rng = Rng(seed);
    let mut run = Run::new(Model::new(Rule::Decided, vec![A, B, C]));
    deliver(&mut run, 0, Some(0))?;
    let mut ticks = 0;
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
                10 | 11 => Flush(e, n),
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
                29 if run.model.epochs[old].phase == Phase::Closing => Abandon {
                    epoch: old,
                    externally_fenced: false,
                },
                29 => ForceEnd(old),
                _ => {
                    deliver(&mut run, e, None)?;
                    continue;
                }
            };
            if run.step(event)? == Outcome::Applied && matches!(event, ProposeTick(_)) {
                ticks += 1;
            }
        }
        for n in NODES {
            run.step(Restart(n))?;
        }
        if round == 2 && rng.index(4) == 0 {
            run.step(Disaster { forgotten_from: 0 })?;
            ticks = 0;
        } else {
            let r = if rng.index(3) == 0 { 1 } else { 3 };
            run.step(Rotate(rng.assignment(r), r))?;
            // Let one clean source race the remaining reports and repairs.
            let first = run.model.epochs[active].members[0];
            run.step(Fence(active, first))?;
            run.step(Seal(active, first, rng.index(8) == 0))?;
            run.step(Decide(active))?;
        }
        refresh(&mut run)?;
        deliver(&mut run, active + 1, None)?;
    }
    converge(&mut run)?;
    Ok(run)
}
