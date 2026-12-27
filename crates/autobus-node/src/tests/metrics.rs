//! What a node shows of its own work.

use autobus_core::registry::Reached;

use super::*;

// The value of `name`, with its label if it has one.
fn number(machine: &mut Machine, name: &str) -> Option<String> {
    let text = machine.core().metrics().into_text();
    let mut lines = text.lines().filter_map(|line| line.rsplit_once(' '));
    lines
        .find(|(of, _)| *of == name)
        .map(|(_, value)| value.to_owned())
}

#[track_caller]
fn shows(machine: &mut Machine, wanted: &[(&str, &str)]) {
    for (name, value) in wanted {
        assert_eq!(number(machine, name).as_deref(), Some(*value), "{name}");
    }
}

#[test]
fn a_commit_takes_until_the_record_is_stored() {
    let mut machine = Machine::init();
    machine.store().hold = true;
    machine.submit(1, "orders", Some("m1"));
    machine.pass(30);
    shows(
        &mut machine,
        &[
            ("autobus_shard_pending_publishes", "1"),
            ("autobus_shard_commit_seconds_count", "0"),
            ("autobus_shard_publishes_total{result=\"stored\"}", "0"),
        ],
    );
    machine.store().hold = false;
    machine.poll();
    assert_eq!(machine.acks(), [(1, Ok((1, 1, false)))]);
    // Known already, so it says nothing of how long a record takes.
    assert_eq!(machine.publish(2, "orders", Some("m1")), Ok((1, 1, true)));
    shows(
        &mut machine,
        &[
            ("autobus_shard_pending_publishes", "0"),
            ("autobus_shard_commit_seconds_count", "1"),
            ("autobus_shard_commit_seconds_sum", "0.030000"),
            ("autobus_shard_publishes_total{result=\"stored\"}", "1"),
            ("autobus_shard_publishes_total{result=\"duplicate\"}", "1"),
            ("autobus_shard_publishes_total{result=\"other\"}", "0"),
        ],
    );
}

#[test]
fn a_read_counts_while_it_waits_and_when_it_ends() {
    let mut machine = Machine::init();
    assert!(machine.read("orders", 1_000).is_none());
    shows(&mut machine, &[("autobus_node_reads", "1")]);
    assert_eq!(machine.publish(1, "orders", None), Ok((1, 1, false)));
    assert!(machine.finished().is_some());
    shows(
        &mut machine,
        &[
            ("autobus_node_reads", "0"),
            ("autobus_node_reads_total{result=\"served\"}", "1"),
            ("autobus_node_reads_total{result=\"unavailable\"}", "0"),
        ],
    );
}

#[test]
fn a_node_that_is_cut_off_shows_for_how_long() {
    let mut machine = Machine::init();
    shows(
        &mut machine,
        &[
            ("autobus_node_ready", "1"),
            ("autobus_node_majority_age_seconds", "0.000000"),
        ],
    );
    machine.durable.borrow_mut().hold_barriers = true;
    machine.pass(60_000);
    let age = number(&mut machine, "autobus_node_majority_age_seconds").expect("an age");
    assert!(age.parse::<f64>().expect("seconds") > 59.0, "{age}");
    shows(&mut machine, &[("autobus_node_ready", "0")]);
}

#[test]
fn an_alert_counts_once_and_its_end_does_not() {
    let mut machine = Machine::init();
    let few = Reached { nodes: 1, of: 5 };
    for reached in [Some(few), None] {
        machine.durable.borrow_mut().dials_few = Some(reached);
        machine.poll();
        assert_eq!(machine.core().take_alerts().len(), 1);
    }
    shows(
        &mut machine,
        &[
            ("autobus_node_alerts_total{kind=\"dials_few\"}", "1"),
            ("autobus_node_alerts_total{kind=\"digest_differs\"}", "0"),
        ],
    );
}

#[test]
fn a_read_whose_caller_has_gone_is_cancelled() {
    let mut machine = Machine::init();
    assert!(machine.read("orders", 1_000).is_none());
    for _ in 0..2 {
        machine.core().drop_read(7);
    }
    shows(
        &mut machine,
        &[
            ("autobus_node_reads", "0"),
            ("autobus_node_reads_total{result=\"cancelled\"}", "1"),
        ],
    );
}

#[test]
fn what_a_sequencer_had_taken_when_the_store_failed_is_unknown() {
    let mut machine = Machine::init();
    machine.store().hold = true;
    machine.submit(1, "orders", None);
    machine.submit(2, "orders", None);
    machine.poll();
    shows(&mut machine, &[("autobus_shard_pending_publishes", "2")]);
    let key = machine.core().view().shards[0].current.expect("an epoch");
    machine.store().inject = Some(StoreEvent::Fault {
        key,
        last_durable: autobus_core::id::Offset::ZERO,
        error: StoreError::Io,
    });
    machine.poll();
    shows(
        &mut machine,
        &[
            ("autobus_shard_sequencers", "0"),
            ("autobus_shard_pending_publishes", "0"),
            (
                "autobus_shard_publishes_total{result=\"unknown_outcome\"}",
                "2",
            ),
        ],
    );
}

// What keeps the node from admitting clients.
#[track_caller]
fn not_ready(machine: &mut Machine, wanted: &[&str]) {
    let text = machine.core().metrics().into_text();
    let prefix = "autobus_node_not_ready{reason=\"";
    let reasons = text.lines().filter_map(|line| line.strip_prefix(prefix));
    let holds: Vec<_> = reasons
        .filter_map(|line| line.strip_suffix("\"} 1"))
        .collect();
    assert_eq!(holds, wanted);
    assert_eq!(machine.core().is_ready(), wanted.is_empty());
}

#[test]
fn a_node_that_admits_nobody_says_why() {
    let mut machine = Machine::created();
    machine.make();
    not_ready(&mut machine, &["starting", "no_contact"]);
    machine.poll();
    not_ready(&mut machine, &[]);
    for full in [true, false] {
        for news in [&[Alert::DiskFull(full)][..], &[]] {
            machine.store().inject = Some(StoreEvent::Capacity { full });
            machine.poll();
            not_ready(&mut machine, if full { &["store_full"] } else { &[] });
            assert_eq!(machine.core().take_alerts(), news);
        }
    }
    machine.durable.borrow_mut().hold_barriers = true;
    machine.pass(60_000);
    not_ready(&mut machine, &["no_contact"]);
    machine.core().stop();
    not_ready(&mut machine, &["stopping", "no_contact"]);
}

#[test]
fn a_node_that_starts_on_a_full_disk_says_so() {
    let mut machine = Machine::init();
    assert!(machine.core().take_alerts().is_empty());
    machine.crash();
    machine.disk.set_full(true);
    machine.start();
    assert_eq!(machine.core().take_alerts(), [Alert::DiskFull(true)]);
    not_ready(&mut machine, &["store_full"]);
}

#[test]
fn a_disk_that_does_not_answer_shows_for_how_long() {
    let mut machine = Machine::init();
    let of = |calls| format!("autobus_node_disk_silent_seconds{{calls=\"{calls}\"}}");
    // The first look only sees that something is open.
    machine.store().disks.reads = HANGS;
    machine.durable.borrow_mut().disk = HANGS;
    (0..4).for_each(|_| machine.pass(1_000));
    for (calls, silent) in [
        ("record_writes", "0.000000"),
        ("record_reads", "3.000000"),
        ("record_removals", "0.000000"),
        ("journal", "0.000000"),
        ("registry_log", "3.000000"),
        ("node_files", "0.000000"),
    ] {
        let found = number(&mut machine, &of(calls));
        assert_eq!(found.as_deref(), Some(silent), "{calls}");
    }
    machine.store().disks.reads.finished += 1;
    machine.pass(1_000);
    shows(&mut machine, &[(&of("record_reads"), "0.000000")]);
}

#[test]
fn a_flush_is_dated_when_it_ends_and_not_a_turn_later() {
    let mut machine = Machine::init();
    machine.publish(1, "orders", None).expect("acknowledged");
    let count = "autobus_store_flush_seconds_count";
    let before = number(&mut machine, count).expect("a count");
    let mut turns = 0;
    // The turn that starts it sees its end as well.
    while number(&mut machine, count).as_ref() == Some(&before) {
        machine.pass(50);
        turns += 1;
        assert!(turns < 100, "no flush");
    }
    shows(
        &mut machine,
        &[("autobus_store_flush_seconds_sum", "0.000000")],
    );
}
