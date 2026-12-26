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
