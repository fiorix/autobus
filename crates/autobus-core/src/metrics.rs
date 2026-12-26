//! Numbers that a node keeps of itself, and the page that shows them.
//!
//! Whoever has a number also names it: each part of a node writes its own
//! onto the [`Page`], in the text format of Prometheus. Names and labels are
//! fixed when the program is built. So no name of a queue or key can get onto
//! a page, and its length does not grow with the cluster.

use std::collections::BTreeSet;
use std::fmt::Write;
use std::time::Duration;

/// The first bucket of a [`Histogram`] ends here, in microseconds. Each one
/// after it reaches twice as far.
const FIRST_BOUND_US: u64 = 64;

/// Buckets with a bound. The last of them ends at about 67 seconds.
const BOUNDS: usize = 21;

/// How long something took, by how often.
#[derive(Clone, Debug, Default, Eq, PartialEq)]
pub struct Histogram {
    /// Each value is counted once, in the first bucket that reaches it. The
    /// last bucket has no bound.
    buckets: [u64; BOUNDS + 1],
    sum: Duration,
}

impl Histogram {
    /// Counts one that took `took`.
    pub fn observe(&mut self, took: Duration) {
        let bounds = (0..BOUNDS).map(bound);
        let at = bounds.take_while(|bound| *bound < took).count();
        self.buckets[at] += 1;
        self.sum = self.sum.saturating_add(took);
    }

    /// How many were counted.
    #[must_use]
    pub fn count(&self) -> u64 {
        self.buckets.iter().sum()
    }
}

fn bound(bucket: usize) -> Duration {
    Duration::from_micros(FIRST_BOUND_US << bucket)
}

/// The kind of a number, as the page names it.
#[derive(Clone, Copy, Debug)]
enum Kind {
    Counter,
    Gauge,
    Histogram,
}

impl Kind {
    fn name(self) -> &'static str {
        match self {
            Self::Counter => "counter",
            Self::Gauge => "gauge",
            Self::Histogram => "histogram",
        }
    }
}

/// A page of numbers.
///
/// A name stands on it once. It begins with `autobus_`, and ends with its
/// unit if it has one (`_seconds`, `_bytes`), or with `_total` if it only
/// ever grows. Debug builds panic on any other.
#[derive(Clone, Debug, Default)]
pub struct Page {
    text: String,
    names: BTreeSet<&'static str>,
}

impl Page {
    /// Adds a number that only grows while the process runs.
    pub fn counter(&mut self, name: &'static str, help: &'static str, value: u64) {
        self.head(name, help, Kind::Counter);
        self.line(format_args!("{name} {value}"));
    }

    /// Adds a number that goes up and down.
    pub fn gauge(&mut self, name: &'static str, help: &'static str, value: u64) {
        self.head(name, help, Kind::Gauge);
        self.line(format_args!("{name} {value}"));
    }

    /// Adds a time that goes up and down, such as the age of something.
    pub fn age(&mut self, name: &'static str, help: &'static str, value: Duration) {
        debug_assert!(name.ends_with("_seconds"), "{name} is a time");
        self.head(name, help, Kind::Gauge);
        self.line(format_args!("{name} {}", seconds(value)));
    }

    /// Adds numbers that only grow, one for each value of `label`.
    pub fn counters(
        &mut self,
        name: &'static str,
        help: &'static str,
        label: &'static str,
        values: impl IntoIterator<Item = (&'static str, u64)>,
    ) {
        self.head(name, help, Kind::Counter);
        self.labelled(name, label, values);
    }

    /// Adds numbers that go up and down, one for each value of `label`.
    pub fn gauges(
        &mut self,
        name: &'static str,
        help: &'static str,
        label: &'static str,
        values: impl IntoIterator<Item = (&'static str, u64)>,
    ) {
        self.head(name, help, Kind::Gauge);
        self.labelled(name, label, values);
    }

    /// Adds times that go up and down, one for each value of `label`.
    pub fn ages(
        &mut self,
        name: &'static str,
        help: &'static str,
        label: &'static str,
        values: impl IntoIterator<Item = (&'static str, Duration)>,
    ) {
        debug_assert!(name.ends_with("_seconds"), "{name} is a time");
        self.head(name, help, Kind::Gauge);
        let values = values.into_iter();
        self.labelled(name, label, values.map(|(of, value)| (of, seconds(value))));
    }

    /// Adds how long something took.
    pub fn histogram(&mut self, name: &'static str, help: &'static str, values: &Histogram) {
        debug_assert!(name.ends_with("_seconds"), "{name} is a time");
        self.head(name, help, Kind::Histogram);
        // On the page a bucket counts all that the ones before it do too.
        let mut through = 0;
        for (bucket, count) in values.buckets[..BOUNDS].iter().enumerate() {
            through += count;
            let bound = seconds(bound(bucket));
            self.line(format_args!("{name}_bucket{{le=\"{bound}\"}} {through}"));
        }
        let count = values.count();
        self.line(format_args!("{name}_bucket{{le=\"+Inf\"}} {count}"));
        self.line(format_args!("{name}_sum {}", seconds(values.sum)));
        self.line(format_args!("{name}_count {count}"));
    }

    /// Adds all that is on `other`, which another part of the node wrote.
    pub fn append(&mut self, other: Self) {
        for name in other.names {
            self.name(name);
        }
        self.text.push_str(&other.text);
    }

    /// The page as it is sent.
    #[must_use]
    pub fn into_text(self) -> String {
        self.text
    }

    fn head(&mut self, name: &'static str, help: &'static str, kind: Kind) {
        self.name(name);
        debug_assert_eq!(
            matches!(kind, Kind::Counter),
            name.ends_with("_total"),
            "{name} is a {}",
            kind.name()
        );
        debug_assert!(!help.contains(['\n', '\\']), "the help of {name}");
        self.line(format_args!("# HELP {name} {help}"));
        self.line(format_args!("# TYPE {name} {}", kind.name()));
    }

    fn name(&mut self, name: &'static str) {
        debug_assert!(
            name.starts_with("autobus_") && is_plain(name),
            "{name} is no name for a number"
        );
        let is_new = self.names.insert(name);
        debug_assert!(is_new, "{name} is on the page twice");
    }

    fn labelled(
        &mut self,
        name: &str,
        label: &str,
        values: impl IntoIterator<Item = (&'static str, impl std::fmt::Display)>,
    ) {
        debug_assert!(is_plain(label), "{label} is no label");
        for (of, value) in values {
            debug_assert!(is_plain(of), "{of} is no value of a label");
            self.line(format_args!("{name}{{{label}=\"{of}\"}} {value}"));
        }
    }

    fn line(&mut self, line: std::fmt::Arguments<'_>) {
        writeln!(self.text, "{line}").expect("a string takes it");
    }
}

fn is_plain(name: &str) -> bool {
    let is_plain = |c: char| c.is_ascii_lowercase() || c.is_ascii_digit() || c == '_';
    !name.is_empty() && name.chars().all(is_plain)
}

fn seconds(time: Duration) -> String {
    format!("{}.{:06}", time.as_secs(), time.subsec_micros())
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn a_page_reads_as_prometheus_wants_it() {
        let mut page = Page::default();
        page.counter("autobus_stores_total", "Records stored.", 7);
        page.gauge("autobus_epochs", "Epochs that are open.", 3);
        page.age(
            "autobus_oldest_unsynced_seconds",
            "Age of the oldest record that is not on the disk.",
            Duration::from_micros(1_250_003),
        );
        page.gauges(
            "autobus_pool_bytes",
            "Memory in use.",
            "pool",
            [("append", 10), ("read", 0)],
        );
        page.ages(
            "autobus_silent_seconds",
            "Time without an answer.",
            "disk",
            [("journal", Duration::from_millis(1_500))],
        );
        let expected = "\
# HELP autobus_stores_total Records stored.
# TYPE autobus_stores_total counter
autobus_stores_total 7
# HELP autobus_epochs Epochs that are open.
# TYPE autobus_epochs gauge
autobus_epochs 3
# HELP autobus_oldest_unsynced_seconds Age of the oldest record that is not on the disk.
# TYPE autobus_oldest_unsynced_seconds gauge
autobus_oldest_unsynced_seconds 1.250003
# HELP autobus_pool_bytes Memory in use.
# TYPE autobus_pool_bytes gauge
autobus_pool_bytes{pool=\"append\"} 10
autobus_pool_bytes{pool=\"read\"} 0
# HELP autobus_silent_seconds Time without an answer.
# TYPE autobus_silent_seconds gauge
autobus_silent_seconds{disk=\"journal\"} 1.500000
";
        assert_eq!(page.into_text(), expected);
    }

    #[test]
    fn a_bucket_has_what_took_as_long_as_its_bound() {
        let mut values = Histogram::default();
        for us in [0, 64, 65, 128, 129] {
            values.observe(Duration::from_micros(us));
        }
        // One that no bound reaches.
        values.observe(Duration::from_secs(68));
        assert_eq!(values.buckets[..4], [2, 2, 1, 0]);
        assert_eq!(values.buckets[BOUNDS], 1);

        let mut page = Page::default();
        page.histogram("autobus_flush_seconds", "Time of a flush.", &values);
        let text = page.into_text();
        let lines: Vec<_> = text.lines().collect();
        assert_eq!(lines.len(), 2 + BOUNDS + 3);
        assert_eq!(lines[2], "autobus_flush_seconds_bucket{le=\"0.000064\"} 2");
        assert_eq!(lines[3], "autobus_flush_seconds_bucket{le=\"0.000128\"} 4");
        assert_eq!(lines[4], "autobus_flush_seconds_bucket{le=\"0.000256\"} 5");
        assert_eq!(
            lines[22],
            "autobus_flush_seconds_bucket{le=\"67.108864\"} 5"
        );
        assert_eq!(lines[23], "autobus_flush_seconds_bucket{le=\"+Inf\"} 6");
        assert_eq!(lines[24], "autobus_flush_seconds_sum 68.000386");
        assert_eq!(lines[25], "autobus_flush_seconds_count 6");
    }

    #[test]
    fn the_parts_of_a_node_share_a_page() {
        let mut page = Page::default();
        page.gauge("autobus_epochs", "Epochs.", 1);
        let mut other = Page::default();
        other.gauge("autobus_clients", "Clients.", 2);
        page.append(other);
        let text = page.into_text();
        assert!(text.contains("\nautobus_epochs 1\n") && text.ends_with("\nautobus_clients 2\n"));
    }

    #[test]
    #[cfg(debug_assertions)]
    #[should_panic(expected = "autobus_epochs is on the page twice")]
    fn a_name_that_two_parts_use_is_noticed() {
        let mut page = Page::default();
        page.gauge("autobus_epochs", "Epochs.", 1);
        page.append(page.clone());
    }

    #[test]
    #[cfg(debug_assertions)]
    #[should_panic(expected = "autobus_epochs is a counter")]
    fn a_counter_is_named_as_one() {
        Page::default().counter("autobus_epochs", "Epochs.", 1);
    }
}
