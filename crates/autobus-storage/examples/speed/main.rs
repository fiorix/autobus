//! How fast the store is, on real files and without the rest of a node.
//!
//! The load does not wait for the answers. Each record is due at a fixed time,
//! and what happens to it counts from then on. The rate is raised until the
//! store does not follow: until it refuses records, or until what is not on
//! the disk gets older and older. The highest rate at which it follows for a
//! whole point, each time it is tried, is the answer. At half of that the
//! store then takes the same records while others read old ones, while it
//! looks for damage, and if it is asked for that while it gives a copy of
//! shards that have few records in each block.
//!
//! ```text
//! cargo run --release -p autobus-storage --example speed -- --plan
//! ```
//!
//! says how long all of it takes, and `--help` how to ask for less. Numbers
//! that are to count need a machine and a disk that do nothing else.

mod load;
mod run;
mod watch;

use std::fmt::Write;
use std::path::PathBuf;
use std::process::ExitCode;
use std::sync::Arc;
use std::time::Duration;

use autobus_storage::Config;

use load::Load;
use run::{Bench, Beside, COPY_BLOCKS, COPY_TIME, Copied, Old, Outcome, point};

/// As many as a cluster has if nobody says otherwise.
const SHARDS: u32 = 256;

const MIB: f64 = 1_048_576.0;

/// From one rate to the next once the limit is near: four of them double it.
const STEP: f64 = 1.189;

/// Seconds for the old records of a copy, a flush for each block, and for the
/// pages at rest.
const FILL_THIN: f64 = 120.0;

const HELP: &str = "\
How fast the store is, on real files.

  --queues 1,100,10000    how many queues take turns
  --bytes 100,1024,65536  payload of a record
  --ids with,without      whether records have a message ID
  --beside none,reader,readers,check
                          what goes on at half of the highest rate: nothing, one
                          reader of old records, as many as are admitted, or the
                          search for damage. \"\" leaves that out. There is also
                          copy: shards with one record and with eight in a block
                          are copied, first at rest and then beside the writes.
                          That runs once, whatever --times says
  --rate N                take this one as the highest, and do not look for it
  --seconds 60            how long a point counts
  --warm 10               how long it runs before that
  --probe 10              how long a point counts while the rate is looked for
  --times 3               how often each point is run
  --old-mib 2048          old records for the readers and the search
  --keep-mib 1024         files are removed once this much was written after them
  --file-mib 1024         size of a file
  --dir target/speed      where to write. A directory in it is made and removed
  --plan                  only say how long it takes
";

/// What the records are like.
#[derive(Clone, Copy, Debug)]
pub struct Shape {
    queues: usize,
    bytes: usize,
    ids: bool,
}

impl Shape {
    // With what a block says of each record, more or less.
    fn on_disk(&self) -> u64 {
        self.bytes as u64 + if self.ids { 60 } else { 25 }
    }
}

struct Options {
    shapes: Vec<Shape>,
    beside: Vec<Beside>,
    rate: Option<u64>,
    seconds: f64,
    warm: f64,
    probe: f64,
    times: usize,
    old: u64,
    keep: u64,
    file: u64,
    dir: PathBuf,
    plan: bool,
}

fn main() -> ExitCode {
    let options = match options(std::env::args().skip(1)) {
        Ok(Some(options)) => options,
        Ok(None) => {
            print!("{HELP}");
            return ExitCode::SUCCESS;
        }
        Err(error) => {
            eprintln!("speed: {error}");
            return ExitCode::from(2);
        }
    };
    println!("{}", options.how_long());
    if options.plan {
        return ExitCode::SUCCESS;
    }
    println!("{}", head());
    for shape in &options.shapes {
        if let Err(error) = options.measure(*shape) {
            eprintln!("speed: {}: {error}", options.dir.display());
            return ExitCode::FAILURE;
        }
    }
    ExitCode::SUCCESS
}

fn options(mut args: impl Iterator<Item = String>) -> Result<Option<Options>, String> {
    let mut given = std::collections::BTreeMap::from(
        [
            ("--queues", "1,100,10000"),
            ("--bytes", "100,1024,65536"),
            ("--ids", "with,without"),
            ("--beside", "none,reader,readers,check"),
            ("--rate", "0"),
            ("--seconds", "60"),
            ("--warm", "10"),
            ("--probe", "10"),
            ("--times", "3"),
            ("--old-mib", "2048"),
            ("--keep-mib", "1024"),
            ("--file-mib", "1024"),
            ("--dir", "target/speed"),
        ]
        .map(|(name, value)| (name.to_owned(), value.to_owned())),
    );
    let mut plan = false;
    while let Some(name) = args.next() {
        match name.as_str() {
            "--help" | "-h" => return Ok(None),
            "--plan" => plan = true,
            _ => {
                let known = given.get_mut(&name);
                let known = known.ok_or_else(|| format!("{name} is unknown, see --help"))?;
                *known = args.next().ok_or_else(|| format!("{name} needs a value"))?;
            }
        }
    }
    let list = |name: &str| {
        let values = given[name].split(',').filter(|value| !value.is_empty());
        values.map(str::to_owned).collect::<Vec<_>>()
    };
    let number = |name: &str| {
        let value = given[name].parse::<f64>().ok();
        let value = value.filter(|value| (0.0..1e15).contains(value));
        value.ok_or_else(|| format!("{name} needs a number"))
    };
    let numbers = |name: &str| {
        let one = |value: String| value.parse().ok().filter(|value| *value > 0);
        let all: Option<Vec<usize>> = list(name).into_iter().map(one).collect();
        all.ok_or_else(|| format!("{name} needs numbers"))
    };
    let mut shapes = Vec::new();
    for ids in list("--ids") {
        let ids = match ids.as_str() {
            "with" => true,
            "without" => false,
            other => return Err(format!("--ids {other}: with or without")),
        };
        for queues in numbers("--queues")? {
            for bytes in numbers("--bytes")? {
                shapes.push(Shape { queues, bytes, ids });
            }
        }
    }
    let beside = list("--beside").into_iter().map(|beside| {
        Ok(match beside.as_str() {
            "none" => Beside::Nothing,
            "reader" => Beside::Readers(1),
            "readers" => Beside::Readers(Config::default().cold_slots),
            "copy" => Beside::Copy,
            "check" => Beside::Check,
            other => return Err(format!("--beside {other} is unknown, see --help")),
        })
    });
    let mib = |name: &str| number(name).map(|value| (value * MIB) as u64);
    Ok(Some(Options {
        shapes,
        beside: beside.collect::<Result<_, _>>()?,
        rate: Some(number("--rate")? as u64).filter(|rate| *rate > 0),
        seconds: number("--seconds")?,
        warm: number("--warm")?,
        probe: number("--probe")?,
        times: (number("--times")? as usize).max(1),
        old: mib("--old-mib")?,
        keep: mib("--keep-mib")?,
        file: mib("--file-mib")?,
        dir: given["--dir"].clone().into(),
        plan,
    }))
}

impl Options {
    fn how_long(&self) -> String {
        let point = self.warm + self.seconds + 2.0;
        // About eight to come near to the limit, and two to find it.
        let looks = match self.rate {
            Some(_) => 0.0,
            None => 10.0 * (self.probe_warm() + self.probe + 1.0),
        };
        let times = self.times as f64;
        // Old records are written first, and the store starts again.
        let beside = self.beside.iter().map(|beside| match beside {
            // Mostly for the flushes of the old records.
            Beside::Copy => point + FILL_THIN,
            _ => times * point + 30.0,
        });
        let beside = beside.sum::<f64>();
        let each = looks + times * point + beside;
        format!(
            "{} kinds of records, about {:.0} minutes for each and {:.1} hours for all",
            self.shapes.len(),
            each / 60.0,
            each * self.shapes.len() as f64 / 3_600.0
        )
    }

    fn probe_warm(&self) -> f64 {
        self.warm.min(3.0)
    }

    fn config(&self, shape: Shape) -> Config {
        let defaults = Config::default();
        Config {
            // The upper half has the old records, so that floors for the new
            // ones leave them alone.
            shards: 2 * SHARDS,
            max_payload: defaults.max_payload.max(shape.bytes as u32),
            // By default this goes by the size of the disk.
            partition_bytes: self.file,
            ..defaults
        }
    }

    fn measure(&self, shape: Shape) -> std::io::Result<()> {
        let mut highest = match self.rate {
            Some(rate) => rate,
            None => self.look_for_highest(shape)?,
        };
        loop {
            let runs = self.runs(shape, highest, None)?;
            if runs.iter().all(|run| run.gave_way.is_none()) || self.rate.is_some() {
                println!("{}", summary(shape, highest, Beside::Nothing, &runs));
                break;
            }
            highest = (highest as f64 / STEP) as u64;
        }
        for beside in &self.beside {
            let runs = self.runs(shape, highest / 2, Some(*beside))?;
            println!("{}", summary(shape, highest / 2, *beside, &runs));
        }
        Ok(())
    }

    // The highest rate at which it follows for a short time.
    fn look_for_highest(&self, shape: Shape) -> std::io::Result<u64> {
        let follows = |rate: u64| {
            let run = self.one(shape, rate, None, [self.probe_warm(), self.probe])?;
            println!("{}", line("try", shape, rate, Beside::Nothing, &run));
            Ok::<_, std::io::Error>(run.gave_way.is_none())
        };
        // Something that every disk should do, about 8 MiB in a second.
        let mut good = (8.0 * MIB / shape.on_disk() as f64) as u64;
        while !follows(good)? {
            good /= 2;
            if good == 0 {
                return Err(std::io::Error::other("it does not follow at any rate"));
            }
        }
        while follows(2 * good)? {
            good *= 2;
        }
        for step in [STEP * STEP, STEP] {
            let next = (good as f64 * step) as u64;
            if follows(next)? {
                good = next;
            }
        }
        Ok(good)
    }

    fn runs(
        &self,
        shape: Shape,
        rate: u64,
        beside: Option<Beside>,
    ) -> std::io::Result<Vec<Outcome>> {
        let mut runs = Vec::new();
        let times = match beside {
            Some(Beside::Copy) => 1,
            _ => self.times,
        };
        for _ in 0..times {
            let run = self.one(shape, rate, beside, [self.warm, self.seconds])?;
            let shown = beside.unwrap_or(Beside::Nothing);
            println!("{}", line("run", shape, rate, shown, &run));
            let is_over = run.gave_way.is_some() && beside.is_none();
            runs.push(run);
            if is_over {
                break;
            }
        }
        Ok(runs)
    }

    // On a store of its own. There are old records if anything goes on beside,
    // and also if that is nothing, so that both can be compared.
    fn one(
        &self,
        shape: Shape,
        rate: u64,
        beside: Option<Beside>,
        times: [f64; 2],
    ) -> std::io::Result<Outcome> {
        let scratch = Scratch::new(&self.dir)?;
        let mut bench = Bench::create(&scratch.0, self.config(shape))?;
        let mut old: Option<Old> = None;
        let mut at_rest = Vec::new();
        if beside == Some(Beside::Copy) {
            // With few queues there would not be enough shards.
            let queues = shape.queues.max(100);
            let load = Load::new(Shape { queues, ..shape }, 0, bench.boot, true);
            // A copy is read from the disk without a new start as well. That
            // would make one index of all, which is less to read.
            let thin = bench.fill_thin(&load, self.old);
            at_rest = bench.copy(&thin);
            old = Some(thin);
        } else if beside.is_some() {
            let records = (self.old / shape.on_disk()).max(shape.queues as u64);
            // More than a thousand flushes would take too long.
            let load = Load::new(shape, rate.max(records / 1_000), bench.boot, true);
            old = Some(bench.fill(load, records));
            // What was written last would be in memory still.
            bench = bench.restart()?;
        }
        let load = Arc::new(Load::new(shape, rate, bench.boot, false));
        let mut run = point(
            &mut bench,
            &load,
            old.as_ref(),
            beside.unwrap_or(Beside::Nothing),
            times,
            (shape.bytes, self.keep),
        );
        if run.is_full {
            let more = "the disk has no room left, try a lower --old-mib, --keep-mib or --file-mib";
            return Err(std::io::Error::other(more));
        }
        run.at_rest = at_rest;
        Ok(run)
    }
}

// A directory that is gone when the point is over.
struct Scratch(PathBuf);

impl Scratch {
    fn new(dir: &std::path::Path) -> std::io::Result<Self> {
        std::fs::create_dir_all(dir)?;
        let own = dir.join(format!("run-{}", std::process::id()));
        // Whatever is there is not from this process.
        std::fs::create_dir(&own)?;
        // The disk still has to do with the files of the point before.
        std::thread::sleep(Duration::from_millis(500));
        Ok(Self(own))
    }
}

impl Drop for Scratch {
    fn drop(&mut self) {
        if let Err(error) = std::fs::remove_dir_all(&self.0) {
            eprintln!("speed: cannot remove {}: {error}", self.0.display());
        }
    }
}

fn head() -> String {
    let mut text = String::from(
        "\
Times are in milliseconds: middle, 99 of 100, most. 'flush' is one flush, 'on disk' the age of
its oldest record when it is done, 'taken' the time until a record is in memory, from when it was
due. 'memory' is what the store counts and what the process had, in MiB; the second includes the
records that this program made ahead. 'disk' is what takes room there for a byte of payload:
index, the rest of the files with records, journal. 'busy' is the thread that drives the store,
the one that writes, those that read and the one that looks for damage, in percent of a core, the
disk in percent of the time, and the thread that frees old records, in percent of a core again.
'waits' is how much of the time the store waited for syncs, and how much its first two threads
wanted to run and had no core: with more than a little of that, something else is going on on the
machine.\n\n",
    );
    let _ = write!(
        text,
        "{:3} {:>6} {:>6} {:3} {:9} {:>9} {:>7} | {:^20} | {:^20} | {:^20} | {:^11} | {:^18} | {:^23} | {:^7} |",
        "",
        "queues",
        "bytes",
        "ids",
        "beside",
        "records/s",
        "MiB/s",
        "flush",
        "on disk",
        "taken",
        "memory",
        "disk",
        "busy",
        "waits"
    );
    text
}

fn name(beside: Beside) -> String {
    match beside {
        Beside::Nothing => "-".into(),
        Beside::Readers(count) => format!("{count} reading"),
        Beside::Copy => "copy".into(),
        Beside::Check => "check".into(),
    }
}

fn line(what: &str, shape: Shape, rate: u64, beside: Beside, run: &Outcome) -> String {
    let mut text = format!(
        "{what:3} {:>6} {:>6} {:3} {:9} {rate:>9} {:>7.1} |",
        shape.queues,
        shape.bytes,
        if shape.ids { "yes" } else { "no" },
        name(beside),
        run.payload(shape) / MIB,
    );
    for times in [&run.flush, &run.on_disk, &run.taken] {
        let _ = write!(
            text,
            " {:>6.1} {:>6.1} {:>6.1} |",
            times.of_hundred(50.0),
            times.of_hundred(99.0),
            times.most
        );
    }
    let of = |name: &str| run.threads.get(name).copied().unwrap_or(0.0);
    let _ = write!(
        text,
        " {:>5.0} {:>5.0} | {:>6.4} {:>5.3} {:>5.3} | {:>3.0} {:>3.0} {:>3.0} {:>3.0} {:>3.0} {:>3.0} | {:>3.0} {:>3.0} |",
        run.memory / MIB,
        run.process / MIB,
        run.index,
        run.framing,
        run.journal,
        of("speed"),
        of("autobus-flush"),
        of("autobus-cold"),
        of("autobus-check"),
        run.disk,
        of("autobus-free"),
        run.syncs,
        run.no_core,
    );
    if run.reads.most > 0.0 {
        let _ = write!(
            text,
            " read {:.0} records/s, {:.1} MiB/s, a page {:.1} {:.1} {:.1}",
            run.read_records as f64 / run.seconds,
            run.read_bytes as f64 / run.seconds / MIB,
            run.reads.of_hundred(50.0),
            run.reads.of_hundred(99.0),
            run.reads.most
        );
    }
    if run.checked > 0.0 {
        let _ = write!(
            text,
            " checked {:.1} MiB/s",
            run.checked / run.seconds / MIB
        );
        if let Some(at) = run.all_checked {
            let _ = write!(text, ", nothing left after {at:.0} s");
        }
    }
    if run.late > 1.0 {
        let _ = write!(text, " RECORDS MADE LATE: {:.0} ms", run.late);
    }
    if let Some(why) = &run.gave_way {
        let _ = write!(text, " GAVE WAY: {why}");
    }
    for differs in &run.differs {
        let _ = write!(text, " THE PAGE DIFFERS: {differs}");
    }
    text
}

impl Outcome {
    // Bytes of payload in a second.
    fn payload(&self, shape: Shape) -> f64 {
        self.records as f64 * shape.bytes as f64 / self.seconds.max(1e-9)
    }
}

// The middle one of all runs, with the lowest and the highest.
fn summary(shape: Shape, rate: u64, beside: Beside, runs: &[Outcome]) -> String {
    let of = |value: &dyn Fn(&Outcome) -> f64| {
        let mut values: Vec<f64> = runs.iter().map(value).collect();
        values.sort_by(f64::total_cmp);
        let (low, high) = (values[0], values[values.len() - 1]);
        format!("{:.1} ({low:.1} to {high:.1})", values[values.len() / 2])
    };
    let mut text = format!(
        "=== {} queues, {} bytes, {} ids, beside: {}: {rate} records/s, {} MiB/s, flush {}, of 100 {}",
        shape.queues,
        shape.bytes,
        if shape.ids { "with" } else { "without" },
        name(beside),
        of(&|run| run.payload(shape) / MIB),
        of(&|run| run.flush.of_hundred(50.0)),
        of(&|run| run.flush.of_hundred(99.0)),
    );
    if matches!(beside, Beside::Readers(_)) {
        let read = |run: &Outcome| run.read_bytes as f64 / run.seconds.max(1e-9) / MIB;
        let _ = write!(text, ", read {} MiB/s", of(&read));
    }
    let failed = runs.iter().filter(|run| run.gave_way.is_some()).count();
    if failed > 0 {
        let _ = write!(text, ", gave way in {failed} of {}", runs.len());
    }
    for run in runs {
        for (when, pages) in [("at rest", &run.at_rest), ("beside", &run.copied)] {
            text.push_str(&copies(when, pages));
        }
    }
    text
}

// The longest page of each shard that was copied, and what that makes of one
// with as many blocks as a page can have.
fn copies(when: &str, pages: &[Copied]) -> String {
    let mut text = String::new();
    let mut longest = std::collections::BTreeMap::new();
    for page in pages {
        let known = longest.entry(page.each).or_insert(*page);
        if page.seconds > known.seconds {
            *known = *page;
        }
    }
    for (each, page) in &longest {
        let count = pages.iter().filter(|page| page.each == *each).count();
        let blocks = page.blocks;
        let of = |value: f64| value / blocks as f64;
        let _ = write!(
            text,
            "\n    copy {when}, {each} in a block, {blocks} blocks: "
        );
        if !page.in_time {
            let _ = write!(text, "NOT THERE after {:.1} s", page.seconds);
            continue;
        }
        let _ = write!(
            text,
            "a page {:.2} s, the longest of {count}, {:.2} ms, {:.1} requests and {:.1} KiB for a block, so up to {:.1} s of the {} that it has",
            page.seconds,
            of(page.seconds) * 1e3,
            of(page.asked.requests),
            of(page.asked.bytes) / 1024.0,
            of(page.seconds) * COPY_BLOCKS as f64,
            COPY_TIME.as_secs(),
        );
    }
    text
}
