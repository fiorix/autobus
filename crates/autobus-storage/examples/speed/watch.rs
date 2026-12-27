//! What the store says of itself, and what the system says of it.

use std::collections::{BTreeMap, HashMap};
use std::fs;
use std::os::unix::fs::MetadataExt;
use std::path::Path;

use autobus_core::metrics::Page;
use autobus_core::store::LocalStore;
use autobus_storage::Store;

/// The numbers page, each number by its name with the label.
pub struct Numbers(HashMap<String, f64>);

impl Numbers {
    pub fn of(store: &Store) -> Self {
        let mut page = Page::default();
        store.metrics(&mut page);
        let text = page.into_text();
        let lines = text.lines().filter(|line| !line.starts_with('#'));
        let numbers = lines.filter_map(|line| {
            let (name, value) = line.rsplit_once(' ')?;
            let name = name.strip_prefix("autobus_store_")?;
            Some((name.to_owned(), value.parse().ok()?))
        });
        Self(numbers.collect())
    }

    pub fn get(&self, name: &str) -> f64 {
        *self.0.get(name).unwrap_or_else(|| panic!("no {name}"))
    }

    /// All that have this name, whatever their label is.
    pub fn sum(&self, name: &str) -> f64 {
        let begin = format!("{name}{{");
        let of = self.0.iter().filter(|(of, _)| of.starts_with(&begin));
        of.map(|(_, value)| value).sum()
    }
}

/// The files of a store, as long as they were when they were last seen.
#[derive(Clone, Default)]
pub struct Files {
    seen: BTreeMap<String, u64>,
    /// What those take that are there now.
    pub held: u64,
}

impl Files {
    pub fn look(&mut self, dir: &Path) {
        self.held = 0;
        let Ok(files) = fs::read_dir(dir.join("log")) else {
            return;
        };
        for file in files.flatten() {
            // One can go at any time.
            let Ok(meta) = file.metadata() else { continue };
            let name = file.file_name().to_string_lossy().into_owned();
            self.held += meta.blocks() * 512;
            self.seen.insert(name, meta.len());
        }
    }

    /// The length of all with this ending, also of those that are gone.
    pub fn len(&self, ending: &str) -> u64 {
        let of = self.seen.iter().filter(|(name, _)| name.ends_with(ending));
        of.map(|(_, len)| len).sum()
    }
}

/// What the system has counted so far of this process and of the disk.
#[derive(Clone, Default)]
pub struct System {
    /// Processor time in seconds, by the name of the thread.
    pub threads: BTreeMap<String, f64>,
    /// Seconds in which the threads that drive the store and write its files
    /// waited for a core.
    pub no_core: f64,
    /// Bytes this process had written.
    pub written: f64,
    /// Seconds in which the disk had anything to do, for anybody.
    pub disk: f64,
}

impl System {
    pub fn now(dir: &Path) -> Self {
        let (threads, no_core) = threads();
        Self {
            threads,
            no_core,
            written: field("/proc/self/io", "write_bytes:"),
            disk: disk(dir).unwrap_or(0.0),
        }
    }
}

/// What the threads that read old records have asked the disk for.
#[derive(Clone, Copy, Default)]
pub struct Asked {
    pub requests: f64,
    pub bytes: f64,
}

impl Asked {
    pub fn now() -> Self {
        let mut all = Self::default();
        for task in fs::read_dir("/proc/self/task").into_iter().flatten() {
            let Ok(task) = task.map(|task| task.path()) else {
                continue;
            };
            let name = fs::read_to_string(task.join("comm")).unwrap_or_default();
            if name.starts_with("autobus-cold") {
                let io = task.join("io").to_string_lossy().into_owned();
                all.requests += field(&io, "syscr:");
                all.bytes += field(&io, "read_bytes:");
            }
        }
        all
    }

    pub fn since(self, before: Self) -> Self {
        Self {
            requests: self.requests - before.requests,
            bytes: self.bytes - before.bytes,
        }
    }
}

/// The most memory the process had since [`forget_peak`], in bytes.
pub fn peak() -> f64 {
    field("/proc/self/status", "VmHWM:") * 1024.0
}

pub fn forget_peak() {
    // Only the word "5" does that. Without it the peak is of a point before.
    let _ = fs::write("/proc/self/clear_refs", "5");
}

fn field(file: &str, name: &str) -> f64 {
    let text = fs::read_to_string(file).unwrap_or_default();
    let line = text.lines().find_map(|line| line.strip_prefix(name));
    let value = line.and_then(|line| line.split_whitespace().next());
    value.and_then(|value| value.parse().ok()).unwrap_or(0.0)
}

fn threads() -> (BTreeMap<String, f64>, f64) {
    let mut all = BTreeMap::new();
    let mut no_core = 0.0;
    for task in fs::read_dir("/proc/self/task")
        .into_iter()
        .flatten()
        .flatten()
    {
        let Ok(stat) = fs::read_to_string(task.path().join("stat")) else {
            continue;
        };
        // The name is in brackets, and the numbers follow.
        let Some((name, rest)) = stat
            .split_once('(')
            .and_then(|(_, rest)| rest.rsplit_once(')'))
        else {
            continue;
        };
        let ticks: Vec<f64> = rest
            .split_whitespace()
            .skip(11)
            .take(2)
            .filter_map(|ticks| ticks.parse().ok())
            .collect();
        *all.entry(name.to_owned()).or_default() += ticks.iter().sum::<f64>() / 100.0;
        if ["speed", "autobus-flush"].contains(&name) {
            let waited = fs::read_to_string(task.path().join("schedstat")).unwrap_or_default();
            let waited = waited.split_whitespace().nth(1);
            no_core += waited.and_then(|ns| ns.parse::<f64>().ok()).unwrap_or(0.0) / 1e9;
        }
    }
    (all, no_core)
}

fn disk(dir: &Path) -> Option<f64> {
    let dev = fs::metadata(dir).ok()?.dev();
    let major = (dev >> 8) & 0xfff;
    let minor = (dev & 0xff) | ((dev >> 12) & 0xf_ff00);
    let text = fs::read_to_string("/proc/diskstats").ok()?;
    let of = text.lines().find_map(|line| {
        let fields: Vec<&str> = line.split_whitespace().collect();
        let is_it = fields[0] == major.to_string() && fields[1] == minor.to_string();
        is_it.then(|| fields.get(12)?.parse::<f64>().ok())
    });
    Some(of?? / 1_000.0)
}
