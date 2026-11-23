use std::collections::HashMap;

use fastrand::Rng;

use crate::files::folder;

/// Sequence in which files are uploaded.
///
/// All modes mix folders randomly to avoid concentrating writes in one key range.
/// They differ in how they space files from the same folder in the upload queue.
/// Uploading several files into a new folder at the same time can cause
/// `409 FolderAlreadyExists` errors. Spacing those uploads apart aims to make
/// these errors less likely.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq, clap::ValueEnum)]
pub enum Order {
    /// Uniformly random.
    Random,
    /// One random file per folder first, then the rest, each part in random order.
    Seed,
    /// Like `seed`, starting with the largest file of each folder: the fastest order measured.
    #[default]
    LargeSeed,
    /// The files of each folder evenly spaced over the whole sequence.
    Spread,
}

impl Order {
    pub fn needs_sizes(self) -> bool {
        self == Order::LargeSeed
    }
}

/// Reorders `items`; `describe` returns the key and size of an item.
pub fn arrange<T>(
    items: Vec<T>,
    order: Order,
    rng: &mut Rng,
    describe: impl Fn(&T) -> (&str, u64),
) -> Vec<T> {
    let sequence = match order {
        Order::Random => {
            let mut sequence: Vec<usize> = (0..items.len()).collect();
            rng.shuffle(&mut sequence);
            sequence
        }
        Order::Seed => seeded(&shuffled_folders(&items, rng, &describe), rng),
        Order::LargeSeed => {
            let mut folders = shuffled_folders(&items, rng, &describe);
            for members in &mut folders {
                let largest = (0..members.len())
                    .max_by_key(|&at| describe(&items[members[at]]).1)
                    .unwrap_or(0);
                members.swap(0, largest);
            }
            seeded(&folders, rng)
        }
        Order::Spread => spread(&shuffled_folders(&items, rng, &describe), rng),
    };
    let mut slots: Vec<Option<T>> = items.into_iter().map(Some).collect();
    sequence
        .into_iter()
        .map(|at| slots[at].take().expect("every index occurs once"))
        .collect()
}

/// The indices of `items` by folder, shuffled within each folder.
fn shuffled_folders<T>(
    items: &[T],
    rng: &mut Rng,
    describe: &impl Fn(&T) -> (&str, u64),
) -> Vec<Vec<usize>> {
    // Grouped in order of first appearance, so that a seeded `rng` gives a fixed result.
    let mut index: HashMap<&str, usize> = HashMap::new();
    let mut folders: Vec<Vec<usize>> = Vec::new();
    for (at, item) in items.iter().enumerate() {
        let group = *index.entry(folder(describe(item).0)).or_insert_with(|| {
            folders.push(Vec::new());
            folders.len() - 1
        });
        folders[group].push(at);
    }
    for members in &mut folders {
        rng.shuffle(members);
    }
    folders
}

/// The first file of every folder, then the rest, each part shuffled.
fn seeded(folders: &[Vec<usize>], rng: &mut Rng) -> Vec<usize> {
    let mut seeds: Vec<usize> = folders.iter().map(|members| members[0]).collect();
    let mut rest: Vec<usize> = folders
        .iter()
        .flat_map(|members| members[1..].iter().copied())
        .collect();
    rng.shuffle(&mut seeds);
    rng.shuffle(&mut rest);
    seeds.extend(rest);
    seeds
}

/// Spread out files from the same folder while mixing folders randomly.
fn spread(folders: &[Vec<usize>], rng: &mut Rng) -> Vec<usize> {
    let mut keyed: Vec<(f64, usize)> = Vec::new();
    for members in folders {
        let phase = rng.f64();
        let step = 1.0 / members.len() as f64;
        keyed.extend(
            members
                .iter()
                .enumerate()
                .map(|(nth, &at)| ((phase + nth as f64 * step).fract(), at)),
        );
    }
    keyed.sort_by(|a, b| a.0.total_cmp(&b.0));
    keyed.into_iter().map(|(_, at)| at).collect()
}

#[cfg(test)]
mod tests {
    use super::*;

    const ORDERS: [Order; 4] = [Order::Random, Order::Seed, Order::LargeSeed, Order::Spread];
    const FOLDERS: usize = 60;
    /// Each file's name and size.
    const FILES: [(&str, u64); 4] = [
        ("contributors.txt", 1),
        ("index.html", 200),
        ("index.json", 50),
        ("metadata.json", 5),
    ];

    /// 60 folders at depths 1 to 3 (every parent holds files too), 4 files each, in sorted order.
    fn tree() -> Vec<(String, u64)> {
        let mut files = Vec::new();
        for a in 0..3 {
            for b in 0..4 {
                for c in 0..5 {
                    let folder = match (b, c) {
                        (0, 0) => format!("l{a}"),
                        (_, 0) => format!("l{a}/s{b}"),
                        _ => format!("l{a}/s{b}/p{c}"),
                    };
                    files.extend(
                        FILES
                            .iter()
                            .map(|(name, size)| (format!("{folder}/{name}"), *size)),
                    );
                }
            }
        }
        files
    }

    fn arranged(order: Order, seed: u64) -> Vec<(String, u64)> {
        arrange(tree(), order, &mut Rng::with_seed(seed), |(key, size)| {
            (key, *size)
        })
    }

    #[test]
    fn every_order_keeps_each_file_once_and_is_reproducible() {
        let mut expected = tree();
        expected.sort();
        for order in ORDERS {
            let actual = arranged(order, 1);
            let mut sorted = actual.clone();
            sorted.sort();
            assert_eq!(sorted, expected, "{order:?} keeps every file once");
            assert_eq!(actual, arranged(order, 1), "{order:?} same seed");
            assert_ne!(actual, arranged(order, 2), "{order:?} other seed");
            assert_ne!(actual, tree(), "{order:?} is not the input order");
        }
    }

    #[test]
    fn seed_orders_start_with_one_file_per_folder() {
        for order in [Order::Seed, Order::LargeSeed] {
            let files = arranged(order, 1);
            let mut seeded: Vec<&str> = files[..FOLDERS]
                .iter()
                .map(|(key, _)| folder(key))
                .collect();
            seeded.sort_unstable();
            seeded.dedup();
            assert_eq!(seeded.len(), FOLDERS, "{order:?}");
        }
    }

    #[test]
    fn seed_picks_varying_files() {
        let files = arranged(Order::Seed, 1);
        let mut names: Vec<&str> = files[..FOLDERS]
            .iter()
            .map(|(key, _)| key.rsplit_once('/').unwrap().1)
            .collect();
        names.sort_unstable();
        names.dedup();
        assert_eq!(names.len(), FILES.len());
    }

    #[test]
    fn large_seed_starts_with_the_largest_files() {
        let files = arranged(Order::LargeSeed, 1);
        let seeds = &files[..FOLDERS];
        assert!(seeds.iter().all(|(key, _)| key.ends_with("/index.html")));
    }

    #[test]
    fn spread_keeps_siblings_a_folder_count_apart() {
        for seed in 0..20 {
            let files = arranged(Order::Spread, seed);
            let start: Vec<&str> = files[..10].iter().map(|(key, _)| key.as_str()).collect();
            assert!(
                !start.is_sorted(),
                "seed {seed}: folders are mixed: {start:?}"
            );
            let mut last: HashMap<&str, usize> = HashMap::new();
            for (at, (key, _)) in files.iter().enumerate() {
                if let Some(previous) = last.insert(folder(key), at) {
                    // Every other folder has exactly one file between two neighbouring siblings.
                    assert!(at - previous >= FOLDERS - 1, "seed {seed}: {key} at {at}");
                }
            }
        }
    }
}
