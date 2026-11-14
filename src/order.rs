use std::cmp::Reverse;
use std::collections::HashMap;

use fastrand::Rng;

/// Sequence in which files are uploaded.
///
/// Every variant mixes folders randomly, because writes clustered in a narrow key range hit
/// the bucket's rate limit. The variants differ in how far apart they put the files of one
/// folder, whose concurrent writes into a new folder fail with `409 FolderAlreadyExists`.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq, clap::ValueEnum)]
pub enum Order {
    /// Uniformly random.
    #[default]
    Random,
    /// One random file per folder first, then the rest, each part in random order.
    Seed,
    /// Like `seed`, starting with the largest file of each folder.
    LargeSeed,
    /// Like `seed`, starting with the smallest file of each folder.
    SmallSeed,
    /// Like `seed`, starting with the shallowest folders so every parent exists first.
    ShallowSeed,
    /// Like `seed`, starting with the deepest folders so they create their ancestors.
    DeepSeed,
    /// The files of each folder evenly spaced over the whole sequence.
    Spread,
}

impl Order {
    pub fn needs_sizes(self) -> bool {
        matches!(self, Order::LargeSeed | Order::SmallSeed)
    }
}

fn folder(key: &str) -> &str {
    key.rsplit_once('/').map_or("", |(folder, _)| folder)
}

/// Reorders `items`; `describe` returns the key and size of an item.
pub fn arrange<T>(
    items: Vec<T>,
    order: Order,
    rng: &mut Rng,
    describe: impl Fn(&T) -> (&str, u64),
) -> Vec<T> {
    let sequence = if order == Order::Random {
        let mut sequence: Vec<usize> = (0..items.len()).collect();
        rng.shuffle(&mut sequence);
        sequence
    } else {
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
        if order == Order::Spread {
            spread(&folders, rng)
        } else {
            if order.needs_sizes() {
                for members in &mut folders {
                    let size = |at: &usize| describe(&items[members[*at]]).1;
                    let positions = 0..members.len();
                    let first = if order == Order::LargeSeed {
                        positions.max_by_key(size)
                    } else {
                        positions.min_by_key(size)
                    };
                    members.swap(0, first.unwrap_or(0));
                }
            }
            let mut seeds: Vec<usize> = folders.iter().map(|members| members[0]).collect();
            let mut rest: Vec<usize> = folders
                .iter()
                .flat_map(|members| members[1..].iter().copied())
                .collect();
            rng.shuffle(&mut seeds);
            rng.shuffle(&mut rest);
            let depth = |at: &usize| describe(&items[*at]).0.matches('/').count();
            match order {
                Order::ShallowSeed => seeds.sort_by_key(depth),
                Order::DeepSeed => seeds.sort_by_key(|at| Reverse(depth(at))),
                _ => {}
            }
            seeds.extend(rest);
            seeds
        }
    };
    let mut slots: Vec<Option<T>> = items.into_iter().map(Some).collect();
    sequence
        .into_iter()
        .map(|at| slots[at].take().expect("every index occurs once"))
        .collect()
}

/// Gives the `k` files of a folder the sort keys `phase + j/k` (mod 1) with a random phase.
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

    const ORDERS: [Order; 7] = [
        Order::Random,
        Order::Seed,
        Order::LargeSeed,
        Order::SmallSeed,
        Order::ShallowSeed,
        Order::DeepSeed,
        Order::Spread,
    ];
    const FOLDERS: usize = 60;
    const NAMES: [(&str, u64); 4] = [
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
                        NAMES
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

    fn depth(key: &str) -> usize {
        key.matches('/').count()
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
        for order in [
            Order::Seed,
            Order::LargeSeed,
            Order::SmallSeed,
            Order::ShallowSeed,
            Order::DeepSeed,
        ] {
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
        assert_eq!(names.len(), NAMES.len());
    }

    #[test]
    fn sized_seeds_start_with_the_largest_or_smallest_files() {
        let cases = [
            (Order::LargeSeed, "/index.html"),
            (Order::SmallSeed, "/contributors.txt"),
        ];
        for (order, name) in cases {
            let files = arranged(order, 1);
            let seeds = &files[..FOLDERS];
            assert!(
                seeds.iter().all(|(key, _)| key.ends_with(name)),
                "{order:?}"
            );
        }
    }

    #[test]
    fn shallow_seed_creates_ancestors_before_descendants() {
        let files = arranged(Order::ShallowSeed, 1);
        let depths: Vec<usize> = files[..FOLDERS].iter().map(|(key, _)| depth(key)).collect();
        assert!(depths.is_sorted(), "{depths:?}");
        assert_eq!((depths[0], depths[FOLDERS - 1]), (1, 3));
        // The seed pass is shuffled inside a depth level, not sorted by key.
        let deepest: Vec<&str> = files[FOLDERS - 10..FOLDERS]
            .iter()
            .map(|(key, _)| key.as_str())
            .collect();
        assert!(!deepest.is_sorted(), "{deepest:?}");
    }

    #[test]
    fn deep_seed_creates_descendants_before_ancestors() {
        let files = arranged(Order::DeepSeed, 1);
        let depths: Vec<usize> = files[..FOLDERS].iter().map(|(key, _)| depth(key)).collect();
        assert!(depths.is_sorted_by(|a, b| a >= b), "{depths:?}");
        assert_eq!((depths[0], depths[FOLDERS - 1]), (3, 1));
        // The seed pass is shuffled inside a depth level, not sorted by key.
        let deepest: Vec<&str> = files[..10].iter().map(|(key, _)| key.as_str()).collect();
        assert!(!deepest.is_sorted(), "{deepest:?}");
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
