use std::collections::BTreeMap;
use std::fs::OpenOptions;
use std::io::Write;
use std::panic::{AssertUnwindSafe, catch_unwind};

use crate::stats::Stats;
use crate::world::World;

const DEFAULT_SEEDS: u64 = 150;
const EVENTS_IN_REPORT: usize = 60;
const SEEDS_IN_REPORT: usize = 10;
const MAX_THREADS: usize = 4;

fn env_number(name: &str) -> Option<u64> {
    let value = std::env::var(name).ok()?;
    Some(
        value
            .parse()
            .unwrap_or_else(|_| panic!("{name} is not a number")),
    )
}

// a failed check or a panic in the library comes back as text
fn run(seed: u64, record: bool) -> (World, Option<String>) {
    let mut world = World::new(seed, record);
    let failure = catch_unwind(AssertUnwindSafe(|| world.run()))
        .err()
        .map(|panic| match panic.downcast::<String>() {
            Ok(text) => *text,
            Err(panic) => panic
                .downcast::<&str>()
                .map_or("panic".into(), |text| text.to_string()),
        });
    (world, failure)
}

fn report(seed: u64, world: &World, failure: &str) -> String {
    let events = &world.events[world.events.len().saturating_sub(EVENTS_IN_REPORT)..];
    format!(
        "last events:\n{}\n\n{}\nseed {seed} failed at tick {}\n{failure}\n\n\
         replay: SEED={seed} cargo test --test sim random_faults -- --nocapture\n",
        events.join("\n"),
        world.describe_servers(),
        world.stats.ticks,
    )
}

fn run_one(seed: u64) {
    let (world, failure) = run(seed, true);
    println!("{}", world.events.join("\n"));
    println!("\n{}", world.describe_servers());
    for (name, count) in world.stats.rows() {
        println!("{name:<26} {count:>8}");
    }
    if let Some(failure) = failure {
        panic!("{}", report(seed, &world, &failure));
    }
}

// each seed runs on one thread, so the threads can't change what happens in it
fn run_many(first_seed: u64, seeds: u64) -> (Vec<Stats>, BTreeMap<u64, String>) {
    let threads = std::thread::available_parallelism().map_or(1, |n| n.get().min(MAX_THREADS));
    let mut stats = Vec::new();
    let mut failures = BTreeMap::new();

    std::thread::scope(|scope| {
        let workers: Vec<_> = (0..threads as u64)
            .map(|worker| {
                scope.spawn(move || {
                    (first_seed + worker..first_seed + seeds)
                        .step_by(threads)
                        .map(|seed| {
                            let (world, failure) = run(seed, false);
                            (seed, world.stats, failure)
                        })
                        .collect::<Vec<_>>()
                })
            })
            .collect();

        for worker in workers {
            for (seed, one, failure) in worker.join().unwrap() {
                stats.push((seed, one));
                failures.extend(failure.map(|text| (seed, text)));
            }
        }
    });

    stats.sort_by_key(|(seed, _)| *seed);
    (stats.into_iter().map(|(_, one)| one).collect(), failures)
}

fn print_summary(stats: &[Stats]) {
    println!(
        "{:<26} {:>12} {:>10} {:>8} {:>8}",
        "", "total", "per seed", "highest", "seeds"
    );
    for (row, (name, _)) in Stats::default().rows().iter().enumerate() {
        let counts: Vec<u64> = stats.iter().map(|one| one.rows()[row].1).collect();
        let total: u64 = counts.iter().sum();
        let seeds = counts.iter().filter(|count| **count > 0).count();
        println!(
            "{name:<26} {total:>12} {:>10.1} {:>8} {:>7}%",
            total as f64 / stats.len() as f64,
            counts.iter().max().unwrap(),
            seeds * 100 / stats.len()
        );
        // a few seeds are not enough for everything to happen
        assert!(
            total > 0 || (stats.len() as u64) < DEFAULT_SEEDS,
            "{name}: never happened, so it is not tested"
        );
    }
}

// one row per seed, added to the end of the file
fn write_csv(path: &str, first_seed: u64, stats: &[Stats], failures: &BTreeMap<u64, String>) {
    let file = OpenOptions::new().create(true).append(true).open(path);
    let mut file = file.expect("can't open the csv file");
    let mut text = String::new();

    if file.metadata().unwrap().len() == 0 {
        let names = Stats::default().rows().map(|(name, _)| name);
        text += &format!("seed,failed,{}\n", names.join(",").replace(' ', "_"));
    }
    for (seed, one) in (first_seed..).zip(stats) {
        let counts = one.rows().map(|(_, count)| count.to_string());
        let failed = failures.contains_key(&seed) as u8;
        text += &format!("{seed},{failed},{}\n", counts.join(","));
    }
    file.write_all(text.as_bytes()).unwrap();
}

// SEED=5 runs only seed 5 and prints everything, SEEDS=20000 runs 20000 of them starting at FIRST_SEED
// CSV=file writes the numbers of every seed to that file
#[test]
fn random_faults() {
    if let Some(seed) = env_number("SEED") {
        return run_one(seed);
    }

    let seeds = env_number("SEEDS").unwrap_or(DEFAULT_SEEDS);
    let first_seed = env_number("FIRST_SEED").unwrap_or(0);
    let (stats, failures) = run_many(first_seed, seeds);
    if let Ok(path) = std::env::var("CSV") {
        write_csv(&path, first_seed, &stats, &failures);
    }

    if let Some(first) = failures.keys().next() {
        // name of the check, then the seeds that failed it
        let mut by_check: BTreeMap<&str, Vec<u64>> = BTreeMap::new();
        for (seed, failure) in &failures {
            let text = failure.trim_start_matches("assertion `left == right` failed: ");
            let check = text.split(':').next().unwrap_or(text);
            by_check.entry(check).or_default().push(*seed);
        }

        let (world, failure) = run(*first, true);
        let mut text = report(*first, &world, &failure.expect("the seed failed before"));
        text += &format!("\n{} of {seeds} seeds failed\n", failures.len());
        for (check, seeds) in by_check {
            let some = &seeds[..seeds.len().min(SEEDS_IN_REPORT)];
            text += &format!("{check}: {} seeds, like {some:?}\n", seeds.len());
        }
        panic!("{text}");
    }
    print_summary(&stats);
}

// cargo test --release loss_rates -- --ignored --nocapture
#[test]
#[ignore = "only prints numbers"]
fn loss_rates() {
    println!("lost %, commits and elections per 1000 ticks, answered operations %");
    for percent in [0, 5, 10, 20, 30, 40, 50] {
        let mut total = Stats::default();
        for seed in 0..500 {
            let mut world = World::new(seed, false);
            // with one or two nodes there is not much to lose
            if world.servers.len() < 3 {
                continue;
            }
            world.run_with_loss(percent * 10, 1000);
            total.ticks += world.stats.ticks;
            total.commits += world.stats.commits;
            total.elections_started += world.stats.elections_started;
            total.operations += world.stats.operations;
            total.operations_answered += world.stats.operations_answered;
        }

        let per_1000_ticks = |count: u64| count as f64 * 1000.0 / total.ticks as f64;
        println!(
            "{percent:>3} {:>8.2} {:>8.2} {:>8.2}",
            per_1000_ticks(total.commits),
            per_1000_ticks(total.elections_started),
            total.operations_answered as f64 * 100.0 / total.operations as f64
        );
    }
}

#[test]
fn same_seed_gives_the_same_run() {
    for seed in 0..20 {
        let (first, first_failure) = run(seed, true);
        let (second, second_failure) = run(seed, true);
        assert_eq!(hash(&first.events), hash(&second.events), "seed {seed}");
        assert_eq!(first.stats, second.stats, "seed {seed}");
        assert_eq!(first_failure, second_failure, "seed {seed}");
    }
}

// fnv-1a
fn hash(events: &[String]) -> u64 {
    events
        .iter()
        .flat_map(|event| event.bytes())
        .fold(0xcbf29ce484222325, |hash, byte| {
            (hash ^ byte as u64).wrapping_mul(0x100000001b3)
        })
}
