use std::collections::BTreeMap;

use crate::history::{Action, Operation, check};

use Action::{Add, Get, Set};

fn done(client_id: u64, start: u64, end: u64, action: Action, answer: u64) -> Operation {
    Operation {
        client_id,
        key: 1,
        action,
        start,
        end: Some(end),
        answer: Some(answer),
    }
}

fn unanswered(client_id: u64, start: u64, action: Action) -> Operation {
    Operation {
        client_id,
        key: 1,
        action,
        start,
        end: None,
        answer: None,
    }
}

fn assert_good(operations: &[Operation]) {
    if let Err(message) = check(operations) {
        panic!("a good history was refused\n{message}");
    }
}

fn assert_bad(operations: &[Operation]) -> String {
    check(operations).expect_err("a bad history was accepted")
}

#[test]
fn one_after_the_other() {
    assert_good(&[]);
    assert_good(&[
        done(1, 1, 2, Get, 0),
        done(1, 3, 4, Set(5), 5),
        done(2, 5, 6, Add(2), 7),
        done(1, 7, 8, Get, 7),
    ]);
}

#[test]
fn stale_read_after_a_finished_write() {
    let message = assert_bad(&[
        done(1, 1, 2, Set(5), 5),
        done(1, 3, 4, Set(6), 6),
        done(2, 5, 6, Get, 5),
    ]);
    assert!(message.starts_with("key 1:"), "{message}");
    assert!(message.contains("Set(6)     answer 6"), "{message}");
    assert!(message.contains("the value is 6 now"), "{message}");
    assert!(message.contains("client 2   Get        answer 5"));
}

#[test]
fn lost_write() {
    assert_bad(&[done(1, 1, 2, Set(5), 5), done(1, 3, 4, Get, 0)]);
    assert_bad(&[
        done(1, 1, 2, Add(1), 1),
        done(2, 3, 4, Add(1), 1),
        done(1, 5, 6, Get, 1),
    ]);
}

#[test]
fn add_that_ran_twice() {
    assert_bad(&[done(1, 1, 2, Add(1), 1), done(1, 3, 4, Get, 2)]);

    // the same without an answer, it may run once or never, but not twice
    let add = unanswered(1, 1, Add(1));
    assert_good(&[add.clone(), done(2, 3, 4, Get, 0)]);
    assert_good(&[add.clone(), done(2, 3, 4, Get, 1)]);
    assert_bad(&[add, done(2, 3, 4, Get, 2)]);
}

#[test]
fn two_reads_do_not_go_back_in_time() {
    let write = done(1, 1, 10, Set(5), 5);
    let old = |start| done(2, start, start + 1, Get, 0);
    let new = |start| done(3, start, start + 1, Get, 5);
    assert_good(&[write.clone(), old(2), new(4)]);
    assert_bad(&[write, new(2), old(4)]);
}

#[test]
fn unanswered_write_can_show_up_later() {
    let write = unanswered(1, 1, Set(5));
    assert_good(&[
        write.clone(),
        done(2, 2, 3, Get, 0),
        done(2, 4, 5, Set(8), 8),
        done(2, 6, 7, Get, 8),
        done(2, 8, 9, Get, 5),
    ]);

    // but only once, and not before it was sent
    assert_bad(&[
        write.clone(),
        done(2, 2, 3, Get, 5),
        done(2, 4, 5, Set(8), 8),
        done(2, 6, 7, Get, 5),
    ]);
    assert_bad(&[done(2, 2, 3, Get, 5), unanswered(1, 4, Set(5))]);
}

#[test]
fn unanswered_write_can_never_show_up() {
    assert_good(&[
        unanswered(1, 1, Set(5)),
        unanswered(1, 2, Add(3)),
        unanswered(1, 3, Get),
        done(2, 4, 5, Get, 0),
        done(2, 6, 7, Add(1), 1),
    ]);
}

#[test]
fn unanswered_writes_can_add_up() {
    let writes = [
        unanswered(1, 1, Add(2)),
        unanswered(2, 2, Set(10)),
        unanswered(3, 3, Add(4)),
        unanswered(4, 4, Add(4)),
    ];
    for value in 0..25 {
        let mut operations = writes.to_vec();
        operations.push(done(5, 5, 6, Get, value));
        let possible = value <= 20 && value % 2 == 0;
        assert_eq!(check(&operations).is_ok(), possible, "value {value}");
    }
}

#[test]
fn concurrent_operations_in_both_orders() {
    for last in [1, 2] {
        assert_good(&[
            done(1, 1, 4, Set(1), 1),
            done(2, 2, 3, Set(2), 2),
            done(3, 5, 6, Get, last),
        ]);
    }

    // whoever adds second gets 3, but not both
    let adds = |first, second| {
        [
            done(1, 1, 3, Add(1), first),
            done(2, 2, 4, Add(2), second),
            done(3, 5, 6, Get, 3),
        ]
    };
    assert_good(&adds(1, 3));
    assert_good(&adds(3, 2));
    assert_bad(&adds(3, 3));
    assert_bad(&adds(1, 2));
}

#[test]
fn keys_do_not_mix() {
    let mut other_key = done(2, 3, 4, Get, 0);
    other_key.key = 2;
    assert_good(&[done(1, 1, 2, Set(5), 5), other_key.clone()]);

    other_key.answer = Some(5);
    let message = assert_bad(&[done(1, 1, 2, Set(5), 5), other_key]);
    assert!(message.starts_with("key 2:"), "{message}");
}

// splitmix64
struct Random(u64);

impl Random {
    fn next(&mut self) -> u64 {
        self.0 = self.0.wrapping_add(0x9e3779b97f4a7c15);
        let mut x = self.0;
        x = (x ^ (x >> 30)).wrapping_mul(0xbf58476d1ce4e5b9);
        x = (x ^ (x >> 27)).wrapping_mul(0x94d049bb133111eb);
        x ^ (x >> 31)
    }

    fn below(&mut self, limit: u64) -> u64 {
        self.next() % limit
    }

    fn percent(&mut self, chance: u64) -> bool {
        self.below(100) < chance
    }
}

struct Shape {
    operations: usize,
    clients: u64,
    keys: u64,
    biggest_number: u64,
    unanswered_percent: u64,
}

// clients talk to one real value per key, so a history made here is always good
fn random_history(random: &mut Random, shape: &Shape) -> Vec<Operation> {
    let mut operations: Vec<Operation> = Vec::new();
    let mut values: BTreeMap<u64, u64> = BTreeMap::new();

    // operation each client is waiting for, and the ones nobody waits for any more
    let mut waiting: BTreeMap<u64, usize> = BTreeMap::new();
    let mut given_up: Vec<usize> = Vec::new();

    for turn in 1.. {
        // the numbers between are free, damage uses them
        let now = turn * 3;
        if operations.len() == shape.operations && waiting.is_empty() {
            break;
        }

        // an unanswered operation can happen much later, the ones left at the end never happen
        if !given_up.is_empty() && random.percent(10) {
            let index = given_up.remove(random.below(given_up.len() as u64) as usize);
            run_on(&mut values, &operations[index]);
        }

        let client_id = random.below(shape.clients);
        let Some(index) = waiting.get(&client_id).copied() else {
            if operations.len() < shape.operations {
                let number = 1 + random.below(shape.biggest_number);
                let action = match random.below(3) {
                    0 => Get,
                    1 => Set(number),
                    _ => Add(number),
                };
                waiting.insert(client_id, operations.len());
                operations.push(Operation {
                    client_id,
                    key: random.below(shape.keys),
                    action,
                    start: now,
                    end: None,
                    answer: None,
                });
            }
            continue;
        };

        // first it happens, then in a later turn the client gets the answer
        if operations[index].answer.is_some() {
            operations[index].end = Some(now);
            waiting.remove(&client_id);
        } else if random.percent(shape.unanswered_percent) {
            waiting.remove(&client_id);
            given_up.push(index);
        } else {
            operations[index].answer = Some(run_on(&mut values, &operations[index]));
        }
    }
    operations
}

fn run_on(values: &mut BTreeMap<u64, u64>, operation: &Operation) -> u64 {
    let value = values.entry(operation.key).or_insert(0);
    match operation.action {
        Get => {}
        Set(new) => *value = new,
        Add(amount) => *value += amount,
    }
    *value
}

// one random mistake, the history can still be good after it
fn damage(random: &mut Random, operations: &mut Vec<Operation>) {
    let index = random.below(operations.len() as u64) as usize;
    match random.below(4) {
        // a write nobody asked for
        0 => {
            operations.remove(index);
        }
        // a wrong answer
        1 => {
            if let Some(answer) = &mut operations[index].answer {
                *answer = random.below(6);
            }
        }
        // the answer of another operation
        2 => {
            let other = random.below(operations.len() as u64) as usize;
            if operations[index].answer.is_some() && operations[other].answer.is_some() {
                operations[index].answer = operations[other].answer;
            }
        }
        // it took less time than it really did
        _ => {
            let operation = &mut operations[index];
            if let Some(end) = operation.end {
                if random.percent(50) {
                    operation.start = end - 1;
                } else {
                    operation.end = Some(operation.start + 1);
                }
            }
        }
    }
}

// tries every order, without any of the tricks in check
fn try_every_order(
    operations: &[Operation],
    placed: &mut Vec<usize>,
    values: &BTreeMap<u64, u64>,
) -> bool {
    let left: Vec<usize> = (0..operations.len())
        .filter(|index| !placed.contains(index))
        .collect();
    if left.iter().all(|index| operations[*index].end.is_none()) {
        return true;
    }

    for index in left.iter().copied() {
        let operation = &operations[index];
        let too_early = left.iter().any(|other| {
            operations[*other]
                .end
                .is_some_and(|end| end < operation.start)
        });
        if too_early {
            continue;
        }

        let mut values = values.clone();
        let answer = run_on(&mut values, operation);
        if operation.answer.is_some_and(|expected| expected != answer) {
            continue;
        }

        placed.push(index);
        let works = try_every_order(operations, placed, &values);
        placed.pop();
        if works {
            return true;
        }
    }
    false
}

#[test]
fn agrees_with_trying_every_order() {
    let (mut good, mut bad) = (0, 0);

    for seed in 0..6000 {
        let mut random = Random(seed);
        let shape = Shape {
            operations: 4 + random.below(4) as usize,
            clients: 2 + random.below(3),
            keys: 1 + random.below(2),
            biggest_number: 3,
            unanswered_percent: 25,
        };

        let mut operations = random_history(&mut random, &shape);
        let damaged = seed % 4 != 0;
        if damaged {
            for _ in 0..2 + random.below(3) {
                damage(&mut random, &mut operations);
            }
        }

        let expected = try_every_order(&operations, &mut Vec::new(), &BTreeMap::new());
        assert!(expected || damaged, "seed {seed}: the test itself is wrong");
        assert_eq!(
            check(&operations).is_ok(),
            expected,
            "seed {seed}: {operations:#?}"
        );

        if expected { good += 1 } else { bad += 1 }
    }

    println!("{good} good and {bad} bad histories");
    assert!(good > 2000 && bad > 2000, "{good} good, {bad} bad");
}

#[test]
fn long_histories() {
    let mut bad = 0;

    for seed in 0..100 {
        let mut random = Random(seed);
        let shape = Shape {
            operations: 300,
            clients: 5,
            keys: 3,
            biggest_number: 9,
            unanswered_percent: 10,
        };
        let mut operations = random_history(&mut random, &shape);
        assert_good(&operations);

        damage(&mut random, &mut operations);
        bad += check(&operations).is_err() as u32;
    }
    assert!(bad > 30, "only {bad} of 100 damaged histories are bad");
}

#[test]
fn too_many_possible_orders_is_not_a_pass() {
    // millions of choices of these add up to 600, and none of them helps the second read
    let mut operations: Vec<Operation> = (1..=60)
        .map(|number| unanswered(number, number, Add(number)))
        .collect();
    operations.push(done(1, 101, 102, Get, 600));
    operations.push(done(1, 103, 104, Get, 599));

    let message = assert_bad(&operations);
    assert!(message.starts_with("undecided: key 1 "), "{message}");
}
