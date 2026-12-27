use std::cmp::Reverse;
use std::collections::{BTreeMap, BTreeSet};

// the search gives up after this many orders divided by the length of the history, about 200 MB at worst
const ORDER_LIMIT: usize = 10_000_000;

// adding up unanswered Adds needs no memory but can take forever, this is about a second
const SUM_LIMIT: usize = 20_000_000;

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum Action {
    Get,
    Set(u64),
    Add(u64),
}

#[derive(Debug, Clone)]
pub struct Operation {
    pub client_id: u64,
    pub key: u64,
    pub action: Action,
    pub start: u64,       // unique, growing event numbers, two events never share one
    pub end: Option<u64>, // none if the client never got an answer
    pub answer: Option<u64>, // value read by Get, value after Set or Add
}

// a possible order of some of the operations, every answer in it is right
#[derive(Clone)]
struct Order {
    steps: Vec<usize>,
    placed: Vec<bool>, // which operations can't be used any more, one flag per operation
    answered: usize,
    value: u64,
}

// is there one order of all operations that explains every answer the clients got
pub fn check(operations: &[Operation]) -> Result<(), String> {
    let mut by_key: BTreeMap<u64, Vec<&Operation>> = BTreeMap::new();
    for operation in operations {
        assert_eq!(
            operation.end.is_some(),
            operation.answer.is_some(),
            "end and answer come together: {operation:?}"
        );
        by_key.entry(operation.key).or_default().push(operation);
    }

    for (key, mut operations) in by_key {
        operations.sort_by_key(|operation| operation.start);

        // first let an unanswered write run again and again, then nobody has to remember which ones are
        // used up, that is much faster and already finds most of the bad histories
        for (can_run_again, problem) in [
            (true, "no order explains every answer"),
            (false, "some unanswered write must have run more than once"),
        ] {
            match find_order(&operations, can_run_again) {
                Verdict::Good => {}
                Verdict::Bad(order) => return Err(format!("key {key}: {problem}\n{order}")),
                Verdict::Undecided => {
                    return Err(format!(
                        "undecided: key {key} has {} operations and too many possible orders",
                        operations.len()
                    ));
                }
            }
        }
    }
    Ok(())
}

enum Verdict {
    Good,
    Bad(String),
    Undecided,
}

struct Budget {
    orders: usize,
    sums: usize,
}

impl Budget {
    fn is_used_up(&self) -> bool {
        self.orders == 0 || self.sums == 0
    }
}

fn find_order(operations: &[&Operation], can_run_again: bool) -> Verdict {
    let mut longest = Order {
        steps: Vec::new(),
        placed: vec![false; operations.len()],
        answered: 0,
        value: 0,
    };
    let mut to_try = vec![longest.clone()];

    let mut budget = Budget {
        orders: (ORDER_LIMIT / operations.len()).max(4 * operations.len()),
        sums: SUM_LIMIT,
    };

    // the same operations with the same value have the same future, whatever their order was
    let mut seen: BTreeSet<(Vec<bool>, u64)> = BTreeSet::new();

    while let Some(order) = to_try.pop() {
        if !seen.insert((order.placed.clone(), order.value)) {
            continue;
        }

        let (answered, unanswered) = possible_next(operations, &order);
        if answered.is_empty() {
            return Verdict::Good;
        }

        // a Get changes nothing, so if it fits now there is no reason to place it later
        let fitting_get = answered.iter().copied().find(|index| {
            let operation = operations[*index];
            operation.action == Action::Get && operation.answer == Some(order.value)
        });
        let choices = match fitting_get {
            Some(index) => vec![index],
            None => answered,
        };

        let mut longer: Vec<Order> = Vec::new();
        for index in choices {
            let ways = needed_before(operations, order.value, index, &unanswered, &mut budget);
            if budget.is_used_up() {
                return Verdict::Undecided;
            }

            for before in ways {
                let mut order = order.clone();
                for step in before.into_iter().chain([index]) {
                    order.steps.push(step);
                    order.placed[step] = !can_run_again || step == index;
                    order.value = value_after(&operations[step].action, order.value);
                }
                order.answered += 1;
                longer.push(order);
            }
        }

        // the last one is tried first, that is the one that guesses the fewest unanswered operations
        longer.sort_by_key(|order| Reverse(order.steps.len()));
        to_try.extend(longer);

        if order.answered > longest.answered {
            longest = order;
        }
    }

    Verdict::Bad(describe(operations, &longest))
}

// (answered, unanswered) operations that may come next, none of the others ended before they started
fn possible_next(operations: &[&Operation], order: &Order) -> (Vec<usize>, Vec<usize>) {
    let left = || (0..operations.len()).filter(|index| !order.placed[*index]);
    let first_end = left()
        .filter_map(|index| operations[index].end)
        .min()
        .unwrap_or(0);

    left()
        .filter(|index| operations[*index].start < first_end)
        .partition(|index| operations[*index].end.is_some())
}

fn value_after(action: &Action, value: u64) -> u64 {
    match action {
        Action::Get => value,
        Action::Set(new) => *new,
        Action::Add(amount) => value + amount,
    }
}

// every way to make the answer of this operation right, as the unanswered operations to place before it
// this is the only place that uses them, so the ones nobody saw never cost anything
fn needed_before(
    operations: &[&Operation],
    value: u64,
    index: usize,
    unanswered: &[usize],
    budget: &mut Budget,
) -> Vec<Vec<usize>> {
    let operation = operations[index];
    let answer = operation.answer.unwrap();

    if value_after(&operation.action, value) == answer {
        budget.orders -= 1;
        return vec![Vec::new()];
    }

    let wanted = match operation.action {
        Action::Get => answer,
        Action::Set(_) => return Vec::new(),
        Action::Add(amount) if amount <= answer => answer - amount,
        Action::Add(_) => return Vec::new(),
    };

    let mut adds: Vec<(u64, usize)> = Vec::new();
    let mut sets: BTreeMap<u64, usize> = BTreeMap::new();
    for index in unanswered.iter().copied() {
        match operations[index].action {
            Action::Get => {}
            // two that write the same value are the same, one of them is enough
            Action::Set(new) => {
                sets.entry(new).or_insert(index);
            }
            Action::Add(amount) => adds.push((amount, index)),
        }
    }
    adds.sort();

    // only the last Set before this operation can matter, and only Adds after that one
    let mut ways = Vec::new();
    if value <= wanted {
        ways.extend(adds_with_sum(&adds, wanted - value, budget));
    }
    for (new, index) in sets.range(..=wanted) {
        for mut way in adds_with_sum(&adds, wanted - new, budget) {
            way.insert(0, *index);
            ways.push(way);
        }
    }
    ways
}

// every choice of Adds with this sum, adds are sorted by amount
fn adds_with_sum(adds: &[(u64, usize)], sum: u64, budget: &mut Budget) -> Vec<Vec<usize>> {
    if budget.is_used_up() {
        return Vec::new();
    }
    budget.sums -= 1;

    if sum == 0 {
        budget.orders -= 1;
        return vec![Vec::new()];
    }
    if adds.iter().map(|(amount, _)| amount).sum::<u64>() < sum {
        return Vec::new();
    }

    let mut ways = Vec::new();
    for (i, (amount, index)) in adds.iter().enumerate() {
        if *amount > sum {
            break;
        }
        // an equal amount was tried just before
        if *amount == 0 || (i > 0 && adds[i - 1].0 == *amount) {
            continue;
        }
        for mut way in adds_with_sum(&adds[i + 1..], sum - amount, budget) {
            way.push(*index);
            ways.push(way);
        }
    }
    ways
}

fn describe(operations: &[&Operation], order: &Order) -> String {
    let line = |index: usize| {
        let operation = operations[index];
        let when = match operation.end {
            Some(end) => format!("{}..{}", operation.start, end),
            None => format!("{}..", operation.start),
        };
        let answer = match operation.answer {
            Some(answer) => format!("answer {answer}"),
            None => "no answer".to_string(),
        };
        format!(
            "  {when:<12} client {:<3} {:<10} {answer}",
            operation.client_id,
            format!("{:?}", operation.action),
        )
    };

    let mut text = String::from("longest order that works:\n");
    let mut value = 0;
    for step in order.steps.iter().copied() {
        value = value_after(&operations[step].action, value);
        text += &format!("{:<48} value {value}\n", line(step));
    }

    text += &format!("the value is {value} now, and none of these fits next:\n");
    for index in possible_next(operations, order).0 {
        text += &format!("{}\n", line(index));
    }
    text
}
