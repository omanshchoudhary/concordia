use std::collections::BTreeMap;

use concordia::types::{Entry, EntryPayload};

use crate::app;
use crate::history::Action;

const SET: u8 = 0;
const ADD: u8 = 1;

// answer of the app to one client command
#[derive(Debug)]
pub struct Answer {
    pub client_id: u64,
    pub idempotency_number: u64,
    pub value: u64,
}

// the app of the random world, one number per key
#[derive(Debug, Default)]
pub struct KvStore {
    // every entry it got, a snapshot is this list and the rest is built from it again
    pub applied: Vec<Entry>,

    values: BTreeMap<u64, u64>,

    // last idempotency number of each client and the value it got, for a client that asks again
    last_answers: BTreeMap<u64, (u64, u64)>,
}

impl KvStore {
    pub fn from_snapshot(data: &[u8]) -> Self {
        let mut store = Self::default();
        for entry in app::from_bytes(data) {
            store.apply(entry);
        }
        store
    }

    pub fn apply(&mut self, entry: Entry) -> Option<Answer> {
        let mut answer = None;

        if let EntryPayload::Normal {
            client_id,
            idempotency_number,
            command,
        } = &entry.payload
        {
            let (kind, key, number) = (command[0], command[1] as u64, command[2] as u64);
            let value = self.values.entry(key).or_insert(0);
            match kind {
                SET => *value = number,
                ADD => *value += number,
                _ => panic!("unknown command {kind}"),
            }

            self.last_answers
                .insert(*client_id, (*idempotency_number, *value));
            answer = Some(Answer {
                client_id: *client_id,
                idempotency_number: *idempotency_number,
                value: *value,
            });
        }

        self.applied.push(entry);
        answer
    }

    pub fn read(&self, key: u64) -> u64 {
        self.values.get(&key).copied().unwrap_or(0)
    }

    pub fn answer_again(&self, client_id: u64, idempotency_number: u64) -> Option<u64> {
        let (last_number, value) = self.last_answers.get(&client_id)?;
        (*last_number == idempotency_number).then_some(*value)
    }
}

pub fn command(key: u64, action: &Action) -> Vec<u8> {
    let (kind, number) = match action {
        Action::Set(number) => (SET, number),
        Action::Add(number) => (ADD, number),
        Action::Get => panic!("a Get is not a command"),
    };
    vec![kind, key as u8, *number as u8]
}
