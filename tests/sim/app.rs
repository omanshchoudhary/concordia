use std::collections::BTreeSet;

use concordia::types::{ClusterConfig, Entry, EntryPayload, LogIndex, NodeId, Term};

const NOOP: u8 = 0;
const COMMAND: u8 = 1;
const CONFIG: u8 = 2;

// the pretend app's data is the list of entries it applied, a snapshot is that list as bytes
pub fn to_bytes(applied: &[Entry]) -> Vec<u8> {
    let mut bytes = Vec::new();
    for entry in applied {
        bytes.extend(entry.term.0.to_le_bytes());
        bytes.extend(entry.index.0.to_le_bytes());
        match &entry.payload {
            EntryPayload::NoOp => bytes.push(NOOP),
            EntryPayload::Normal {
                client_id,
                idempotency_number,
                command,
            } => {
                bytes.push(COMMAND);
                bytes.extend(client_id.to_le_bytes());
                bytes.extend(idempotency_number.to_le_bytes());
                bytes.extend((command.len() as u64).to_le_bytes());
                bytes.extend(command);
            }
            EntryPayload::Config(config) => {
                bytes.push(CONFIG);
                put_ids(&mut bytes, &config.voters);
                put_ids(&mut bytes, &config.learners);
            }
        }
    }
    bytes
}

pub fn from_bytes(mut bytes: &[u8]) -> Vec<Entry> {
    let mut applied = Vec::new();
    while !bytes.is_empty() {
        let term = Term(take_u64(&mut bytes));
        let index = LogIndex(take_u64(&mut bytes));
        let payload = match take(&mut bytes, 1)[0] {
            NOOP => EntryPayload::NoOp,
            COMMAND => {
                let client_id = take_u64(&mut bytes);
                let idempotency_number = take_u64(&mut bytes);
                let len = take_u64(&mut bytes) as usize;
                EntryPayload::Normal {
                    client_id,
                    idempotency_number,
                    command: take(&mut bytes, len).to_vec(),
                }
            }
            CONFIG => EntryPayload::Config(ClusterConfig {
                voters: take_ids(&mut bytes),
                learners: take_ids(&mut bytes),
            }),
            kind => panic!("unknown entry kind {kind}"),
        };
        applied.push(Entry {
            term,
            index,
            payload,
        });
    }
    applied
}

fn put_ids(bytes: &mut Vec<u8>, ids: &BTreeSet<NodeId>) {
    bytes.extend((ids.len() as u64).to_le_bytes());
    for id in ids {
        bytes.extend(id.0.to_le_bytes());
    }
}

fn take_ids(bytes: &mut &[u8]) -> BTreeSet<NodeId> {
    let len = take_u64(bytes);
    (0..len).map(|_| NodeId(take_u64(bytes))).collect()
}

fn take<'a>(bytes: &mut &'a [u8], n: usize) -> &'a [u8] {
    let (first, rest) = bytes.split_at(n);
    *bytes = rest;
    first
}

fn take_u64(bytes: &mut &[u8]) -> u64 {
    u64::from_le_bytes(take(bytes, 8).try_into().unwrap())
}
