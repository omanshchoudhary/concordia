use concordia::ready::{HardState, Ready};
use concordia::storage::Storage;
use concordia::types::{Entry, LogIndex, Snapshot, Term};

// acts like a disk but lives only in memory, it survives a node crash but not the process
#[derive(Debug)]
pub struct MemStorage {
    pub hard_state: HardState,
    pub log: Vec<Entry>,
    pub snapshot: Option<Snapshot>,
}

impl MemStorage {
    pub fn new() -> Self {
        Self {
            hard_state: HardState {
                current_term: Term(0),
                voted_for: None,
                commit_index: LogIndex(0),
            },
            log: Vec::new(),
            snapshot: None,
        }
    }
}

impl Storage for MemStorage {
    fn save(&mut self, ready: &Ready) {
        // save the snapshot first, only then delete the entries it covers
        if let Some(snapshot) = &ready.snapshot {
            self.snapshot = Some(snapshot.clone());

            // same rule as the node, a different entry there means the rest is wrong too
            let same_entry = self.log.iter().any(|entry| {
                entry.index == snapshot.last_index && entry.term == snapshot.last_term
            });
            if same_entry {
                self.log.retain(|entry| entry.index > snapshot.last_index);
            } else {
                self.log.clear();
            }
        }

        // the first new entry says where the node cut its log, drop mine from there on
        if let Some(first) = ready.entries.first() {
            self.log.retain(|entry| entry.index < first.index);
        }

        self.log.extend(ready.entries.iter().cloned());

        // last, its commit index counts on everything above
        if let Some(hard_state) = &ready.hard_state {
            self.hard_state = hard_state.clone();
        }
    }
}
