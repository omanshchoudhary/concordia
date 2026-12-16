use concordia::ready::{HardState, Ready};
use concordia::storage::Storage;
use concordia::types::{Entry, LogIndex, Term};

// acts like a disk but lives only in memory, it survives a node crash but not the process
#[derive(Debug)]
pub struct MemStorage {
    pub hard_state: HardState,
    pub log: Vec<Entry>,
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
        }
    }
}

impl Storage for MemStorage {
    fn save(&mut self, ready: &Ready) {
        if let Some(hard_state) = &ready.hard_state {
            self.hard_state = hard_state.clone();
        }

        // the first new entry says where the node cut its log, drop mine from there on
        if let Some(first) = ready.entries.first() {
            self.log.retain(|entry| entry.index < first.index);
        }

        self.log.extend(ready.entries.iter().cloned());
    }
}
