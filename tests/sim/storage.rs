use concordia::ready::HardState;
use concordia::types::{Entry, LogIndex, Term};

// acts like a disk but lives only in memory, it survives a node crash but not the process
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
