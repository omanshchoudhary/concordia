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

// one save is made of these pieces, a crash in the middle leaves only some of them on the disk
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Piece {
    HardState,
    Snapshot,
    DeleteCovered, // entries the snapshot covers, and wrong ones after them
    CutWrong,      // my entries from the first new one on
    Entry(LogIndex),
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

    // everything there is to save, in the order save writes it
    // the hard state is last, its commit index may count on all the others
    pub fn pieces(&self, ready: &Ready) -> Vec<Piece> {
        let mut pieces = Vec::new();
        if ready.snapshot.is_some() {
            pieces.extend([Piece::Snapshot, Piece::DeleteCovered]);
        }
        if let Some(first) = ready.entries.first()
            && self
                .log
                .last()
                .is_some_and(|last| last.index >= first.index)
        {
            pieces.push(Piece::CutWrong);
        }
        pieces.extend(ready.entries.iter().map(|entry| Piece::Entry(entry.index)));
        if ready.hard_state.is_some() {
            pieces.push(Piece::HardState);
        }
        pieces
    }

    // the machine dies during the save, only these pieces reached the disk
    // torn write or truncated tail: the first few of pieces(), lost fsync: any of them
    pub fn save_partly(&mut self, ready: &Ready, survivors: &[Piece]) {
        let survived = |piece| survivors.contains(&piece);

        if let Some(hard_state) = &ready.hard_state
            && survived(Piece::HardState)
        {
            self.hard_state = hard_state.clone();
        }

        // the entry before the new ones, on disk or in the snapshot
        let mut has_entry_before = true;

        if let Some(snapshot) = &ready.snapshot {
            has_entry_before = self.log.iter().any(|entry| {
                entry.index == snapshot.last_index && entry.term == snapshot.last_term
            });

            if survived(Piece::Snapshot) {
                self.snapshot = Some(snapshot.clone());

                // no careful disk deletes entries while the snapshot can still get lost
                if survived(Piece::DeleteCovered) {
                    self.delete_covered();
                    has_entry_before = true;
                }
            }
        }

        // the first new entry says where the node cut its log, drop mine from there on
        if let Some(first) = ready.entries.first()
            && survived(Piece::CutWrong)
        {
            self.log.retain(|entry| entry.index < first.index);
        }

        for entry in &ready.entries {
            // reading the log back stops where one is missing, so the ones after it are lost too
            if !has_entry_before || !survived(Piece::Entry(entry.index)) {
                break;
            }

            // a new entry replaces the old ones from there on, even if the cut itself got lost
            self.log.retain(|mine| mine.index < entry.index);
            self.log.push(entry.clone());
        }
    }

    // needed again after a crash, it may have come between saving the snapshot and this
    pub fn delete_covered(&mut self) {
        let Some(snapshot) = &self.snapshot else {
            return;
        };
        let (last_index, last_term) = (snapshot.last_index, snapshot.last_term);

        // same rule as the node, a different entry there means the rest is wrong too
        let differs = self
            .log
            .iter()
            .any(|entry| entry.index == last_index && entry.term != last_term);
        if differs {
            self.log.clear();
        } else {
            self.log.retain(|entry| entry.index > last_index);
        }
    }
}

impl Storage for MemStorage {
    fn save(&mut self, ready: &Ready) {
        self.save_partly(ready, &self.pieces(ready));
    }
}
