use concordia::types::{Entry, EntryPayload, LogIndex, Term};

// the pretend app's data is the list of entries it applied, a snapshot is that list as bytes
pub fn to_bytes(applied: &[Entry]) -> Vec<u8> {
    let mut bytes = Vec::new();
    for entry in applied {
        let command: &[u8] = match &entry.payload {
            EntryPayload::NoOp => &[],
            EntryPayload::Normal(command) => command,
            EntryPayload::Config(_) => todo!("config entries come with membership changes"),
        };
        bytes.extend(entry.term.0.to_le_bytes());
        bytes.extend(entry.index.0.to_le_bytes());
        bytes.push(matches!(entry.payload, EntryPayload::Normal(_)) as u8);
        bytes.extend((command.len() as u64).to_le_bytes());
        bytes.extend(command);
    }
    bytes
}

pub fn from_bytes(mut bytes: &[u8]) -> Vec<Entry> {
    let mut applied = Vec::new();
    while !bytes.is_empty() {
        let term = Term(take_u64(&mut bytes));
        let index = LogIndex(take_u64(&mut bytes));
        let is_command = take(&mut bytes, 1)[0] == 1;
        let len = take_u64(&mut bytes) as usize;
        let command = take(&mut bytes, len).to_vec();

        let payload = if is_command {
            EntryPayload::Normal(command)
        } else {
            EntryPayload::NoOp
        };
        applied.push(Entry {
            term,
            index,
            payload,
        });
    }
    applied
}

fn take<'a>(bytes: &mut &'a [u8], n: usize) -> &'a [u8] {
    let (first, rest) = bytes.split_at(n);
    *bytes = rest;
    first
}

fn take_u64(bytes: &mut &[u8]) -> u64 {
    u64::from_le_bytes(take(bytes, 8).try_into().unwrap())
}
