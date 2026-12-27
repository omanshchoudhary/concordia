use crate::history::{Action, Operation};
use crate::kv;
use crate::random::Random;

// every client that gave up may have left a write behind, with too many of them the history can't be checked
const MAX_CLIENT_ID: u64 = 20;

#[derive(Debug, Clone)]
pub enum Request {
    Command {
        client_id: u64,
        idempotency_number: u64,
        command: Vec<u8>,
    },

    // id is the place of the Get in the history
    Read {
        id: u64,
    },
}

#[derive(Debug)]
struct Client {
    id: u64,
    idempotency_number: u64,

    // place in the history of the operation it waits for
    waiting_for: Option<usize>,
    next_try: u64,

    // what is left to do when the run is about to end, the last one comes first
    last_actions: Vec<Action>,
}

impl Client {
    fn new(id: u64) -> Self {
        Self {
            id,
            idempotency_number: 0,
            waiting_for: None,
            next_try: 0,
            last_actions: Vec::new(),
        }
    }
}

// each client does one operation at a time, all of them on the same few keys
#[derive(Debug)]
pub struct Clients {
    clients: Vec<Client>,
    last_client_id: u64,
    keys: u64,
    new_per_thousand: u64,
    gets_per_thousand: u64,
    gives_up_per_thousand: u64,
    is_ending: bool,

    // number of the last start or end of an operation
    last_event: u64,
    pub history: Vec<Operation>,
}

impl Clients {
    pub fn new(random: &mut Random) -> Self {
        let count = random.between(3, 6);

        Self {
            clients: (1..=count).map(Client::new).collect(),
            last_client_id: count,
            keys: random.between(1, 3),
            new_per_thousand: random.between(20, 200),
            gets_per_thousand: random.between(200, 700),
            gives_up_per_thousand: random.pick(&[0, 50, 300]).unwrap(),
            is_ending: false,
            last_event: 0,
            history: Vec::new(),
        }
    }

    // everything the clients send in this tick
    pub fn requests(&mut self, tick: u64, random: &mut Random) -> Vec<Request> {
        let mut requests = Vec::new();

        for position in 0..self.clients.len() {
            let client = &self.clients[position];
            let operation = match client.waiting_for {
                Some(_) if tick < client.next_try => continue,

                // nobody will ever know if it happened, so this id can't be used again
                Some(_)
                    if !self.is_ending
                        && self.last_client_id < MAX_CLIENT_ID
                        && random.happens(self.gives_up_per_thousand) =>
                {
                    self.last_client_id += 1;
                    self.clients[position] = Client::new(self.last_client_id);
                    continue;
                }

                // the next try of a Get is a new operation, a command is sent again with the same number
                Some(old) if self.history[old].action == Action::Get => {
                    self.start(position, self.history[old].key, Action::Get)
                }
                Some(old) => old,

                None => match self.next_action(position, random) {
                    Some((key, action)) => self.start(position, key, action),
                    None => continue,
                },
            };

            let client = &mut self.clients[position];
            client.next_try = tick + random.between(5, 40);

            let Operation { key, action, .. } = &self.history[operation];
            requests.push(match action {
                Action::Get => Request::Read {
                    id: operation as u64,
                },
                _ => Request::Command {
                    client_id: client.id,
                    idempotency_number: client.idempotency_number,
                    command: kv::command(*key, action),
                },
            });
        }

        requests
    }

    fn next_action(&mut self, position: usize, random: &mut Random) -> Option<(u64, Action)> {
        if self.is_ending {
            let action = self.clients[position].last_actions.pop()?;
            return Some((position as u64 % self.keys, action));
        }
        if !random.happens(self.new_per_thousand) {
            return None;
        }

        let action = if random.happens(self.gets_per_thousand) {
            Action::Get
        } else if random.happens(500) {
            Action::Set(random.between(1, 255))
        } else {
            Action::Add(random.between(1, 255))
        };
        Some((random.between(0, self.keys - 1), action))
    }

    fn start(&mut self, position: usize, key: u64, action: Action) -> usize {
        let client = &mut self.clients[position];
        if action != Action::Get {
            client.idempotency_number += 1;
        }
        client.waiting_for = Some(self.history.len());

        self.last_event += 1;
        self.history.push(Operation {
            client_id: client.id,
            key,
            action,
            start: self.last_event,
            end: None,
            answer: None,
        });
        self.history.len() - 1
    }

    // true if a client was still waiting for this
    pub fn command_answered(
        &mut self,
        client_id: u64,
        idempotency_number: u64,
        value: u64,
    ) -> bool {
        let history = &self.history;
        let client = self.clients.iter_mut().find(|client| {
            client.id == client_id
                && client.idempotency_number == idempotency_number
                && client
                    .waiting_for
                    .is_some_and(|operation| history[operation].action != Action::Get)
        });
        let operation = client.and_then(|client| client.waiting_for.take());
        self.write_answer(operation, value)
    }

    pub fn read_answered(&mut self, id: u64, value: u64) -> bool {
        let client = self
            .clients
            .iter_mut()
            .find(|client| client.waiting_for == Some(id as usize));
        let operation = client.and_then(|client| client.waiting_for.take());
        self.write_answer(operation, value)
    }

    fn write_answer(&mut self, operation: Option<usize>, value: u64) -> bool {
        let Some(operation) = operation else {
            return false;
        };
        self.last_event += 1;
        self.history[operation].end = Some(self.last_event);
        self.history[operation].answer = Some(value);
        true
    }

    // every client finishes what it waits for, then does one last Add and one last Get
    pub fn finish(&mut self) {
        self.is_ending = true;
        for client in self.clients.iter_mut() {
            client.last_actions = vec![Action::Get, Action::Add(1)];
        }
    }

    pub fn are_done(&self) -> bool {
        self.is_ending
            && self
                .clients
                .iter()
                .all(|client| client.waiting_for.is_none() && client.last_actions.is_empty())
    }
}
