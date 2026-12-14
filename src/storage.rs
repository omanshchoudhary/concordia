use crate::ready::Ready;

pub trait Storage {
    fn save(&mut self, ready: &Ready);
}
