// how often each thing happened, something that never happens is not tested
#[derive(Debug, Default, Clone, PartialEq)]
pub struct Stats {
    pub ticks: u64,
    pub messages_sent: u64,
    pub messages_lost: u64,
    pub messages_delayed: u64,
    pub messages_copied: u64,
    pub crashes: u64,
    pub crashes_with_unsaved_data: u64,
    pub crashes_while_saving: u64,
    pub crashes_of_all_nodes: u64,
    pub network_cuts: u64,
    pub elections_started: u64,
    pub leader_changes: u64,
    pub commits: u64,
    pub wrong_entries_replaced: u64,
    pub snapshots_taken: u64,
    pub snapshots_installed: u64,
    pub config_changes: u64,
    pub leaders_removed: u64,
    pub repeats_skipped: u64,
    pub reads_answered: u64,
    pub operations: u64,
    pub operations_answered: u64,
    pub recovery_ticks: u64,
}

impl Stats {
    pub fn rows(&self) -> [(&'static str, u64); 23] {
        [
            ("ticks", self.ticks),
            ("messages sent", self.messages_sent),
            ("messages lost", self.messages_lost),
            ("messages delayed", self.messages_delayed),
            ("messages copied", self.messages_copied),
            ("crashes", self.crashes),
            ("crashes with unsaved data", self.crashes_with_unsaved_data),
            ("crashes while saving", self.crashes_while_saving),
            ("crashes of all nodes", self.crashes_of_all_nodes),
            ("network cuts", self.network_cuts),
            ("elections started", self.elections_started),
            ("leader changes", self.leader_changes),
            ("commits", self.commits),
            ("wrong entries replaced", self.wrong_entries_replaced),
            ("snapshots taken", self.snapshots_taken),
            ("snapshots installed", self.snapshots_installed),
            ("config changes", self.config_changes),
            ("leaders removed", self.leaders_removed),
            ("repeats skipped", self.repeats_skipped),
            ("reads answered", self.reads_answered),
            ("operations", self.operations),
            ("operations answered", self.operations_answered),
            ("recovery ticks", self.recovery_ticks),
        ]
    }
}
