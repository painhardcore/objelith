//! Raft consensus (Ongaro and Ousterhout, "In Search of an Understandable Consensus
//! Algorithm"), as a pure state machine: no I/O, no clocks, no threads. Its driver feeds it
//! ticks, messages and proposals, and takes [`Ready`] batches of work out:
//!
//! 1. persist `hard` and `entries` (an entry overwrites any stored entry at its index and
//!    after it), then call [`Raft::persisted`];
//! 2. send `messages`, which promise what step 1 made durable;
//! 3. apply `committed` entries, in order.
//!
//! Cluster membership is fixed: nodes `0..voters` vote and count towards quorums; the others
//! (learners) only follow the log. Entries the state machine no longer needs can be dropped with
//! [`Raft::compact`]; a follower that falls behind them is listed in `snapshots`, for the
//! driver to copy the whole state to it.

use std::collections::VecDeque;

use bytes::Bytes;
use serde::{Deserialize, Serialize};

pub type Id = usize;

/// Ticks between heartbeats.
pub const HEARTBEAT: u32 = 2;
/// A follower that hears from no leader for this many ticks (randomized up to twice as many)
/// starts an election.
pub const ELECTION: u32 = 10;
/// A leader that no quorum has answered for this many ticks steps down. The others have elected
/// another by then, or cannot, and clients should hear that there is no leader.
const STEP_DOWN: u32 = 2 * ELECTION;
/// Entries a leader sends a follower beyond what it has acknowledged.
const WINDOW: u64 = 256;
/// Bytes of entry data in one append message, unless a single entry is larger.
const MAX_SEND: usize = 8 << 20;

#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
pub struct Entry {
    pub term: u64,
    pub index: u64,
    /// Empty for the entry a new leader appends to commit its predecessors' entries.
    pub data: Bytes,
}

#[derive(Clone, Debug, Serialize, Deserialize)]
pub enum Msg {
    /// `handed`: the leader of the term before handed over to the sender. Left out when false, so
    /// nodes of versions without it still read ordinary votes.
    Vote {
        term: u64,
        last_index: u64,
        last_term: u64,
        #[serde(default, skip_serializing_if = "std::ops::Not::not")]
        handed: bool,
    },
    VoteReply { term: u64, granted: bool },
    /// `seq` numbers the sender's appends; the reply echoes it.
    Append { term: u64, prev_index: u64, prev_term: u64, entries: Vec<Entry>, commit: u64, seq: u64 },
    /// With `ok`, the follower's log matches the leader's through `index`; without, `index`
    /// is where the leader should look for a match instead.
    AppendReply { term: u64, ok: bool, index: u64, seq: u64 },
    /// The leader of `term` stepped down, and asks the receiver to take over without waiting.
    HandOver { term: u64 },
}

impl Msg {
    pub fn bytes(&self) -> usize {
        match self {
            Msg::Append { entries, .. } => entries.iter().map(|e| e.data.len()).sum(),
            _ => 0,
        }
    }

    fn term(&self) -> u64 {
        match self {
            Msg::Vote { term, .. } | Msg::VoteReply { term, .. } | Msg::Append { term, .. } | Msg::AppendReply { term, .. } | Msg::HandOver { term } => *term,
        }
    }
}

/// What must be durable before a node votes or acknowledges.
#[derive(Clone, Copy, Debug, Default, PartialEq, Serialize, Deserialize)]
pub struct HardState {
    pub term: u64,
    pub vote: Option<Id>,
}

#[derive(Default)]
pub struct Ready {
    pub hard: Option<HardState>,
    pub entries: Vec<Entry>,
    pub messages: Vec<(Id, Msg)>,
    pub committed: Vec<Entry>,
    /// Followers that need the entries compacted away: send them a snapshot, then call
    /// [`Raft::snapshot_sent`].
    pub snapshots: Vec<Id>,
}

enum Role {
    Follower,
    Candidate { votes: Vec<bool> },
    /// Per node: the next index to send, the highest index that matches once it has installed the
    /// snapshot sent to it, if any, the highest index it confirmed, the latest append (by `seq`) it
    /// answered, and the one that last sent it entries again after it rejected one.
    Leader { next: Vec<u64>, matched: Vec<u64>, confirmed: Vec<u64>, acked: Vec<u64>, resent: Vec<u64> },
}

pub struct Raft {
    pub id: Id,
    n: usize,
    voters: usize,
    hard: HardState,
    hard_dirty: bool,
    pub leader: Option<Id>,
    /// Set at start and while a leader is known: the node then refuses votes until it has
    /// heard nothing for ELECTION ticks, which is what the leader's lease relies on.
    loyal: bool,
    role: Role,
    /// Entries `first..`; those before were compacted, the last of them in term `first_term`.
    log: VecDeque<Entry>,
    first: u64,
    first_term: u64,
    commit: u64,
    applied: u64,
    /// The first entry storage has not been handed yet.
    unstable: u64,
    /// The last entry storage made durable.
    durable: u64,
    elapsed: u32,
    timeout: u32,
    rng: u64,
    seq: u64,
    /// On the leader, what `answered` was last, and the ticks since it grew.
    heard: u64,
    unanswered: u32,
    messages: Vec<(Id, Msg)>,
    snapshots: Vec<Id>,
}

impl Raft {
    /// A node of an `n`-node cluster whose first `voters` nodes vote, restarted from what it
    /// persisted: its hard state, and the entries after `applied`, the last entry its state
    /// machine applied (in term `applied_term`). `seed` randomizes election timeouts.
    #[allow(clippy::too_many_arguments)]
    pub fn new(id: Id, n: usize, voters: usize, hard: HardState, applied: u64, applied_term: u64, entries: Vec<Entry>, seed: u64) -> Raft {
        assert!(id < n && (1..=n).contains(&voters));
        assert!(entries.first().is_none_or(|e| e.index == applied + 1), "entries continue after the applied ones");
        let last = applied + entries.len() as u64;
        let mut r = Raft {
            id,
            n,
            voters,
            hard,
            hard_dirty: false,
            leader: None,
            loyal: true,
            role: Role::Follower,
            log: entries.into(),
            first: applied + 1,
            first_term: applied_term,
            commit: applied,
            applied,
            unstable: last + 1,
            durable: last,
            elapsed: 0,
            timeout: ELECTION,
            heard: 0,
            unanswered: 0,
            rng: seed | 1,
            seq: 0,
            messages: Vec::new(),
            snapshots: Vec::new(),
        };
        r.reset_timeout();
        r
    }

    pub fn term(&self) -> u64 {
        self.hard.term
    }

    pub fn last_append_seq(&self) -> u64 {
        self.seq
    }

    pub fn is_leader(&self) -> bool {
        matches!(self.role, Role::Leader { .. })
    }

    pub fn last_index(&self) -> u64 {
        self.first + self.log.len() as u64 - 1
    }

    fn last_term(&self) -> u64 {
        self.log.back().map_or(self.first_term, |e| e.term)
    }

    /// What a read must wait for, on the leader: its commit index, once it has committed an
    /// entry of its own term, so it knows every committed entry. With it, the `seq` of the
    /// latest append a quorum of voters has answered: for ELECTION ticks after they got it,
    /// they vote for no one else, so while it is recent this node still leads. `None` on
    /// other nodes.
    pub fn read_index(&self) -> Option<(u64, u64)> {
        let answered = self.answered()?;
        self.settled_leader().map(|_| (self.commit, answered))
    }

    pub fn settled_leader(&self) -> Option<Id> {
        self.leader.filter(|_| self.term_at(self.commit) == Some(self.hard.term))
    }

    /// On the leader, the `seq` of the latest append a quorum of voters has answered.
    fn answered(&self) -> Option<u64> {
        let Role::Leader { acked, .. } = &self.role else { return None };
        let mut acked = acked[..self.voters].to_vec();
        acked[self.id] = self.seq;
        acked.sort_unstable_by(|a, b| b.cmp(a));
        Some(acked[self.quorum() - 1])
    }

    /// The term of entry `index`, if the log still holds it (or it is the last compacted one).
    fn term_at(&self, index: u64) -> Option<u64> {
        if index + 1 == self.first {
            return Some(self.first_term);
        }
        let i = index.checked_sub(self.first)?;
        self.log.get(i as usize).map(|e| e.term)
    }

    fn peers(&self) -> impl Iterator<Item = Id> + use<> {
        let id = self.id;
        (0..self.n).filter(move |p| *p != id)
    }

    fn quorum(&self) -> usize {
        self.voters / 2 + 1
    }

    fn reset_timeout(&mut self) {
        self.rng ^= self.rng << 13;
        self.rng ^= self.rng >> 7;
        self.rng ^= self.rng << 17;
        self.elapsed = 0;
        self.timeout = ELECTION + (self.rng % ELECTION as u64) as u32;
    }

    fn set_hard(&mut self, term: u64, vote: Option<Id>) {
        if self.hard != (HardState { term, vote }) {
            self.hard = HardState { term, vote };
            self.hard_dirty = true;
        }
    }

    fn become_follower(&mut self, term: u64, leader: Option<Id>) {
        if term > self.hard.term {
            self.set_hard(term, None);
        }
        self.role = Role::Follower;
        self.leader = leader;
        self.loyal = leader.is_some();
        self.reset_timeout();
    }

    pub fn tick(&mut self) {
        self.elapsed += 1;
        if let Some(answered) = self.answered() {
            self.unanswered += 1;
            if answered > self.heard || self.quorum() == 1 {
                (self.heard, self.unanswered) = (answered, 0);
            }
            if self.unanswered >= STEP_DOWN {
                return self.become_follower(self.hard.term, None);
            }
            if self.elapsed >= HEARTBEAT {
                self.elapsed = 0;
                for p in self.peers() {
                    self.send_append(p, true);
                }
            }
        } else if self.elapsed >= self.timeout && self.id < self.voters {
            self.campaign(false);
        }
    }

    /// On the leader: steps down, and has the voter that answered last take over at once rather
    /// than after an election timeout. False if this node does not lead, or no voter has answered
    /// it and been sent the whole log yet.
    pub fn hand_over(&mut self) -> bool {
        let Role::Leader { next, acked, .. } = &self.role else { return false };
        let end = self.last_index() + 1;
        let ready = self.peers().filter(|&p| p < self.voters && acked[p] > 0 && next[p] == end);
        let Some(to) = ready.max_by_key(|&p| acked[p]) else { return false };
        let term = self.hard.term;
        // First: the others may now vote before the lease this node's reads rely on ends.
        self.become_follower(term, None);
        self.messages.push((to, Msg::HandOver { term }));
        true
    }

    fn campaign(&mut self, handed: bool) {
        let term = self.hard.term + 1;
        self.set_hard(term, Some(self.id));
        self.leader = None;
        self.loyal = false;
        self.reset_timeout();
        let mut votes = vec![false; self.n];
        votes[self.id] = true;
        self.role = Role::Candidate { votes };
        if self.quorum() == 1 {
            return self.become_leader();
        }
        let (last_index, last_term) = (self.last_index(), self.last_term());
        for p in self.peers().filter(|&p| p < self.voters) {
            self.messages.push((p, Msg::Vote { term, last_index, last_term, handed }));
        }
    }

    fn become_leader(&mut self) {
        let last = self.last_index();
        self.role = Role::Leader { next: vec![last + 1; self.n], matched: vec![0; self.n], confirmed: vec![0; self.n], acked: vec![0; self.n], resent: vec![0; self.n] };
        self.leader = Some(self.id);
        self.loyal = true;
        self.elapsed = 0;
        (self.heard, self.unanswered) = (0, 0);
        // Entries of earlier terms commit only with one of the leader's own term.
        self.append(Bytes::new());
        // The window holds entries back until a follower says how far it matches: ask at once,
        // not at the next heartbeat.
        for p in self.peers() {
            self.send_append(p, true);
        }
    }

    /// Appends `data` to the log, if this node leads; returns its index.
    pub fn propose(&mut self, data: Bytes) -> Option<u64> {
        if !self.is_leader() {
            return None;
        }
        Some(self.append(data))
    }

    fn append(&mut self, data: Bytes) -> u64 {
        let index = self.last_index() + 1;
        self.log.push_back(Entry { term: self.hard.term, index, data });
        for p in self.peers() {
            self.send_append(p, false);
        }
        self.maybe_commit(); // a single-node cluster commits on its own
        index
    }

    /// Sends follower `p` the entries it lacks, within the window; `heartbeat` sends even when
    /// there are none.
    fn send_append(&mut self, p: Id, heartbeat: bool) {
        let Role::Leader { next, matched, .. } = &self.role else { return };
        let (next_p, matched_p) = (next[p], matched[p]);
        if next_p < self.first {
            if !self.snapshots.contains(&p) {
                self.snapshots.push(p);
            }
            return;
        }
        let prev_index = next_p - 1;
        let prev_term = self.term_at(prev_index).expect("next is within the log");
        let mut entries = Vec::new();
        let mut bytes = 0;
        let mut i = next_p;
        while i <= self.last_index() && i < matched_p + 1 + WINDOW && (entries.is_empty() || bytes < MAX_SEND) {
            let e = &self.log[(i - self.first) as usize];
            bytes += e.data.len();
            entries.push(e.clone());
            i += 1;
        }
        if entries.is_empty() && !heartbeat {
            return;
        }
        if let Role::Leader { next, .. } = &mut self.role {
            next[p] = i; // optimistic: a lost message shows up as a rejected heartbeat
        }
        self.seq += 1;
        self.messages.push((p, Msg::Append { term: self.hard.term, prev_index, prev_term, entries, commit: self.commit, seq: self.seq }));
    }

    /// Storage made entries through `index` durable.
    pub fn persisted(&mut self, index: u64) {
        self.durable = self.durable.max(index).min(self.last_index());
        self.maybe_commit();
    }

    fn maybe_commit(&mut self) {
        let Role::Leader { matched, .. } = &mut self.role else { return };
        matched[self.id] = self.durable;
        let mut sorted = matched[..self.voters].to_vec();
        sorted.sort_unstable_by(|a, b| b.cmp(a));
        let n = sorted[self.quorum() - 1];
        if n > self.commit && self.term_at(n) == Some(self.hard.term) {
            self.commit = n;
            // Followers apply, and answer reads, as soon as they hear of it.
            for p in self.peers() {
                self.send_append(p, true);
            }
        }
    }

    pub fn step(&mut self, from: Id, msg: Msg) {
        let term = msg.term();
        if term > self.hard.term {
            // A follower that hears from its leader ignores candidates: a node that was cut
            // off would otherwise depose a working leader when it returns. A leader that handed
            // over no longer works.
            if matches!(msg, Msg::Vote { handed: false, .. }) && self.loyal && self.elapsed < ELECTION {
                return;
            }
            let leader = matches!(msg, Msg::Append { .. }).then_some(from);
            self.become_follower(term, leader);
        }
        match msg {
            Msg::Vote { term, last_index, last_term, .. } => {
                let up_to_date = (last_term, last_index) >= (self.last_term(), self.last_index());
                let free = self.hard.vote.is_none_or(|v| v == from);
                let granted = term == self.hard.term && free && up_to_date;
                if granted {
                    self.set_hard(term, Some(from));
                    self.reset_timeout();
                }
                self.messages.push((from, Msg::VoteReply { term: self.hard.term, granted }));
            }
            Msg::VoteReply { term, granted } => {
                if term != self.hard.term {
                    return;
                }
                let quorum = self.quorum();
                if let Role::Candidate { votes } = &mut self.role {
                    votes[from] |= granted;
                    if votes[..self.voters].iter().filter(|v| **v).count() >= quorum {
                        self.become_leader();
                    }
                }
            }
            Msg::Append { term, prev_index, prev_term, entries, commit, seq } => {
                if term < self.hard.term {
                    self.messages.push((from, Msg::AppendReply { term: self.hard.term, ok: false, index: 0, seq }));
                    return;
                }
                if !matches!(self.role, Role::Follower) || self.leader != Some(from) {
                    self.become_follower(term, Some(from));
                }
                self.elapsed = 0;
                self.handle_append(from, prev_index, prev_term, entries, commit, seq);
            }
            Msg::AppendReply { term, ok, index, seq } => {
                if term != self.hard.term {
                    return;
                }
                let Role::Leader { next, matched, confirmed, acked, resent } = &mut self.role else { return };
                // Either answer means the follower took this node for its leader.
                let newest = seq > acked[from];
                acked[from] = acked[from].max(seq);
                if ok {
                    matched[from] = matched[from].max(index);
                    confirmed[from] = confirmed[from].max(index);
                    next[from] = next[from].max(index + 1);
                    self.maybe_commit();
                } else {
                    // A follower that falls behind what it confirmed lost it, as when its disks
                    // were replaced: it starts over from its hint. One that has yet to install a
                    // snapshot only falls behind that. Should a later append have overtaken an
                    // earlier one, this sends entries again, and no more.
                    if newest && index < confirmed[from] {
                        (matched[from], confirmed[from]) = (index, index);
                    }
                    // A follower that is back rejects every message sent before it had what it
                    // missed. Sending that again for each of them could fill the network.
                    if seq < resent[from] {
                        return;
                    }
                    // Never forward: the hint may be from an older probe.
                    next[from] = next[from].min((index + 1).max(matched[from] + 1));
                }
                self.send_append(from, false);
                if !ok && let Role::Leader { resent, .. } = &mut self.role {
                    resent[from] = self.seq;
                }
            }
            Msg::HandOver { term } => {
                if term == self.hard.term && self.leader == Some(from) && self.id < self.voters {
                    self.campaign(true);
                }
            }
        }
    }

    fn handle_append(&mut self, from: Id, prev_index: u64, prev_term: u64, mut entries: Vec<Entry>, commit: u64, seq: u64) {
        let reply = |r: &mut Raft, ok, index| r.messages.push((from, Msg::AppendReply { term: r.hard.term, ok, index, seq }));
        // Entries before `first` are compacted: committed, so they match.
        if prev_index + 1 < self.first {
            let skip = (self.first - 1 - prev_index) as usize;
            if skip > entries.len() {
                return reply(self, true, self.first - 1);
            }
            entries.drain(..skip);
            return self.handle_append(from, self.first - 1, self.first_term, entries, commit, seq);
        }
        if prev_index > self.last_index() {
            return reply(self, false, self.last_index());
        }
        if self.term_at(prev_index) != Some(prev_term) {
            // Skip the whole conflicting term at once.
            let conflict = self.term_at(prev_index);
            let mut i = prev_index - 1;
            while i >= self.first && self.term_at(i) == conflict {
                i -= 1;
            }
            return reply(self, false, i.max(self.commit).min(prev_index - 1));
        }
        let last_new = prev_index + entries.len() as u64;
        for e in entries {
            match self.term_at(e.index) {
                Some(t) if t == e.term => continue,
                Some(_) => {
                    assert!(e.index > self.commit, "a committed entry never changes");
                    self.log.truncate((e.index - self.first) as usize);
                    self.durable = self.durable.min(e.index - 1);
                    self.unstable = self.unstable.min(e.index);
                    self.log.push_back(e);
                }
                None => self.log.push_back(e),
            }
        }
        self.commit = self.commit.max(commit.min(last_new));
        reply(self, true, last_new);
    }

    /// The work the driver must do, in the order the module documentation gives.
    pub fn ready(&mut self) -> Ready {
        let entries = if self.unstable <= self.last_index() { self.log.range((self.unstable - self.first) as usize..).cloned().collect() } else { Vec::new() };
        self.unstable = self.last_index() + 1;
        let committed = (self.applied + 1..=self.commit).map(|i| self.log[(i - self.first) as usize].clone()).collect();
        self.applied = self.commit;
        Ready {
            hard: std::mem::take(&mut self.hard_dirty).then_some(self.hard),
            entries,
            messages: std::mem::take(&mut self.messages),
            committed,
            snapshots: std::mem::take(&mut self.snapshots),
        }
    }

    /// Drops entries through `index`, which the state machine applied.
    pub fn compact(&mut self, index: u64) {
        assert!(index <= self.applied);
        while self.first <= index {
            let e = self.log.pop_front().expect("compacted entries were in the log");
            self.first_term = e.term;
            self.first += 1;
        }
    }

    pub fn matched(&self, p: Id) -> Option<u64> {
        match &self.role {
            Role::Leader { matched, .. } => Some(matched[p]),
            _ => None,
        }
    }

    /// The driver copied this leader's state, through entry `index`, to follower `p`.
    pub fn snapshot_sent(&mut self, p: Id, index: u64) {
        if let Role::Leader { next, matched, .. } = &mut self.role {
            matched[p] = matched[p].max(index);
            next[p] = next[p].max(index + 1);
        }
    }

    /// This follower's state was replaced by a snapshot through entry `index` (in `term`).
    /// objelith's driver restarts the node on the snapshot instead, which needs no restore.
    #[cfg(test)]
    pub fn restore(&mut self, index: u64, term: u64) {
        self.log.clear();
        (self.first, self.first_term) = (index + 1, term);
        (self.commit, self.applied, self.durable, self.unstable) = (index, index, index, index + 1);
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    /// A simulated cluster: each node's durable state survives crashes, messages are
    /// reordered, delayed, dropped and partitioned.
    struct Sim {
        nodes: Vec<Option<Raft>>,
        disk: Vec<(HardState, Vec<Entry>)>,
        applied: Vec<Vec<Entry>>,
        net: Vec<(Id, Id, Msg)>,
        /// Nodes on side `true` cannot talk to nodes on side `false`.
        side: Vec<bool>,
        rng: u64,
        leaders: std::collections::BTreeMap<u64, Id>,
        /// (leader, follower) snapshot requests.
        snap_requests: Vec<(Id, Id)>,
    }

    impl Sim {
        fn new(n: usize, voters: usize, seed: u64) -> Sim {
            let nodes = (0..n).map(|i| Some(Raft::new(i, n, voters, HardState::default(), 0, 0, Vec::new(), seed + i as u64))).collect();
            Sim { nodes, disk: vec![(HardState::default(), Vec::new()); n], applied: vec![Vec::new(); n], net: Vec::new(), side: vec![false; n], rng: seed | 1, leaders: Default::default(), snap_requests: Vec::new() }
        }

        fn rand(&mut self, below: u64) -> u64 {
            self.rng ^= self.rng << 13;
            self.rng ^= self.rng >> 7;
            self.rng ^= self.rng << 17;
            self.rng % below
        }

        fn drive(&mut self, i: Id) {
            let Some(r) = self.nodes[i].as_mut() else { return };
            let rd = r.ready();
            let (hard, log) = &mut self.disk[i];
            if let Some(h) = rd.hard {
                *hard = h;
            }
            if let Some(first) = rd.entries.first() {
                log.truncate((first.index - 1) as usize);
                log.extend(rd.entries.iter().cloned());
                r.persisted(log.len() as u64);
            }
            for (to, m) in rd.messages {
                self.net.push((i, to, m));
            }
            self.snap_requests.extend(rd.snapshots.iter().map(|p| (i, *p)));
            let applied = &mut self.applied[i];
            for e in rd.committed {
                assert_eq!(e.index, applied.len() as u64 + 1, "entries apply in order");
                applied.push(e);
            }
            if r.is_leader() {
                assert!(i < r.voters, "learner {i} leads");
                let term = r.term();
                assert_eq!(*self.leaders.entry(term).or_insert(i), i, "two leaders in term {term}");
            }
        }

        fn crash_and_restart(&mut self, i: Id) {
            let (hard, log) = self.disk[i].clone();
            // The state machine is rebuilt from scratch, as if it had applied nothing.
            self.applied[i].clear();
            let voters = self.nodes[i].as_ref().unwrap().voters;
            self.nodes[i] = Some(Raft::new(i, self.nodes.len(), voters, hard, 0, 0, log, self.rng));
            self.net.retain(|(_, to, _)| *to != i);
        }

        fn deliver_one(&mut self) {
            if self.net.is_empty() {
                return;
            }
            let k = self.rand(self.net.len() as u64) as usize;
            let (from, to, m) = self.net.swap_remove(k);
            if self.side[from] != self.side[to] || self.rand(20) == 0 {
                return; // partitioned, or lost
            }
            if let Some(r) = self.nodes[to].as_mut() {
                r.step(from, m);
                self.drive(to);
            }
        }

        fn propose(&mut self, data: u64) -> bool {
            for i in 0..self.nodes.len() {
                if let Some(r) = self.nodes[i].as_mut()
                    && r.propose(Bytes::from(data.to_le_bytes().to_vec())).is_some()
                {
                    self.drive(i);
                    return true;
                }
            }
            false
        }

        fn check_agreement(&self) {
            let longest = self.applied.iter().max_by_key(|a| a.len()).unwrap();
            for a in &self.applied {
                assert_eq!(a[..], longest[..a.len()], "nodes applied different entries");
            }
        }
    }

    fn run(n: usize, voters: usize, seed: u64) {
        let mut s = Sim::new(n, voters, seed);
        let mut proposed = 0;
        for step in 0..20_000 {
            match s.rand(100) {
                0..=39 => s.deliver_one(),
                40..=69 => {
                    let i = s.rand(n as u64) as usize;
                    if let Some(r) = s.nodes[i].as_mut() {
                        r.tick();
                        s.drive(i);
                    }
                }
                70..=89 => {
                    if s.propose(step) {
                        proposed += 1;
                    }
                }
                90..=92 if step < 15_000 => {
                    let i = s.rand(n as u64) as usize;
                    s.crash_and_restart(i);
                    s.drive(i);
                }
                93 if step < 15_000 => {
                    for i in 0..n {
                        s.side[i] = s.rand(2) == 0;
                    }
                }
                94 => s.side = vec![false; n],
                95 if step < 15_000 => {
                    for i in 0..n {
                        if s.nodes[i].as_mut().is_some_and(Raft::hand_over) {
                            s.drive(i);
                        }
                    }
                }
                _ => {}
            }
            if step % 50 == 0 {
                s.check_agreement();
            }
        }
        s.side = vec![false; n];
        let mut done = false;
        for round in 0..20_000 {
            for i in 0..n {
                if let Some(r) = s.nodes[i].as_mut() {
                    r.tick();
                    s.drive(i);
                }
            }
            for _ in 0..50 {
                s.deliver_one();
            }
            // Again now and then: an entry is lost if its leader is replaced before it commits.
            if !done || round % 1000 == 0 {
                done |= s.propose(u64::MAX);
            }
            let has_last = |a: &Vec<Entry>| a.iter().any(|e| e.data[..] == u64::MAX.to_le_bytes());
            if done && s.applied.iter().all(has_last) {
                s.check_agreement();
                assert!(proposed > 0);
                return;
            }
        }
        for (i, r) in s.nodes.iter().enumerate() {
            let r = r.as_ref().unwrap();
            let role = match &r.role {
                Role::Leader { next, matched, .. } => format!("leader next={next:?} matched={matched:?}"),
                Role::Candidate { .. } => "candidate".into(),
                Role::Follower => "follower".into(),
            };
            eprintln!("node {i}: term {} vote {:?} leader {:?} {role} commit {} last {} durable {} applied {} elapsed {}/{}", r.hard.term, r.hard.vote, r.leader, r.commit, r.last_index(), r.durable, s.applied[i].len(), r.elapsed, r.timeout);
        }
        panic!("seed {seed}: the healed cluster did not commit a new entry on every node (proposed: {done})");
    }

    #[test]
    fn agrees_under_faults() {
        for seed in 1..40 {
            run(3, 3, seed);
            run(5, 5, seed * 7919);
            run(5, 3, seed * 104_729); // two learners
        }
    }

    #[test]
    fn single_node_commits_alone() {
        let mut r = Raft::new(0, 1, 1, HardState::default(), 0, 0, Vec::new(), 1);
        while !r.is_leader() {
            r.tick();
        }
        let i = r.propose(Bytes::from_static(b"x")).unwrap();
        let rd = r.ready();
        assert!(rd.committed.is_empty(), "nothing commits before it is durable");
        r.persisted(rd.entries.last().unwrap().index);
        let rd = r.ready();
        assert_eq!(rd.committed.last().map(|e| e.index), Some(i));
    }

    #[test]
    fn lagging_follower_gets_a_snapshot() {
        let mut s = Sim::new(3, 3, 99);
        let round = |s: &mut Sim| {
            for i in 0..3 {
                if let Some(r) = s.nodes[i].as_mut() {
                    r.tick();
                    s.drive(i);
                }
            }
            for _ in 0..20 {
                s.deliver_one();
            }
        };
        s.side = vec![false, false, true]; // node 2 is cut off
        for k in 0..200 {
            round(&mut s);
            s.propose(k);
        }
        for r in s.nodes[..2].iter_mut() {
            let r = r.as_mut().unwrap();
            assert!(r.applied > 50);
            let applied = r.applied;
            r.compact(applied);
        }
        s.side = vec![false; 3];
        let mut leader = None;
        for _ in 0..500 {
            round(&mut s);
            leader = s.snap_requests.iter().find(|(_, p)| *p == 2).map(|(l, _)| *l);
            if leader.is_some() {
                break;
            }
        }
        let leader = leader.expect("a leader asks for a snapshot for node 2");
        let (index, term) = {
            let l = s.nodes[leader].as_ref().unwrap();
            (l.first - 1, l.first_term)
        };
        s.nodes[leader].as_mut().unwrap().snapshot_sent(2, index);
        // Until it has installed the snapshot it answers as before, and needs no other.
        s.snap_requests.clear();
        for _ in 0..50 {
            round(&mut s);
        }
        assert!(s.nodes[leader].as_ref().unwrap().is_leader() && s.snap_requests.is_empty());
        s.nodes[2].as_mut().unwrap().restore(index, term);
        s.applied[2] = s.applied[leader][..index as usize].to_vec();
        for _ in 0..200 {
            round(&mut s);
        }
        while !s.propose(u64::MAX) {
            round(&mut s);
        }
        for _ in 0..300 {
            round(&mut s);
        }
        s.check_agreement();
        assert!(s.applied[2].iter().any(|e| e.data[..] == u64::MAX.to_le_bytes()), "the restored follower caught up");
    }

    fn pump(nodes: &mut [Raft], up: &[bool]) -> Vec<(Id, Id, bool)> {
        let mut votes = Vec::new();
        loop {
            let mut net = Vec::new();
            for r in nodes.iter_mut() {
                let rd = r.ready();
                if let Some(e) = rd.entries.last() {
                    r.persisted(e.index);
                }
                net.extend(rd.messages.into_iter().map(|(to, m)| (r.id, to, m)));
            }
            if net.is_empty() {
                return votes;
            }
            for (from, to, m) in net {
                if let Msg::VoteReply { granted, .. } = m {
                    votes.push((from, to, granted));
                }
                if up[from] && up[to] {
                    nodes[to].step(from, m);
                }
            }
        }
    }

    #[test]
    fn an_emptied_follower_catches_up_with_the_same_leader() {
        let mut nodes: Vec<Raft> = (0..3).map(|i| Raft::new(i, 3, 3, HardState::default(), 0, 0, Vec::new(), i as u64 + 1)).collect();
        let run = |nodes: &mut Vec<Raft>, ticks: u32| {
            for _ in 0..ticks {
                nodes.iter_mut().for_each(Raft::tick);
                pump(nodes, &[true; 3]);
            }
        };
        run(&mut nodes, 3 * ELECTION);
        let l = nodes.iter().position(Raft::is_leader).expect("a leader");
        for i in 0..20u8 {
            nodes[l].propose(Bytes::from(vec![i])).unwrap();
        }
        run(&mut nodes, ELECTION);
        let (f, last) = ((l + 1) % 3, nodes[l].last_index());
        assert_eq!((nodes[f].last_index(), nodes[f].commit), (last, last));
        nodes[f] = Raft::new(f, 3, 3, HardState::default(), 0, 0, Vec::new(), 9);
        run(&mut nodes, ELECTION);
        assert!(nodes[l].is_leader());
        assert_eq!((nodes[f].last_index(), nodes[f].commit), (last, last));
    }

    #[test]
    fn rejections_of_messages_on_their_way_resend_the_missing_entries_once() {
        let mut nodes: Vec<Raft> = (0..3).map(|i| Raft::new(i, 3, 3, HardState::default(), 0, 0, Vec::new(), i as u64 + 1)).collect();
        nodes[0].campaign(false);
        nodes[0].step(1, Msg::VoteReply { term: 1, granted: true });
        pump(&mut nodes, &[true; 3]);
        assert!(nodes[0].is_leader());
        let entries = |net: &[(Id, Msg)]| net.iter().map(|(_, m)| if let Msg::Append { entries, .. } = m { entries.len() } else { 0 }).sum::<usize>();
        let write = |nodes: &mut Vec<Raft>, n: usize| {
            let mut to_2 = Vec::new();
            for _ in 0..n {
                nodes[0].propose(Bytes::from_static(b"x")).unwrap();
                let rd = nodes[0].ready();
                nodes[0].persisted(rd.entries.last().unwrap().index);
                to_2.extend(rd.messages.into_iter().filter(|(to, _)| *to == 2));
            }
            to_2
        };
        write(&mut nodes, 100); // lost: node 2 is down
        let on_their_way = write(&mut nodes, 30);
        let answer = |nodes: &mut Vec<Raft>, net: Vec<(Id, Msg)>| {
            net.into_iter().for_each(|(_, m)| nodes[2].step(0, m));
            let rd = nodes[2].ready();
            if let Some(e) = rd.entries.last() {
                nodes[2].persisted(e.index);
            }
            rd.messages.into_iter().for_each(|(_, m)| nodes[0].step(2, m));
            nodes[0].ready().messages.into_iter().filter(|(to, _)| *to == 2).collect::<Vec<_>>()
        };
        let resent = answer(&mut nodes, on_their_way);
        assert_eq!(entries(&resent), 130);

        // The resent entries are lost too: the answer to the next heartbeat brings them again.
        for _ in 0..HEARTBEAT {
            nodes[0].tick();
        }
        let heartbeat = nodes[0].ready().messages.into_iter().filter(|(to, _)| *to == 2).collect();
        let again = answer(&mut nodes, heartbeat);
        assert_eq!(entries(&again), 130);
        answer(&mut nodes, again);
        assert_eq!(nodes[2].last_index(), nodes[0].last_index());
    }

    #[test]
    fn a_leader_is_settled_once_an_entry_of_its_term_commits() {
        let mut nodes: Vec<Raft> = (0..3).map(|i| Raft::new(i, 3, 3, HardState::default(), 0, 0, Vec::new(), i as u64 + 1)).collect();
        for term in 1..=2 {
            nodes[0].campaign(false);
            nodes[0].step(1, Msg::VoteReply { term, granted: true });
            assert!(nodes[0].is_leader());
            assert_eq!(nodes[0].settled_leader(), None);
            pump(&mut nodes, &[true; 3]);
            assert!(nodes[0].read_index().is_some());
            for _ in 0..HEARTBEAT {
                nodes[0].tick();
            }
            pump(&mut nodes, &[true; 3]);
            assert!(nodes.iter().all(|r| r.settled_leader() == Some(0)), "term {term}");
        }
    }

    #[test]
    fn a_leader_that_hands_over_is_replaced_without_a_timeout() {
        let mut nodes: Vec<Raft> = (0..5).map(|i| Raft::new(i, 5, 5, HardState::default(), 0, 0, Vec::new(), i as u64 + 1)).collect();
        nodes[0].campaign(false);
        assert!(!nodes[0].hand_over(), "a candidate has nothing to hand over");
        for p in [1, 2] {
            nodes[0].step(p, Msg::VoteReply { term: 1, granted: true });
        }
        let up = [true, true, true, true, false];
        pump(&mut nodes, &up);
        assert!(nodes[0].read_index().is_some());
        for _ in 0..=WINDOW {
            nodes[0].propose(Bytes::from_static(b"x")).unwrap();
            pump(&mut nodes, &up);
        }
        let written = nodes[0].propose(Bytes::from_static(b"x")).unwrap();
        assert!(nodes[0].hand_over());
        assert!(nodes[0].read_index().is_none(), "its lease ends before another node can lead");
        // No ticks from here on: nodes that heard from the old leader just now vote all the same.
        pump(&mut nodes, &up);
        let new = nodes[1..].iter().find(|r| r.is_leader()).expect("a new leader").id;
        assert_ne!(new, 4, "a node that never answered is not asked");
        for r in &nodes[..4] {
            assert_eq!(r.settled_leader(), Some(new));
            assert!(r.commit > written, "the write in flight commits under the new leader");
        }
        // The message arrives again, late.
        let term = nodes[new].term();
        nodes[new % 3 + 1].step(0, Msg::HandOver { term: term - 1 });
        pump(&mut nodes, &up);
        assert!(nodes[new].is_leader() && nodes[new].term() == term);
    }

    #[test]
    fn older_nodes_read_ordinary_votes() {
        #[derive(Deserialize)]
        enum Before {
            Vote { term: u64, last_index: u64, last_term: u64 },
        }
        let vote = |handed| crate::codec::encode(&Msg::Vote { term: 3, last_index: 2, last_term: 1, handed });
        let Before::Vote { term, last_index, last_term } = crate::codec::decode(&vote(false)).unwrap();
        assert_eq!((term, last_index, last_term), (3, 2, 1));
        for handed in [false, true] {
            assert!(matches!(crate::codec::decode(&vote(handed)).unwrap(), Msg::Vote { term: 3, last_index: 2, last_term: 1, handed: h } if h == handed));
        }
    }

    #[test]
    fn lease_needs_a_quorum_and_followers_wait_before_voting() {
        let mut nodes: Vec<Raft> = (0..3).map(|i| Raft::new(i, 3, 3, HardState::default(), 0, 0, Vec::new(), i as u64 + 1)).collect();
        let l = loop {
            for r in nodes.iter_mut() {
                r.tick();
            }
            pump(&mut nodes, &[true; 3]);
            if let Some(r) = nodes.iter().find(|r| r.is_leader()) {
                break r.id;
            }
        };
        let (a, b) = ((l + 1) % 3, (l + 2) % 3);
        nodes[l].tick();
        nodes[l].tick();
        pump(&mut nodes, &[true; 3]);
        let (_, held) = nodes[l].read_index().expect("the leader committed its entry");
        assert!(held > 0, "a quorum answered");
        // Cut off, the leader goes on sending, but its lease does not move.
        let mut up = [true; 3];
        up[l] = false;
        for _ in 0..4 {
            nodes[l].tick();
        }
        pump(&mut nodes, &up);
        assert_eq!(nodes[l].read_index().map(|r| r.1), Some(held));
        // A follower that heard from the leader lately votes for no one else...
        let term = nodes[a].term() + 1;
        let vote = || Msg::Vote { term, last_index: u64::MAX, last_term: u64::MAX, handed: false };
        nodes[b].step(a, vote());
        assert!(nodes[b].term() < term && nodes[b].ready().messages.is_empty(), "the vote was ignored");
        // ...nor does one that just restarted, which may have answered the leader before.
        nodes[b] = Raft::new(b, 3, 3, nodes[b].hard, 0, 0, nodes[b].log.iter().cloned().collect(), 9);
        nodes[b].step(a, vote());
        assert!(nodes[b].ready().messages.is_empty(), "the restarted node ignored the vote");
        for _ in 0..3 * ELECTION {
            nodes[a].tick();
            nodes[b].tick();
            pump(&mut nodes, &up);
        }
        let new = if nodes[a].is_leader() { a } else { b };
        assert!(nodes[new].is_leader() && nodes[l].is_leader());
        // Cut off for longer, the old leader steps down. The new one has a quorum, and stays.
        for _ in 0..STEP_DOWN {
            for r in nodes.iter_mut() {
                r.tick();
            }
            pump(&mut nodes, &up);
        }
        assert!(!nodes[l].is_leader() && nodes[l].leader.is_none());
        assert!(nodes[new].is_leader());
    }
}
