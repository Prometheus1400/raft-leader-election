use core::time;
use std::{
    collections::{HashMap, HashSet},
    pin::Pin,
    time::Duration,
};

use tokio::{sync::mpsc, time::Instant};
use tracing::{Instrument, debug, info, info_span, trace, warn};

#[derive(Debug, Eq, PartialEq, PartialOrd)]
enum NodeState {
    Follower,
    Leader,
    Candidate,
    Failed,
}

#[derive(Clone, Debug)]
pub enum MessageType {
    RequestVote,
    Vote,
    Heartbeat,
}

#[derive(Clone, Debug)]
pub struct Message {
    sender: String,
    term: usize,
    message_type: MessageType,
}

pub struct Node {
    id: String,
    rx: mpsc::Receiver<Message>,
    txs: HashMap<String, mpsc::Sender<Message>>,
    state: NodeState,
    term: usize,
    votes: HashSet<String>,
    voted_for: Option<String>,
}

impl Node {
    pub fn id(&self) -> &str {
        &self.id
    }

    pub fn new(
        id: &str,
        rx: mpsc::Receiver<Message>,
        txs: HashMap<String, mpsc::Sender<Message>>,
    ) -> Self {
        debug!(node = %id, peers = txs.len(), "creating node");
        Self {
            id: id.to_owned(),
            rx,
            txs,
            state: NodeState::Follower,
            term: 0,
            votes: HashSet::new(),
            voted_for: None,
        }
    }

    fn broadcast(&mut self, message: Message) {
        for (id, tx) in &self.txs {
            if tx.try_send(message.clone()).is_err() {
                debug!(id = id, "sending failed");
            }
        }
    }

    fn follower_timeout() -> time::Duration {
        time::Duration::from_millis(rand::random_range(200..=600))
    }

    fn heartbeat_interval() -> time::Duration {
        time::Duration::from_millis(100)
    }

    fn candidate_timeout() -> time::Duration {
        time::Duration::from_millis(rand::random_range(200..=800))
    }

    fn leader_failure_delay() -> time::Duration {
        time::Duration::from_millis(rand::random_range(2000..=20000))
    }

    fn quorum(&self) -> usize {
        (self.txs.len() + 2).div_ceil(2)
    }

    fn reset_timers(
        follower_timer: &mut Pin<&mut tokio::time::Sleep>,
        candidate_timer: &mut Pin<&mut tokio::time::Sleep>,
    ) {
        follower_timer
            .as_mut()
            .reset(Instant::now() + Self::follower_timeout());
        candidate_timer
            .as_mut()
            .reset(Instant::now() + Self::candidate_timeout());
    }

    pub fn run(mut self) -> tokio::task::JoinHandle<()> {
        let span = info_span!("node", id = self.id);
        tokio::spawn(async move {
            debug!(term = self.term, state = ?self.state, "node task started");
            let follower_timeout = tokio::time::sleep(Self::follower_timeout());
            tokio::pin!(follower_timeout);
            let candidate_timeout = tokio::time::sleep(Self::candidate_timeout());
            tokio::pin!(candidate_timeout);
            let mut heartbeat_interval = tokio::time::interval(Self::heartbeat_interval());
            let recovery_timeout = tokio::time::sleep(Duration::from_secs(3600));
            tokio::pin!(recovery_timeout);
            let leader_failure_timeout = tokio::time::sleep(Duration::from_secs(3600));
            tokio::pin!(leader_failure_timeout);

            loop {
                tokio::select! {
                    Some(Message{sender, term, message_type}) = self.rx.recv() => {
                        trace!(state = ?self.state, term = self.term, "received message");
                        if self.state == NodeState::Failed {
                            trace!(from = %sender, msg_term = term, msg_type = ?message_type, "node failed; dropping message");
                            continue;
                        }
                        if term < self.term {
                            continue;
                        }
                        if term > self.term {
                            if self.state == NodeState::Leader {
                                info!(term = self.term, new_term = term, "leader stepped down");
                            }
                            self.term = term;
                            self.voted_for = None;
                            self.votes.clear();
                            self.state = NodeState::Follower;
                        }
                        match message_type {
                            MessageType::Heartbeat => {
                                trace!( from = %sender, new_term = term, old_term = self.term, "heartbeat accepted; resetting follower timeout");
                                self.state = NodeState::Follower;
                                self.votes.clear();
                                Self::reset_timers(&mut follower_timeout, &mut candidate_timeout);
                            },
                            MessageType::RequestVote => {
                                if self.voted_for.is_none() {
                                    debug!( from = %sender, req_term = term, my_term = self.term, "granting vote");
                                    if let Some(tx) = self.txs.get(&sender) {
                                        if let Err(err) = tx.send(Message { sender: self.id.clone(), term, message_type: MessageType::Vote }).await {
                                            warn!(?err, "vote send failed");
                                        }
                                        self.state = NodeState::Follower;
                                        self.term = term;
                                        self.voted_for = Some(sender.clone());
                                        self.votes.clear();
                                        Self::reset_timers(&mut follower_timeout, &mut candidate_timeout);
                                    }
                                }
                            },
                            MessageType::Vote if self.state == NodeState::Candidate => {
                                if self.votes.insert(sender.clone()) {
                                    debug!( from = %sender, term, votes = self.votes.len(), quorum = self.quorum(), "vote received");
                                } else {
                                    trace!( from = %sender, term, votes = self.votes.len(), "duplicate vote ignored");
                                }
                                if self.votes.len() >= self.quorum() {
                                    info!( term = self.term, votes = self.votes.len(), "became leader");
                                    self.state = NodeState::Leader;
                                    leader_failure_timeout
                                        .as_mut()
                                        .reset(Instant::now() + Self::leader_failure_delay());
                                }
                                Self::reset_timers(&mut follower_timeout, &mut candidate_timeout);
                            },
                            _ => {}
                        }
                    },
                    _ = &mut candidate_timeout, if self.state == NodeState::Candidate => {
                        info!( term = self.term, "candidate timeout elapsed; retrying election");
                        self.term += 1;
                        self.votes.clear();
                        self.votes.insert(self.id.clone());
                        self.voted_for = Some(self.id.clone());
                        debug!( to = "all-peers", term = self.term, votes = self.votes.len(), "broadcasting RequestVote");
                        self.broadcast(Message{ sender: self.id.clone(), term: self.term, message_type: MessageType::RequestVote });
                        Self::reset_timers(&mut follower_timeout, &mut candidate_timeout);
                    },
                    _ = heartbeat_interval.tick(), if self.state == NodeState::Leader => {
                        trace!( to = "all-peers", term = self.term, "sending heartbeat");
                        self.broadcast(Message{ sender: self.id.clone(), term: self.term , message_type: MessageType::Heartbeat});
                    },
                    _ = &mut follower_timeout, if self.state == NodeState::Follower => {
                        debug!( term = self.term, "leader timeout elapsed; starting election");
                        self.state = NodeState::Candidate;
                        self.term += 1;
                        self.votes.clear();
                        self.votes.insert(self.id.clone());
                        self.voted_for = Some(self.id.clone());
                        debug!( to = "all-peers", term = self.term, votes = self.votes.len(), "broadcasting RequestVote");
                        self.broadcast(Message { sender: self.id.clone(), term: self.term, message_type: MessageType::RequestVote });
                        Self::reset_timers(&mut follower_timeout, &mut candidate_timeout);
                    }
                    _ = &mut leader_failure_timeout, if self.state == NodeState::Leader => {
                        info!( term = self.term, "leader failed");
                        self.state = NodeState::Failed;
                        self.votes.clear();
                        recovery_timeout.as_mut().reset(
                            Instant::now()
                                + Duration::from_millis(rand::random_range(1000..=10000)),
                        );
                    },
                    _ = &mut recovery_timeout, if self.state == NodeState::Failed => {
                            let mut dropped = 0;
                            while self.rx.try_recv().is_ok() {
                                dropped += 1;
                            }
                            info!( term = self.term, dropped, "node recovered");
                            self.state = NodeState::Follower;
                            Self::reset_timers(&mut follower_timeout, &mut candidate_timeout);
                    }
                }
            }
        }.instrument(span))
    }
}
