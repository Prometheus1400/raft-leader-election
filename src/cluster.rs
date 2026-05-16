use std::collections::HashMap;
use tokio::sync::mpsc;
use tracing::{debug, info, warn};

use crate::node::{Message, Node};

pub struct ClusterConfig {
    pub node_ids: Vec<String>,
}

pub struct Cluster {
    nodes: Vec<Node>,
}

pub struct RunningCluster {
    nodes: Vec<(String, tokio::task::JoinHandle<()>)>,
}

impl Cluster {
    pub fn new(config: ClusterConfig) -> Self {
        let cluster_size = config.node_ids.len();
        info!(node = "cluster", nodes = config.node_ids.len(), ids = ?config.node_ids, "building cluster");
        let node_inputs = config
            .node_ids
            .iter()
            .map(|node_id| {
                let (tx, rx) = mpsc::channel::<Message>(cluster_size * 4);
                debug!(node = %node_id, "created node channel");
                (node_id.as_str(), rx, tx)
            })
            .collect::<Vec<(&str, mpsc::Receiver<Message>, mpsc::Sender<Message>)>>();

        let mut nodes = vec![];
        let node_txs = node_inputs
            .iter()
            .map(|(id, _, tx)| ((*id).to_owned(), tx.clone()))
            .collect::<Vec<(String, mpsc::Sender<Message>)>>();
        for (id, rx, _) in node_inputs {
            let txs = node_txs
                .iter()
                .filter(|(other_id, _)| id != *other_id)
                .map(|(other_id, tx)| ((*other_id).to_owned(), tx.clone()))
                .collect::<HashMap<String, mpsc::Sender<Message>>>();

            debug!(node = %id, peers = txs.len(), "wiring node peers");
            if txs.is_empty() {
                warn!(node = %id, "node has zero peers");
            }

            nodes.push(Node::new(id, rx, txs));
        }

        Self { nodes }
    }

    pub fn start(self) -> RunningCluster {
        debug!(node = "cluster", nodes = self.nodes.len(), "starting cluster tasks");
        RunningCluster {
            nodes: self
                .nodes
                .into_iter()
                .map(|node| {
                    let id = node.id().to_owned();
                    (id, node.run())
                })
                .collect(),
        }
    }
}

impl RunningCluster {
    pub async fn wait(self) {
        debug!(node = "cluster", tasks = self.nodes.len(), "waiting for node tasks");
        for (id, node) in self.nodes {
            if let Err(err) = node.await {
                warn!(node = %id, ?err, "node task ended with error");
            }
        }
    }
}
