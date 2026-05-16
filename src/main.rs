use crate::cluster::{Cluster, ClusterConfig};
use clap::Parser;
use tracing::info;
use tracing_subscriber::{EnvFilter, fmt};

mod cluster;
mod node;

#[derive(Parser, Debug)]
#[command(name = "raft", about = "Run the Raft simulation")]
struct Cli {
    #[arg(short, long, default_value_t = 4)]
    nodes: usize,
}

#[tokio::main]
async fn main() {
    let cli = Cli::parse();
    let nodes = cli.nodes.max(1);

    fmt()
        .without_time()
        .with_env_filter(
            EnvFilter::try_from_default_env().unwrap_or_else(|_| EnvFilter::new("raft=debug")),
        )
        .init();

    let cluster_config = ClusterConfig {
        node_ids: (1..=nodes).map(|id| id.to_string()).collect(),
    };

    info!(node = "system", nodes = ?cluster_config.node_ids, "starting cluster");

    let cluster = Cluster::new(cluster_config);
    let running_cluster = cluster.start();
    running_cluster.wait().await;
}
