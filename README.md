# Raft Leader Election Demo

This project demonstrates Raft leader election with a small in-memory cluster using tokio and channels to communicate.

## How Leader Election Works

Each node starts as a follower. If a follower does not hear from a leader before
its election timeout expires, it becomes a candidate.

A candidate:

- increments its term
- votes for itself
- asks the other nodes for votes

If the candidate receives votes from a majority of the cluster, it becomes the
leader. The leader then sends heartbeats so the other nodes stay followers.

If the leader fails, followers stop receiving heartbeats. After their election
timeouts expire, a new election starts and another node can become leader.

## Run It

```sh
cargo run
```

Run with more nodes:

```sh
cargo run -- --nodes 100
```

Use `info` logs for a cleaner view of elections:

```sh
RUST_LOG=raft=info cargo run -- --nodes 100
```

Example:

```text
INFO node{id="85"}: raft::node: became leader term=1 votes=51
INFO node{id="85"}: raft::node: leader failed term=1
INFO node{id="17"}: raft::node: became leader term=2 votes=51
```

With 100 nodes, a majority is 51 votes.
