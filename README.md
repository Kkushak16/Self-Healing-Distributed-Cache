# Self-Healing Distributed Cache

A distributed in-memory cache in Rust. When a node dies, hangs or is cut off, the cluster is designed to move its data to a healthy copy, bring the failed node back safely, and protect the database behind it while it heals.

**Status:** early development. The contract and protocol are written. The only code so far maps keys to slots. There is no server to run yet.

![Planned architecture](docs/diagrams/architecture.svg)

## Documents

- [Contract](docs/contract.md): which failures the cache is designed to survive, what it promises and what it does not
- [Protocol](docs/protocol.md): client commands, leases, failover, replication and repair

## Develop

You need Linux or WSL2, a C compiler and [rustup](https://rustup.rs). The Rust version is pinned in `rust-toolchain.toml`.

```bash
cargo test --workspace
cargo clippy --workspace --all-targets -- -D warnings
cargo fmt --all --check
```

`crates/core` holds the protocol logic. It never reads the clock, random numbers or the network itself, so that a failing simulation can be replayed from its seed. `crates/core/clippy.toml` enforces most of this.
