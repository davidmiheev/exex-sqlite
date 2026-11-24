# exex-sqlite

A reth Execution Extension that streams committed block changes into SQLite.

Part of a set of small Rust projects for learning how web3 works from the inside. This one is "Run reth, write an ExEx".

| | |
|---|---|
| Area | Execution |
| Effort | 2 to 3 weekends |
| Route | Shortest route (core mechanisms) |
| Status | Not started |

## What you build

Sync a testnet node (reth plus Lighthouse). Then write an Execution Extension that streams each committed block's state changes into SQLite or Parquet and handles reorgs.

## What you learn

The Engine API handshake between consensus and execution clients, staged sync, database tables, and what a reorg looks like from inside.

## Crates

[reth (as a library)](https://github.com/paradigmxyz/reth), [alloy](https://github.com/alloy-rs/alloy), [rusqlite](https://github.com/rusqlite/rusqlite).

## Read alongside

The reth book and the ExEx examples in the repository.

## Done when

The extension records every committed block's changes and rolls them back when a block is reverted.

## Notes

- Run against a testnet only.
- Log every reorg you see. They are the best material for understanding the node.

## Plan

See [PLAN.md](PLAN.md) for the milestones.
