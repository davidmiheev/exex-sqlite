# Plan: Run reth, write an ExEx

Area: Execution. Effort: 2 to 3 weekends (a weekend is about 12 to 16 hours). On the shortest route.

## Goal

Sync a testnet node (reth plus Lighthouse). Then write an Execution Extension that streams each committed block's state changes into SQLite or Parquet and handles reorgs.

## Milestones

- [ ] Sync a testnet with reth plus Lighthouse, connected over the Engine API with a shared JWT secret.
- [ ] Write a minimal ExEx that logs each notification it receives.
- [ ] Design the SQLite schema: blocks, transactions and state changes, keyed by block number and hash.
- [ ] Write each committed chain to SQLite in one database transaction per block.
- [ ] Handle reorgs: delete or revert rows for reverted blocks, then write the new chain.
- [ ] Report processed height back to reth.
- [ ] Optional: add a Parquet output next to SQLite.

## Done when

The extension records every committed block's changes and rolls them back when a block is reverted.

## Crates

- [reth (as a library)](https://github.com/paradigmxyz/reth)
- [alloy](https://github.com/alloy-rs/alloy)
- [rusqlite](https://github.com/rusqlite/rusqlite)

## Read alongside

The reth book and the ExEx examples in the repository.

## Notes

- Run against a testnet only.
- Log every reorg you see. They are the best material for understanding the node.

## Log

Write down what surprised you, what broke and what you would change.
