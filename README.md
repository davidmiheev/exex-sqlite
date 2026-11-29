# exex-sqlite

A reth Execution Extension that streams committed block changes into SQLite.

Part of a set of small Rust projects for learning how web3 works from the inside. This one is "Run reth, write an ExEx".

| | |
|---|---|
| Area | Execution |
| Effort | 2 to 3 weekends |
| Route | Shortest route (core mechanisms) |
| Status | In progress |

## What you build

Sync a testnet node (reth plus Lighthouse). Then write an Execution Extension that streams each committed block's state changes into SQLite or Parquet and handles reorgs.


## Current implementation

The binary installs a `sqlite` execution extension into reth. It logs every commit, revert, and reorg notification; writes block headers, transactions, receipts, account changes, and storage changes to SQLite; removes exact reverted block hashes before writing replacement blocks; and reports each committed tip back to reth with `FinishedHeight` so pruning can advance. On restart, the extension resumes from the SQLite tip and uses reth backfill notifications to catch up.

Tables:

- `meta`: last processed block number and hash.
- `blocks`: canonical headers keyed by number, with hash, parent hash, timestamp, and the full header JSON.
- `transactions`: transactions keyed by `(block_number, tx_index)`, with transaction hash, recovered sender, plus transaction and receipt JSON.
- `account_changes`: nonce, balance, code hash, and account status keyed by `(block_number, address)`.
- `storage_changes`: old and new slot values keyed by `(block_number, address, slot)`.

The SQLite path defaults to `exex.sqlite`; override it with `EXEX_SQLITE_PATH`.

## Run against a testnet

Generate a shared Engine API secret, start this reth binary, then connect Lighthouse to its authenticated Engine API endpoint:

```sh
mkdir -p .testnet
openssl rand -hex 32 > .testnet/jwtsecret
chmod 600 .testnet/jwtsecret

EXEX_SQLITE_PATH=.testnet/exex.sqlite cargo run --release -- node \
  --chain sepolia \
  --datadir .testnet/reth \
  --authrpc.addr 127.0.0.1 \
  --authrpc.port 8551 \
  --authrpc.jwtsecret .testnet/jwtsecret

lighthouse bn \
  --network sepolia \
  --datadir .testnet/lighthouse \
  --execution-endpoint http://127.0.0.1:8551 \
  --execution-jwt .testnet/jwtsecret
```

Run the SQLite-only unit tests without compiling reth:

```sh
cargo test --lib --no-default-features
```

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
