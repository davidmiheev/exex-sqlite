use rusqlite::{Connection, OptionalExtension, params};
use thiserror::Error;

/// A complete set of rows derived from one committed block.
#[derive(Debug, Clone, Default)]
pub struct BlockRows {
    pub block: BlockRow,
    pub transactions: Vec<TransactionRow>,
    pub account_changes: Vec<AccountChangeRow>,
    pub storage_changes: Vec<StorageChangeRow>,
}

/// One canonical block header.
#[derive(Debug, Clone, Default)]
pub struct BlockRow {
    pub number: u64,
    pub hash: String,
    pub parent_hash: String,
    pub timestamp: u64,
    pub json: String,
}

/// One transaction and its execution receipt.
#[derive(Debug, Clone)]
pub struct TransactionRow {
    pub block_number: u64,
    pub block_hash: String,
    pub tx_index: u64,
    pub tx_hash: String,
    pub sender: String,
    pub json: String,
    pub receipt_json: Option<String>,
}

/// An account state transition attributed to a block.
#[derive(Debug, Clone)]
pub struct AccountChangeRow {
    pub block_number: u64,
    pub block_hash: String,
    pub address: String,
    pub old_nonce: Option<u64>,
    pub new_nonce: Option<u64>,
    pub old_balance: Option<String>,
    pub new_balance: Option<String>,
    pub old_code_hash: Option<String>,
    pub new_code_hash: Option<String>,
    pub status: String,
}

/// A storage slot transition attributed to a block.
#[derive(Debug, Clone)]
pub struct StorageChangeRow {
    pub block_number: u64,
    pub block_hash: String,
    pub address: String,
    pub slot: String,
    pub old_value: String,
    pub new_value: String,
}

/// A block removed from the canonical chain.
#[derive(Debug, Clone)]
pub struct RevertedBlockRef {
    pub number: u64,
    pub hash: String,
}

/// Errors returned by the SQLite store.
#[derive(Debug, Error)]
pub enum StoreError {
    #[error(transparent)]
    Sqlite(#[from] rusqlite::Error),

    #[error("invalid metadata value for {key}: {value}")]
    InvalidMeta { key: &'static str, value: String },
}

/// SQLite-backed canonical chain store.
pub struct SqliteStore {
    connection: Connection,
}

impl SqliteStore {
    /// Opens or creates a SQLite database and initializes the schema.
    pub fn open(path: impl AsRef<std::path::Path>) -> Result<Self, StoreError> {
        let connection = Connection::open(path)?;
        connection.pragma_update(None, "journal_mode", "WAL")?;
        connection.pragma_update(None, "foreign_keys", "ON")?;
        connection.execute_batch(SCHEMA)?;
        Ok(Self { connection })
    }

    /// Opens an in-memory store. Intended for tests.
    pub fn open_in_memory() -> Result<Self, StoreError> {
        let connection = Connection::open_in_memory()?;
        connection.pragma_update(None, "foreign_keys", "ON")?;
        connection.execute_batch(SCHEMA)?;
        Ok(Self { connection })
    }

    /// Writes each block in its own database transaction.
    pub fn write_chain(&mut self, blocks: &[BlockRows]) -> Result<(), StoreError> {
        for block in blocks {
            self.write_block(block)?;
        }
        Ok(())
    }

    /// Writes one block atomically.
    pub fn write_block(&mut self, rows: &BlockRows) -> Result<(), StoreError> {
        let tx = self.connection.transaction()?;
        insert_block(&tx, rows)?;
        tx.commit()?;
        Ok(())
    }

    /// Removes exact reverted blocks and writes the replacement chain atomically.
    pub fn replace_chain(
        &mut self,
        reverted: &[RevertedBlockRef],
        blocks: &[BlockRows],
    ) -> Result<(), StoreError> {
        let tx = self.connection.transaction()?;
        delete_reverted(&tx, reverted)?;
        for rows in blocks {
            insert_block(&tx, rows)?;
        }
        tx.commit()?;
        Ok(())
    }

    /// Removes exact reverted blocks atomically.
    pub fn revert_chain(&mut self, reverted: &[RevertedBlockRef]) -> Result<(), StoreError> {
        let tx = self.connection.transaction()?;
        delete_reverted(&tx, reverted)?;
        update_meta_to_tip(&tx)?;
        tx.commit()?;
        Ok(())
    }

    /// Returns the highest processed block number recorded in the database.
    pub fn processed_height(&self) -> Result<Option<u64>, StoreError> {
        Ok(self.processed_tip()?.map(|(number, _)| number))
    }

    /// Returns the highest processed block number and hash recorded in the database.
    pub fn processed_tip(&self) -> Result<Option<(u64, String)>, StoreError> {
        let number = self.meta_value("last_processed_number")?;
        let hash = self.meta_value("last_processed_hash")?;
        match (number, hash) {
            (Some(number), Some(hash)) => {
                let number = number.parse::<u64>().map_err(|_| StoreError::InvalidMeta {
                    key: "last_processed_number",
                    value: number,
                })?;
                Ok(Some((number, hash)))
            }
            (None, None) => Ok(None),
            (number, hash) => Err(StoreError::InvalidMeta {
                key: "last_processed_tip",
                value: format!("number={number:?}, hash={hash:?}"),
            }),
        }
    }

    fn meta_value(&self, key: &str) -> Result<Option<String>, StoreError> {
        self.connection
            .query_row("SELECT value FROM meta WHERE key = ?1", [key], |row| {
                row.get(0)
            })
            .optional()
            .map_err(Into::into)
    }
}

const SCHEMA: &str = r#"
CREATE TABLE IF NOT EXISTS meta (
    key TEXT PRIMARY KEY,
    value TEXT NOT NULL
);

CREATE TABLE IF NOT EXISTS blocks (
    number INTEGER PRIMARY KEY,
    hash TEXT NOT NULL UNIQUE,
    parent_hash TEXT NOT NULL,
    timestamp INTEGER NOT NULL,
    json TEXT NOT NULL
);

CREATE TABLE IF NOT EXISTS transactions (
    block_number INTEGER NOT NULL,
    block_hash TEXT NOT NULL,
    tx_index INTEGER NOT NULL,
    tx_hash TEXT NOT NULL,
    sender TEXT NOT NULL,
    json TEXT NOT NULL,
    receipt_json TEXT,
    PRIMARY KEY (block_number, tx_index)
);

CREATE TABLE IF NOT EXISTS account_changes (
    block_number INTEGER NOT NULL,
    block_hash TEXT NOT NULL,
    address TEXT NOT NULL,
    old_nonce INTEGER,
    new_nonce INTEGER,
    old_balance TEXT,
    new_balance TEXT,
    old_code_hash TEXT,
    new_code_hash TEXT,
    status TEXT NOT NULL,
    PRIMARY KEY (block_number, address)
);

CREATE TABLE IF NOT EXISTS storage_changes (
    block_number INTEGER NOT NULL,
    block_hash TEXT NOT NULL,
    address TEXT NOT NULL,
    slot TEXT NOT NULL,
    old_value TEXT NOT NULL,
    new_value TEXT NOT NULL,
    PRIMARY KEY (block_number, address, slot)
);

CREATE INDEX IF NOT EXISTS transactions_hash_idx ON transactions(tx_hash);
CREATE INDEX IF NOT EXISTS transactions_sender_idx ON transactions(sender);
CREATE INDEX IF NOT EXISTS account_changes_address_idx ON account_changes(address);
CREATE INDEX IF NOT EXISTS storage_changes_address_slot_idx ON storage_changes(address, slot);
"#;

fn insert_block(tx: &rusqlite::Transaction<'_>, rows: &BlockRows) -> Result<(), rusqlite::Error> {
    tx.execute(
        "INSERT OR REPLACE INTO blocks (number, hash, parent_hash, timestamp, json)
         VALUES (?1, ?2, ?3, ?4, ?5)",
        params![
            rows.block.number,
            rows.block.hash,
            rows.block.parent_hash,
            rows.block.timestamp,
            rows.block.json
        ],
    )?;

    for transaction in &rows.transactions {
        tx.execute(
            "INSERT OR REPLACE INTO transactions
             (block_number, block_hash, tx_index, tx_hash, sender, json, receipt_json)
             VALUES (?1, ?2, ?3, ?4, ?5, ?6, ?7)",
            params![
                transaction.block_number,
                transaction.block_hash,
                transaction.tx_index,
                transaction.tx_hash,
                transaction.sender,
                transaction.json,
                transaction.receipt_json
            ],
        )?;
    }

    for account in &rows.account_changes {
        tx.execute(
            "INSERT OR REPLACE INTO account_changes
             (block_number, block_hash, address, old_nonce, new_nonce, old_balance, new_balance,
              old_code_hash, new_code_hash, status)
             VALUES (?1, ?2, ?3, ?4, ?5, ?6, ?7, ?8, ?9, ?10)",
            params![
                account.block_number,
                account.block_hash,
                account.address,
                account.old_nonce,
                account.new_nonce,
                account.old_balance,
                account.new_balance,
                account.old_code_hash,
                account.new_code_hash,
                account.status
            ],
        )?;
    }

    for storage in &rows.storage_changes {
        tx.execute(
            "INSERT OR REPLACE INTO storage_changes
             (block_number, block_hash, address, slot, old_value, new_value)
             VALUES (?1, ?2, ?3, ?4, ?5, ?6)",
            params![
                storage.block_number,
                storage.block_hash,
                storage.address,
                storage.slot,
                storage.old_value,
                storage.new_value
            ],
        )?;
    }

    tx.execute(
        "INSERT OR REPLACE INTO meta (key, value) VALUES
         ('last_processed_number', ?1), ('last_processed_hash', ?2)",
        params![rows.block.number.to_string(), rows.block.hash],
    )?;

    Ok(())
}

fn update_meta_to_tip(tx: &rusqlite::Transaction<'_>) -> Result<(), rusqlite::Error> {
    let tip = tx
        .query_row(
            "SELECT number, hash FROM blocks ORDER BY number DESC LIMIT 1",
            [],
            |row| Ok((row.get::<_, u64>(0)?, row.get::<_, String>(1)?)),
        )
        .optional()?;

    if let Some((number, hash)) = tip {
        tx.execute(
            "INSERT OR REPLACE INTO meta (key, value) VALUES
             ('last_processed_number', ?1), ('last_processed_hash', ?2)",
            params![number.to_string(), hash],
        )?;
    } else {
        tx.execute(
            "DELETE FROM meta WHERE key IN ('last_processed_number', 'last_processed_hash')",
            [],
        )?;
    }

    Ok(())
}

fn delete_reverted(
    tx: &rusqlite::Transaction<'_>,
    reverted: &[RevertedBlockRef],
) -> Result<(), rusqlite::Error> {
    for block in reverted {
        for table in ["transactions", "account_changes", "storage_changes"] {
            tx.execute(
                &format!("DELETE FROM {table} WHERE block_number = ?1 AND block_hash = ?2"),
                params![block.number, block.hash],
            )?;
        }
        tx.execute(
            "DELETE FROM blocks WHERE number = ?1 AND hash = ?2",
            params![block.number, block.hash],
        )?;
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;

    fn block(number: u64, hash: &str) -> BlockRows {
        BlockRows {
            block: BlockRow {
                number,
                hash: hash.to_string(),
                parent_hash: "0xparent".to_string(),
                timestamp: 1_700_000_000 + number,
                json: "{}".to_string(),
            },
            transactions: vec![TransactionRow {
                block_number: number,
                block_hash: hash.to_string(),
                tx_index: 0,
                tx_hash: format!("0xtx{number}"),
                sender: "0x0000000000000000000000000000000000000002".to_string(),
                json: "{}".to_string(),
                receipt_json: Some("{}".to_string()),
            }],
            account_changes: vec![AccountChangeRow {
                block_number: number,
                block_hash: hash.to_string(),
                address: "0x0000000000000000000000000000000000000001".to_string(),
                old_nonce: Some(0),
                new_nonce: Some(1),
                old_balance: Some("0".to_string()),
                new_balance: Some("1".to_string()),
                old_code_hash: None,
                new_code_hash: None,
                status: "Changed".to_string(),
            }],
            storage_changes: vec![StorageChangeRow {
                block_number: number,
                block_hash: hash.to_string(),
                address: "0x0000000000000000000000000000000000000001".to_string(),
                slot: "0".to_string(),
                old_value: "0".to_string(),
                new_value: "1".to_string(),
            }],
        }
    }

    #[test]
    fn writes_and_reverts_blocks() {
        let mut store = SqliteStore::open_in_memory().unwrap();
        store
            .write_chain(&[block(1, "0xa"), block(2, "0xb")])
            .unwrap();
        assert_eq!(store.processed_height().unwrap(), Some(2));

        store
            .replace_chain(
                &[RevertedBlockRef {
                    number: 2,
                    hash: "0xb".to_string(),
                }],
                &[block(2, "0xc")],
            )
            .unwrap();

        let count: u64 = store
            .connection
            .query_row("SELECT COUNT(*) FROM blocks", [], |row| row.get(0))
            .unwrap();
        assert_eq!(count, 2);
        assert_eq!(store.processed_height().unwrap(), Some(2));
    }

    #[test]
    fn revert_updates_processed_height() {
        let mut store = SqliteStore::open_in_memory().unwrap();
        store
            .write_chain(&[block(1, "0xa"), block(2, "0xb")])
            .unwrap();
        store
            .revert_chain(&[RevertedBlockRef {
                number: 2,
                hash: "0xb".to_string(),
            }])
            .unwrap();
        assert_eq!(store.processed_height().unwrap(), Some(1));

        store
            .revert_chain(&[RevertedBlockRef {
                number: 1,
                hash: "0xa".to_string(),
            }])
            .unwrap();
        assert_eq!(store.processed_height().unwrap(), None);
    }

    #[test]
    fn exact_reverted_hash_is_required() {
        let mut store = SqliteStore::open_in_memory().unwrap();
        store.write_block(&block(1, "0xa")).unwrap();
        store
            .revert_chain(&[RevertedBlockRef {
                number: 1,
                hash: "0xwrong".to_string(),
            }])
            .unwrap();

        let count: u64 = store
            .connection
            .query_row("SELECT COUNT(*) FROM blocks", [], |row| row.get(0))
            .unwrap();
        assert_eq!(count, 1);
    }
}
