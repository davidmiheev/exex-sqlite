use std::{
    collections::{BTreeMap, BTreeSet},
    path::PathBuf,
};

use alloy_consensus::BlockHeader;
use alloy_eips::BlockNumHash;
use alloy_primitives::{Address, B256, U256};
use futures::TryStreamExt;
use reth_ethereum::{
    EthPrimitives,
    chainspec::EthChainSpec,
    exex::{
        BackfillJobFactory, ExExContext, ExExEvent, ExExHead, ExExNotification,
        ExExNotificationsStream,
    },
    node::api::{FullNodeComponents, NodeTypes},
};
use reth_execution_types::Chain;
use reth_stages_types::{ExecutionStageThresholds, StageId};
use reth_storage_api::{StageCheckpointReader, StorageChangeSetReader};
use tracing::info;

use crate::{
    AccountChangeRow, BlockRow, BlockRows, RevertedBlockRef, SqliteStore, StorageChangeRow,
    TransactionRow,
};

/// Runs the SQLite execution extension.
pub async fn sqlite_exex<Node: FullNodeComponents<Types: NodeTypes<Primitives = EthPrimitives>>>(
    mut ctx: ExExContext<Node>,
    database_path: PathBuf,
) -> eyre::Result<()> {
    let mut store = SqliteStore::open(&database_path)?;
    info!(path = %database_path.display(), "sqlite ExEx started");

    let mut head = if let Some((number, hash)) = store.processed_tip()? {
        let hash = hash.parse::<B256>()?;
        info!(number, hash = %hash, "resuming from sqlite tip");
        ExExHead::new(BlockNumHash::new(number, hash))
    } else {
        let hash = ctx.config.chain.genesis_hash();
        info!(hash = %hash, "starting from genesis");
        ExExHead::new(BlockNumHash::new(0, hash))
    };
    let execution_tip = ctx
        .provider()
        .get_stage_checkpoint(StageId::Execution)?
        .map(|checkpoint| checkpoint.block_number)
        .unwrap_or(0);
    if head.block.number < execution_tip {
        let thresholds = ExecutionStageThresholds {
            max_blocks: Some(1),
            ..Default::default()
        };
        let backfill = BackfillJobFactory::new(ctx.evm_config().clone(), ctx.provider().clone())
            .with_thresholds(thresholds)
            .backfill(head.block.number + 1..=execution_tip);

        for chain in backfill {
            let chain = chain?;
            info!(chain = ?chain.range(), blocks = chain.len(), "backfilling to execution checkpoint");
            head = ExExHead::new(chain.tip().num_hash());
            let rows = extract_node_chain(&ctx, &chain)?;
            store.write_chain(&rows)?;
        }
    }

    ctx.send_finished_height(head.block)?;
    if head.block.number < ctx.head.number {
        ctx.catch_up_notifications_with_head(head)?;
        ctx.notifications
            .set_backfill_thresholds(ExecutionStageThresholds {
                max_blocks: Some(1),
                ..Default::default()
            });
    } else {
        ctx.set_notifications_without_head();
    }

    while let Some(notification) = ctx.notifications.try_next().await? {
        match &notification {
            ExExNotification::ChainCommitted { new } => {
                info!(chain = ?new.range(), blocks = new.len(), "received committed chain");
                let rows = extract_node_chain(&ctx, new.as_ref())?;
                store.write_chain(&rows)?;
            }
            ExExNotification::ChainReorged { old, new } => {
                info!(from_chain = ?old.range(), to_chain = ?new.range(), "received reorg");
                let reverted = reverted_refs(old.as_ref());
                let rows = extract_node_chain(&ctx, new.as_ref())?;
                store.replace_chain(&reverted, &rows)?;
            }
            ExExNotification::ChainReverted { old } => {
                info!(reverted_chain = ?old.range(), "received revert");
                store.revert_chain(&reverted_refs(old.as_ref()))?;
                let first = old.first();
                ctx.send_finished_height(BlockNumHash::new(
                    first.number().saturating_sub(1),
                    first.parent_hash(),
                ))?;
            }
        }

        if let Some(committed_chain) = notification.committed_chain() {
            ctx.events
                .send(ExExEvent::FinishedHeight(committed_chain.tip().num_hash()))?;
        }
    }

    Ok(())
}

fn extract_node_chain<Node: FullNodeComponents<Types: NodeTypes<Primitives = EthPrimitives>>>(
    ctx: &ExExContext<Node>,
    chain: &Chain<EthPrimitives>,
) -> eyre::Result<Vec<BlockRows>> {
    let mut changesets = BTreeMap::new();
    for block in chain.blocks_iter() {
        let number = block.number();
        if wiped_addresses(chain, number).is_empty() {
            continue;
        }
        let changes = ctx
            .provider()
            .storage_changeset(number)?
            .into_iter()
            .map(|(block_address, entry)| {
                (
                    block_address.address(),
                    U256::from_be_bytes(entry.key.0),
                    entry.value,
                )
            })
            .collect::<Vec<_>>();
        changesets.insert(number, changes);
    }
    extract_chain_with_storage(chain, &changesets)
}

/// Extracts SQLite rows for every block in a committed chain.
pub fn extract_chain(chain: &Chain<EthPrimitives>) -> eyre::Result<Vec<BlockRows>> {
    extract_chain_with_storage(chain, &BTreeMap::new())
}

fn extract_chain_with_storage(
    chain: &Chain<EthPrimitives>,
    storage_changesets: &BTreeMap<u64, Vec<(Address, U256, U256)>>,
) -> eyre::Result<Vec<BlockRows>> {
    let first_block = chain.first().number();
    let mut rows = Vec::with_capacity(chain.len());

    for (block, receipts) in chain.blocks_and_receipts() {
        let number = block.number();
        let hash = block.hash().to_string();
        let mut transactions = Vec::new();

        for (tx_index, ((sender, tx), receipt)) in block
            .transactions_with_sender()
            .zip(receipts.iter())
            .enumerate()
        {
            transactions.push(TransactionRow {
                block_number: number,
                block_hash: hash.clone(),
                tx_index: tx_index as u64,
                tx_hash: tx.tx_hash().to_string(),
                sender: sender.to_string(),
                json: serde_json::to_string(tx)?,
                receipt_json: Some(serde_json::to_string(receipt)?),
            });
        }

        let (account_changes, storage_changes) = extract_state_rows(
            chain,
            number,
            first_block,
            &hash,
            storage_changesets.get(&number).map(Vec::as_slice),
        )?;

        rows.push(BlockRows {
            block: BlockRow {
                number,
                hash,
                parent_hash: block.parent_hash().to_string(),
                timestamp: block.timestamp(),
                json: serde_json::to_string(block.header())?,
            },
            transactions,
            account_changes,
            storage_changes,
        });
    }

    Ok(rows)
}

fn reverted_refs(chain: &Chain<EthPrimitives>) -> Vec<RevertedBlockRef> {
    chain
        .blocks_iter()
        .map(|block| RevertedBlockRef {
            number: block.number(),
            hash: block.hash().to_string(),
        })
        .collect()
}

fn wiped_addresses(chain: &Chain<EthPrimitives>, block_number: u64) -> BTreeSet<Address> {
    let first_block = chain.first().number();
    let index = (block_number - first_block) as usize;
    chain
        .execution_outcome()
        .bundle
        .reverts
        .get(index)
        .into_iter()
        .flatten()
        .filter(|(_, revert)| revert.wipe_storage)
        .map(|(address, _)| *address)
        .collect()
}

fn extract_state_rows(
    chain: &Chain<EthPrimitives>,
    block_number: u64,
    first_block: u64,
    block_hash: &str,
    persisted_storage: Option<&[(Address, U256, U256)]>,
) -> eyre::Result<(Vec<AccountChangeRow>, Vec<StorageChangeRow>)> {
    let wiped = wiped_addresses(chain, block_number);
    if !wiped.is_empty() && persisted_storage.is_none() {
        return Err(eyre::eyre!(
            "missing persisted storage changeset for wiped block {block_number}"
        ));
    }
    let persisted_storage = persisted_storage.unwrap_or(&[]);
    let current = chain
        .execution_outcome_at_block(block_number)
        .ok_or_else(|| eyre::eyre!("missing execution outcome for block {block_number}"))?;
    let previous = if block_number == first_block {
        None
    } else {
        Some(
            chain
                .execution_outcome_at_block(block_number - 1)
                .ok_or_else(|| {
                    eyre::eyre!("missing execution outcome for block {}", block_number - 1)
                })?,
        )
    };

    let mut addresses = BTreeSet::new();
    addresses.extend(current.bundle.state.keys().copied());
    if let Some(previous) = &previous {
        addresses.extend(previous.bundle.state.keys().copied());
    }

    let mut account_changes = Vec::new();
    let mut storage_changes = Vec::new();

    for address in addresses {
        let current_account = current.bundle.state.get(&address);
        let previous_account = previous
            .as_ref()
            .and_then(|outcome| outcome.bundle.state.get(&address));

        let old_info = if let Some(previous_account) = previous_account {
            previous_account.info.as_ref()
        } else {
            current_account.and_then(|account| account.original_info.as_ref())
        };
        let new_info = if let Some(current_account) = current_account {
            current_account.info.as_ref()
        } else {
            previous_account.and_then(|account| account.original_info.as_ref())
        };

        if old_info != new_info {
            account_changes.push(AccountChangeRow {
                block_number,
                block_hash: block_hash.to_string(),
                address: address.to_string(),
                old_nonce: old_info.map(|info| info.nonce),
                new_nonce: new_info.map(|info| info.nonce),
                old_balance: old_info.map(|info| info.balance.to_string()),
                new_balance: new_info.map(|info| info.balance.to_string()),
                old_code_hash: old_info.map(|info| info.code_hash.to_string()),
                new_code_hash: new_info.map(|info| info.code_hash.to_string()),
                status: current_account
                    .map(|account| format!("{:?}", account.status))
                    .unwrap_or_else(|| "Reverted".to_string()),
            });
        }

        let mut slots = BTreeSet::new();
        if let Some(current_account) = current_account {
            slots.extend(current_account.storage.keys().copied());
        }
        if let Some(previous_account) = previous_account {
            slots.extend(previous_account.storage.keys().copied());
        }
        slots.extend(
            persisted_storage
                .iter()
                .filter(|(persisted_address, _, _)| *persisted_address == address)
                .map(|(_, slot, _)| *slot),
        );

        for slot in slots {
            let current_slot = current_account.and_then(|account| account.storage.get(&slot));
            let previous_slot = previous_account.and_then(|account| account.storage.get(&slot));

            let persisted_old = persisted_storage
                .iter()
                .find(|(persisted_address, persisted_slot, _)| {
                    *persisted_address == address && *persisted_slot == slot
                })
                .map(|(_, _, value)| *value);
            let old_value = persisted_old
                .or_else(|| previous_slot.map(|slot| slot.present_value()))
                .or_else(|| current_slot.map(|slot| slot.original_value()))
                .unwrap_or_default();
            let account_destroyed = current_account
                .and_then(|account| account.info.as_ref())
                .is_none();
            let new_value = if wiped.contains(&address) && account_destroyed {
                U256::ZERO
            } else {
                current_slot
                    .map(|slot| slot.present_value())
                    .unwrap_or_default()
            };

            if old_value != new_value {
                storage_changes.push(StorageChangeRow {
                    block_number,
                    block_hash: block_hash.to_string(),
                    address: address.to_string(),
                    slot: slot.to_string(),
                    old_value: old_value.to_string(),
                    new_value: new_value.to_string(),
                });
            }
        }
    }

    Ok((account_changes, storage_changes))
}

#[cfg(test)]
mod tests {
    use super::*;
    use alloy_consensus::Header;
    use alloy_eips::eip7685::Requests;
    use reth_ethereum::{
        Block, BlockBody,
        primitives::RecoveredBlock,
        trie::bundle_state::{
            AccountInfoRevert, AccountRevert, AccountStatus, BundleAccount, BundleState, Reverts,
        },
    };
    use reth_execution_types::ExecutionOutcome;

    fn empty_block(number: u64, hash: B256, parent_hash: B256) -> RecoveredBlock<Block> {
        let header = Header {
            number,
            parent_hash,
            timestamp: number,
            ..Default::default()
        };
        RecoveredBlock::new(Block::new(header, BlockBody::default()), vec![], hash)
    }

    fn wiped_chain(address: Address) -> Chain<EthPrimitives> {
        let hash = B256::repeat_byte(0x11);
        let block = empty_block(1, hash, B256::ZERO);
        let account = BundleAccount::new(None, None, Default::default(), AccountStatus::Destroyed);
        let revert = AccountRevert {
            account: AccountInfoRevert::DoNothing,
            storage: Default::default(),
            previous_status: AccountStatus::Loaded,
            wipe_storage: true,
        };
        let bundle = BundleState {
            state: [(address, account)].into_iter().collect(),
            reverts: Reverts::new(vec![vec![(address, revert)]]),
            ..Default::default()
        };
        let outcome = ExecutionOutcome::new(bundle, vec![vec![]], 1, vec![Requests::default()]);
        Chain::new([block], outcome, Default::default())
    }

    #[test]
    fn extraction_records_enumerated_wiped_storage() {
        let address = Address::repeat_byte(0x22);
        let slot = U256::from(42);
        let chain = wiped_chain(address);
        let changesets = BTreeMap::from([(1, vec![(address, slot, U256::from(7))])]);

        let rows = extract_chain_with_storage(&chain, &changesets).unwrap();

        assert_eq!(rows.len(), 1);
        assert_eq!(rows[0].storage_changes.len(), 1);
        let change = &rows[0].storage_changes[0];
        assert_eq!(change.address, address.to_string());
        assert_eq!(change.slot, slot.to_string());
        assert_eq!(change.old_value, "7");
        assert_eq!(change.new_value, "0");

        let mut store = SqliteStore::open_in_memory().unwrap();
        store.write_chain(&rows).unwrap();
        assert_eq!(store.processed_height().unwrap(), Some(1));
    }

    #[test]
    fn extraction_rejects_wipe_without_persisted_changeset() {
        let chain = wiped_chain(Address::repeat_byte(0x22));

        let error = extract_chain(&chain).unwrap_err();

        assert!(
            error
                .to_string()
                .contains("missing persisted storage changeset")
        );
    }
}
