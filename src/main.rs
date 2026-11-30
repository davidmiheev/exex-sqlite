use std::path::PathBuf;

use exex_sqlite::sqlite_exex;
use reth_ethereum::node::{EthereumNode, builder::NodeHandleFor};

const DEFAULT_DATABASE_PATH: &str = "exex.sqlite";

fn main() -> eyre::Result<()> {
    reth_ethereum::cli::Cli::parse_args().run(async move |builder, _| {
        let database_path = std::env::var_os("EXEX_SQLITE_PATH")
            .map(PathBuf::from)
            .unwrap_or_else(|| PathBuf::from(DEFAULT_DATABASE_PATH));

        let handle: NodeHandleFor<EthereumNode> = builder
            .node(EthereumNode::default())
            .install_exex("sqlite", async move |ctx| {
                Ok(sqlite_exex(ctx, database_path))
            })
            .launch()
            .await?;

        handle.wait_for_node_exit().await
    })
}
