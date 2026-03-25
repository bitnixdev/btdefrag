mod api;
mod db;
mod dht;
mod discovery;
mod protocol;
mod storage;
mod swarm;
mod torrent;
mod tracker;

use std::sync::Arc;

use anyhow::{Context, Result};
use clap::Parser;
use log::info;
use tokio::sync::RwLock;
use tonic::transport::Server;

use btdefrag_proto::btdefrag::bt_defrag_server::BtDefragServer;

use crate::api::{BtDefragService, ServerState};
use crate::db::bitmagnet::BitmagnetDb;
use crate::db::own::OwnDb;
use crate::storage::file_store::FileStore;

#[derive(Parser, Debug)]
#[command(name = "btdefrag-server")]
#[command(about = "Multi-source BitTorrent server daemon")]
struct Args {
    /// gRPC listen address
    #[arg(long, default_value = "[::1]:50051", env = "BTDEFRAG_LISTEN")]
    listen: String,

    /// btdefrag PostgreSQL connection string (own database)
    #[arg(long, env = "BTDEFRAG_DB")]
    db: Option<String>,

    /// Bitmagnet PostgreSQL connection string (read-only)
    #[arg(long, env = "BITMAGNET_DB")]
    bitmagnet_db: Option<String>,
}

#[tokio::main]
async fn main() -> Result<()> {
    env_logger::init();
    let args = Args::parse();

    // Connect to own database if configured
    let (own_db, file_store) = if let Some(ref db_url) = args.db {
        let db = OwnDb::connect(db_url)
            .await
            .context("failed to connect to btdefrag database")?;
        let fs = FileStore::new(db.clone());
        (Some(db), Some(fs))
    } else {
        info!("no btdefrag database configured (set BTDEFRAG_DB to enable)");
        (None, None)
    };

    // Connect to bitmagnet if configured
    let bitmagnet = if let Some(ref db_url) = args.bitmagnet_db {
        Some(
            BitmagnetDb::connect(db_url)
                .await
                .context("failed to connect to bitmagnet database")?,
        )
    } else {
        info!("no bitmagnet database configured (set BITMAGNET_DB to enable)");
        None
    };

    let state = Arc::new(RwLock::new(ServerState {
        bitmagnet,
        own_db,
        file_store,
    }));

    let service = BtDefragService {
        state: state.clone(),
    };

    let addr = args
        .listen
        .parse()
        .context("invalid listen address")?;

    info!("btdefrag-server listening on {}", addr);

    Server::builder()
        .add_service(BtDefragServer::new(service))
        .serve(addr)
        .await
        .context("gRPC server failed")?;

    Ok(())
}
