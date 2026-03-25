mod api;
mod db;
mod dht;
mod discovery;
mod protocol;
mod storage;
mod swarm;
mod torrent;
mod tracker;

use std::collections::HashMap;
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
use crate::swarm::command_processor::CommandProcessor;
use crate::swarm::commands::Command;
use crate::swarm::coordinator::SeedingCoordinator;
use crate::swarm::download_coordinator::DownloadCoordinator;
use crate::swarm::listener::{PeerListener, SwarmRoutes};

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

    /// BitTorrent peer listen address
    #[arg(long, default_value = "[::]:6881", env = "BTDEFRAG_BT_LISTEN")]
    bt_listen: String,
}

/// Generate a BEP 20 Azureus-style peer_id: `-BD0010-` + 12 random alphanumeric.
fn generate_peer_id() -> [u8; 20] {
    use rand::Rng;
    let mut peer_id = [0u8; 20];
    peer_id[..8].copy_from_slice(b"-BD0010-");
    let charset = b"0123456789ABCDEFGHIJKLMNOPQRSTUVWXYZabcdefghijklmnopqrstuvwxyz";
    let mut rng = rand::rng();
    for byte in &mut peer_id[8..] {
        *byte = charset[rng.random_range(0..charset.len())];
    }
    peer_id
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

    // Set up command channel and processor if database is available
    let peer_id = generate_peer_id();
    let routes: SwarmRoutes = Arc::new(tokio::sync::RwLock::new(HashMap::new()));

    let command_tx = if let Some(ref db) = own_db {
        let bt_addr: std::net::SocketAddr = args
            .bt_listen
            .parse()
            .context("invalid bt-listen address")?;

        let coordinator =
            SeedingCoordinator::new(db.clone(), routes.clone(), peer_id, bt_addr.port());

        // Start the BT peer listener
        let cancel = tokio_util::sync::CancellationToken::new();
        let listener = PeerListener::new(bt_addr, peer_id, routes.clone(), cancel.clone());
        tokio::spawn(async move {
            if let Err(e) = listener.run().await {
                log::error!("BT listener error: {e}");
            }
        });

        // Create command channel (buffer 64 for natural backpressure)
        let (tx, rx) = tokio::sync::mpsc::channel::<Command>(64);

        // Spawn the command processor actor — it resumes seeding on startup
        let processor = CommandProcessor::new(coordinator, rx);
        tokio::spawn(async move {
            processor.run().await;
        });

        Some(tx)
    } else {
        None
    };

    // Set up download coordinator if database is available
    let download_coordinator = if let Some(ref db) = own_db {
        let bt_addr: std::net::SocketAddr = args
            .bt_listen
            .parse()
            .context("invalid bt-listen address")?;

        let tracker_client = Arc::new(crate::tracker::http::TrackerClient::new());
        let dl_coord = DownloadCoordinator::new(
            db.clone(),
            tracker_client,
            routes.clone(),
            peer_id,
            bt_addr.port(),
        );
        Some(Arc::new(tokio::sync::Mutex::new(dl_coord)))
    } else {
        None
    };

    let state = Arc::new(RwLock::new(ServerState {
        bitmagnet,
        own_db,
        file_store,
        command_tx,
        download_coordinator,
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
