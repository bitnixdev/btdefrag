mod api;
mod db;
mod dht;
mod discovery;
mod protocol;
mod storage;
mod swarm;
mod torrent;
mod tracker;
mod web;

use std::collections::HashMap;
use std::path::PathBuf;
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

    /// Path to btdefrag SQLite database file
    #[arg(long, env = "BTDEFRAG_DB")]
    db: Option<PathBuf>,

    /// Bitmagnet PostgreSQL connection string (read-only)
    #[arg(long, env = "BITMAGNET_DB")]
    bitmagnet_db: Option<String>,

    /// BitTorrent peer listen address
    #[arg(long, default_value = "[::]:6881", env = "BTDEFRAG_BT_LISTEN")]
    bt_listen: String,

    /// Web UI listen address (empty string to disable)
    #[arg(long, default_value = "[::1]:3000", env = "BTDEFRAG_WEB_LISTEN")]
    web_listen: String,

    /// Default download directory for new file downloads
    #[arg(long, env = "BTDEFRAG_DOWNLOAD_DIR")]
    default_download_dir: Option<String>,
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

    // Resolve database path: explicit --db / BTDEFRAG_DB, or platform default
    let db_path = match args.db {
        Some(p) => p,
        None => {
            let data_dir = dirs::data_dir()
                .context("could not determine data directory")?
                .join("btdefrag");
            data_dir.join("btdefrag.db")
        }
    };
    if let Some(parent) = db_path.parent() {
        std::fs::create_dir_all(parent)
            .with_context(|| format!("failed to create database directory: {}", parent.display()))?;
    }
    info!("using database: {}", db_path.display());

    let own_db = OwnDb::connect(&db_path)
        .await
        .context("failed to connect to btdefrag database")?;
    let file_store = FileStore::new(own_db.clone());
    let (own_db, file_store) = (Some(own_db), Some(file_store));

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

    // Create broadcast channel for web UI event notifications
    let (event_tx, _) = tokio::sync::broadcast::channel::<web::events::StateEvent>(16);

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
        let processor = CommandProcessor::new(coordinator, rx, event_tx.clone());
        tokio::spawn(async move {
            processor.run().await;
        });

        Some(tx)
    } else {
        None
    };

    // Resolve download directory: CLI flag, or platform default
    let download_dir = match args.default_download_dir {
        Some(dir) => dir,
        None => {
            let data_dir = dirs::data_dir()
                .context("could not determine data directory")?
                .join("btdefrag")
                .join("downloads");
            data_dir.to_string_lossy().to_string()
        }
    };
    if let Some(db) = &own_db {
        db.set_setting("default_download_dir", &download_dir).await?;
        info!("default download directory: {}", download_dir);
    }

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
        let dl_coord = Arc::new(tokio::sync::Mutex::new(dl_coord));

        // Resume any in-progress downloads from previous session
        {
            let mut coord = dl_coord.lock().await;
            match coord.resume_downloads().await {
                Ok(0) => {}
                Ok(n) => info!("resumed {} active downloads", n),
                Err(e) => log::error!("failed to resume downloads: {e:#}"),
            }
        }

        Some(dl_coord)
    } else {
        None
    };

    // Spawn web UI if configured
    if !args.web_listen.is_empty() {
        if let Some(ref db) = own_db {
            let web_state = web::AppState {
                db: db.clone(),
                events: event_tx.clone(),
                command_tx: command_tx.clone(),
                download_coordinator: download_coordinator.clone(),
            };
            let web_app = web::routes(web_state);
            let web_addr: std::net::SocketAddr = args
                .web_listen
                .parse()
                .context("invalid web-listen address")?;
            info!("web UI listening on http://{}", web_addr);
            tokio::spawn(async move {
                let listener = tokio::net::TcpListener::bind(web_addr).await.unwrap();
                axum::serve(listener, web_app).await.unwrap();
            });
        }
    }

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
