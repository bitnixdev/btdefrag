use btdefrag_server::{api, bep, db, storage, swarm, tracker, web};

use std::path::PathBuf;
use std::sync::Arc;

use anyhow::{Context, Result};
use clap::Parser;
use log::info;
use tokio::sync::RwLock;
use tokio_util::sync::CancellationToken;
use tonic::transport::Server;

use btdefrag_proto::btdefrag::bt_defrag_server::BtDefragServer;

use crate::api::{BtDefragService, ServerState};
use crate::bep::bep_0020::PeerId;
use crate::db::bitmagnet::BitmagnetDb;
use crate::db::own::OwnDb;
use crate::storage::file_store::FileStore;
use crate::swarm::command_loop::SeedingLoop;
use crate::swarm::commands::Command;
use crate::swarm::coordinator::SeedingCoordinator;
use crate::swarm::download_coordinator::DownloadCoordinator;
use crate::swarm::inbound::{InboundPeers, SwarmRoutes};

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

    /// Route outgoing BitTorrent peers and HTTP(S) trackers through SOCKS5 (BEP 37).
    /// Requires a literal proxy IP and port, without proxy authentication.
    /// Disables incoming peer connections and UDP. The web UI, gRPC and
    /// Bitmagnet PostgreSQL connection use their own configured addresses.
    #[arg(long, env = "BTDEFRAG_ANONYMOUS_PROXY", value_name = "IP:PORT", conflicts_with_all = ["utp", "bt_listen", "bt_announce_source", "dht_listen", "cache_discovery", "local_discovery", "super_seed"])]
    anonymous_proxy: Option<bep::bep_0037::AnonymousProxy>,

    /// Enable BEP 29 on the peer listener's UDP port and prefer uTP on dials.
    #[arg(long, env = "BTDEFRAG_UTP")]
    utp: bool,

    /// BitTorrent peer listen address
    #[arg(long, default_value = "[::]:6881", env = "BTDEFRAG_BT_LISTEN")]
    bt_listen: String,

    /// Local peer IP to publish to trackers. Repeat for multi-homed listeners.
    /// By default publish one OS-routed address per listening address family.
    #[arg(long, env = "BTDEFRAG_BT_ANNOUNCE_SOURCE", value_delimiter = ',')]
    bt_announce_source: Vec<std::net::IpAddr>,

    /// Discover ISP cache trackers and announce public torrents to them (BEP 25).
    #[arg(long, env = "BTDEFRAG_CACHE_DISCOVERY")]
    cache_discovery: bool,

    /// Announce authenticated public torrents on local multicast interfaces (BEP 14).
    #[arg(long, env = "BTDEFRAG_LOCAL_DISCOVERY")]
    local_discovery: bool,

    /// Use BEP 16 for initial distribution of complete seeds.
    /// Peers wait for redistribution, so this can stall a solitary downloader.
    #[arg(long, env = "BTDEFRAG_SUPER_SEED")]
    super_seed: bool,

    /// Opt into public DHT discovery on this UDP socket, e.g. 0.0.0.0:6881.
    #[arg(long, env = "BTDEFRAG_DHT_LISTEN")]
    dht_listen: Option<std::net::SocketAddrV4>,

    /// Web UI listen address (empty string to disable)
    #[arg(long, default_value = "[::1]:3000", env = "BTDEFRAG_WEB_LISTEN")]
    web_listen: String,

    /// Default download directory for new file downloads
    #[arg(long, env = "BTDEFRAG_DOWNLOAD_DIR")]
    default_download_dir: Option<String>,
}

#[cfg(test)]
mod bep_0037_cli {
    use super::*;
    use clap::error::ErrorKind;

    #[test]
    fn proxy_defaults_to_outbound_and_refuses_direct_capabilities() {
        let routed = ["btdefrag-server", "--anonymous-proxy", "127.0.0.1:9050"];
        let args = Args::try_parse_from(routed).unwrap();
        assert!(args.anonymous_proxy.is_some());
        for forbidden in [
            "--utp",
            "--cache-discovery",
            "--dht-listen=127.0.0.1:6881",
            "--bt-listen=127.0.0.1:6881",
            "--bt-announce-source=127.0.0.1",
            "--local-discovery",
            "--super-seed",
        ] {
            let invalid = Args::try_parse_from(routed.into_iter().chain([forbidden])).unwrap_err();
            assert_eq!(invalid.kind(), ErrorKind::ArgumentConflict, "{forbidden}");
        }
        assert_eq!(
            Args::try_parse_from(["btdefrag-server", "--anonymous-proxy=localhost:9050"])
                .unwrap_err()
                .kind(),
            ErrorKind::ValueValidation
        );
    }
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
        std::fs::create_dir_all(parent).with_context(|| {
            format!("failed to create database directory: {}", parent.display())
        })?;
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

    let (event_tx, _) = tokio::sync::broadcast::channel::<web::events::StateEvent>(16);
    let peer_id: [u8; 20] = rand::random::<PeerId>().into();
    // Choose routing before binding any BitTorrent TCP, UDP or multicast socket.
    let (routes, trackers, listen_port) = if let Some(proxy) = args.anonymous_proxy {
        (
            SwarmRoutes::anonymous(proxy),
            tracker::TrackerClient::anonymous(proxy)?,
            0,
        )
    } else {
        let cancel = CancellationToken::new();
        // A dynamic TCP port must be known before binding its UDP companion.
        let bt_addr: std::net::SocketAddr = args
            .bt_listen
            .parse()
            .context("invalid bt-listen address")?;
        let listener = tokio::net::TcpListener::bind(bt_addr)
            .await
            .with_context(|| format!("failed to bind BT listener on {bt_addr}"))?;
        let bt_addr = listener.local_addr()?;
        let (utp, dht_socket) = crate::bep::bep_0029::UtpPort::bind(
            args.utp.then_some(bt_addr),
            args.dht_listen.map(Into::into),
            cancel.clone(),
        )
        .await
        .context("bind uTP or DHT listener")?;
        let dht = match dht_socket {
            Some(socket) => Some(
                crate::bep::bep_0005::node::DhtNode::start_with_socket(socket, cancel.clone())
                    .await?
                    .0,
            ),
            None => None,
        };
        if let (Some(node), Some(db)) = (dht.clone(), own_db.clone()) {
            let stop = cancel.clone();
            let contacts = swarm::dht::RoutingContacts::new(&db);
            if let Err(error) = contacts.restore(&node).await {
                log::warn!("cannot restore DHT contacts: {error}");
            }
            tokio::spawn(async move {
                swarm::dht::RoutingContacts::new(&db)
                    .remember(&node, stop)
                    .await;
            });
        }
        let routes = SwarmRoutes::new(dht).with_utp(utp.as_ref());

        let routes = routes.with_local_discovery(
            args.local_discovery
                .then(|| crate::bep::bep_0014::LocalDiscovery::start(&listener, cancel.clone()))
                .transpose()?,
        );
        let trackers = tracker::TrackerClient::for_listener(&listener, &args.bt_announce_source)?
            .with_cache_discovery(args.cache_discovery);

        // Start the BT peer listener
        let inbound =
            InboundPeers::new(listener, peer_id, routes.clone(), cancel.clone()).with_utp(utp);
        tokio::spawn(async move {
            if let Err(e) = inbound.run().await {
                log::error!("BT listener error: {e}");
            }
        });

        (routes, trackers, bt_addr.port())
    };
    let tracker_client = Arc::new(trackers.with_retry_storage(own_db.clone()));

    let command_tx = if let Some(ref db) = own_db {
        let coordinator = SeedingCoordinator::new(
            db.clone(),
            routes.clone(),
            peer_id,
            listen_port,
            tracker_client.clone(),
        )
        .superseeding(args.super_seed);

        // Create command channel (buffer 64 for natural backpressure)
        let (tx, rx) = tokio::sync::mpsc::channel::<Command>(64);

        // Spawn the seeding loop actor — it resumes seeding on startup
        let seeding = SeedingLoop::new(coordinator, rx, event_tx.clone());
        tokio::spawn(seeding.run());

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
        db.set_setting("default_download_dir", &download_dir)
            .await?;
        info!("default download directory: {}", download_dir);
    }

    // Set up download coordinator if database is available
    let download_coordinator = if let Some(ref db) = own_db {
        let dl_coord = DownloadCoordinator::new(
            db.clone(),
            tracker_client.clone(),
            routes.clone(),
            peer_id,
            listen_port,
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
        tracker_client,
        bitmagnet,
        own_db,
        file_store,
        command_tx,
        download_coordinator,
    }));

    let service = BtDefragService {
        state: state.clone(),
    };

    let addr = args.listen.parse().context("invalid listen address")?;

    info!("btdefrag-server listening on {}", addr);

    Server::builder()
        .add_service(BtDefragServer::new(service))
        .serve(addr)
        .await
        .context("gRPC server failed")?;

    Ok(())
}
