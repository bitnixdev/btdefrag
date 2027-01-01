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

use crate::api::{BtDefragRpc, ServerState};
use crate::bep::bep_0020::PeerId;
use crate::db::bitmagnet::BitmagnetDb;
use crate::db::own::OwnDb;
use crate::storage::file_store::FileStore;
use crate::swarm::catalog::SeedCatalog;
use crate::swarm::command_loop::SeedingLoop;
use crate::swarm::commands::CommandQueue;
use crate::swarm::downloads::Downloads;
use crate::swarm::inbound::{InboundPeers, SwarmRoutes};

/// Local operations that require no database, daemon or network access.
#[derive(Debug, clap::Subcommand)]
enum Offline {
    /// Sign a .torrent with a local RSA key and X.509 certificate.
    /// Uses legacy BEP 35 RSA/SHA-1; use an independent modern integrity check for sensitive releases.
    Sign(crate::bep::bep_0035::Sign),
    /// Check BEP 35 signatures against explicitly trusted certificates.
    /// Legacy RSA/SHA-1 authenticates only info dictionaries; trackers and other outer fields are unauthenticated.
    Verify(crate::bep::bep_0035::Verify),
    /// Create BEP 49 metainfo from local items, in publication order.
    CreateFeed(crate::bep::bep_0049::CreateFeed),
}

#[derive(Parser, Debug)]
#[command(name = "btdefrag-server")]
#[command(about = "Multi-source BitTorrent server daemon")]
struct Args {
    #[command(subcommand)]
    offline: Option<Offline>,

    /// gRPC listen address
    #[arg(long, default_value = "[::1]:50051", env = "BTDEFRAG_LISTEN")]
    listen: String,

    /// Path to btdefrag SQLite database file
    #[arg(long, env = "BTDEFRAG_DB")]
    db: Option<PathBuf>,

    /// Concurrent scan hashes (1-32; defaults to available CPUs, capped at 32)
    #[arg(long, env="BTDEFRAG_SCAN_WORKERS",value_parser=clap::value_parser!(u8).range(1..=32))]
    scan_workers: Option<u8>,

    /// Use fast matching when resuming this interrupted scan at startup
    #[arg(long, env = "BTDEFRAG_FAST_SCAN_RECOVERY", value_name = "RUN_ID", value_parser = clap::value_parser!(i64).range(1..))]
    fast_scan_recovery: Option<i64>,

    /// Bitmagnet PostgreSQL connection string (read-only)
    #[arg(long, env = "BITMAGNET_DB")]
    bitmagnet_db: Option<String>,

    /// Route outgoing BitTorrent peers and HTTP(S) trackers through SOCKS5 (BEP 37).
    /// Requires a literal proxy IP and port, without proxy authentication.
    /// Disables incoming peer connections and UDP, and announces port 0. The web UI,
    /// gRPC and Bitmagnet PostgreSQL connection use their own configured addresses.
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

    /// Download from HTTP and HTTPS mirrors listed in public torrents (BEPs 17, 19).
    /// Mirrors see requested paths and ranges; BEP 17 scripts also receive the info hash.
    #[arg(long, env = "BTDEFRAG_WEBSEEDS")]
    webseeds: bool,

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

    /// Public DHT socket. Repeat for distinct IPv4 or IPv6 addresses.
    /// When omitted (and neither --no-dht nor --anonymous-proxy is set), DHT
    /// binds automatically alongside --bt-listen.
    #[arg(long, env = "BTDEFRAG_DHT_LISTEN", value_delimiter = ',')]
    dht_listen: Vec<std::net::SocketAddr>,

    /// Disable public DHT discovery completely.
    #[arg(
        long,
        env = "BTDEFRAG_NO_DHT",
        conflicts_with_all = ["dht_listen", "dht_read_only"]
    )]
    no_dht: bool,

    /// Query the DHT without serving requests or advertising a DHT port.
    /// Public peer announcements still go out (BEP 43).
    #[arg(
        long,
        env = "BTDEFRAG_DHT_READ_ONLY",
        conflicts_with_all = ["anonymous_proxy", "no_dht"]
    )]
    dht_read_only: bool,

    /// Offer public pieces via GET /seed on a dedicated BEP 17 socket.
    /// Anyone who can reach it and knows a public info hash can request available pieces.
    #[arg(long, env = "BTDEFRAG_HTTP_SEED_LISTEN", value_name = "IP:PORT", conflicts_with_all = ["anonymous_proxy", "super_seed"])]
    http_seed_listen: Option<std::net::SocketAddr>,

    /// Maximum average upload bytes per second on the BEP 17 socket.
    #[arg(long, env = "BTDEFRAG_HTTP_SEED_RATE", default_value = "4194304")]
    http_seed_rate: std::num::NonZeroU32,

    /// Follow signed BEP 39 updates from a trusted local torrent. Repeat for multiple subscriptions.
    #[arg(
        long,
        value_name = "TORRENT",
        env = "BTDEFRAG_FOLLOW_UPDATES",
        value_delimiter = ','
    )]
    follow_updates: Vec<PathBuf>,

    /// Fetch one BEP 39 successor for inspection only. Never starts peers or overwrites OUTPUT.
    #[arg(long, value_names = ["TORRENT", "OUTPUT"], num_args = 2, action = clap::ArgAction::Set, conflicts_with = "follow_updates")]
    fetch_update: Vec<PathBuf>,

    /// Unauthenticated web UI and HTTP API listen address (empty string disables both)
    #[arg(long, default_value = "[::1]:3000", env = "BTDEFRAG_WEB_LISTEN")]
    web_listen: String,

    /// Directory containing built web UI assets (overrides embedded bundle)
    #[arg(long, env = "BTDEFRAG_UI_DIR")]
    ui_dir: Option<PathBuf>,

    /// Default download directory for new file downloads
    #[arg(long, env = "BTDEFRAG_DOWNLOAD_DIR")]
    default_download_dir: Option<String>,

    /// Plain-text tracker list URL to always announce on active public torrents.
    /// Repeat or comma-separate for multiple lists. Private torrents are excluded.
    #[arg(
        long,
        value_name = "URL",
        env = "BTDEFRAG_TRACKER_LIST_URL",
        value_delimiter = ','
    )]
    tracker_list_url: Vec<tracker::TrackerListUrl>,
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
        let enabled = Args::try_parse_from(routed.into_iter().chain(["--webseeds"])).unwrap();
        assert!(enabled.anonymous_proxy.is_some() && enabled.webseeds);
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

#[test]
fn bep_0043_cli_allows_default_dht_and_rejects_conflicting_modes() {
    use clap::{CommandFactory, error::ErrorKind};
    let command = Args::command().mut_args(|arg| arg.env(None));
    let enabled = ["btdefrag-server", "--dht-listen=127.0.0.1:0"];
    let flag = "--dht-read-only";
    assert!(
        !command
            .clone()
            .try_get_matches_from(enabled)
            .unwrap()
            .get_flag("dht_read_only")
    );
    assert!(
        command
            .clone()
            .try_get_matches_from(enabled.into_iter().chain([flag]))
            .unwrap()
            .get_flag("dht_read_only")
    );
    assert!(
        command
            .clone()
            .try_get_matches_from(["btdefrag-server", flag])
            .unwrap()
            .get_flag("dht_read_only")
    );
    assert_eq!(
        command
            .clone()
            .try_get_matches_from(["btdefrag-server", "--no-dht", flag])
            .unwrap_err()
            .kind(),
        ErrorKind::ArgumentConflict
    );
    assert_eq!(
        command
            .try_get_matches_from(["btdefrag-server", "--anonymous-proxy=127.0.0.1:9050", flag,])
            .unwrap_err()
            .kind(),
        ErrorKind::ArgumentConflict
    );
}

#[cfg(test)]
#[test]
fn bep_0017_listener_requires_an_explicit_compatible_socket() {
    use clap::error::ErrorKind;
    let listen = ["btdefrag-server", "--http-seed-listen=127.0.0.1:0"];
    assert!(
        Args::try_parse_from(listen)
            .unwrap()
            .http_seed_listen
            .is_some()
    );
    for extra in ["--anonymous-proxy=127.0.0.1:1080", "--super-seed"] {
        let error = Args::try_parse_from(listen.into_iter().chain([extra])).unwrap_err();
        assert_eq!(error.kind(), ErrorKind::ArgumentConflict);
    }
    assert!(Args::try_parse_from(listen.into_iter().chain(["--http-seed-rate=0"])).is_err());
}

#[test]
fn bep_0019_webseeds_require_opt_in_and_accept_anonymous_routing() {
    use clap::CommandFactory;
    let command = Args::command().mut_args(|argument| argument.env(None));
    let daemon = ["btdefrag-server"];
    assert!(
        !command
            .clone()
            .try_get_matches_from(daemon)
            .unwrap()
            .get_flag("webseeds")
    );
    let routed = [
        "btdefrag-server",
        "--anonymous-proxy=127.0.0.1:9050",
        "--webseeds",
    ];
    assert!(
        command
            .try_get_matches_from(routed)
            .unwrap()
            .get_flag("webseeds")
    );
}

#[test]
fn bep_0039_manual_fetch_and_subscriptions_are_distinct() {
    use clap::Parser;
    let manual = ["--fetch-update", "current.torrent", "next.torrent"];
    let args = Args::try_parse_from(["server"].into_iter().chain(manual)).unwrap();
    assert_eq!(
        args.fetch_update,
        [
            PathBuf::from("current.torrent"),
            PathBuf::from("next.torrent")
        ]
    );
    assert!(args.follow_updates.is_empty());
    let follow = ["--follow-updates", "a", "--follow-updates", "b"];
    let args = Args::try_parse_from(["server"].into_iter().chain(follow)).unwrap();
    assert_eq!(
        args.follow_updates,
        [PathBuf::from("a"), PathBuf::from("b")]
    );
    assert!(args.fetch_update.is_empty());
    assert!(Args::try_parse_from(["server", "--fetch-update", "missing-output"]).is_err());
    assert!(Args::try_parse_from(["server"].into_iter().chain(manual).chain(manual)).is_err());
    assert!(Args::try_parse_from(["server"].into_iter().chain(manual).chain(follow)).is_err());
}

#[tokio::main]
async fn main() -> Result<()> {
    env_logger::init();
    let args = Args::parse();
    if let [source, output] = args.fetch_update.as_slice() {
        anyhow::ensure!(
            args.offline.is_none(),
            "cannot fetch an update during an offline operation"
        );
        return bep::bep_0039::Updates::try_from(args.anonymous_proxy)?
            .fetch(source, output)
            .await;
    }
    if let Some(command) = args.offline {
        return match command {
            Offline::Sign(sign) => sign.execute(),
            Offline::Verify(verify) => verify.execute(),
            Offline::CreateFeed(command) => command.execute(),
        };
    }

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
    let (routes, trackers, listen_port, dht) = if let Some(proxy) = args.anonymous_proxy {
        (
            SwarmRoutes::anonymous(proxy),
            tracker::TrackerClient::anonymous(proxy)?,
            None,
            None,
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
        let (utp, dht) = if args.no_dht {
            crate::bep::bep_0032::DhtBindings::try_from(Vec::new())?
                .open_with_mode(
                    &listener,
                    args.utp,
                    args.dht_read_only.into(),
                    cancel.clone(),
                )
                .await
                .context("bind uTP listener")?
        } else if !args.dht_listen.is_empty() {
            crate::bep::bep_0032::DhtBindings::try_from(args.dht_listen)?
                .open_with_mode(
                    &listener,
                    args.utp,
                    args.dht_read_only.into(),
                    cancel.clone(),
                )
                .await
                .context("bind uTP or DHT listener")?
        } else {
            crate::bep::bep_0032::DhtBindings::open_default_with_mode(
                &listener,
                args.utp,
                args.dht_read_only.into(),
                cancel.clone(),
            )
            .await
            .context("bind default uTP or DHT listener")?
        };
        if let Some(node) = dht.clone() {
            let stop = cancel.clone();
            let db = own_db.clone();
            tokio::spawn(async move {
                if let Some(ref db) = db
                    && let Err(error) = swarm::dht::RoutingContacts::new(db).restore(&node).await
                {
                    log::warn!("cannot restore DHT contacts: {error}");
                }
                let seed_node = node.clone();
                let seed_stop = stop.clone();
                tokio::spawn(async move {
                    swarm::dht::BootstrapRouters::default()
                        .seed(&seed_node, seed_stop)
                        .await;
                });
                if let Some(db) = db {
                    swarm::dht::RoutingContacts::new(&db)
                        .remember(&node, stop)
                        .await;
                }
            });
        }
        let routes = SwarmRoutes::new(dht.clone()).with_utp(utp.as_ref());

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

        (
            routes,
            trackers,
            Some(std::num::NonZeroU16::new(bt_addr.port()).context("listener returned port 0")?),
            dht,
        )
    };
    let tracker_feed = Arc::new(tracker::HttpTrackerListFeed::for_client(&trackers)?);
    let extra_trackers =
        tracker::ExtraTrackers::new(tracker_feed, own_db.clone(), Some(event_tx.clone()));
    extra_trackers
        .load(&args.tracker_list_url)
        .await
        .context("failed to load configured tracker list settings")?;
    extra_trackers.spawn_refresh_loop(tracker::DEFAULT_REFRESH_INTERVAL, CancellationToken::new());

    let tracker_client = Arc::new(
        trackers
            .with_retry_storage(own_db.clone())
            .with_extra_trackers(extra_trackers.clone()),
    );

    let scans = web::ScanTracker::default();
    let command_tx = if let Some(ref db) = own_db {
        let coordinator = SeedCatalog::new(
            db.clone(),
            routes.clone(),
            peer_id,
            listen_port,
            tracker_client.clone(),
        )
        .with_scan_workers(args.scan_workers)
        .superseeding(args.super_seed)
        .http_seeding(args.http_seed_listen.is_some());

        // Create command channel (buffer 64 for natural backpressure)
        let (tx, rx) = CommandQueue::channel(64);

        // Spawn the seeding loop actor — it resumes seeding on startup
        let seeding = SeedingLoop::new(coordinator, rx, event_tx.clone())
            .with_scan_recovery(db, scans.clone())
            .await?
            .fast_scan_recovery(args.fast_scan_recovery);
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
    let downloads = if let Some(ref db) = own_db {
        let mut dl_coord = Downloads::new(
            db.clone(),
            tracker_client.clone(),
            routes.clone(),
            peer_id,
            listen_port,
        )
        .with_webseeds(args.webseeds);
        if let Some(ref tx) = command_tx {
            dl_coord = dl_coord.with_seeding(tx.clone());
        }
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

    if let Some(addr) = args.http_seed_listen {
        let listener = tokio::net::TcpListener::bind(addr)
            .await
            .context("bind HTTP seed")?;
        let app = bep::bep_0017::HttpSeedOrigin::new(routes.clone(), args.http_seed_rate).router();
        info!("HTTP seed listening on {}", listener.local_addr()?);
        tokio::spawn(async move {
            if let Err(e) = axum::serve(listener, app).await {
                log::error!("HTTP seed failed: {e}");
            }
        });
    }

    if !args.follow_updates.is_empty() {
        bep::bep_0039::Updates::try_from(tracker_client.as_ref())?
            .follow(
                args.follow_updates,
                PathBuf::from(&download_dir),
                own_db.clone().context("update feeds need a database")?,
                downloads.clone().context("update feeds need downloads")?,
            )
            .await?;
    }

    let pending_magnets = if let (Some(db), Some(cmd_tx)) = (&own_db, &command_tx) {
        let lookup = swarm::magnet::MagnetLookup::new(
            routes.clone(),
            tracker_client.clone(),
            peer_id,
            listen_port,
        );
        let pm = Arc::new(swarm::pending_magnets::PendingMagnets::new(
            db.clone(),
            lookup,
            cmd_tx.clone(),
            event_tx.clone(),
        ));
        match pm.resume_all().await {
            Ok(0) => {}
            Ok(n) => info!("resumed {} pending magnet(s)", n),
            Err(e) => log::error!("failed to resume pending magnets: {e:#}"),
        }
        Some(pm)
    } else {
        None
    };

    // The HTTP API is available even without a UI bundle.
    if !args.web_listen.is_empty() {
        if let Some(ref db) = own_db {
            let web_state = web::AppState {
                db: db.clone(),
                events: event_tx.clone(),
                command_tx: command_tx.clone(),
                downloads: downloads.clone(),
                pending_magnets: pending_magnets.clone(),
                extra_trackers: Some(extra_trackers.clone()),
                ui_dir: args.ui_dir.clone(),
            };
            let web_app = web::routes_with_scans(web_state, scans.clone());
            let web_addr: std::net::SocketAddr = args
                .web_listen
                .parse()
                .context("invalid web-listen address")?;
            let listener = tokio::net::TcpListener::bind(web_addr)
                .await
                .context("bind web UI and HTTP API")?;
            info!(
                "web UI and API listening on http://{} (unauthenticated, OpenAPI at /api/openapi.json)",
                listener.local_addr()?
            );
            tokio::spawn(async move {
                if let Err(e) = axum::serve(listener, web_app).await {
                    log::error!("web UI and HTTP API failed: {e}");
                }
            });
        }
    }

    let state = Arc::new(RwLock::new(ServerState {
        scans: (scans, event_tx),
        dht,
        tracker_client,
        bitmagnet,
        own_db,
        file_store,
        command_tx,
        downloads,
    }));

    let service = BtDefragRpc {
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

#[test]
fn bep_0032_dual_stack_arguments_preserve_both_addresses() -> Result<()> {
    let ipv4 = "127.0.0.1:6881";
    let ipv6 = "[::1]:6882";
    let rows = Args::try_parse_from(["server", "--dht-listen", ipv4, "--dht-listen", ipv6])?;
    let list = format!("{ipv4},{ipv6}");
    let pair = Args::try_parse_from(["server", "--dht-listen", &list])?;
    assert_eq!(rows.dht_listen, pair.dht_listen);
    assert_eq!(
        rows.dht_listen,
        [ipv4.parse::<std::net::SocketAddr>()?, ipv6.parse()?]
    );
    assert!(Args::try_parse_from(["server", "--dht-listen", "::1:6882"]).is_err());
    Ok(())
}

#[test]
fn tracker_list_url_cli_accepts_multiple_http_urls_and_rejects_invalid() -> Result<()> {
    let a = "https://raw.githubusercontent.com/ngosang/trackerslist/refs/heads/master/trackers_best.txt";
    let b = "https://example.org/trackers.txt";
    let repeated =
        Args::try_parse_from(["server", "--tracker-list-url", a, "--tracker-list-url", b])?;
    let comma = Args::try_parse_from(["server", "--tracker-list-url", &format!("{a},{b}")])?;
    assert_eq!(repeated.tracker_list_url, comma.tracker_list_url);
    assert_eq!(repeated.tracker_list_url.len(), 2);
    assert!(
        Args::try_parse_from(["server", "--tracker-list-url", "udp://tracker.example:6969"])
            .is_err()
    );
    Ok(())
}
