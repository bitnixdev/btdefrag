//! Bind one catalog identity to its file layout, verified pieces and
//! publication policy before exposing any of the torrent's wire identities.
use super::*;
use crate::bep::{
    bep_0009::MetadataSource,
    bep_0017::Publication,
    bep_0052::{layers::PieceLayers, metainfo::TorrentVersion},
};
use crate::db::own::TorrentRow;
use crate::storage::verification::PieceChecks;
use crate::swarm::{inbound::SwarmRoutes, network::SwarmIdentity};
use crate::torrent::Metainfo;
use anyhow::{Context, Result, ensure};
use tokio::sync::watch;

type Topic = [u8; 20];

/// A selective seed never exposes all its pieces through HTTP, even when
/// incomplete content prevents activation of the super-seeding algorithm.
pub(in crate::swarm) enum Serving {
    Standard,
    Selective,
    Http,
}

impl Serving {
    pub(in crate::swarm) fn requested(selective: bool, http: bool) -> Self {
        match (selective, http) {
            (true, _) => Self::Selective,
            (_, true) => Self::Http,
            _ => Self::Standard,
        }
    }

    fn distribution(&self, view: &SeedView) -> Option<SuperSeed> {
        SuperSeed::activate(
            matches!(self, Self::Selective),
            view.layout.total_pieces,
            &view.available,
        )
    }
}

/// A new import supplies authenticated BEP 52 layers directly. A catalog
/// restart uses persisted layers and the version allowed by re-verification.
pub(in crate::swarm) struct SeedSource {
    topic: Topic,
    length: i64,
    version: TorrentVersion,
    info: Option<Arc<Vec<u8>>>,
    trackers: AnnounceList,
    layers: PieceLayers,
}

impl From<Metainfo> for SeedSource {
    fn from(meta: Metainfo) -> Self {
        Self {
            topic: meta.info_hash,
            length: meta.piece_length,
            version: meta.version(),
            layers: meta.v2().map(PieceLayers::from).unwrap_or_default(),
            info: Some(Arc::new(meta.info_dict_bytes)),
            trackers: AnnounceList::from_tiers(meta.tracker_url_tiers),
        }
    }
}

impl SeedSource {
    pub(in crate::swarm) fn restored(row: TorrentRow, layers: PieceLayers) -> Result<Self> {
        ensure!(row.piece_length > 0, "invalid seed piece length");
        Ok(Self {
            topic: row
                .info_hash
                .as_slice()
                .try_into()
                .context("invalid info_hash length")?,
            length: row.piece_length,
            version: row.meta_version,
            info: row.info_dict.map(Arc::new),
            trackers: AnnounceList::from_tiers(row.tracker_url_tiers),
            layers,
        })
    }

    pub(in crate::swarm) async fn inventory<'a>(
        self,
        db: &'a OwnDb,
        routes: &'a SwarmRoutes,
    ) -> Result<VerifiedSeed<'a>> {
        let layout = db
            .get_torrent_layout(&self.topic, self.version, self.length)
            .await?;
        let indices = db.get_have_piece_indices(&self.topic).await?;
        let available = Bitfield::from_indices(layout.total_pieces, &indices);
        let roots = if self.version.has_v2() {
            db.get_torrent_files_with_pieces_root(&self.topic).await?
        } else {
            Vec::new()
        };
        let hashes = HashSource::new(self.length as u64, self.layers, &layout, roots);
        let version = hashes.seeding_version(self.version);
        let info = self.info.as_ref().map(|bytes| bytes.as_slice());
        let checks = PieceChecks::for_seed(db, self.topic, version, info).await?;
        let mut network = routes.network(SwarmIdentity::from_info(self.topic, version, info)?);
        if version == TorrentVersion::Merkle {
            let tree = db.merkle_tree(&layout, info, self.length).await?;
            ensure!(
                indices.iter().all(|&i| tree.knows(i as u32)),
                "Merkle availability without proofs"
            );
            network = network.with_merkle(Some(tree));
        }
        Ok(VerifiedSeed {
            db,
            routes,
            info: self.info,
            announces: self.trackers,
            view: SeedView::measured(layout, available)?,
            network: network.for_seed(checks.clone())?,
            hashes,
            checks,
        })
    }
}

/// Only a checked inventory can publish a route or spawn a seed.
pub(in crate::swarm) struct VerifiedSeed<'a> {
    db: &'a OwnDb,
    routes: &'a SwarmRoutes,
    info: Option<Arc<Vec<u8>>>,
    announces: AnnounceList,
    view: SeedView,
    network: SwarmNetwork,
    hashes: HashSource,
    checks: Option<Arc<PieceChecks>>,
}

impl VerifiedSeed<'_> {
    pub(in crate::swarm) async fn start(
        self,
        client: Arc<TrackerClient>,
        peer_id: [u8; 20],
        listen_port: Option<std::num::NonZeroU16>,
        serving: Serving,
        live: Arc<LiveSeeds>,
    ) -> (Topic, ActiveSwarm) {
        let topic = self.view.layout.info_hash;
        let (active, incoming_rx) = ActiveSwarm::open(self.view, live).await;
        let initial = active.contents.borrow().clone();
        self.network.live.start(initial.layout.total_pieces);
        let distribution = serving.distribution(&initial);
        let trackers = TrackerSession::new(
            client,
            self.announces,
            self.network.join_trackers(),
            topic,
            peer_id,
            listen_port,
            initial.left,
        );
        let rendezvous = crate::swarm::rendezvous::Rendezvous::new(
            peer_id,
            &self.network,
            trackers.observations(),
        );
        let (uploaded, http_uploads) = watch::channel(0);
        let http = if matches!(serving, Serving::Http) {
            Publication::for_swarm(
                &self.network,
                self.info.as_ref(),
                self.checks,
                false,
                &active.contents,
                &active.cancel,
                uploaded,
            )
        } else {
            None
        };
        self.routes
            .register_route(&self.network, &active.incoming_tx, true, http)
            .await;

        let (event_tx, event_rx) = mpsc::channel(256);
        let swarm = SeedingSwarm {
            outbound: SeedDials::new(peer_id, self.routes.seed_budget.clone()),
            distribution,
            network: self.network,
            info_hash: topic,
            updates: active.contents.subscribe(),
            trackers,
            db: self.db.clone(),
            listen_port,
            cancel: active.cancel.clone(),
            incoming_rx,
            peers: HashMap::new(),
            published_peers: PublishedPeers::default(),
            choking: UploadSlots::new(4),
            event_tx,
            event_rx,
            activity: Default::default(),
            http_uploads,
            info_metadata: MetadataSource::verified(topic, self.info),
            hashes: self.hashes,
            rendezvous,
            pex_state: PexState::default(),
        };
        tokio::spawn(swarm.run());
        (topic, active)
    }
}

/// Ownership of the live view and inbound route stays with the coordinator.
/// Cancellation hands back the exact route to unregister, even for hybrids.
pub(in crate::swarm) struct ActiveSwarm {
    contents: Arc<watch::Sender<Arc<SeedView>>>,
    live: Arc<LiveSeeds>,
    cancel: CancellationToken,
    incoming_tx: mpsc::Sender<IncomingPeer>,
}

impl ActiveSwarm {
    async fn open(view: SeedView, live: Arc<LiveSeeds>) -> (Self, mpsc::Receiver<IncomingPeer>) {
        let (incoming_tx, rx) = mpsc::channel(64);
        let view = Arc::new(view);
        let contents = Arc::new(watch::Sender::new(view.clone()));
        live.publish(&contents, view).await;
        (
            Self {
                contents,
                live,
                cancel: CancellationToken::new(),
                incoming_tx,
            },
            rx,
        )
    }

    pub(in crate::swarm) async fn publish(&self, view: Arc<SeedView>) {
        self.live.publish(&self.contents, view).await;
    }

    pub(in crate::swarm) fn cancel(self) -> mpsc::Sender<IncomingPeer> {
        self.live.forget(&self.contents);
        self.cancel.cancel();
        self.incoming_tx
    }

    #[cfg(test)]
    pub(in crate::swarm) fn current_view(&self) -> Arc<SeedView> {
        self.contents.borrow().clone()
    }

    #[cfg(test)]
    pub(in crate::swarm) async fn admit(&self, peer: IncomingPeer) -> Result<()> {
        self.incoming_tx.send(peer).await?;
        Ok(())
    }

    #[cfg(test)]
    pub(in crate::swarm) fn subscribe(&self) -> watch::Receiver<Arc<SeedView>> {
        self.contents.subscribe()
    }
}
