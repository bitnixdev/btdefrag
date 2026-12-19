use super::*;
use crate::bep::bep_0044::{
    Content, Discovery, ImmutableItem, Item, MutableItem, MutableTarget, Rejection, Request,
};
use anyhow::ensure;

impl KrpcMessage {
    pub(super) fn item_error(&self, addr: SocketAddr, error: anyhow::Error) -> Result<Vec<u8>> {
        if let KrpcMessage::Response {
            transaction_id,
            response: ResponseKind::Item { .. },
        } = self
            && error.downcast_ref::<Rejection>() == Some(&Rejection::Large)
        {
            return KrpcMessage::Error {
                transaction_id: transaction_id.clone(),
                code: Rejection::Large as i64,
                message: Rejection::Large.to_string(),
            }
            .encode_for(Some(addr));
        }
        Err(error)
    }
}

impl DhtNode {
    pub(super) fn record_item(
        &mut self,
        tid: TransactionId,
        addr: SocketAddr,
        token: Vec<u8>,
        content: Content,
    ) -> KrpcMessage {
        let id = self.own_id;
        let valid = self.announce_tokens.validate_token(&token, &addr);
        let can_reply = |content| {
            // A BEP 32 request may arrive in a larger packet than we can
            // send. Refuse an item we cannot return even with no contacts.
            let response = ResponseKind::Item {
                id,
                token,
                nodes: Want::both().referrals(addr, |_| vec![]),
                content,
            };
            let packet = KrpcMessage::Response {
                transaction_id: TransactionId(vec![0; 4]),
                response,
            };
            packet.encode_for(Some(addr)).is_ok()
        };
        match self.items.apply(addr.ip(), &content, valid, can_reply) {
            Ok(()) => KrpcMessage::Response {
                transaction_id: tid,
                response: ResponseKind::Ping { id },
            },
            Err(e) => {
                let failure = e
                    .downcast_ref::<Rejection>()
                    .copied()
                    .unwrap_or(Rejection::Invalid);
                KrpcMessage::Error {
                    transaction_id: tid,
                    code: failure as i64,
                    message: failure.to_string(),
                }
            }
        }
    }
}

pub(super) struct Read {
    discovery: Discovery,
    reply: oneshot::Sender<Report>,
}

struct Report {
    answered: bool,
    discovery: Discovery,
    contacts: Vec<(NodeId, SocketAddr, Vec<u8>)>,
}

pub(super) struct Write {
    to: NodeId,
    addr: SocketAddr,
    token: Vec<u8>,
    content: Content,
    reply: oneshot::Sender<Result<()>>,
}

impl Read {
    pub(super) fn target(&self) -> NodeId {
        self.discovery.target()
    }

    pub(super) fn query(&self, id: NodeId) -> QueryKind {
        QueryKind::ItemGet {
            id,
            target: self.target(),
            since: self.discovery.since(),
        }
    }

    pub(super) fn observe(
        &mut self,
        from: NodeId,
        addr: SocketAddr,
        content: &Content,
    ) -> Result<()> {
        self.discovery
            .observe(from, from.valid_for(addr.ip()), content)
    }

    pub(super) fn finish(mut self, lookup: Option<IterativeLookup>, items: &ItemStore) {
        let contacts: Vec<_> = lookup
            .into_iter()
            .flat_map(IterativeLookup::announcements)
            .filter(|(_, _, token)| !token.is_empty())
            .collect();
        let answered = self.discovery.answered(!contacts.is_empty());
        self.discovery.include_local(items);
        let _ = self.reply.send(Report {
            answered,
            discovery: self.discovery,
            contacts,
        });
    }
}

impl NodeRoute {
    async fn read_item(&self, request: Request, network: bool) -> Result<Report> {
        let (reply, report) = oneshot::channel();
        let read = Box::new(Read {
            discovery: Discovery::new(request),
            reply,
        });
        self.dispatch(if network {
            DhtCommand::ReadItem(read)
        } else {
            DhtCommand::LocalItem(read)
        })
        .await?;
        Ok(report.await?)
    }

    async fn write_item(
        &self,
        to: NodeId,
        addr: SocketAddr,
        token: Vec<u8>,
        content: Content,
    ) -> Result<()> {
        let (reply, outcome) = oneshot::channel();
        self.dispatch(DhtCommand::WriteItem(Write {
            to,
            addr,
            token,
            content,
            reply,
        }))
        .await?;
        outcome.await?
    }
}

impl DhtHandle {
    /// Same-family actors have independent routing tables. Try them
    /// sequentially until one returns a value or a usable write token.
    /// Other bindings still contribute their own live storage.
    async fn discover_family(&self, ipv6: bool, request: &Request) -> Vec<(&NodeRoute, Report)> {
        let mut network = true;
        let mut reports = Vec::new();
        for (route, delay) in self
            .routes()
            .filter(|(route, _)| route.local.is_ipv6() == ipv6)
        {
            if network {
                delay.wait().await;
            }
            if let Ok(report) = route.read_item(request.clone(), network).await {
                if report.answered {
                    network = false;
                }
                reports.push((route, report));
            }
        }
        reports
    }

    /// Finish both families before publishing. Each token stays with the
    /// exact socket and node that obtained it.
    async fn discover(&self, request: Request) -> Result<Vec<(&NodeRoute, Report)>> {
        let (mut reports, v6) = tokio::join!(
            self.discover_family(false, &request),
            self.discover_family(true, &request)
        );
        reports.extend(v6);
        ensure!(!reports.is_empty(), "all DHT nodes shut down");
        Ok(reports)
    }

    async fn read_latest(&self, request: Request) -> Result<Option<Item>> {
        Ok(self
            .discover(request)
            .await?
            .into_iter()
            .filter_map(|(_, report)| report.discovery.latest())
            .max_by_key(Item::seq))
    }

    pub async fn get_immutable(&self, target: [u8; 20]) -> Result<Option<ImmutableItem>> {
        Ok(match self.read_latest(Request::Immutable(target)).await? {
            Some(Item::Immutable(item)) => Some(item),
            _ => None,
        })
    }

    pub async fn get_mutable(
        &self,
        key: [u8; 32],
        salt: &[u8],
        since: Option<i64>,
    ) -> Result<Option<MutableItem>> {
        ensure!(since.is_none_or(|n| n >= 0), Rejection::Invalid);
        let target = MutableTarget::salted(key, salt)?;
        Ok(
            match self.read_latest(Request::Mutable(target, since)).await? {
                Some(Item::Mutable(item)) => Some(item),
                _ => None,
            },
        )
    }

    pub async fn put_immutable(&self, item: &ImmutableItem) -> Result<usize> {
        self.publish_item(Item::Immutable(item.clone()), None, false)
            .await
    }

    pub async fn put_mutable(&self, item: &MutableItem, cas: Option<i64>) -> Result<usize> {
        ensure!(cas.is_none_or(|n| n >= 0), Rejection::Invalid);
        self.publish_item(Item::Mutable(item.clone()), cas, false)
            .await
    }

    pub async fn refresh_immutable(&self, item: &ImmutableItem) -> Result<usize> {
        self.publish_item(Item::Immutable(item.clone()), None, true)
            .await
    }

    /// Reannounce an authenticated revision without retaining a signing key.
    /// A return of zero means no new copy needed an acknowledgement.
    pub async fn refresh_mutable(&self, item: &MutableItem) -> Result<usize> {
        self.publish_item(Item::Mutable(item.clone()), None, true)
            .await
    }

    async fn publish_item(&self, item: Item, cas: Option<i64>, renew: bool) -> Result<usize> {
        let reports = self.discover(Request::Publish { item, cas, renew }).await?;
        let mut writes = Vec::new();
        let mut redundant = false;
        for (
            route,
            Report {
                discovery,
                contacts,
                ..
            },
        ) in reports
        {
            discovery.publishable()?;
            if discovery.redundant(contacts.iter().map(|(id, ..)| *id)) {
                redundant = true;
                continue;
            }
            for (to, addr, token) in contacts {
                let (proposal, duplicate) = discovery.proposal(to)?;
                writes.push(async move {
                    let result = route.write_item(to, addr, token, proposal).await;
                    match result {
                        Ok(()) => Ok(1),
                        Err(e)
                            if duplicate
                                && e.downcast_ref::<Rejection>() == Some(&Rejection::Stale) =>
                        {
                            Ok(0)
                        }
                        Err(e) => Err(e),
                    }
                });
            }
        }
        if writes.is_empty() && redundant {
            return Ok(0);
        }
        let mut acknowledgements = None;
        let mut failure = None;
        for result in futures::future::join_all(writes).await {
            match result {
                Ok(count) => *acknowledgements.get_or_insert(0) += count,
                Err(e) => failure = Some(e),
            }
        }
        match (acknowledgements, failure) {
            (Some(count), _) => Ok(count),
            (_, Some(e)) => Err(e),
            _ => anyhow::bail!("no eligible DHT storage nodes returned a token"),
        }
    }
}

impl DhtNode {
    pub(super) async fn issue_put(&mut self, write: Write) {
        let query = QueryKind::ItemPut {
            id: self.own_id,
            token: write.token,
            content: write.content,
        };
        let packet = KrpcMessage::Query {
            transaction_id: TransactionId(vec![0; 4]),
            query: query.clone(),
        };
        if let Err(e) = packet.encode_with_mode(Some(write.addr), self.mode) {
            let _ = write.reply.send(Err(e));
            return;
        }
        let lid = self.next_lookup_id;
        self.next_lookup_id += 1;
        self.item_writes.insert(lid, write.reply);
        self.send_query(query, write.addr, Some(write.to), Some(lid))
            .await;
    }

    pub(super) fn reject_put(&mut self, tid: &TransactionId, code: i64) {
        if let Some(lid) = self
            .pending_queries
            .get(tid)
            .and_then(|pending| pending.lookup)
            && let Some(reply) = self.item_writes.remove(&lid)
        {
            let cause = match code {
                301 => Rejection::Compare,
                302 => Rejection::Stale,
                205 => Rejection::Large,
                206 => Rejection::Signature,
                207 => Rejection::Salt,
                202 => Rejection::Busy,
                _ => Rejection::Invalid,
            };
            let _ = reply.send(Err(
                anyhow::Error::from(cause).context(format!("DHT put failed ({code})"))
            ));
        }
    }
}

#[cfg(test)]
mod listeners;
