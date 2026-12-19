//! A BEP 43 reader may issue ordinary BEP 44 requests while its BEP 50
//! subscription is declined. Observe actual storage calls and RPC notices.
use super::*;

#[derive(Clone)]
struct Polling {
    hash: [u8; 20],
    outcomes: watch::Receiver<(u8, u8)>,
    calls: Arc<Mutex<Vec<Operation>>>,
}

#[tonic::async_trait]
impl UpdateNetwork for Polling {
    async fn newer(
        &self,
        key: [u8; 32],
        salt: &[u8],
        since: Option<i64>,
    ) -> Result<Option<MutableItem>> {
        assert_eq!(key, sample(0, self.hash)?.public_key());
        assert_eq!(salt, b"salt");
        self.calls.lock().unwrap().push(Operation::Get(since));
        match self.outcomes.borrow().0 {
            0 => Ok(None),
            1 => Ok(Some(sample(0, self.hash)?)),
            2 => Ok(Some(sample(1, self.hash)?)),
            _ => anyhow::bail!("GET unavailable"),
        }
    }

    async fn listen(
        &self,
        _key: [u8; 32],
        _salt: &[u8],
    ) -> Result<watch::Receiver<Option<MutableItem>>> {
        anyhow::bail!("BEP 50 requires a listening DHT node")
    }

    async fn announce(&self, item: &MutableItem) -> Result<usize> {
        self.calls
            .lock()
            .unwrap()
            .push(Operation::Put(item.clone()));
        anyhow::bail!("consumer cannot issue an initial publication")
    }

    async fn renew(&self, item: &MutableItem) -> Result<usize> {
        assert_eq!(&sample(item.sequence(), self.hash)?, item);
        self.calls
            .lock()
            .unwrap()
            .push(Operation::Renew(item.clone()));
        match self.outcomes.borrow().1 {
            0 => Ok(1),
            1 => Ok(0),
            _ => anyhow::bail!("storage unavailable"),
        }
    }
}

impl Polling {
    async fn observe(&self, db: &OwnDb, stream: &mut Subscription) -> Result<Value> {
        let mut warnings = 0;
        let mut copies = -1;
        let mut selected = false;
        // One poll can yield both a GET error and a renewal report. Drain
        // all responses until the stream is waiting for another tick.
        while let Ok(next) = time::timeout(Duration::from_millis(200), stream.next()).await {
            let notice = next.context("subscription ended during outage")??;
            if !notice.warning.is_empty() {
                warnings += 1;
            } else {
                assert_eq!(notice.info_hash, hex::encode(self.hash));
                if let Some(count) = notice.storage_replies {
                    assert_eq!(copies, -1);
                    copies = i64::try_from(count)?;
                } else {
                    assert!(!selected);
                    selected = true;
                }
            }
        }
        let head = source("")?
            .saved(db)
            .await?
            .as_ref()
            .map_or(-1, Revision::sequence);
        let mut since = None;
        let mut renewed = None;
        let mut put = false;
        for operation in self.calls.lock().unwrap().drain(..) {
            match operation {
                Operation::Get(query) => assert!(since.replace(query.unwrap_or(-1)).is_none()),
                Operation::Renew(item) => assert!(renewed.replace(item.sequence()).is_none()),
                Operation::Put(_) => put = true,
            }
        }
        Ok(json!({
            "head":head,"since":since.unwrap_or(-1),"get":since.is_some(),"put":put,
            "refresh":renewed.is_some(),"renewed":renewed.unwrap_or(-1),
            "copies":copies,"warnings":warnings,"selected":selected,
        }))
    }
}

#[tokio::test]
#[ignore = "requires spock"]
async fn spock_bep_0046_polling_without_push() -> Result<()> {
    // First schedule activates sequence zero at startup. GET and renewal
    // both fail at one hour, then ordinary polls and a redundant renewal
    // continue. The second acquires its first item exactly at one hour.
    for schedule in [
        [
            (1, 0),
            (0, 0),
            (1, 0),
            (0, 0),
            (3, 2),
            (0, 0),
            (0, 0),
            (0, 0),
            (0, 1),
        ],
        [
            (3, 0),
            (0, 0),
            (3, 0),
            (0, 0),
            (1, 0),
            (2, 0),
            (1, 0),
            (0, 0),
            (3, 0),
        ],
    ] {
        let db = OwnDb::connect_in_memory().await?;
        let hash = registered(&db, false).await?;
        let (actions, outcomes) = watch::channel((0, 0));
        let network = Polling {
            hash,
            outcomes,
            calls: Default::default(),
        };
        let coordinator = Downloads::new(
            db.clone(),
            Arc::new(TrackerClient::new()),
            Default::default(),
            [1; 20],
            std::num::NonZeroU16::new(6881),
        );
        let updates = Updates::new(
            network.clone(),
            db.clone(),
            Arc::new(tokio::sync::Mutex::new(coordinator)),
        );
        let directory = tempfile::tempdir()?;
        let mut stream = updates
            .follow(source("&so=1")?, directory.path().into())
            .await?;
        let (head, _) = snapshot(&source("")?, &db).await?;
        let mut run = vec![json!({"state":{"head":head}})];
        for (index, (reply, renewal)) in schedule.into_iter().enumerate() {
            actions.send_replace((reply, renewal));
            let (action, args) = if index == 0 {
                ("start", json!([false, reply]))
            } else {
                advance(15).await;
                ("tick", json!([reply, renewal]))
            };
            let state = network.observe(&db, &mut stream).await?;
            run.push(json!({"action":action,"args":args,"state":state}));
        }
        conformance::trace_model("bep_0046_clock", 46, run);
        assert_eq!(db.selected_files(&hash).await?, [1].into_iter().collect());
    }
    Ok(())
}
