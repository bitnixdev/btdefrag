use super::*;
use axum::http::StatusCode;

#[tokio::test]
#[ignore = "requires spock"]
async fn spock_bep_0036_refresh() -> Result<()> {
    let listener = TcpListener::bind("127.0.0.1:0").await?;
    let url = format!("http://{}/feed", listener.local_addr()?);
    let response = Arc::new(AtomicUsize::new(0));
    let reply = response.clone();
    let app = Router::new().route("/feed", get(move || {
        let kind = reply.load(SeqCst);
        async move {
            match kind {
                2 => (StatusCode::SERVICE_UNAVAILABLE, String::new()),
                3 => (StatusCode::NOT_FOUND, String::new()),
                4 => (StatusCode::OK, "<broken>".into()),
                5 => (StatusCode::REQUEST_TIMEOUT, String::new()),
                6 => (StatusCode::TOO_MANY_REQUESTS, String::new()),
                _ => {
                    let count = match kind { 0 => 1, 1 => 2, _ => 0 };
                    let items = (1..=count).map(|id| {
                        format!("<item><title>{id}</title><link>https://feed.invalid/{id}</link></item>")
                    }).collect::<String>();
                    let channel = format!("<rss><channel><ttl>2</ttl>{items}</channel></rss>");
                    (StatusCode::OK, channel)
                }
            }
        }
    }));
    let server = tokio::spawn(async move { axum::serve(listener, app).await.unwrap() });
    let tracker = TrackerClient::new();
    for steps in [
        &[0, 2, 2, 5, 6, 0, 1, 2, 1, 3][..],
        &[7, 2, 0, 4],
        &[2],
        &[5],
        &[6],
        &[3],
    ] {
        let request = ReadRssRequest {
            url: url.clone(),
            watch: true,
            ..Default::default()
        };
        let mut reader = Subscription::from_request(request, &tracker, None)?.loopback();
        let mut run = vec![json!({"state":{"known":reader.seen.ids.len()}})];
        for &kind in steps {
            response.store(kind, SeqCst);
            let now = reader.deadline.unwrap_or_else(Instant::now);
            if let Some(due) = reader.deadline {
                let early = due - std::time::Duration::from_nanos(1);
                assert!(reader.poll(early).await?.is_none());
                assert_eq!(reader.deadline, Some(due), "early poll moved the deadline");
            }
            let outcome = reader.poll(now).await;
            let failed = outcome.is_err();
            let mut listed = Vec::new();
            if let Ok(Some(feed)) = outcome {
                for item in feed.entries {
                    let result = item.deliver(&mut reader, feed.seconds).await;
                    listed.push(result.title.parse::<u8>()?);
                }
            }
            let wait = reader
                .deadline
                .map_or(0, |due| due.saturating_duration_since(now).as_secs());
            run.push(json!({"action":"fetch","args":[kind],"state":{
                "known":reader.seen.ids.len(),"listed":listed,"wait":wait,"failed":failed
            }}));
            if failed {
                break;
            }
        }
        conformance::trace_model("bep_0036_refresh", 36, run);
    }
    server.abort();
    Ok(())
}
