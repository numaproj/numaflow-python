use std::env;
use std::path::PathBuf;
use std::time::{Duration, SystemTime, UNIX_EPOCH};

use numaflow::proto::session_reduce as sr_proto;
use numaflow::proto::session_reduce::session_reduce_client::SessionReduceClient;
use numaflow::proto::session_reduce::session_reduce_request::window_operation::Event;
use tokio::net::UnixStream;
use tokio::sync::mpsc;
use tokio_stream::wrappers::ReceiverStream;
use tonic::Request;
use tonic::transport::{Channel, Uri};
use tower::service_fn;

fn now_ts() -> prost_types::Timestamp {
    let now = SystemTime::now().duration_since(UNIX_EPOCH).unwrap();
    prost_types::Timestamp {
        seconds: now.as_secs() as i64,
        nanos: now.subsec_nanos() as i32,
    }
}

fn ts(seconds: i64) -> prost_types::Timestamp {
    prost_types::Timestamp { seconds, nanos: 0 }
}

/// A keyed session window over [start, end) seconds.
fn window(key: &str, start: i64, end: i64) -> sr_proto::KeyedWindow {
    sr_proto::KeyedWindow {
        start: Some(ts(start)),
        end: Some(ts(end)),
        slot: "slot-0".to_string(),
        keys: vec![key.into()],
    }
}

fn request(
    event: Event,
    windows: Vec<sr_proto::KeyedWindow>,
    value: Option<&[u8]>,
) -> sr_proto::SessionReduceRequest {
    let payload = value.map(|value| sr_proto::session_reduce_request::Payload {
        keys: windows[0].keys.clone(),
        value: value.to_vec(),
        watermark: Some(now_ts()),
        event_time: Some(now_ts()),
        headers: Default::default(),
    });
    sr_proto::SessionReduceRequest {
        payload,
        operation: Some(sr_proto::session_reduce_request::WindowOperation {
            event: event as i32,
            keyed_windows: windows,
        }),
    }
}

/// One result of a session: its keys, the count it yielded, and its window.
#[derive(Debug, PartialEq)]
struct SessionResult {
    keys: Vec<String>,
    count: i32,
    start: i64,
    end: i64,
}

/// Run one SessionReduceFn stream. Each step is sent after its delay, so that a
/// merge sees sessions that have consumed their datums.
async fn run(
    client: &mut SessionReduceClient<Channel>,
    steps: Vec<(Duration, sr_proto::SessionReduceRequest)>,
) -> Result<Vec<SessionResult>, Box<dyn std::error::Error>> {
    let (tx, rx) = mpsc::channel(16);
    tokio::spawn(async move {
        for (delay, req) in steps {
            tokio::time::sleep(delay).await;
            if tx.send(req).await.is_err() {
                return;
            }
        }
        // Dropping tx ends the request stream.
    });

    let mut resp = client
        .session_reduce_fn(Request::new(ReceiverStream::new(rx)))
        .await?
        .into_inner();

    let mut results = Vec::new();
    let mut eofs = 0;
    while let Some(r) = resp.message().await? {
        let window = r
            .keyed_window
            .expect("response must carry its keyed window");
        if let Some(res) = r.result {
            let count: i32 = String::from_utf8(res.value)
                .expect("Result value should be valid UTF-8")
                .parse()
                .expect("Result should be a number");
            println!("Received result: keys={:?} count={}", res.keys, count);
            results.push(SessionResult {
                keys: res.keys,
                count,
                start: window.start.unwrap().seconds,
                end: window.end.unwrap().seconds,
            });
        }
        if r.eof {
            eofs += 1;
        }
    }

    assert_eq!(eofs, results.len(), "Expected one EOF for each session");
    Ok(results)
}

#[tokio::main]
async fn main() -> Result<(), Box<dyn std::error::Error>> {
    // Default socket path with env/arg override
    let sock_path = env::args()
        .nth(1)
        .or_else(|| env::var("NUMAFLOW_SESSION_REDUCE_SOCK").ok())
        .unwrap_or_else(|| "/tmp/var/run/numaflow/sessionreduce.sock".to_string());

    // Connect over UDS
    let channel = tonic::transport::Endpoint::try_from("http://[::]:50051")?
        .connect_with_connector(service_fn(move |_: Uri| {
            let sock = PathBuf::from(sock_path.clone());
            async move {
                Ok::<_, std::io::Error>(hyper_util::rt::TokioIo::new(
                    UnixStream::connect(sock).await?,
                ))
            }
        }))
        .await?;

    let mut client = SessionReduceClient::new(channel);
    let t0 = now_ts().seconds;
    let no_delay = Duration::ZERO;
    // Long enough for the sessions to consume their datums before a merge.
    let settle = Duration::from_millis(500);

    // 1. Open a session, append to it, and close it.
    let w = window("key1", t0, t0 + 60);
    let results = run(
        &mut client,
        vec![
            (no_delay, request(Event::Open, vec![w.clone()], Some(b"1"))),
            (
                no_delay,
                request(Event::Append, vec![w.clone()], Some(b"2")),
            ),
            (
                no_delay,
                request(Event::Append, vec![w.clone()], Some(b"3")),
            ),
            (no_delay, request(Event::Close, vec![w], None)),
        ],
    )
    .await?;
    assert_eq!(
        results,
        vec![SessionResult {
            keys: vec!["key1".into()],
            count: 3,
            start: t0,
            end: t0 + 60,
        }],
        "open/append/close"
    );

    // 2. Merge two sessions. Only the merged session emits, with the sum of the
    // accumulators plus the datum of the merge request: 1 + 2 + 1.
    let a = window("key2", t0, t0 + 10);
    let b = window("key2", t0 + 20, t0 + 30);
    let merged = window("key2", t0, t0 + 30);
    let results = run(
        &mut client,
        vec![
            (no_delay, request(Event::Open, vec![a.clone()], Some(b"a1"))),
            (no_delay, request(Event::Open, vec![b.clone()], Some(b"b1"))),
            (
                no_delay,
                request(Event::Append, vec![b.clone()], Some(b"b2")),
            ),
            (settle, request(Event::Merge, vec![a, b], Some(b"m1"))),
            (no_delay, request(Event::Close, vec![merged], None)),
        ],
    )
    .await?;
    assert_eq!(
        results,
        vec![SessionResult {
            keys: vec!["key2".into()],
            count: 4,
            start: t0,
            end: t0 + 30,
        }],
        "merge"
    );

    // 3. Expand a session. It keeps its state and emits with the new window.
    let c = window("key3", t0, t0 + 10);
    let expanded = window("key3", t0, t0 + 20);
    let results = run(
        &mut client,
        vec![
            (no_delay, request(Event::Open, vec![c.clone()], Some(b"c1"))),
            (
                no_delay,
                request(Event::Expand, vec![c, expanded.clone()], Some(b"c2")),
            ),
            (no_delay, request(Event::Close, vec![expanded], None)),
        ],
    )
    .await?;
    assert_eq!(
        results,
        vec![SessionResult {
            keys: vec!["key3".into()],
            count: 2,
            start: t0,
            end: t0 + 20,
        }],
        "expand"
    );

    Ok(())
}
