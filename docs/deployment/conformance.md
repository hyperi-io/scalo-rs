# Delivery conformance

`scalo::deployment::test_support::conformance` checks the one property at-least-once delivery promises: every record whose source acknowledgement was released either arrived at the sink or was counted as dead-lettered or dropped. It runs in `cargo test` with no broker. Add `scalo` to `[dev-dependencies]` with `deployment-test-support`, `transport` and `worker-batch`.

A plain "did it arrive" check cannot tell a lost record from one that was never acknowledged, and it passes a pipeline that counts a dropped ack handle as delivered. The harness keeps a `Ledger` of what was acknowledged, arrived, dead-lettered and dropped, keyed by a marker in each JSON record (`conformance_marker`). `Verdict::lost` names every acknowledged marker that is unaccounted for. Duplicates are counted in `Verdict::duplicates` and never fail a run.

## Calling it

Wrap the app's pipeline in a closure the harness calls once per instance. A restart is a new call. The closure gets the source, a fault-injecting sink, the ledger, and a shutdown token to stop on:

```rust,ignore
use scalo::deployment::test_support::conformance::{Case, Fault};

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn every_acknowledged_record_arrives() {
    for fault in Fault::ALL {
        let verdict = Case::new(fault)
            .run_pull(|source, sink, ledger, shutdown| async move {
                my_app::run(&*source, &*sink, &ledger, shutdown).await;
            })
            .await;
        verdict.assert_lossless();
        assert_eq!(verdict.unacknowledged, 0, "{fault:?}: {verdict:?}");
    }
}
```

`run_pull` feeds a `PullSource`: a partitioned log with cumulative per-partition commits, as a Kafka topic has. A restarted instance reads from the committed offsets. `run_push` feeds a `PushSource`, which behaves as a gRPC or HTTP server does. Its client resends each request until it is answered with success. The source holds each answer until `release` once armed, and answers at enqueue when it is not armed.

`Case` builds it armed, as an app that releases every token must build its push transport (`GrpcTransport::builder(&cfg).armed(true)`, `AnyReceiver::from_config_armed(key)`). A source armed only when its pipeline starts answers whatever arrived before that at enqueue, and a kill loses those records. `Case::push_armed(false)` runs the unarmed default. An app whose dead-letter or filter path accounts for a record records it with `ledger.dead_lettered(marker)` or `ledger.dropped(marker, reason)`.

## Faults

Each fault is keyed on the middle marker, so it lands at the same point however fast the pipeline runs. A case whose fault never landed panics, because it proved nothing.

| `Fault` | At the marker |
| --- | --- |
| `GracefulStop` | shutdown fires mid-send, and the send completes |
| `KillMidBatch` | the pipeline task is aborted while that send is in flight |
| `DownstreamRefusing` | the sink rejects sends for 300 ms |
| `RejectMidStream` | the sink rejects that record for good |
| `TwoInstances` | the instance holding that send is killed |

`DownstreamRefusing` starts at that send. `RejectMidStream` keeps rejecting until the restart, after the records before it landed. In `TwoInstances` two instances share the source, and the other takes over.

After the fault the harness restarts one instance and waits until everything is acknowledged or 30 s pass (`Case::drain_within`). `Verdict::unacknowledged` counts what the source still holds at the end, which is not loss.

`FaultSink`, `PullLog` and `PushSource` are public, so an app can build its own case from the same pieces. scalo's own run is `crates/scalo/tests/integration/conformance.rs`: the engine pipeline builder over a pull source, and a hand-rolled `SourceAck` loop over a push source.
