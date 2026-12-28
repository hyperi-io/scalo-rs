# Pipeline

The hot path: what happens to a batch between arriving on a transport and landing at its destination. A stage that can't keep up applies backpressure upstream. With a tiered sink configured, a sink that fails transiently spills to disk, and with a DLQ configured, a record no sink can take goes there. A disabled DLQ counts and logs the drop.

| Fact | Value |
| --- | --- |
| Default | off, every stage is a feature |
| Features | one per stage, listed in feature-flags.md |
| Built by | `ServiceRuntime` (pool, engine), the app (sinks, DLQ) |
| Delivery | set by source acks and sink confirmation |

The stage features are `worker-batch`, `worker-pool`, `tiered-sink`, `sink-stack`, `spool` and `dlq` ([feature-flags.md](../feature-flags.md)). The effective delivery guarantee for each source and sink pair is in [batch-engine-run-loops.md](batch-engine-run-loops.md#delivery-guarantee-the-pipeline-builder).

The batch engine hands processed records to the app's sink, a tiered sink or a sink stack around a transport sender, and two side paths carry spool writes and dead letters.

```mermaid
flowchart LR
    accTitle: L4 Detail -- Pipeline stages
    accDescr: A transport receiver hands batches to the BatchEngine, which runs the transform on the worker pool. The app's sink is a TieredSink or a sink stack around a transport sender, which delivers to the destination. The TieredSink spills to the spool when its sink fails, and the engine writes dead letters to the DLQ.

    receiver["Transport<br/>receiver"]
    engine[["BatchEngine"]]
    tiered[["TieredSink"]]
    stack[["Sink stack"]]
    dlq[("DLQ")]
    sender["Transport<br/>sender"]
    spool[("Spool")]
    destination["Destination"]

    receiver --> engine
    engine --> tiered
    engine --> stack
    engine -.-> dlq
    tiered --> sender
    tiered -.-> spool
    stack --> sender
    sender --> destination

    classDef default fill:#F8FAFC,stroke:#64748B,stroke-width:1px,color:#0F172A
    classDef store fill:#DDF3EC,stroke:#00785A,stroke-width:1px,color:#0B3327
    classDef error fill:#FBE3D6,stroke:#C2410C,stroke-width:1px,color:#4A1A05
    classDef ext fill:#EEF0F2,stroke:#6B7280,stroke-width:1px,stroke-dasharray:4 3,color:#1F2937
    class spool store
    class dlq error
    class destination ext
```

*Figure 1. L4 Detail -- Pipeline stages. The paths to the spool and the DLQ are the spill and the dead letters `with_dlq` writes.* Up: [L3 Components -- scalo](../architecture.md). Down: [L4 Detail -- Batch engine stages](batch-engine.md), [L4 Detail -- Tiered sink delivery](tiered-sink.md), [L4 Detail -- Sink stack layer order](sink-stack.md).

The engine runs the transform on the `AdaptiveWorkerPool`. A tiered sink and a sink stack are two ways to wrap the sender: the tiered sink adds the spill and a circuit breaker, the sink stack timeouts, limits and retries. The tiered sink's drain sends the spill back through the sender and writes the dead letters it can't deliver to the DLQ.

Processing a batch:

| Doc | Covers |
| --- | --- |
| [batch-engine.md](batch-engine.md) | SIMD parse, pre-route filter, field interning |
| [batch-engine-run-loops.md](batch-engine-run-loops.md) | the async run loops, shutdown, the pipeline builder |
| [worker-pool.md](worker-pool.md) | `AdaptiveWorkerPool`, pressure-based scaling |
| [strmatch.md](strmatch.md) | grippo's regex to fast-path matcher, re-exported |
| [parse.md](parse.md) | grippo's parse driver, configured from the cascade |
| [grippo.md](grippo.md) | grippo re-exported as `scalo::grippo` |
| [rules.md](rules.md) | first-match rules that set target fields |
| [scaling.md](scaling.md) | `ScalingPressure`, KEDA external scaler signal |

Delivering it:

| Doc | Covers |
| --- | --- |
| [acknowledgements.md](acknowledgements.md) | when a source's acknowledgement is released |
| [acknowledgements-dlq.md](acknowledgements-dlq.md) | dead letters and a block answered `FilteredDlq` |
| [tiered-sink.md](tiered-sink.md) | resilient delivery, disk spillover, circuit breaker |
| [tiered-sink-drain.md](tiered-sink-drain.md) | the background drain, its dead letters, a codec change |
| [tiered-sink-spill.md](tiered-sink-spill.md) | spool sizing, `when_full`, sync, batching, acks |
| [tiered-sink-metrics.md](tiered-sink-metrics.md) | the tiered sink's series and alerts |
| [sink-stack.md](sink-stack.md) | timeout / load-shed / concurrency / retry / rate-limit |
| [spool.md](spool.md) | disk-backed async FIFO |
| [spool-durability.md](spool-durability.md) | recovery, locks, quarantine, full disk, format upgrades |
| [spool-hold.md](spool-hold.md) | hold a record that can't be read until it's set aside |
| [store-and-forward.md](store-and-forward.md) | sync records to disk before answering, then send them on |
| [spool-compression.md](spool-compression.md) | codecs and how to choose one |
| [dlq.md](dlq.md) | file, Kafka and HTTP backends |
| [dlq-delivery.md](dlq-delivery.md) | queue admission, `flush`, confirmed writes, shutdown |
| [dlq-kafka.md](dlq-kafka.md) | the Kafka backend's acknowledgement barrier |
| [dlq-entry.md](dlq-entry.md) | the entry format and the payload cap |

For why the pipeline throttles the way it does, read [../backpressure.md](../backpressure.md) first.
