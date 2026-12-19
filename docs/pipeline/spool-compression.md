# Spool Compression

How a [spool](spool.md) and a tiered sink's spill compress their records, why zstd level 3 is the level to start at, and how to choose a codec for a host.

---

## Compression

Each record is compressed on its own before it is written, and decompressed inside `recv`, `pop_front` and `peek` through scalo's compression layer, its contexts reused. A `Spool` stores records uncompressed until `compress: true` turns on zstd at `compression_level` (default 3). The tiered sink's spill compresses with zstd level 3 by default, under any codec its `compression` names.

Each record's prefix names the codec it was written with, so a change applies to new records and the ones already queued still read.

---

## Why zstd level 3

A spool is a supporting job. It catches records when the next stage can't keep up, and the app it lives in has real work to do. So its codec has to save disk without taking the CPU the app needs.

zstd level 3 is that middle ground for records of a kilobyte or more. The spool compresses each record on its own, so the saving depends on record size. Measured on a quiet bare-metal host with a fast local SSD, one record per send, 1.1 GB written:

Megabytes written to disk:

| Record size | none [MB] | lz4 [MB] | zstd 3 [MB] |
| --- | ---: | ---: | ---: |
| 200 B | 1,203 | - | 1,068 |
| 1 KiB | 1,099 | 746 | 560 |
| 16 KiB | 1,075 | - | 276 |

CPU seconds per GB of records in:

| Record size | none [s] | lz4 [s] | zstd 3 [s] |
| --- | ---: | ---: | ---: |
| 200 B | 4.0 | - | 24.8 |
| 1 KiB | 1.2 | 3.2 | 9.0 |
| 16 KiB | 0.4 | - | 3.9 |

At 1 KiB zstd 3 halves what reaches the disk, and at 16 KiB it writes a quarter. At 200 B it saves about a tenth for six times the CPU, which isn't worth it. On that host the disk was never the limit. Once compression was on, the spool was bound by CPU.

---

## Choosing a codec

Think about which resource is short first. On the tiered sink, set `compression: {codec: ..., level: ...}`. A `Spool` takes `compress` and `compression_level`, zstd only.

- Disk short: capacity (the volume fills), throughput (MB/s) or IOPS (a cloud volume's provisioned limits). Each is a trade of CPU for disk. A higher zstd level stores fewer bytes, so the same volume holds a longer outage, the same MB/s carries more records, and fewer blocks are written. Each step up costs noticeably more CPU for a few percent saving, so check the spool metrics named at the end of this section before and after.
- CPU short (the receiver at full ingest is the usual case): lz4 on the tiered sink, or zstd level 1. You write more bytes, and the app keeps its CPU.
- Small records, a few hundred bytes each: compressed one at a time they save little, so leave `compress` off on a `Spool`, which takes zstd or nothing. The tiered sink compresses a whole batch of spills as one body ([tiered-sink-spill.md](tiered-sink-spill.md#batched-spills)), which gets small records nearer the ratio of large ones.
- `none` suits a fast local disk with plenty of room.

`spool_bytes_in_total{store,codec}` counts the bytes taken in, `spool_bytes_written_total{store,codec}` the bytes written to disk, and `spool_codec_microseconds_total{store,codec,op="compress"}` the time spent compressing. If compression time climbs while the app's own work slows, the codec is too expensive for that host. If written bytes climb while the disk sits at its cap, it's too cheap.

---

## Related

- [spool.md](spool.md) -- the queue and its configuration
- [spool-durability.md](spool-durability.md#metrics) -- the series a spool reports
- [../compression.md](../compression.md) -- the compression layer and its codecs
