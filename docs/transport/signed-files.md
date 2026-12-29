# Signed files

`transport-signed-files` carries records in numbered, signed files, for a link that takes only files one way: a data diode with a file copier, removable media or a copy job. It builds on Linux and macOS.

```yaml
transport:
  output:
    type: signed-files
    delivery: flush                # required: nothing says a file arrived
    signed_files:
      path: /var/lib/relay/files   # a copy job reads its outbox/
      site: north-1
      signing_key_file: /etc/relay/site.key
  input:
    type: signed-files
    signed_files:
      listen:
        path: /srv/incoming        # where the copies land, never written
        state_path: /var/lib/reader/signed-files
        sites:
          north-1: /etc/reader/north-1.pub
```

---

## Guarantees

- `Ok` from a send means every record is in a file synced to the sender's disk. Nothing says that it arrived.
- The reader gives out a record only from a file its site signed. It checks a private copy, so a file changed while it's read is never used.
- Every file has a number. The reader names each number that never came or came damaged.
- Delivery is at least once. A restart, a record released as `Errored` or a restored backup can bring a whole file again.
- The files are signed and not encrypted. Who can read the folder can read the records.

---

## Sending

Each block becomes one file, or several when it's over `max_unpacked_bytes`. Many small sends make many small files. `StoreForward::open_gathering` in front gathers them, to 64 MiB or a minute's worth for example ([store-and-forward.md](../pipeline/store-and-forward.md)).

| `signed_files` key | Default | What it does |
| --- | --- | --- |
| `path` | required | the sender's own directory |
| `site` | required | the name the reader knows it by, `a-z`, `0-9` and `-` |
| `signing_key_file` | required | the ML-DSA-87 private key, PKCS#8 in PEM |
| `pickup_path` | - | a folder each file is copied to once |
| `max_unpacked_bytes` | 268435456 | most bytes in a file, before compression |
| `keep_hours` | 72 | how long a file stays in `outbox/` |
| `max_kept_bytes` | - | most bytes kept, the oldest going first |
| `list_interval_ms` | 3600000 | how often it lists what it has sent |
| `filters_out` | - | outbound filters |

- A copy job reads `path/outbox/` and removes nothing. For a tool that takes files away, set `pickup_path`.
- Copy the files in any order and as often as you like.
- The sender keeps `max_unpacked_bytes` of the disk for the next file. On a full disk a send answers `RetryAfter`.
- A record over `max_unpacked_bytes` is dead-lettered (`FilteredDlq`).
- A signed list goes out each `list_interval_ms` and at `close`. It shows the reader files that never came after the last one that did.
- Two senders never share a `site` or a `path`.
- Never restore `path` from a backup. Start with an empty one, then accept the new start at the reader.

---

## Receiving

Each record arrives as it was sent, key, headers and timestamp included, with its site in a `site` header. A file is finished once every record in it is released, so the reader needs acknowledgements on, which is the default.

| `signed_files.listen` key | Default | What it does |
| --- | --- | --- |
| `path` | required | the folder files arrive in |
| `state_path` | required | what has been read, on a volume that outlives the pod |
| `sites` | required | each site's public key file, in PEM |
| `scan_interval_ms` | 1000 | how often it looks at the folder |
| `settle_ms` | 3600000 | how long a file has to arrive before it's missing |
| `quiet_ms` | 7200000 | how old a site's newest list can be |
| `max_open_files` | 4 | files read at once, half of them for one site |
| `max_record_bytes` | 16777216 | largest record |
| `recv_timeout_ms` | 100 | how long `recv` waits for a first record |
| `filters_in` | - | inbound filters |

- `state_path` needs room for a copy of each file being read.
- A key file can hold several keys. To replace a key, add the new one here before the sender uses it.
- A file that fails is tried again after a second and then up to 10 minutes apart, or as soon as it changes.
- The reader never deletes from the folder. `finished` gives the numbers you can delete.

---

## When files are missing

`SignedFileReceiver::gaps` has each run of numbers missing for longer than `settle_ms`, and why:

| State | What to do |
| --- | --- |
| `Absent`, `Incomplete`, `Damaged` | copy the file again from the site's `outbox/` |
| `Invalid` | the reader is older than the sender, or a record is over `max_record_bytes` |
| `Failed`, `InHand` | the app hasn't released its records |

- A file the site no longer has is lost. `close_gap` takes its number off the list with your reason. The file is still read if it comes later.
- A site whose sender starts again with an empty `path` counts from 1 under a new generation. Its files are read at once. `accept_generation` says you meant it.

| Metric | |
| --- | --- |
| `signed_files_missing{site}` | files missing now |
| `signed_files_site_quiet{site}` | 1 while the newest list is older than `quiet_ms` |
| `signed_files_read_total{site}` | files read and released |
| `signed_files_rejected_total{reason}` | files that couldn't be used, each tried again |
| `signed_files_conflicts_total{site}` | a number used again for other content |
| `signed_files_dropped_early_total` | files deleted for `max_kept_bytes` before `keep_hours` |

Alert on `signed_files_missing` and `signed_files_site_quiet`. A rise in `signed_files_conflicts_total` means a site's `path` went back to an old copy, or its key is used elsewhere.
