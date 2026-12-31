# Signed files

`transport-signed-files` carries records in numbered, signed files, for a link that takes only files one way: a data diode with a file copier, removable media or a copy job. It builds on Linux and macOS.

```yaml
transport:
  output:
    type: signed-files
    delivery: flush                # or none: nothing says a file arrived
    signed_files:
      path: /var/lib/relay/files   # a copy job reads its outbox/
      site: north-1
      signing_key_file: /etc/relay/site.key
  input:
    type: signed-files
    signed_files:
      listen:
        path: /srv/incoming        # where the copies land
        state_path: /var/lib/reader/signed-files
        sites:
          north-1: /etc/reader/north-1.pub
```

Each site has a key pair, made with OpenSSL 3.5 or later. The private key stays with the sender:

```bash
openssl genpkey -algorithm ML-DSA-87 -out site.key
openssl pkey -in site.key -pubout -out north-1.pub
```

---

## Guarantees

- `Ok` from a send means every record is in a file synced to the sender's disk, or was dropped by a rule in `filters_out`. Nothing says that a file arrived.
- The reader gives out a record only from a file its site signed. It checks a private copy, so a file changed while it's read is never used.
- Every file has a number. The reader names each one missing or damaged, up to the highest number a file or signed list has shown it.
- A file the reader can use is delivered at least once. A restart, a record released as `Errored` or a restored backup can bring the whole file again.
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
| `max_record_bytes` | 16777216 | largest record as a line of the file |
| `keep_hours` | 72 | how long a file stays in `outbox/` |
| `max_kept_bytes` | - | most bytes of files in `outbox/`, the oldest going first |
| `drop_sent_when_full` | false | on a full disk, delete files copied to `pickup_path` |
| `list_interval_ms` | 3600000 | how often it lists what it has sent |
| `filters_out` | - | outbound filters |

- A copy job reads `path/outbox/`, in any order and as often as you like, and removes nothing. For a tool that takes files away, set `pickup_path`.
- The sender keeps a little over `max_unpacked_bytes` of the disk for the next file, where the filesystem can hold space. While the disk has no room to keep it, a send answers `RetryAfter`. With `drop_sent_when_full`, which needs `pickup_path`, files already copied to `pickup_path` leave `outbox/` first, the oldest first, if they make enough room. The signed list has room made for it the same way. Where the filesystem can't hold space, none go for the next file.
- `max_kept_bytes` is checked before each send, so a block's own files can pass it. The signed lists don't count.
- With `pickup_path` set, a file stays until it's copied there. While `max_kept_bytes` is full of files not copied yet, a send answers `RetryAfter` too.
- A record whose line in the file is over `max_record_bytes` or `max_unpacked_bytes` is dead-lettered (`FilteredDlq`).
- A signed list goes out each `list_interval_ms` and at `close`. It shows the reader files that never came after the last one that did.
- Two senders never share a `site` or a `path`.
- Never restore `path` from a backup. Start with an empty one, then accept the new start at the reader.

---

## Receiving

Each record arrives as it was sent, key, headers and timestamp included. The reader sets the `site` header itself and drops any the record came with. A file is finished once every record in it is released, and one released as `Errored` brings the whole file again. So the reader needs acknowledgements on, which is the default.

| `signed_files.listen` key | Default | What it does |
| --- | --- | --- |
| `path` | required | the folder files arrive in |
| `state_path` | required | what has been read, on a volume that outlives the pod |
| `sites` | required | each site's public key file, in PEM |
| `scan_interval_ms` | 1000 | how often it looks at the folder |
| `settle_ms` | 3600000 | how long after the reader hears of a file it's missing |
| `quiet_ms` | 7200000 | how old a site's newest list can be |
| `max_open_files` | 4 | files read at once |
| `max_record_bytes` | 16777216 | largest record as a line of the file |
| `delete_finished` | false | delete a file from `path` once it's finished |
| `recv_timeout_ms` | 100 | how long `recv` waits for a first record |
| `filters_in` | - | inbound filters |

- `state_path` needs room for a copy of each file being read. A file with no room for its copy waits for the copies in hand to go, and the files after it wait too. With none in hand it's passed over as `NoRoom`, the receiver is unhealthy until it fits, and the others are read.
- Set `max_open_files` above the number of sites. A site takes half the places at most, rounded up. Past its first file it leaves one for each other site with files waiting and none open, and one spare. So while the app holds on to files, sites already waiting and one that comes later have a place. With more busy sites than places, they take turns.
- A key file can hold several keys and is read at the start. To replace a key, add the new one here and restart the reader before the sender uses it.
- A record's line is JSON. A payload that isn't text takes a third more than its size, and text that isn't JSON on one line up to six times. One line over the reader's `max_record_bytes` makes the whole file `Invalid`, so never set the sender's above it.
- A file that fails is tried again after a second and then up to 10 minutes apart (1 minute for `NoRoom`), or as soon as it changes.
- The reader deletes nothing from the folder unless `delete_finished` is on ([below](#deleting-what-was-read)). `finished` gives the numbers you can delete. It leaves out one whose file here has other content still to be read, once the reader has looked at that file. So delete nothing of a site whose `path` went back to an old copy until its new files are read.

---

## Deleting what was read

- With `delete_finished` the reader deletes a finished file, its data and then its manifest. It reads both again first, so other content under a finished number is read, not deleted, unless it lands during the delete. Data that's missing, or isn't what the manifest signed, has `settle_ms` to come right before the file goes. Signed lists, files no site signed and any other name stay.
- Only one reader may use a folder with `delete_finished` on. A copy job that sends a file again has it deleted again, not read again.
- A folder the reader can't write to fails the start with `delete_finished` on. A delete that fails later is tried again up to 10 minutes apart, and the receiver is unhealthy until it works. Reading carries on.

---

## When files are missing

`SignedFileReceiver::gaps` has each run of numbers missing for longer than `settle_ms`, and why. An app built from config gets the receiver from `AnyReceiver::SignedFiles`.

| State | What to do |
| --- | --- |
| `Absent`, `Incomplete`, `Damaged` | copy the file again from the site's `outbox/` |
| `Invalid` | raise `max_record_bytes` or update the reader |
| `Failed` | find the `Errored` record or the disk fault |
| `NoRoom` | free space on the disk of `state_path` |
| `InHand` | release the records the app still has |

- A file the site no longer has is lost. `close_gap` takes a gap off the list with your reason. A file in it is still read if it comes later.
- A site whose sender starts again with an empty `path` counts from 1 under a new generation. Its files are read at once. `sites` shows the new start as `is_unaccepted` until you call `accept_generation`. What the old one is missing stays in `gaps`.

| Metric | What it counts |
| --- | --- |
| `signed_files_missing{site}` | files missing now |
| `signed_files_site_quiet{site}` | 1 while the newest list is older than `quiet_ms` |
| `signed_files_read_total{site}` | files read and released |
| `signed_files_rejected_total{reason}` | files and lists that couldn't be used, each tried again |
| `signed_files_conflicts_total{site}` | a number used again for other content |
| `signed_files_deleted_total{site}` | finished files deleted, with `delete_finished` |
| `signed_files_dropped_early_total` | files deleted before `keep_hours`, for want of room |

The reasons are `incomplete`, `damaged`, `invalid`, `failed` and `no_room`. Files of a site with no key here are passed over. A site that has one and signs with another shows as `damaged`. The log says so for each file, or once for the site while nothing of that start of its sender was ever read. Alert on `signed_files_missing` and `signed_files_site_quiet`. A rise in `signed_files_conflicts_total` means a site's `path` went back to an old copy, or its key is used elsewhere.
