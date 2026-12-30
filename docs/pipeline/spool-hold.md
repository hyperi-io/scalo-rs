# Spool Hold

`on_corruption: hold` is for a caller of [`Spool`](spool.md) that must account for every record. A front record that fails its CRC, won't decode or can't be read stays there. The one exception is a damaged tail met [at open](#at-open), which is copied and cut off. A tiered sink rejects `hold` with `SpoolOpen`.

---

## Setting a record aside

`peek`, `pop`, `pop_front`, `pop_front_into` and `recv` return the error while the record can't be read. Set a damaged one aside to move past it. A host error, such as no file handles left, clears once its cause is fixed.

This loop delivers each record before it takes it. A failed delivery loses none. A failed `pop` delivers the record again, and after a kill so do the last [250 records, or 350 ms of them](spool-durability.md#flushing-and-restart):

```rust
loop {
    match spool.peek().await {
        Ok(Some(record)) => {
            deliver(record).await?;
            spool.pop().await?;
        }
        Ok(None) => break,
        Err(error) => {
            tracing::error!(%error, "the front record can't be read");
            if let Some(aside) = spool.set_front_aside().await? {
                report(&aside);
            }
        }
    }
}
```

`set_front_aside()` keeps the bytes in a new `corrupt-*` subdirectory, syncs them, then saves the read position. It counts in `spool_quarantined_total` as `trigger="set_aside"`. It returns a `SetAside`: the kept file's `path`, the record's `offset`, its `stored_bytes` and `whole_segment`. It blocks its thread for the disk syncs. It also walks the queue's record headers where `whole_segment` is true, or where it moved the last record. What it keeps depends on the damage:

| The front record | Kept | Next read |
| --- | --- | --- |
| Fails its CRC or won't decode | Its stored bytes, `<segment>-<offset>.entry` | The next record |
| Its body can't be read | Its segment, `<n>.q` | The next record |
| Its length is damaged, unreadable or too short | Its segment, `<n>.q` | The next segment |
| Its segment ends too soon, or lacks its end marker | Its segment, `<n>.q` | The next segment |

- In the last two rows `whole_segment` is true: the records behind it in that segment are in the file and aren't delivered.
- `offset` is where the record starts in its segment. A `.q` file also has the records before it, which the queue already delivered.
- A segment is kept by a hard link. On a filesystem with none it's renamed, and an unreadable body then takes the rest of its segment too.
- It returns `None` and moves nothing when the queue is empty or the front record can be read. A read error that has cleared costs nothing.
- `clear()` drops every record, damaged ones too, and keeps no copy.

---

## When a record can't be set aside

- An error, a full disk included, leaves the record at the front. So does a host with no memory or file handles to read it with. Call `set_front_aside()` again once the cause is fixed.
- The copy is removed, unless the read position can't be put back. The next call then keeps a second copy. A restart before that call may read on past the record, so don't delete the first one.
- A kill between the copy and the save leaves the record at the front and an extra copy.
- On a filesystem with no hard links, a kill after the rename reads on from the next segment. The `corrupt-*` file is then the only copy, with no `set_aside` count for it. A read position that can't be saved or put back doesn't stop the move there, and is logged.

---

## At open

A last record that fails its CRC or runs past its segment is copied into a `corrupt-*` subdirectory before it's cut off. `spool_quarantined_total` counts it as `trigger="failed_tail"`, one warn names the copy, and no read returns an error for it. It can be a write a kill or a power loss cut short. A damaged length in the newest segment is met here too: the segment from it on is copied, then cut off, as `trigger="damaged_header"`. On a disk with no room for the copy nothing is cut. The queue then opens on a new segment, if the disk has room for that file, and a read meets the damage where it is.

`len()` and `queued_bytes()` can't count records behind a damaged length or in a segment that can't be read, so read until `peek` or `pop_front` returns `None`, setting each damaged record aside on the way. The two caps don't count them either, so the queue can hold that much more.

A queue that won't open is an error, and none of it is moved aside. An unreadable newest segment is one, and so is a host error such as a denied permission. The tail of the newest segment may already have been copied and cut off by then.

---

## Related

- [spool.md](spool.md) -- the queue, its layout and its API
- [spool-durability.md](spool-durability.md#quarantine-and-damaged-records) -- the `quarantine` and `fail` policies
- [`../../crates/scalo/src/sub/spool/kept.rs`](../../crates/scalo/src/sub/spool/kept.rs) -- the kept files
