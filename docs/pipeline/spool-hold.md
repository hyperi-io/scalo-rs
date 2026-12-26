# Spool Hold

`on_corruption: hold` is for a caller of [`Spool`](spool.md) that must account for every record. A front record that fails its CRC, won't decode or can't be read stays there. A tiered sink refuses it with `SpoolOpen`.

---

## Setting a record aside

`peek`, `pop`, `pop_front`, `pop_front_into` and `recv` return the error until the caller moves past the record. This loop delivers each record before it takes it, so a failed delivery loses none. A failed `pop` or a kill between the two delivers the record again:

```rust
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
```

`set_front_aside()` keeps the bytes in a new `corrupt-*` subdirectory, syncs them, then saves the read position. It counts in `spool_quarantined_total` as `trigger="set_aside"`. What it keeps depends on the damage:

| The front record | Kept | Next read |
| --- | --- | --- |
| Fails its CRC or won't decode | Its stored bytes, `<segment>-<offset>.entry` | The next record |
| Its body can't be read | Its segment, `<n>.q` | The next record |
| Its length is damaged, unreadable or too short | Its segment, `<n>.q` | The next segment |
| Its segment ends too soon, or lacks its end marker | Its segment, `<n>.q` | The next segment |

- In the last two rows `whole_segment` is true: the records behind it in that segment are in the file and aren't delivered.
- `offset` is where the record starts in its segment. A `.q` file also has the records before it, which the queue already delivered.
- A segment is kept by a hard link. On a filesystem with none it's renamed, and an unreadable body then takes the rest of its segment too.
- It returns `None` and moves nothing when the queue is empty or the front record can be read, so a read error that has cleared costs nothing.
- `clear()` drops every record, damaged ones too, and keeps no copy.

---

## When it fails

- An error, a full disk included, leaves the record at the front. So does a host with no memory or file handles to read it with. Call it again once the cause is fixed.
- The copy is removed, unless the read position can't be put back. The next call then keeps a second copy. A restart before that call may read on past the record, so don't delete the first one.
- A kill between the copy and the save leaves the record at the front and an extra copy.
- On a filesystem with no hard links, a kill after the rename reads on from the next segment. The `corrupt-*` file is then the only copy, with no `set_aside` count for it. A read position that can't be saved or put back doesn't stop the move there, and is logged.

---

## At open

A last record that fails its CRC or runs past its segment is copied into a `corrupt-*` subdirectory before it's cut off, counted as `trigger="failed_tail"`. It can be a write a kill or a power loss cut short. A damaged length in the newest segment is met here too: the segment from it on is copied, then cut off, as `trigger="damaged_header"`. On a disk with no room for the copy nothing is cut. The queue opens, and a read meets the damage where it is.

`len()` can't count records behind a damaged length, so read until a pop returns `None`.

A queue that won't open is an error, and nothing in it moves.

---

## Related

- [spool.md](spool.md) -- the queue, its layout and its API
- [spool-durability.md](spool-durability.md#quarantine-and-damaged-records) -- the `quarantine` and `fail` policies
- [`../../src/spool/kept.rs`](../../src/spool/kept.rs) -- the kept files
