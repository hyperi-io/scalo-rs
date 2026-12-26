# Spool Hold

`on_corruption: hold` is for a caller of [`Spool`](spool.md) that must account for every record. A front record that fails its CRC, won't decode or can't be read stays there. A tiered sink refuses it with `SpoolOpen`.

---

## Setting a record aside

`peek`, `pop`, `pop_front`, `pop_front_into` and `recv` return the error until the caller moves past the record:

```rust
match spool.pop_front().await {
    Ok(Some(record)) => deliver(record).await?,
    Ok(None) => break,
    Err(error) => {
        tracing::error!(%error, "the front record can't be read");
        if let Some(aside) = spool.set_front_aside().await? {
            report(&aside.path, aside.stored_bytes, aside.whole_segment);
        }
    }
}
```

`set_front_aside()` keeps the bytes in a new `corrupt-*` subdirectory, syncs them, then saves the read position. It counts in `spool_quarantined_total` as `trigger="set_aside"`. What it keeps depends on the damage:

| The front record | Kept | Next read |
| --- | --- | --- |
| Fails its CRC or won't decode | Its stored bytes, `<segment>-<offset>.entry` | The next record |
| Its body can't be read | Its segment, `<n>.q` | The next record |
| Its length is damaged or can't be read | Its segment, `<n>.q` | The next segment |
| A closed segment ends inside it | Its segment, `<n>.q` | The next segment |

- In the last two rows `whole_segment` is true: the records behind it in that segment are in the file and aren't delivered.
- A segment is kept by a hard link. On a filesystem with none it's renamed, and an unreadable body then takes the rest of its segment too.
- It returns `None` and moves nothing when the queue is empty or the front record can be read, so a read error that has cleared costs nothing.
- An error, a full disk included, leaves the record at the front and no copy. So does a permission or out-of-memory error reading it.
- A kill between the copy and the save leaves the record at the front and an extra copy.

---

## At open

A last record that fails its CRC is copied into a `corrupt-*` subdirectory before it's cut off, counted as `trigger="failed_tail"`. It can be a write a power loss cut short. `len()` can't count records behind a damaged length, so read until a pop returns `None`.

A queue that won't open is an error, and nothing in it moves.

---

## Related

- [spool.md](spool.md) -- the queue, its layout and its API
- [spool-durability.md](spool-durability.md#quarantine-and-damaged-records) -- the `quarantine` and `fail` policies
- [`../../src/spool/kept.rs`](../../src/spool/kept.rs) -- the kept files
