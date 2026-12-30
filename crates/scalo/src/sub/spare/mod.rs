// Project:   scalo
// File:      crates/scalo/src/sub/spare/mod.rs
// Purpose:   A thread's spare buffer, kept between uses so a warm path allocates nothing
// Language:  Rust
//
// License:   Apache-2.0
// Copyright: (c) 2026 HYPERI PTY LIMITED

//! A thread-local spare `Vec`, taken for one use and given back after it.

use std::cell::Cell;
use std::thread::LocalKey;

/// A thread's spare buffer: `thread_local! { static S: Spare<u8> = ... }`.
pub(crate) type Spare<T> = Cell<Vec<T>>;

/// The buffer `spare` holds, or an empty one when another use on this thread
/// holds it or the thread is exiting.
pub(crate) fn take<T: 'static>(spare: &'static LocalKey<Spare<T>>) -> Vec<T> {
    spare.try_with(Cell::take).unwrap_or_default()
}

/// Keep `buffer`, cleared, as `spare` when it holds more than the one there.
pub(crate) fn give_back<T: 'static>(spare: &'static LocalKey<Spare<T>>, mut buffer: Vec<T>) {
    if buffer.capacity() == 0 {
        return;
    }
    buffer.clear();
    let _ = spare.try_with(|held| {
        let kept = held.take();
        held.set(if kept.capacity() >= buffer.capacity() {
            kept
        } else {
            buffer
        });
    });
}

#[cfg(test)]
mod tests {
    use super::*;

    thread_local! {
        static SPARE: Spare<u8> = const { Cell::new(Vec::new()) };
    }

    #[test]
    fn the_larger_buffer_is_kept_cleared() {
        let mut first = take(&SPARE);
        first.extend_from_slice(&[1; 64]);
        give_back(&SPARE, first);
        let mut smaller = Vec::with_capacity(8);
        smaller.push(2);
        give_back(&SPARE, smaller);
        let kept = take(&SPARE);
        assert_eq!(kept, Vec::<u8>::new());
        assert!(kept.capacity() >= 64);
        // Taken, so the next use on this thread gets a fresh one.
        assert_eq!(take(&SPARE).capacity(), 0);
    }
}
