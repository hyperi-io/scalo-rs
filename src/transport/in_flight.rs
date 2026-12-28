// Project:   scalo
// File:      src/transport/in_flight.rs
// Purpose:   A byte budget for the request bodies a server holds at once
// Language:  Rust
//
// License:   Apache-2.0
// Copyright: (c) 2026 HYPERI PTY LIMITED

use std::sync::Arc;

use tokio::sync::{OwnedSemaphorePermit, Semaphore};

use super::error::{TransportError, TransportResult};

/// A byte budget shared by the requests a server holds at once, from the first
/// byte read to the last record handed over.
///
/// A request reserves before it reads or decodes, and one with no room is
/// refused for its sender to try again. Clones share the budget, so an app's
/// own handlers and scalo's receivers can draw on one.
///
/// ```
/// use scalo::transport::InFlightBudget;
///
/// let budget = InFlightBudget::new(1024)?;
/// let mut body = budget.try_reserve(1000).expect("room");
/// assert!(budget.try_reserve(100).is_none());
/// body.shrink_to(200);
/// assert_eq!(budget.available(), 824);
/// drop(body);
/// assert_eq!(budget.available(), 1024);
/// # Ok::<(), scalo::transport::TransportError>(())
/// ```
#[derive(Debug, Clone)]
pub struct InFlightBudget {
    free: Arc<Semaphore>,
    max_bytes: usize,
}

impl InFlightBudget {
    /// A budget of `max_bytes`.
    ///
    /// # Errors
    ///
    /// `TransportError::Config` for more bytes than a semaphore counts, an
    /// eighth of the address space.
    pub fn new(max_bytes: usize) -> TransportResult<Self> {
        if max_bytes > Semaphore::MAX_PERMITS {
            return Err(TransportError::Config(format!(
                "max_in_flight_bytes {max_bytes} is over {}",
                Semaphore::MAX_PERMITS
            )));
        }
        Ok(Self {
            free: Arc::new(Semaphore::new(max_bytes)),
            max_bytes,
        })
    }

    /// Reserve `bytes`, or `None` when they don't fit now, or pass 4 GiB.
    #[must_use]
    pub fn try_reserve(&self, bytes: usize) -> Option<InFlight> {
        acquire(&self.free, bytes).map(InFlight)
    }

    /// The bytes free now.
    #[must_use]
    pub fn available(&self) -> usize {
        self.free.available_permits()
    }

    /// The bytes it has in all. A request that needs more never fits.
    #[must_use]
    pub const fn max_bytes(&self) -> usize {
        self.max_bytes
    }
}

/// Bytes reserved from an [`InFlightBudget`], given back on drop.
#[derive(Debug)]
#[must_use = "the bytes go back when this drops"]
pub struct InFlight(OwnedSemaphorePermit);

impl InFlight {
    /// The bytes reserved.
    #[must_use]
    pub fn bytes(&self) -> usize {
        self.0.num_permits()
    }

    /// Reserve `bytes` more. `false`, and unchanged, when they don't fit.
    #[must_use]
    pub fn try_grow(&mut self, bytes: usize) -> bool {
        acquire(self.0.semaphore(), bytes).is_some_and(|more| {
            self.0.merge(more);
            true
        })
    }

    /// Give back all but `bytes`.
    pub fn shrink_to(&mut self, bytes: usize) {
        drop(self.0.split(self.bytes().saturating_sub(bytes)));
    }
}

fn acquire(budget: &Arc<Semaphore>, bytes: usize) -> Option<OwnedSemaphorePermit> {
    let bytes = u32::try_from(bytes).ok()?;
    Arc::clone(budget).try_acquire_many_owned(bytes).ok()
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn a_reservation_grows_shrinks_and_goes_back() {
        let budget = InFlightBudget::new(100).unwrap();
        let mut held = budget.try_reserve(60).unwrap();
        assert!(!held.try_grow(41));
        assert_eq!((held.bytes(), budget.available()), (60, 40));
        assert_eq!(budget.max_bytes(), 100);
        assert!(held.try_grow(40));
        held.shrink_to(10);
        held.shrink_to(50);
        assert_eq!((held.bytes(), budget.available()), (10, 90));
        drop(held);
        assert_eq!(budget.available(), 100);
        assert!(budget.try_reserve(101).is_none());
        assert!(budget.try_reserve(usize::MAX).is_none());
        assert!(InFlightBudget::new(usize::MAX).is_err());
    }
}
