// Project:   scalo
// File:      crates/scalo/src/sub/transport/in_flight.rs
// Purpose:   A byte budget for the request bodies a server holds at once
// Language:  Rust
//
// License:   Apache-2.0
// Copyright: (c) 2026 HYPERI PTY LIMITED

use std::borrow::Cow;
use std::fmt::Debug;
use std::sync::Arc;
use std::time::Duration;

use tokio::sync::{OwnedSemaphorePermit, Semaphore};

use super::error::{TransportError, TransportResult};

/// A byte budget shared by the requests a server holds at once, from the first
/// byte read to the last record handed over.
///
/// A request reserves before it reads or decodes, and one with no room is
/// refused for its sender to try again. Clones share the budget, so an app's
/// own handlers and scalo's receivers can draw on one. An app that already
/// counts its memory gives its own total with [`from_source`](Self::from_source).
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
pub struct InFlightBudget(Total);

#[derive(Debug, Clone)]
enum Total {
    Bytes {
        free: Arc<Semaphore>,
        max_bytes: usize,
    },
    Source(Arc<dyn ByteSource>),
}

/// A total of an app's own that an [`InFlightBudget`] draws on.
///
/// ```
/// use std::sync::Arc;
/// use std::sync::atomic::{AtomicUsize, Ordering};
///
/// use scalo::transport::{ByteHold, ByteSource, BytesKind, InFlightBudget, NoRoom};
///
/// /// 1,000 bytes for the whole app.
/// #[derive(Debug, Default)]
/// struct Ledger(Arc<AtomicUsize>);
///
/// struct Hold(Arc<AtomicUsize>, usize);
///
/// impl ByteSource for Ledger {
///     fn max_bytes(&self) -> usize {
///         1000
///     }
///     fn available(&self) -> usize {
///         1000 - self.0.load(Ordering::Relaxed)
///     }
///     fn open(&self) -> Box<dyn ByteHold> {
///         Box::new(Hold(Arc::clone(&self.0), 0))
///     }
/// }
///
/// impl ByteHold for Hold {
///     fn bytes(&self) -> usize {
///         self.1
///     }
///     fn try_grow(&mut self, bytes: usize, _: BytesKind) -> Result<(), NoRoom> {
///         let grown = |held: usize| held.checked_add(bytes).filter(|&held| held <= 1000);
///         let took = self.0.try_update(Ordering::Relaxed, Ordering::Relaxed, grown);
///         took.map_err(|_| NoRoom::now("the app is full"))?;
///         self.1 += bytes;
///         Ok(())
///     }
///     fn shrink_to(&mut self, bytes: usize) {
///         let spare = self.1.saturating_sub(bytes);
///         self.0.fetch_sub(spare, Ordering::Relaxed);
///         self.1 -= spare;
///     }
/// }
///
/// impl Drop for Hold {
///     fn drop(&mut self) {
///         self.shrink_to(0);
///     }
/// }
///
/// let budget = InFlightBudget::from_source(Arc::new(Ledger::default()));
/// let body = budget.try_reserve(900).expect("room");
/// assert!(budget.try_reserve(200).is_none());
/// drop(body);
/// assert_eq!(budget.available(), 1000);
/// ```
pub trait ByteSource: Send + Sync + Debug {
    /// The most one request can have. It is read each time a request grows, so
    /// it can move, and a request that needs more is told it never fits.
    fn max_bytes(&self) -> usize;

    /// The bytes free now.
    fn available(&self) -> usize;

    /// A hold of no bytes, for one request.
    ///
    /// The OTLP and record services call it in the request's own task, inside the
    /// app's layers. The hold can grow on another thread, where a task-local isn't
    /// set, so keep what it needs in the hold.
    fn open(&self) -> Box<dyn ByteHold>;
}

/// The bytes one request holds of a [`ByteSource`]. Dropping it gives them back.
pub trait ByteHold: Send + Sync {
    /// The bytes held.
    fn bytes(&self) -> usize;

    /// Hold `bytes` more.
    ///
    /// # Errors
    ///
    /// Why they don't fit, with the hold as it was.
    fn try_grow(&mut self, bytes: usize, kind: BytesKind) -> Result<(), NoRoom>;

    /// Give back all but `bytes`. A hold of fewer stays as it is.
    fn shrink_to(&mut self, bytes: usize);
}

/// Whether the bytes a request asks for are in memory yet.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
#[non_exhaustive]
pub enum BytesKind {
    /// They came from the network and are held already.
    Arrived,
    /// They are allocated once there is room.
    ToAllocate,
}

/// Why a request's bytes don't fit, and what its sender is told.
#[derive(Debug, Clone, PartialEq, Eq)]
#[non_exhaustive]
pub enum NoRoom {
    /// Not at the moment, so the sender tries again.
    Now {
        /// What the sender reads.
        message: Cow<'static, str>,
        /// How long the sender waits, 1 s when `None`.
        after: Option<Duration>,
    },
    /// Not ever, so the sender sends less at a time.
    Never {
        /// What the sender reads.
        message: Cow<'static, str>,
    },
}

impl NoRoom {
    /// [`Now`](Self::Now), with no delay of its own.
    pub fn now(message: impl Into<Cow<'static, str>>) -> Self {
        Self::Now {
            message: message.into(),
            after: None,
        }
    }

    /// It can't fit however long the sender waits, so it has to send less at once.
    pub fn never(message: impl Into<Cow<'static, str>>) -> Self {
        Self::Never {
            message: message.into(),
        }
    }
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
        Ok(Self(Total::Bytes {
            free: Arc::new(Semaphore::new(max_bytes)),
            max_bytes,
        }))
    }

    /// A budget of `mib` MiB.
    #[cfg(feature = "http-server")]
    #[allow(dead_code, reason = "used where a transport has a service")]
    pub(crate) fn of_mib(mib: u32) -> Self {
        let max_bytes = (mib as usize).saturating_mul(1024 * 1024);
        let max_bytes = max_bytes.min(Semaphore::MAX_PERMITS);
        Self(Total::Bytes {
            free: Arc::new(Semaphore::new(max_bytes)),
            max_bytes,
        })
    }

    /// A budget that asks `source` for every byte, so requests count in the
    /// total an app keeps for the rest of its memory.
    #[must_use]
    pub fn from_source(source: Arc<dyn ByteSource>) -> Self {
        Self(Total::Source(source))
    }

    /// Reserve `bytes`, or `None` when they don't fit now.
    #[must_use]
    pub fn try_reserve(&self, bytes: usize) -> Option<InFlight> {
        match &self.0 {
            Total::Bytes { free, max_bytes } => Some(InFlight(Held::Permit {
                permit: acquire(free, bytes)?,
                max_bytes: *max_bytes,
            })),
            Total::Source(source) => {
                let mut held = InFlight(Held::Hold {
                    hold: source.open(),
                    source: Arc::clone(source),
                });
                held.try_grow(bytes).then_some(held)
            }
        }
    }

    /// The bytes free now.
    #[must_use]
    pub fn available(&self) -> usize {
        match &self.0 {
            Total::Bytes { free, .. } => free.available_permits(),
            Total::Source(source) => source.available(),
        }
    }

    /// The bytes it has in all. A request that needs more never fits.
    #[must_use]
    pub fn max_bytes(&self) -> usize {
        match &self.0 {
            Total::Bytes { max_bytes, .. } => *max_bytes,
            Total::Source(source) => source.max_bytes(),
        }
    }
}

/// Bytes reserved from an [`InFlightBudget`], given back on drop.
#[must_use = "the bytes go back when this drops"]
pub struct InFlight(Held);

enum Held {
    /// Of a request with no budget to count against.
    #[cfg(feature = "transport-grpc")]
    Uncounted,
    Permit {
        permit: OwnedSemaphorePermit,
        max_bytes: usize,
    },
    Hold {
        hold: Box<dyn ByteHold>,
        source: Arc<dyn ByteSource>,
    },
}

impl Debug for InFlight {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_tuple("InFlight").field(&self.bytes()).finish()
    }
}

impl InFlight {
    #[cfg(feature = "transport-grpc")]
    pub(crate) const fn uncounted() -> Self {
        Self(Held::Uncounted)
    }

    /// The bytes reserved.
    #[must_use]
    pub fn bytes(&self) -> usize {
        match &self.0 {
            #[cfg(feature = "transport-grpc")]
            Held::Uncounted => 0,
            Held::Permit { permit, .. } => permit.num_permits(),
            Held::Hold { hold, .. } => hold.bytes(),
        }
    }

    /// Reserve `bytes` more, to allocate. `false`, and unchanged, when they
    /// don't fit.
    #[must_use]
    pub fn try_grow(&mut self, bytes: usize) -> bool {
        self.grow(bytes, BytesKind::ToAllocate).is_ok()
    }

    /// Reserve `bytes` more.
    ///
    /// # Errors
    ///
    /// Why they don't fit, with the reservation as it was.
    pub fn grow(&mut self, bytes: usize, kind: BytesKind) -> Result<(), NoRoom> {
        if bytes == 0 {
            return Ok(());
        }
        let needed = self.bytes().checked_add(bytes);
        let most = match &self.0 {
            #[cfg(feature = "transport-grpc")]
            Held::Uncounted => return Ok(()),
            Held::Permit { max_bytes, .. } => *max_bytes,
            Held::Hold { source, .. } => source.max_bytes(),
        };
        if needed.is_none_or(|needed| needed > most) {
            let needed = needed.unwrap_or(usize::MAX);
            return Err(NoRoom::never(format!(
                "it needs {needed} bytes in memory, over the {most} for every request"
            )));
        }
        match &mut self.0 {
            #[cfg(feature = "transport-grpc")]
            Held::Uncounted => Ok(()),
            Held::Permit { permit, .. } => {
                let more = acquire(permit.semaphore(), bytes).ok_or_else(|| {
                    NoRoom::now("the receiver holds as many bytes as it may: send it again")
                })?;
                permit.merge(more);
                Ok(())
            }
            Held::Hold { hold, .. } => hold.try_grow(bytes, kind),
        }
    }

    /// Give back all but `bytes`.
    pub fn shrink_to(&mut self, bytes: usize) {
        match &mut self.0 {
            #[cfg(feature = "transport-grpc")]
            Held::Uncounted => {}
            Held::Permit { permit, .. } => {
                drop(permit.split(permit.num_permits().saturating_sub(bytes)));
            }
            Held::Hold { hold, .. } => hold.shrink_to(bytes),
        }
    }
}

/// `bytes` permits, taken 4 GiB at a time at most, as a semaphore gives them.
fn acquire(budget: &Arc<Semaphore>, bytes: usize) -> Option<OwnedSemaphorePermit> {
    let take = |bytes: usize| {
        let part = u32::try_from(bytes).unwrap_or(u32::MAX);
        Arc::clone(budget).try_acquire_many_owned(part).ok()
    };
    let mut held = take(bytes)?;
    while held.num_permits() < bytes {
        held.merge(take(bytes - held.num_permits())?);
    }
    Some(held)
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

    /// A semaphore gives 4 GiB of permits at a time, and a budget has no such limit.
    #[cfg(target_pointer_width = "64")]
    #[test]
    fn a_reservation_can_pass_4_gib() {
        const GIB: usize = 1 << 30;
        let budget = InFlightBudget::new(16 * GIB).unwrap();
        let mut held = budget.try_reserve(3 * GIB).unwrap();
        assert!(held.try_grow(9 * GIB));
        assert!(budget.try_reserve(5 * GIB).is_none());
        assert_eq!((held.bytes(), budget.available()), (12 * GIB, 4 * GIB));
        drop(held);
        assert_eq!(budget.try_reserve(16 * GIB).unwrap().bytes(), 16 * GIB);
        assert_eq!(budget.available(), 16 * GIB);
    }

    #[test]
    fn a_budget_and_a_reservation_go_between_threads() {
        fn assert_send_sync<T: Send + Sync>() {}
        assert_send_sync::<InFlightBudget>();
        assert_send_sync::<InFlight>();
    }

    /// What the whole budget couldn't hold never fits, however far over it is.
    #[test]
    fn a_growth_that_fits_later_is_told_from_one_that_never_does() {
        #[derive(Debug)]
        struct Endless;
        impl ByteSource for Endless {
            fn max_bytes(&self) -> usize {
                usize::MAX
            }
            fn available(&self) -> usize {
                0
            }
            fn open(&self) -> Box<dyn ByteHold> {
                Box::new(One)
            }
        }
        struct One;
        impl ByteHold for One {
            fn bytes(&self) -> usize {
                1
            }
            fn try_grow(&mut self, _: usize, _: BytesKind) -> Result<(), NoRoom> {
                Err(NoRoom::now("later"))
            }
            fn shrink_to(&mut self, _: usize) {}
        }
        let small = InFlightBudget::new(100).unwrap();
        let _others = small.try_reserve(60).unwrap();
        let endless = InFlightBudget::from_source(Arc::new(Endless));
        for (budget, bytes, is_never) in [
            (&small, 41, false),
            (&small, 100, false),
            (&small, 101, true),
            (&endless, 1, false),
            (&endless, usize::MAX - 1, false),
            (&endless, usize::MAX, true),
        ] {
            let mut held = budget.try_reserve(0).unwrap();
            let why = held.grow(bytes, BytesKind::Arrived).unwrap_err();
            let never = matches!(why, NoRoom::Never { .. });
            assert_eq!(never, is_never, "{bytes} more: {why:?}");
        }
    }
}
