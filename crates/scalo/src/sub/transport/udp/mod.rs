// Project:   scalo
// File:      crates/scalo/src/sub/transport/udp/mod.rs
// Purpose:   Records sent one way over UDP, for a network with no path back
// Language:  Rust
//
// License:   Apache-2.0
// Copyright: (c) 2026 HYPERI PTY LIMITED

//! Records sent one way over UDP: through a data diode, or to a receiver that
//! may not answer. Any other network is better served by a transport that is
//! answered.
//!
//! ```text
//! records -> message -> data packets ---> received pieces -> message -> records
//!                   \-> repair packets -> stand in for lost ones
//! ```
//!
//! A message arrives whole or not at all. Lost packets are made up for by the
//! repair packets that follow, and a message that loses more is counted. Every
//! sender numbers its messages and says how many it sent, so the receiver knows
//! what never came.
//!
//! Nothing is confirmed, signed or encrypted. The guide is
//! `docs/transport/udp.md`.

mod assemble;
mod config;
#[cfg(fuzzing)]
mod fuzzing;
mod numbers;
mod packet;
mod receive;
mod send;

#[cfg(test)]
mod tests;

pub use config::{UdpConfig, UdpListenConfig};
#[cfg(fuzzing)]
#[doc(hidden)]
pub use fuzzing::take_packets;
pub use receive::{SENDER_HEADER, UdpReceiver, UdpToken};
pub use send::UdpTransport;
