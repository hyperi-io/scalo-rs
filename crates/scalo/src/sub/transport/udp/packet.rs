// Project:   scalo
// File:      crates/scalo/src/sub/transport/udp/packet.rs
// Purpose:   The one-way UDP packet: how a message splits, and what a reader rejects
// Language:  Rust
//
// License:   Apache-2.0
// Copyright: (c) 2026 HYPERI PTY LIMITED

//! Every number is big endian. A packet starts with a [`HEAD`], then a piece of
//! a message or a heartbeat:
//!
//! | Bytes | Head |
//! | --- | --- |
//! | 2 | `SU` |
//! | 1 | version |
//! | 1 | 1 data, 2 repair, 3 heartbeat |
//! | 4 | CRC-32C of the packet, this field zero |
//! | 16 | session |
//! | 8 | message number, or a heartbeat's next one |
//!
//! A piece goes on with the message's length (4) and CRC-32C (4), its data and
//! repair piece counts (2 each) and this piece's place (2). A heartbeat goes on
//! with flags (1), the records sent so far (8) and the sender's name.

use bytes::{Buf, BufMut};
use reed_solomon_simd::ReedSolomonEncoder;

const MAGIC: [u8; 2] = *b"SU";
const VERSION: u8 = 1;
const DATA: u8 = 1;
const REPAIR: u8 = 2;
const HEARTBEAT: u8 = 3;
/// The heartbeat flag of a sender that is closing.
const LAST: u8 = 1;

/// Bytes before what a packet's kind adds.
const HEAD: usize = 32;
/// Where the packet's CRC is.
const CRC_AT: usize = 4;
/// Bytes a packet has besides its piece.
pub(super) const PIECE_HEAD: usize = HEAD + 14;
/// The least a piece holds once a message has more than one.
pub(super) const MIN_PIECE: usize = 512;
/// Repair packets every message has beside the shares set for it: a gap takes
/// half of them at most, and the rest cover a packet lost by itself.
const SPARE: usize = 3;
/// The longest sender name.
pub(super) const MAX_NAME: usize = 255;
/// The least message: records before it, their count, and the name's length.
pub(super) const MIN_MESSAGE: usize = 13;
/// What Ethernet, IPv6 and UDP add to a datagram on the wire. IPv4 adds 20 less.
pub(super) const WIRE_BYTES: usize = 86;

/// One sender process: a UUIDv7 made at its start.
pub(super) type Session = [u8; 16];

/// How many repair packets a message gets.
#[derive(Debug, Clone, Copy)]
pub(super) struct Repair {
    pub(super) percent: usize,
    /// The packets one burst can take.
    pub(super) burst: usize,
}

/// How a message is cut into packets, the same in each of them.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(super) struct Layout {
    pub(super) len: usize,
    pub(super) crc: u32,
    /// Data pieces, any that many of all the pieces being enough.
    pub(super) data: usize,
    pub(super) repair: usize,
    /// Bytes in every piece, the last data one padded with zeros.
    pub(super) piece: usize,
}

impl Layout {
    /// How `message` is cut for datagrams of `datagram` bytes. `None` when it
    /// needs more pieces than the repair code takes.
    pub(super) fn of(message: &[u8], datagram: usize, repair: Repair) -> Option<Self> {
        let crc = crc32c::crc32c(message);
        Self::cut(message.len(), datagram, repair).map(|layout| Self { crc, ..layout })
    }

    /// [`of`](Self::of) for a message of `len` bytes, its checksum left at zero.
    pub(super) fn cut(len: usize, datagram: usize, repair: Repair) -> Option<Self> {
        let largest = datagram.checked_sub(PIECE_HEAD)? & !1;
        let piece = if len <= largest {
            len.next_multiple_of(2)
        } else {
            largest
        };
        let data = len.div_ceil(piece.max(1));
        let spare = (data * repair.percent).div_ceil(100) + data.min(repair.burst) + SPARE;
        let layout = Self {
            len,
            crc: 0,
            data,
            repair: spare,
            piece,
        };
        layout.is_sound().then_some(layout)
    }

    /// Whether the fields agree with each other, and with what [`Self::of`]
    /// makes.
    fn is_sound(&self) -> bool {
        let Self {
            len,
            data,
            repair,
            piece,
            ..
        } = *self;
        let is_cut = if data == 1 {
            piece == len.next_multiple_of(2)
        } else {
            piece >= MIN_PIECE && piece.is_multiple_of(2) && len.div_ceil(piece) == data
        };
        len >= MIN_MESSAGE
            && is_cut
            && repair <= 2 * data + SPARE
            && u16::try_from(data.max(repair)).is_ok()
            && ReedSolomonEncoder::supports(data, repair)
    }

    /// Data and repair pieces together.
    pub(super) const fn pieces(&self) -> usize {
        self.data + self.repair
    }

    /// Bytes in the pieces that make the message.
    pub(super) const fn stored(&self) -> usize {
        self.data * self.piece
    }
}

/// One piece of a message.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(super) struct Piece<'a> {
    pub(super) session: Session,
    pub(super) number: u64,
    pub(super) layout: Layout,
    /// Its place among the data pieces, then the repair ones.
    pub(super) place: usize,
    pub(super) bytes: &'a [u8],
}

/// What a sender has sent so far.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(super) struct Heartbeat<'a> {
    pub(super) session: Session,
    /// The number its next message will have.
    pub(super) next: u64,
    /// The records in every message before it.
    pub(super) records: u64,
    pub(super) is_last: bool,
    pub(super) name: &'a str,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(super) enum Packet<'a> {
    Piece(Piece<'a>),
    Heartbeat(Heartbeat<'a>),
}

/// Why a packet was dropped unread.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(super) enum Bad {
    Version,
    Crc,
    Malformed,
    /// Its message is over the receiver's limit.
    TooLarge,
}

impl Bad {
    /// The `reason` label.
    pub(super) const fn reason(self) -> &'static str {
        match self {
            Self::Version => "version",
            Self::Crc => "crc",
            Self::Malformed => "malformed",
            Self::TooLarge => "too_large",
        }
    }
}

impl<'a> Packet<'a> {
    /// Read one datagram, whose message may have `max_message` bytes.
    pub(super) fn read(packet: &'a [u8], max_message: usize) -> Result<Self, Bad> {
        let Some((mut head, rest)) = packet.split_at_checked(HEAD) else {
            return Err(Bad::Malformed);
        };
        if head.get_u16() != u16::from_be_bytes(MAGIC) {
            return Err(Bad::Malformed);
        }
        if head.get_u8() != VERSION {
            return Err(Bad::Version);
        }
        let kind = head.get_u8();
        if head.get_u32() != packet_crc(packet) {
            return Err(Bad::Crc);
        }
        let session = head.get_u128().to_be_bytes();
        let number = head.get_u64();
        match kind {
            // A heartbeat could never say it was sent.
            DATA | REPAIR if number == u64::MAX => Err(Bad::Malformed),
            DATA | REPAIR => read_piece(rest, kind == REPAIR, max_message).map(|read| {
                let (layout, place, bytes) = read;
                Self::Piece(Piece {
                    session,
                    number,
                    layout,
                    place,
                    bytes,
                })
            }),
            HEARTBEAT => read_heartbeat(rest, session, number)
                .map(Self::Heartbeat)
                .ok_or(Bad::Malformed),
            _ => Err(Bad::Malformed),
        }
    }
}

fn read_piece(
    mut rest: &[u8],
    is_repair: bool,
    max_message: usize,
) -> Result<(Layout, usize, &[u8]), Bad> {
    if rest.len() < PIECE_HEAD - HEAD {
        return Err(Bad::Malformed);
    }
    let len = usize::try_from(rest.get_u32()).map_err(|_| Bad::TooLarge)?;
    let crc = rest.get_u32();
    let data = usize::from(rest.get_u16());
    let repair = usize::from(rest.get_u16());
    let place = usize::from(rest.get_u16());
    let layout = Layout {
        len,
        crc,
        data,
        repair,
        piece: rest.len(),
    };
    let places = if is_repair { repair } else { data };
    if data == 0 || place >= places || !layout.is_sound() {
        return Err(Bad::Malformed);
    }
    if len > max_message {
        return Err(Bad::TooLarge);
    }
    let place = if is_repair { data + place } else { place };
    Ok((layout, place, rest))
}

fn read_heartbeat(mut rest: &[u8], session: Session, next: u64) -> Option<Heartbeat<'_>> {
    let flags = rest.try_get_u8().ok()?;
    let records = rest.try_get_u64().ok()?;
    let len = usize::from(rest.try_get_u8().ok()?);
    if rest.len() != len {
        return None;
    }
    Some(Heartbeat {
        session,
        next,
        records,
        is_last: flags & LAST != 0,
        name: std::str::from_utf8(rest).ok()?,
    })
}

/// The CRC of `packet` as it is with its own CRC field zero.
fn packet_crc(packet: &[u8]) -> u32 {
    let (before, rest) = packet.split_at(CRC_AT);
    let crc = crc32c::crc32c_append(crc32c::crc32c(before), &[0; 4]);
    crc32c::crc32c_append(crc, &rest[4..])
}

/// Append `piece` to `out` as one packet.
pub(super) fn write_piece(out: &mut Vec<u8>, piece: &Piece<'_>) {
    let layout = &piece.layout;
    let (kind, place) = match piece.place.checked_sub(layout.data) {
        Some(place) => (REPAIR, place),
        None => (DATA, piece.place),
    };
    let start = write_head(out, kind, piece.session, piece.number);
    out.put_u32(fit(layout.len));
    out.put_u32(layout.crc);
    for count in [layout.data, layout.repair, place] {
        out.put_u16(u16::try_from(count).unwrap_or(u16::MAX));
    }
    out.extend_from_slice(piece.bytes);
    out.resize(start + PIECE_HEAD + layout.piece, 0);
    seal(out, start);
}

/// `heartbeat` as a packet. Its name is at most [`MAX_NAME`] bytes.
pub(super) fn write_heartbeat(heartbeat: &Heartbeat<'_>) -> Vec<u8> {
    let mut out = Vec::with_capacity(HEAD + 10 + heartbeat.name.len());
    write_head(&mut out, HEARTBEAT, heartbeat.session, heartbeat.next);
    out.put_u8(if heartbeat.is_last { LAST } else { 0 });
    out.put_u64(heartbeat.records);
    write_name(&mut out, heartbeat.name);
    seal(&mut out, 0);
    out
}

fn write_head(out: &mut Vec<u8>, kind: u8, session: Session, number: u64) -> usize {
    let start = out.len();
    out.extend_from_slice(&MAGIC);
    out.put_u8(VERSION);
    out.put_u8(kind);
    out.put_u32(0);
    out.extend_from_slice(&session);
    out.put_u64(number);
    start
}

/// Write the CRC of the packet that starts at `start`.
pub(super) fn seal(out: &mut [u8], start: usize) {
    let packet = &mut out[start..];
    let crc = packet_crc(packet);
    packet[CRC_AT..CRC_AT + 4].copy_from_slice(&crc.to_be_bytes());
}

/// Give `packet` the checksums a sender would, its message's when it is all of
/// one, so a fuzzer gets past them.
#[cfg(fuzzing)]
pub(super) fn seal_all(packet: &mut [u8]) {
    if packet.len() < HEAD {
        return;
    }
    if packet.len() > PIECE_HEAD && packet[3] == DATA && packet[HEAD + 8..HEAD + 10] == [0, 1] {
        let len = usize::from(packet[HEAD + 2]) << 8 | usize::from(packet[HEAD + 3]);
        let message = &packet[PIECE_HEAD..];
        let crc = crc32c::crc32c(&message[..len.min(message.len())]);
        packet[HEAD + 4..HEAD + 8].copy_from_slice(&crc.to_be_bytes());
    }
    packet[CRC_AT..CRC_AT + 4].fill(0);
    seal(packet, 0);
}

pub(super) fn write_name(out: &mut Vec<u8>, name: &str) {
    out.put_u8(u8::try_from(name.len()).unwrap_or(u8::MAX));
    out.extend_from_slice(name.as_bytes());
}

/// A length as the wire has it. The config keeps every message under 4 GiB.
pub(super) fn fit(len: usize) -> u32 {
    u32::try_from(len).unwrap_or(u32::MAX)
}

#[cfg(kani)]
mod proofs {
    use super::*;

    /// What follows a packet's head, up to 16 bytes of the piece included.
    #[kani::proof]
    fn a_piece_that_is_read_agrees_with_its_layout() {
        let bytes: [u8; PIECE_HEAD - HEAD + 16] = kani::any();
        let len: usize = kani::any();
        kani::assume(len <= bytes.len());
        let (is_repair, max_message) = (kani::any(), kani::any());
        if let Ok((layout, place, piece)) = read_piece(&bytes[..len], is_repair, max_message) {
            kani::cover!(!is_repair, "a data piece");
            kani::cover!(is_repair, "a repair piece");
            assert!(place < layout.pieces() && (place >= layout.data) == is_repair);
            assert!(piece.len() == layout.piece && layout.len <= max_message);
        }
    }

    #[kani::proof]
    #[kani::unwind(10)]
    fn a_heartbeat_of_up_to_18_bytes_never_panics() {
        let bytes: [u8; 18] = kani::any();
        let len: usize = kani::any();
        kani::assume(len <= bytes.len());
        let read = read_heartbeat(&bytes[..len], [0; 16], kani::any());
        kani::cover!(read.is_some(), "a heartbeat");
        if let Some(heartbeat) = read {
            // Its length is the byte before it.
            assert!(heartbeat.name.len() == usize::from(bytes[9]));
            assert!(heartbeat.name.len() + 10 == len);
        }
    }

    /// A message cut into more than one piece fits in them, with less than one to
    /// spare.
    #[kani::proof]
    fn a_sound_layout_holds_its_message() {
        let layout = Layout {
            len: usize::try_from(kani::any::<u32>()).unwrap(),
            crc: 0,
            data: usize::from(kani::any::<u16>()),
            repair: usize::from(kani::any::<u16>()),
            piece: 1_400,
        };
        kani::assume(layout.data > 1 && layout.is_sound());
        kani::cover!(layout.repair > layout.data, "more repair than data");
        assert!(layout.len <= layout.stored());
        assert!(layout.stored() - layout.len < layout.piece);
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    const REPAIR_DEFAULT: Repair = Repair {
        percent: 20,
        burst: 100,
    };

    fn message(len: usize) -> Vec<u8> {
        (0..len).map(|i| u8::try_from(i % 251).unwrap()).collect()
    }

    fn piece(layout: Layout, place: usize, bytes: &[u8]) -> Piece<'_> {
        Piece {
            session: *b"0123456789abcdef",
            number: 7,
            layout,
            place,
            bytes,
        }
    }

    /// The packets of a message, by its length and how it is cut.
    #[test]
    fn a_message_is_cut_by_its_length() {
        for (len, data, repair, size) in [
            (13, 1, 5, 14),
            (1354, 1, 5, 1354),
            (1355, 2, 6, 1354),
            (100 * 1354, 100, 123, 1354),
            (1 << 20, 775, 258, 1354),
        ] {
            let layout = Layout::of(&message(len), 1400, REPAIR_DEFAULT).unwrap();
            let got = (layout.data, layout.repair, layout.piece);
            assert_eq!(got, (data, repair, size), "{len} bytes");
        }
        assert_eq!(Layout::of(&message(12), 1400, REPAIR_DEFAULT), None);
        assert_eq!(Layout::of(&message(13), 40, REPAIR_DEFAULT), None);
    }

    #[test]
    fn a_packet_reads_back_as_written() {
        let text = message(3000);
        let layout = Layout::of(&text, 1400, REPAIR_DEFAULT).unwrap();
        for (place, bytes) in [(0, &text[..1354]), (2, &text[2708..]), (5, &text[..1354])] {
            let mut packet = Vec::new();
            write_piece(&mut packet, &piece(layout, place, bytes));
            assert_eq!(packet.len(), 1400);
            let mut padded = bytes.to_vec();
            padded.resize(1354, 0);
            let read = Packet::read(&packet, 4096).unwrap();
            assert_eq!(read, Packet::Piece(piece(layout, place, &padded)));
            assert_eq!(Packet::read(&packet, 2999), Err(Bad::TooLarge));
        }
        for (is_last, name) in [(false, "a"), (true, "")] {
            let sent = Heartbeat {
                session: [9; 16],
                next: u64::MAX,
                records: 5,
                is_last,
                name,
            };
            let packet = write_heartbeat(&sent);
            assert_eq!(Packet::read(&packet, 0), Ok(Packet::Heartbeat(sent)));
        }
    }

    /// Each field wrong by itself, under a right CRC.
    #[test]
    fn a_packet_whose_fields_disagree_is_dropped() {
        let text = message(3000);
        let layout = Layout::of(&text, 1400, REPAIR_DEFAULT).unwrap();
        let mut good = Vec::new();
        write_piece(&mut good, &piece(layout, 0, &text[..1354]));
        let edit = |at: usize, bytes: &[u8]| {
            let mut packet = good.clone();
            packet[at..at + bytes.len()].copy_from_slice(bytes);
            packet[CRC_AT..CRC_AT + 4].fill(0);
            seal(&mut packet, 0);
            packet
        };
        for (what, packet, want) in [
            ("magic", edit(0, b"XU"), Bad::Malformed),
            ("version", edit(2, &[2]), Bad::Version),
            ("kind", edit(3, &[4]), Bad::Malformed),
            ("the last number", edit(24, &[0xff; 8]), Bad::Malformed),
            (
                "too short a message",
                edit(HEAD, &[0, 0, 0, 1]),
                Bad::Malformed,
            ),
            (
                "too long for its pieces",
                edit(HEAD, &[0, 0, 255, 0]),
                Bad::Malformed,
            ),
            ("no data pieces", edit(HEAD + 8, &[0, 0]), Bad::Malformed),
            ("no repair pieces", edit(HEAD + 10, &[0, 0]), Bad::Malformed),
            ("too much repair", edit(HEAD + 10, &[0, 10]), Bad::Malformed),
            (
                "place past the end",
                edit(HEAD + 12, &[0, 3]),
                Bad::Malformed,
            ),
        ] {
            assert_eq!(Packet::read(&packet, 4096), Err(want), "{what}");
        }
        let mut flipped = good.clone();
        flipped[900] ^= 1;
        assert_eq!(Packet::read(&flipped, 4096), Err(Bad::Crc));
        for len in 0..HEAD + 14 {
            assert!(Packet::read(&good[..len], 4096).is_err(), "{len} bytes");
        }
        let named = write_heartbeat(&Heartbeat {
            session: [0; 16],
            next: 0,
            records: 0,
            is_last: false,
            name: "ab",
        });
        for (what, name) in [("not UTF-8", &[2, 0xff, 0xff][..]), ("cut", &[3, b'a'])] {
            let mut packet = named[..HEAD + 9].to_vec();
            packet.extend_from_slice(name);
            packet[CRC_AT..CRC_AT + 4].fill(0);
            seal(&mut packet, 0);
            assert_eq!(Packet::read(&packet, 0), Err(Bad::Malformed), "{what}");
        }
    }
}
