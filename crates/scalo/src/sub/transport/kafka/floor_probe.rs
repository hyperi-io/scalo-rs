// Project:   scalo
// File:      crates/scalo/src/sub/transport/kafka/floor_probe.rs
// Purpose:   What librdkafka's OpenSSL offers, read from its ClientHello on loopback
// Language:  Rust
//
// License:   Apache-2.0
// Copyright: (c) 2026 HYPERI PTY LIMITED

//! The TLS versions and TLS 1.3 suites librdkafka's OpenSSL offers under the
//! config `OPENSSL_CONF` names, read from the ClientHello a client sends to a
//! loopback listener. A suite or version a client never offers is one no
//! broker can agree, so the offer bounds what the config lets through.

use std::io::{ErrorKind, Read as _};
use std::net::{TcpListener, TcpStream};
use std::time::{Duration, Instant};

use super::types::tls_settings::KafkaLists;

/// How long the probe waits for librdkafka's connection and its ClientHello.
const DEADLINE: Duration = Duration::from_secs(5);

/// The largest ClientHello read, well past a hybrid post-quantum key share.
const MAX_HELLO: usize = 64 * 1024;

/// The TLS 1.3 version and its supported_versions extension.
const TLS13: u16 = 0x0304;
const SUPPORTED_VERSIONS: u16 = 43;

/// The TLS 1.3 suites by code point (RFC 8446 B.4), named as IANA and OpenSSL
/// both name them.
const TLS13_SUITES: [(u16, &str); 5] = [
    (0x1301, "TLS_AES_128_GCM_SHA256"),
    (0x1302, "TLS_AES_256_GCM_SHA384"),
    (0x1303, "TLS_CHACHA20_POLY1305_SHA256"),
    (0x1304, "TLS_AES_128_CCM_SHA256"),
    (0x1305, "TLS_AES_128_CCM_8_SHA256"),
];

/// What a ClientHello offers.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(super) struct Offered {
    /// It offers TLS 1.2 or below.
    pub(super) tls12: bool,
    /// Its TLS 1.3 suites in its order, by name, or `0x13NN` for a code point
    /// RFC 8446 doesn't name.
    pub(super) tls13: Vec<String>,
}

/// What a librdkafka client on `lists` offers a loopback listener.
///
/// # Errors
///
/// The client can't be built, or no whole ClientHello arrives within
/// [`DEADLINE`].
pub(super) fn probe(lists: &KafkaLists) -> Result<Offered, String> {
    use rdkafka::config::{ClientConfig, RDKafkaLogLevel};
    use rdkafka::producer::BaseProducer;

    let listener = TcpListener::bind("127.0.0.1:0").map_err(|e| format!("loopback bind: {e}"))?;
    let port = listener
        .local_addr()
        .map_err(|e| format!("loopback address: {e}"))?
        .port();
    let mut config = ClientConfig::new();
    config
        .set("bootstrap.servers", format!("127.0.0.1:{port}"))
        .set("security.protocol", "ssl")
        .set("reconnect.backoff.ms", "60000")
        .set("reconnect.backoff.max.ms", "60000")
        .set_log_level(RDKafkaLogLevel::Emerg);
    for (key, value) in lists.settings() {
        config.set(key, value);
    }
    let deadline = Instant::now() + DEADLINE;
    let client: BaseProducer = config
        .create()
        .map_err(|e| format!("the probe client: {e}"))?;
    let hello = accept(&listener, deadline).and_then(|stream| client_hello(stream, deadline));
    drop(client);
    parse(&hello?)
}

/// The first connection to `listener` before `deadline`.
fn accept(listener: &TcpListener, deadline: Instant) -> Result<TcpStream, String> {
    listener
        .set_nonblocking(true)
        .map_err(|e| format!("loopback listener: {e}"))?;
    loop {
        match listener.accept() {
            Ok((stream, _)) => {
                stream
                    .set_nonblocking(false)
                    .map_err(|e| format!("loopback stream: {e}"))?;
                return Ok(stream);
            }
            Err(e) if e.kind() == ErrorKind::WouldBlock => {
                if Instant::now() >= deadline {
                    return Err(format!("no connection within {DEADLINE:?}"));
                }
                std::thread::sleep(Duration::from_millis(10));
            }
            Err(e) => return Err(format!("loopback accept: {e}")),
        }
    }
}

/// The ClientHello body `stream` sends, reassembled from its handshake
/// records.
fn client_hello(mut stream: TcpStream, deadline: Instant) -> Result<Vec<u8>, String> {
    let mut handshake = Vec::new();
    loop {
        let mut header = [0_u8; 5];
        read_by(&mut stream, &mut header, deadline)?;
        if header[0] != 22 {
            return Err(format!("record type {} before a ClientHello", header[0]));
        }
        let start = handshake.len();
        let end = start + usize::from(u16::from_be_bytes([header[3], header[4]]));
        if end > MAX_HELLO {
            return Err(format!("a ClientHello past {MAX_HELLO} bytes"));
        }
        handshake.resize(end, 0);
        read_by(&mut stream, &mut handshake[start..], deadline)?;
        if let [kind, a, b, c, body @ ..] = handshake.as_slice() {
            if *kind != 1 {
                return Err(format!(
                    "handshake type {kind} where a ClientHello was expected"
                ));
            }
            let len = (usize::from(*a) << 16) | (usize::from(*b) << 8) | usize::from(*c);
            if let Some(hello) = body.get(..len) {
                return Ok(hello.to_vec());
            }
        }
    }
}

/// Fill `buf` from `stream` before `deadline`.
fn read_by(stream: &mut TcpStream, buf: &mut [u8], deadline: Instant) -> Result<(), String> {
    let left = deadline.saturating_duration_since(Instant::now());
    if left.is_zero() {
        return Err(format!("no whole ClientHello within {DEADLINE:?}"));
    }
    stream
        .set_read_timeout(Some(left))
        .and_then(|()| stream.read_exact(buf))
        .map_err(|e| format!("reading the ClientHello: {e}"))
}

/// A reader over the length-prefixed fields of a TLS message.
struct Fields<'a>(&'a [u8]);

impl<'a> Fields<'a> {
    fn take(&mut self, n: usize) -> Result<&'a [u8], String> {
        let (head, rest) = self
            .0
            .split_at_checked(n)
            .ok_or_else(|| "the ClientHello ends early".to_string())?;
        self.0 = rest;
        Ok(head)
    }

    fn u16(&mut self) -> Result<u16, String> {
        let pair = self.take(2)?;
        Ok(u16::from_be_bytes([pair[0], pair[1]]))
    }

    /// A field behind a one-byte length.
    fn vec8(&mut self) -> Result<&'a [u8], String> {
        let len = self.take(1)?[0];
        self.take(usize::from(len))
    }

    /// A field behind a two-byte length.
    fn vec16(&mut self) -> Result<&'a [u8], String> {
        let len = self.u16()?;
        self.take(usize::from(len))
    }
}

/// The two-byte code points in `bytes`.
fn codes(bytes: &[u8]) -> impl Iterator<Item = u16> + '_ {
    bytes
        .as_chunks::<2>()
        .0
        .iter()
        .map(|pair| u16::from_be_bytes(*pair))
}

/// What the ClientHello body `hello` offers. Without supported_versions it
/// offers its legacy version alone.
fn parse(hello: &[u8]) -> Result<Offered, String> {
    let mut fields = Fields(hello);
    let legacy = fields.u16()?;
    fields.take(32)?; // random
    fields.vec8()?; // legacy session id
    let suites = fields.vec16()?;
    fields.vec8()?; // compression methods
    let mut tls12 = legacy < TLS13;
    let mut extensions = Fields(if fields.0.is_empty() {
        &[]
    } else {
        fields.vec16()?
    });
    while !extensions.0.is_empty() {
        let kind = extensions.u16()?;
        let data = extensions.vec16()?;
        if kind == SUPPORTED_VERSIONS {
            tls12 = codes(Fields(data).vec8()?).any(|version| version < TLS13);
        }
    }
    let tls13 = codes(suites)
        .filter(|code| *code >> 8 == 0x13)
        .map(|code| {
            TLS13_SUITES
                .iter()
                .find(|(known, _)| *known == code)
                .map_or_else(|| format!("0x{code:04x}"), |(_, name)| (*name).to_string())
        })
        .collect();
    Ok(Offered { tls12, tls13 })
}

#[cfg(kani)]
mod proofs {
    use super::*;

    /// One field from any 8 bytes, which stands for any number of fields in a row.
    #[kani::proof]
    #[kani::stub(std::fmt::format, crate::no_text)]
    fn a_field_stays_inside_the_hello() {
        let bytes: [u8; 8] = kani::any();
        let len: usize = kani::any();
        kani::assume(len <= bytes.len());
        let mut fields = Fields(&bytes[..len]);
        let taken = match kani::any::<u8>() % 4 {
            0 => fields.take(kani::any()).ok().map(<[u8]>::len),
            1 => fields.u16().ok().map(|_| 2),
            2 => fields.vec8().ok().map(|field| field.len() + 1),
            _ => fields.vec16().ok().map(|field| field.len() + 2),
        };
        kani::cover!(taken == Some(len), "all of it");
        assert!(taken.is_none_or(|taken| fields.0.len() + taken == len));
    }
}

#[cfg(test)]
mod tests {
    use std::io::Write as _;

    use super::*;

    /// A ClientHello body offering `suites`, with supported_versions listing
    /// `versions` when given.
    fn hello(versions: Option<&[u16]>, suites: &[u16]) -> Vec<u8> {
        let be =
            |codes: &[u16]| -> Vec<u8> { codes.iter().flat_map(|c| c.to_be_bytes()).collect() };
        let mut body = vec![0x03, 0x03];
        body.extend([7_u8; 32]);
        body.extend([4, 1, 2, 3, 4]);
        body.extend(u16::try_from(suites.len() * 2).unwrap().to_be_bytes());
        body.extend(be(suites));
        body.extend([1, 0]);
        let mut extensions = vec![0x00, 0x0a, 0x00, 0x02, 0x00, 0x00];
        if let Some(versions) = versions {
            let list = be(versions);
            extensions.extend(SUPPORTED_VERSIONS.to_be_bytes());
            extensions.extend(u16::try_from(list.len() + 1).unwrap().to_be_bytes());
            extensions.push(u8::try_from(list.len()).unwrap());
            extensions.extend(list);
        }
        body.extend(u16::try_from(extensions.len()).unwrap().to_be_bytes());
        body.extend(extensions);
        body
    }

    #[test]
    fn a_client_hello_names_its_versions_and_tls13_suites() {
        let tls13 = |names: &[&str]| names.iter().map(ToString::to_string).collect::<Vec<_>>();
        // (case, the ClientHello, what it offers)
        let cases = [
            (
                "TLS 1.3 alone, one suite",
                hello(Some(&[0x0304]), &[0x1302, 0x00ff]),
                Offered {
                    tls12: false,
                    tls13: tls13(&["TLS_AES_256_GCM_SHA384"]),
                },
            ),
            (
                "TLS 1.3 and 1.2, OpenSSL's default suites",
                hello(Some(&[0x0304, 0x0303]), &[0x1302, 0x1303, 0x1301, 0xc02c]),
                Offered {
                    tls12: true,
                    tls13: tls13(&[
                        "TLS_AES_256_GCM_SHA384",
                        "TLS_CHACHA20_POLY1305_SHA256",
                        "TLS_AES_128_GCM_SHA256",
                    ]),
                },
            ),
            (
                "no supported_versions: the legacy TLS 1.2 alone",
                hello(None, &[0xc02c]),
                Offered {
                    tls12: true,
                    tls13: vec![],
                },
            ),
            (
                "CCM and a code point RFC 8446 doesn't name",
                hello(Some(&[0x0304]), &[0x1304, 0x1305, 0x13ff]),
                Offered {
                    tls12: false,
                    tls13: tls13(&[
                        "TLS_AES_128_CCM_SHA256",
                        "TLS_AES_128_CCM_8_SHA256",
                        "0x13ff",
                    ]),
                },
            ),
        ];
        for (case, body, want) in cases {
            assert_eq!(parse(&body), Ok(want), "{case}");
        }
        let whole = hello(Some(&[0x0304]), &[0x1302]);
        for cut in [0, 2, 34, 40, whole.len() - 1] {
            assert_eq!(
                parse(&whole[..cut]),
                Err("the ClientHello ends early".to_string()),
                "cut at {cut}"
            );
        }
    }

    /// A ClientHello split over two records reads whole, and anything but a
    /// handshake record or a ClientHello fails.
    #[test]
    fn a_client_hello_reads_across_records() {
        let body = hello(Some(&[0x0304]), &[0x1302]);
        let mut message = vec![1, 0];
        message.extend(u16::try_from(body.len()).unwrap().to_be_bytes());
        message.extend(&body);
        let record = |kind: u8, part: &[u8]| -> Vec<u8> {
            let mut out = vec![kind, 3, 1];
            out.extend(u16::try_from(part.len()).unwrap().to_be_bytes());
            out.extend(part);
            out
        };
        let (head, tail) = message.split_at(20);
        let finished = [20, 0, 0, 0];
        // (case, the bytes sent, the ClientHello or what the failure names)
        let cases: [(&str, Vec<u8>, Result<Vec<u8>, &str>); 3] = [
            (
                "two records",
                [record(22, head), record(22, tail)].concat(),
                Ok(body.clone()),
            ),
            (
                "an alert record",
                record(21, &[2, 40]),
                Err("record type 21"),
            ),
            (
                "a Finished message",
                record(22, &finished),
                Err("handshake type 20"),
            ),
        ];
        for (case, sent, want) in cases {
            let listener = TcpListener::bind("127.0.0.1:0").unwrap();
            let addr = listener.local_addr().unwrap();
            let writer = std::thread::spawn(move || {
                let mut stream = TcpStream::connect(addr).unwrap();
                stream.write_all(&sent).unwrap();
                stream
            });
            let stream = accept(&listener, Instant::now() + DEADLINE).unwrap();
            let got = client_hello(stream, Instant::now() + DEADLINE);
            drop(writer.join().unwrap());
            match (got, want) {
                (Ok(got), Ok(want)) => assert_eq!(got, want, "{case}"),
                (Err(why), Err(names)) => assert!(why.contains(names), "{case}: {why}"),
                (got, want) => panic!("{case}: wanted {want:?}, got {got:?}"),
            }
        }
    }
}
