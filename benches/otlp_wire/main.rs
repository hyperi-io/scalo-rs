// Project:   scalo
// File:      benches/otlp_wire/main.rs
// Purpose:   OTLP against the native gRPC protocol: CPU and bytes at each end
// Language:  Rust
//
// License:   Apache-2.0
// Copyright: (c) 2026 HYPERI PTY LIMITED

//! The same records sent over scalo's gRPC protocol and over OTLP/gRPC.
//!
//! ```text
//! cargo bench --bench otlp_wire --features transport-grpc,transport-otlp,http-server -- \
//!     [--seconds 1.5] [--runs 3] [--cells syslog] [--client-cpu 0 --server-cpu 2]
//! ```
//!
//! The senders are `GrpcTransport` and `OtlpTransport`. A child process receives,
//! turns every request into scalo `Record`s and drops them. OTLP comes in through
//! `OtlpService`, its limits and memory budget included, and the native protocol
//! through a thin tonic service with neither. Queues and holds are in no figure.
//! One block is in flight at a time, in plain text over loopback, and each end
//! runs on one thread. CPU is each process's own clock.
//!
//! `otlp` carries three attributes on each record, as `native` carries three
//! headers. `otlp_block` carries them once a block, on the resource.
//!
//! Records are made up: JSON lines with the sizes and field counts of the
//! source each cell is named for.

#[cfg(target_os = "linux")]
#[expect(
    clippy::cast_precision_loss,
    reason = "counts and times here are far below 2^52"
)]
mod bench {
    use std::fmt::Write as _;
    use std::hash::{DefaultHasher, Hash as _, Hasher as _};
    use std::hint::black_box;
    use std::io::{BufRead, BufReader, Write};
    use std::pin::Pin;
    use std::process::{Child, ChildStdin, ChildStdout, Command, Stdio};
    use std::sync::Arc;
    use std::sync::atomic::{AtomicU64, Ordering};
    use std::task::{Context, Poll};
    use std::time::{Duration, Instant};

    use bytes::Bytes;
    use parking_lot::Mutex;
    use scalo::compression::{Codec, Compression};
    use scalo::transport::grpc::batch::proto_batch_to_records;
    use scalo::transport::grpc::{GrpcConfig, GrpcTransport, proto};
    use scalo::transport::otlp::{
        OtlpAnswer, OtlpConfig, OtlpExport, OtlpHandler, OtlpListenConfig, OtlpRequest,
        OtlpService, OtlpTransport, log_records,
    };
    use scalo::transport::{PayloadFormat, Record, RecordMeta, SendResult, TransportSender};
    use tokio::io::{AsyncRead, AsyncWrite, ReadBuf};
    use tokio::net::TcpStream;
    use tokio_stream::StreamExt;
    use tokio_stream::wrappers::TcpListenerStream;
    use tonic::codec::CompressionEncoding;
    use tonic::{Request, Response, Status};

    type Error = Box<dyn std::error::Error>;

    /// Over the 5 MiB record and a 4 MiB block, with room for the envelope.
    const MAX_MESSAGE: usize = 64 << 20;

    /// What each record or block carries beside its payload.
    const MARKS: [(&str, &str); 3] = [
        ("relay.version", "1"),
        ("relay.site", "sydney-plant-02"),
        ("relay.path", "sydney-plant-02,melbourne-hub-01"),
    ];

    /// Asks a receiver for its last request's digest.
    const CHECK: &str = "check";

    // --- the records ---

    /// xorshift64, so every run and both protocols send the same bytes.
    struct Random(u64);

    impl Random {
        fn next(&mut self) -> u64 {
            self.0 ^= self.0 << 13;
            self.0 ^= self.0 >> 7;
            self.0 ^= self.0 << 17;
            self.0
        }

        fn below(&mut self, bound: usize) -> usize {
            usize::try_from(self.next() % bound as u64).unwrap_or(0)
        }
    }

    const WORDS: [&str; 24] = [
        "service",
        "session",
        "logon",
        "account",
        "process",
        "network",
        "kernel",
        "started",
        "stopped",
        "failed",
        "accepted",
        "denied",
        "user",
        "domain",
        "system",
        "policy",
        "object",
        "handle",
        "request",
        "workstation",
        "security",
        "package",
        "source",
        "privilege",
    ];

    /// One JSON line of about `size` bytes with `fields` fields: numbers, hex
    /// ids and names, then a message of words for the rest.
    fn record(random: &mut Random, size: usize, fields: usize, index: usize) -> Bytes {
        let mut line = format!(
            "{{\"timestamp\":\"2026-12-28T01:{:02}:{:02}.{:06}Z\"",
            index / 60 % 60,
            index % 60,
            random.below(1_000_000)
        );
        for field in 2..fields {
            let name = WORDS[field % WORDS.len()];
            let value = match field % 4 {
                0 => format!("{}", random.below(65_536)),
                1 => format!("\"0x{:08x}\"", random.next() & 0xffff_ffff),
                2 => format!("\"{}\"", WORDS[random.below(WORDS.len())]),
                _ => format!("\"10.{}.{}.{}\"", field, random.below(8), random.below(256)),
            };
            let _ = write!(line, ",\"{name}_{field}\":{value}");
        }
        line.push_str(",\"message\":\"");
        while line.len() + 2 < size {
            line.push_str(WORDS[random.below(WORDS.len())]);
            line.push(' ');
        }
        line.push_str("\"}");
        Bytes::from(line)
    }

    /// One in twenty of its records is at the tail size, one in a hundred at the
    /// longest.
    struct Shape {
        usual: usize,
        tail: usize,
        longest: usize,
        fields: usize,
    }

    const WINDOWS: Shape = Shape {
        usual: 873,
        tail: 1_350,
        longest: 2_450,
        fields: 23,
    };
    const AUDIT: Shape = Shape {
        usual: 993,
        tail: 1_010,
        longest: 1_028,
        fields: 27,
    };
    const SYSLOG: Shape = Shape {
        usual: 400,
        tail: 400,
        longest: 400,
        fields: 12,
    };
    const FLOW: Shape = Shape {
        usual: 500,
        tail: 500,
        longest: 500,
        fields: 25,
    };

    impl Shape {
        /// The record at `index` of a block, the `nth` of this shape in it.
        fn payload(&self, random: &mut Random, nth: usize, index: usize) -> Bytes {
            let size = match nth % 100 {
                99 => self.longest,
                n if n % 20 == 10 => self.tail,
                _ => self.usual,
            };
            record(random, size, self.fields, index)
        }
    }

    fn block(shapes: &[&Shape], records: usize) -> Vec<Bytes> {
        let mut random = Random(0x9e37_79b9_7f4a_7c15);
        (0..records)
            .map(|i| shapes[i % shapes.len()].payload(&mut random, i / shapes.len(), i))
            .collect()
    }

    fn single(size: usize) -> Vec<Bytes> {
        vec![record(&mut Random(7), size, 23, 0)]
    }

    fn cells() -> Vec<(&'static str, Vec<Bytes>)> {
        let mixed = [&WINDOWS, &AUDIT, &SYSLOG, &FLOW];
        vec![
            ("windows_1000", block(&[&WINDOWS], 1_000)),
            ("audit_1000", block(&[&AUDIT], 1_000)),
            ("syslog_1000", block(&[&SYSLOG], 1_000)),
            ("flow_1000", block(&[&FLOW], 1_000)),
            ("mixed_1", block(&mixed, 1)),
            ("mixed_100", block(&mixed, 100)),
            ("mixed_4mib", block(&mixed, 6_000)),
            ("one_64kib", single(64 << 10)),
            ("one_315kb", single(315_000)),
            ("one_5mib", single(5 << 20)),
        ]
    }

    // --- the receivers ---

    /// What a receiver has taken since it started.
    #[derive(Default)]
    struct Taken {
        records: AtomicU64,
        payload: AtomicU64,
        wire: AtomicU64,
        /// The last request's records, for the check once the clock has stopped.
        last: Mutex<Vec<Record>>,
    }

    /// The payloads, times and [`MARKS`] of `records`, in order.
    fn digest(records: &[Record], marks: impl Fn(&Record, &str) -> Option<Bytes>) -> u64 {
        let mut hasher = DefaultHasher::new();
        for record in records {
            record.payload.hash(&mut hasher);
            record.metadata.timestamp_ms.hash(&mut hasher);
            for (name, _) in MARKS {
                marks(record, name).hash(&mut hasher);
            }
        }
        hasher.finish()
    }

    impl Taken {
        fn count(&self, records: Vec<Record>) -> u64 {
            let bytes: usize = records.iter().map(|r| r.payload.len()).sum();
            let count = records.len() as u64;
            *self.last.lock() = black_box(records);
            self.records.fetch_add(count, Ordering::Relaxed);
            self.payload.fetch_add(bytes as u64, Ordering::Relaxed);
            count
        }

        /// [`digest`] of the last request.
        fn last_digest(&self) -> u64 {
            digest(&self.last.lock(), |record, name| {
                let mut headers = record.headers.iter();
                headers
                    .find(|(header, _)| &**header == name)
                    .map(|(_, value)| value.clone())
            })
        }
    }

    #[derive(Clone)]
    struct Receiver(Arc<Taken>);

    #[tonic::async_trait]
    impl proto::transport_server::Transport for Receiver {
        async fn push(
            &self,
            _: Request<proto::PushRequest>,
        ) -> Result<Response<proto::PushResponse>, Status> {
            Err(Status::unimplemented("not benched"))
        }

        async fn route_batch(
            &self,
            request: Request<proto::Batch>,
        ) -> Result<Response<proto::BatchAck>, Status> {
            let accepted = self.0.count(proto_batch_to_records(request.into_inner()));
            Ok(Response::new(proto::BatchAck { accepted }))
        }

        async fn health_check(
            &self,
            _: Request<proto::HealthCheckRequest>,
        ) -> Result<Response<proto::HealthCheckResponse>, Status> {
            Err(Status::unimplemented("not benched"))
        }
    }

    impl OtlpHandler for Receiver {
        fn receive(&self, request: OtlpRequest) -> impl Future<Output = OtlpAnswer> + Send {
            let answer = if let OtlpExport::Logs(logs) = request.export {
                self.0.count(log_records(logs));
                OtlpAnswer::stored()
            } else {
                OtlpAnswer::refused("not benched")
            };
            std::future::ready(answer)
        }
    }

    /// A connection that counts the bytes it reads.
    struct Counted(TcpStream, Arc<Taken>);

    impl tonic::transport::server::Connected for Counted {
        type ConnectInfo = ();
        fn connect_info(&self) {}
    }

    impl AsyncRead for Counted {
        fn poll_read(
            mut self: Pin<&mut Self>,
            cx: &mut Context<'_>,
            buf: &mut ReadBuf<'_>,
        ) -> Poll<std::io::Result<()>> {
            let before = buf.filled().len();
            let polled = Pin::new(&mut self.0).poll_read(cx, buf);
            let read = buf.filled().len() - before;
            self.1.wire.fetch_add(read as u64, Ordering::Relaxed);
            polled
        }
    }

    impl AsyncWrite for Counted {
        fn poll_write(
            mut self: Pin<&mut Self>,
            cx: &mut Context<'_>,
            buf: &[u8],
        ) -> Poll<std::io::Result<usize>> {
            Pin::new(&mut self.0).poll_write(cx, buf)
        }

        fn poll_flush(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<std::io::Result<()>> {
            Pin::new(&mut self.0).poll_flush(cx)
        }

        fn poll_shutdown(
            mut self: Pin<&mut Self>,
            cx: &mut Context<'_>,
        ) -> Poll<std::io::Result<()>> {
            Pin::new(&mut self.0).poll_shutdown(cx)
        }
    }

    /// This process's CPU time.
    fn cpu() -> Duration {
        let spent = rustix::time::clock_gettime(rustix::time::ClockId::ProcessCPUTime);
        Duration::new(
            u64::try_from(spent.tv_sec).unwrap_or(0),
            u32::try_from(spent.tv_nsec).unwrap_or(0),
        )
    }

    fn pin(cpu: Option<usize>) -> Result<(), Error> {
        if let Some(cpu) = cpu {
            if cpu >= rustix::thread::CpuSet::MAX_CPU {
                return Err(format!("no CPU {cpu}").into());
            }
            let mut set = rustix::thread::CpuSet::new();
            set.set(cpu);
            rustix::thread::sched_setaffinity(None, &set)?;
        }
        Ok(())
    }

    fn runtime() -> std::io::Result<tokio::runtime::Runtime> {
        tokio::runtime::Builder::new_current_thread()
            .enable_all()
            .build()
    }

    /// The child: serve both protocols, and print a line of totals for each line
    /// read. One that says [`CHECK`] adds the last request's digest.
    fn serve(options: &Options) -> Result<(), Error> {
        pin(options.server_cpu)?;
        let taken = Arc::new(Taken::default());
        let totals = Arc::clone(&taken);
        runtime()?.block_on(async move {
            let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await?;
            println!("{}", listener.local_addr()?.port());
            std::thread::spawn(move || {
                for asked in std::io::stdin().lock().lines() {
                    // Read before the digest, which is no part of the cost.
                    let spent = cpu().as_nanos();
                    let is_check = asked.is_ok_and(|line| line == CHECK);
                    println!(
                        "{spent} {} {} {} {}",
                        totals.wire.load(Ordering::Relaxed),
                        totals.records.load(Ordering::Relaxed),
                        totals.payload.load(Ordering::Relaxed),
                        if is_check { totals.last_digest() } else { 0 }
                    );
                }
                std::process::exit(0);
            });
            let counted = Arc::clone(&taken);
            let incoming = TcpListenerStream::new(listener).map(move |stream| {
                let stream = stream?;
                stream.set_nodelay(true)?;
                Ok::<_, std::io::Error>(Counted(stream, Arc::clone(&counted)))
            });
            let receiver = Receiver(taken);
            let otlp = OtlpService::new(&OtlpListenConfig::default(), receiver.clone())?;
            tonic::transport::Server::builder()
                .add_routes(tonic::service::Routes::from(otlp.router()))
                .add_service(
                    proto::transport_server::TransportServer::new(receiver)
                        .accept_compressed(CompressionEncoding::Gzip)
                        .max_decoding_message_size(MAX_MESSAGE),
                )
                .serve_with_incoming(incoming)
                .await?;
            Ok(())
        })
    }

    // --- the sender and the table ---

    #[derive(Clone, Copy, PartialEq, Eq)]
    enum Arm {
        Native,
        Otlp,
        OtlpBlock,
    }

    impl Arm {
        const ALL: [Self; 3] = [Self::Native, Self::Otlp, Self::OtlpBlock];

        const fn name(self) -> &'static str {
            match self {
                Self::Native => "native",
                Self::Otlp => "otlp",
                Self::OtlpBlock => "otlp_block",
            }
        }
    }

    /// A receiver process and its pipes.
    struct Server {
        child: Child,
        ask: ChildStdin,
        answer: BufReader<ChildStdout>,
        port: u16,
    }

    #[derive(Clone, Copy)]
    struct Totals {
        cpu_ns: u64,
        wire: u64,
        records: u64,
        payload: u64,
        /// The last request's digest, 0 when not asked for.
        digest: u64,
    }

    impl Server {
        fn start(options: &Options) -> Result<Self, Error> {
            let mut command = Command::new(std::env::current_exe()?);
            command.arg("--serve");
            if let Some(cpu) = options.server_cpu {
                command.args(["--server-cpu", &cpu.to_string()]);
            }
            let mut child = command
                .stdin(Stdio::piped())
                .stdout(Stdio::piped())
                .spawn()?;
            let ask = child.stdin.take().ok_or("no stdin")?;
            let mut answer = BufReader::new(child.stdout.take().ok_or("no stdout")?);
            let mut line = String::new();
            answer.read_line(&mut line)?;
            let port: u16 = line.trim().parse()?;
            Ok(Self {
                child,
                ask,
                answer,
                port,
            })
        }

        /// The totals so far, `ask` being empty or [`CHECK`].
        fn totals(&mut self, ask: &str) -> Result<Totals, Error> {
            self.ask.write_all(format!("{ask}\n").as_bytes())?;
            let mut line = String::new();
            self.answer.read_line(&mut line)?;
            let mut numbers = line.split_whitespace().map(str::parse::<u64>);
            let mut next = || -> Result<u64, Error> { Ok(numbers.next().ok_or("short line")??) };
            Ok(Totals {
                cpu_ns: next()?,
                wire: next()?,
                records: next()?,
                payload: next()?,
                digest: next()?,
            })
        }
    }

    impl Drop for Server {
        fn drop(&mut self) {
            let _ = self.child.kill();
            let _ = self.child.wait();
        }
    }

    /// Per record: CPU at each end in microseconds, and bytes on the wire.
    #[derive(Clone, Copy)]
    struct Cost {
        send: f64,
        receive: f64,
        wire: f64,
    }

    async fn drive<S: TransportSender>(
        sender: &S,
        records: &[Record],
        gzip: bool,
        server: &mut Server,
        time: Duration,
    ) -> Result<Cost, Error> {
        let send = async || match sender.send_batch(records).await {
            SendResult::Ok => Ok::<(), Error>(()),
            other => Err(format!("send answered {other:?}").into()),
        };
        let warm = Instant::now();
        while warm.elapsed() < time / 5 {
            send().await?;
        }
        let before = server.totals("")?;
        let cpu_before = cpu();
        let started = Instant::now();
        let mut blocks = 0_u64;
        while blocks < 3 || started.elapsed() < time {
            send().await?;
            blocks += 1;
        }
        let spent_ns = cpu().saturating_sub(cpu_before).as_nanos() as f64;
        let after = server.totals(CHECK)?;
        let count = blocks * records.len() as u64;
        let payload: usize = records.iter().map(|r| r.payload.len()).sum();
        if after.records - before.records != count
            || after.payload - before.payload != blocks * payload as u64
        {
            return Err("the receiver counted other records than were sent".into());
        }
        let expected = digest(records, |_, name| {
            let mark = MARKS.iter().find(|(mark, _)| *mark == name);
            mark.map(|(_, value)| Bytes::from_static(value.as_bytes()))
        });
        if after.digest != expected {
            return Err("the receiver took other records than were sent".into());
        }
        let wire = after.wire - before.wire;
        // One record's frames and headers can outweigh what gzip saves on it.
        if gzip && records.len() > 1 && wire >= blocks * payload as u64 {
            return Err("the requests were not compressed".into());
        }
        let per_record = 1.0 / count as f64;
        Ok(Cost {
            send: spent_ns * per_record / 1e3,
            receive: (after.cpu_ns - before.cpu_ns) as f64 * per_record / 1e3,
            wire: wire as f64 * per_record,
        })
    }

    async fn measure(
        arm: Arm,
        payloads: &[Bytes],
        gzip: bool,
        options: &Options,
    ) -> Result<Cost, Error> {
        let mut server = Server::start(options)?;
        let endpoint = format!("http://127.0.0.1:{}", server.port);
        let headers: Vec<(Arc<str>, Bytes)> = match arm {
            Arm::OtlpBlock => Vec::new(),
            Arm::Native | Arm::Otlp => MARKS
                .iter()
                .map(|(name, value)| (Arc::from(*name), Bytes::from_static(value.as_bytes())))
                .collect(),
        };
        let records: Vec<Record> = payloads
            .iter()
            .map(|payload| Record {
                payload: payload.clone(),
                key: None,
                headers: headers.clone(),
                metadata: RecordMeta {
                    timestamp_ms: Some(1_798_000_000_000),
                    format: PayloadFormat::Json,
                },
            })
            .collect();
        let compression = Compression::new(if gzip { Codec::Gzip } else { Codec::None });
        if arm == Arm::Native {
            let mut config = GrpcConfig::client(&endpoint);
            config.compression = compression;
            config.max_message_size = MAX_MESSAGE;
            let sender = GrpcTransport::new(&config).await?;
            return drive(&sender, &records, gzip, &mut server, options.time).await;
        }
        let mut config = OtlpConfig::grpc(&endpoint);
        config.compression = compression;
        if arm == Arm::OtlpBlock {
            config.resource_attributes = MARKS
                .iter()
                .map(|(name, value)| ((*name).to_string(), (*value).to_string()))
                .collect();
        }
        let sender = OtlpTransport::new(&config)?;
        drive(&sender, &records, gzip, &mut server, options.time).await
    }

    fn median(mut values: Vec<f64>) -> f64 {
        values.sort_by(f64::total_cmp);
        let mid = values.len() / 2;
        if values.len().is_multiple_of(2) {
            f64::midpoint(values[mid - 1], values[mid])
        } else {
            values[mid]
        }
    }

    /// How far apart `values` are, as a percentage of their median.
    fn spread(values: &[f64]) -> f64 {
        let (low, high) = values.iter().fold((f64::MAX, f64::MIN), |(low, high), v| {
            (low.min(*v), high.max(*v))
        });
        (high - low) / median(values.to_vec()) * 100.0
    }

    struct Options {
        serve: bool,
        time: Duration,
        runs: usize,
        cells: String,
        client_cpu: Option<usize>,
        server_cpu: Option<usize>,
    }

    impl Options {
        fn parse() -> Result<Self, Error> {
            let mut options = Self {
                serve: false,
                time: Duration::from_millis(1_500),
                runs: 3,
                cells: String::new(),
                client_cpu: None,
                server_cpu: None,
            };
            let mut args = std::env::args().skip(1);
            while let Some(arg) = args.next() {
                let mut value = || args.next().ok_or(format!("{arg} needs a value"));
                match arg.as_str() {
                    // cargo bench adds it.
                    "--bench" => {}
                    "--serve" => options.serve = true,
                    "--seconds" => {
                        options.time = Duration::try_from_secs_f64(value()?.parse()?)?;
                    }
                    "--runs" => options.runs = value()?.parse::<usize>()?.max(1),
                    "--cells" => options.cells = value()?,
                    "--client-cpu" => options.client_cpu = Some(value()?.parse()?),
                    "--server-cpu" => options.server_cpu = Some(value()?.parse()?),
                    other => return Err(format!("unknown argument {other}").into()),
                }
            }
            Ok(options)
        }
    }

    pub fn main() -> Result<(), Error> {
        let options = Options::parse()?;
        if options.serve {
            return serve(&options);
        }
        pin(options.client_cpu)?;
        let runtime = runtime()?;
        println!(
            "| cell | gzip | protocol | send us/record | receive us/record | receive spread % | \
             wire bytes/record | receive vs native | send vs native |"
        );
        println!("|---|---|---|---|---|---|---|---|---|");
        let mut cells = cells();
        cells.retain(|(cell, _)| cell.contains(&options.cells));
        if cells.is_empty() {
            return Err(format!("no cell is named {}", options.cells).into());
        }
        for (cell, payloads) in cells {
            for gzip in [false, true] {
                let mut costs: [Vec<Cost>; 3] = Default::default();
                for run in 0..options.runs {
                    // Each run starts with another protocol, so drift lands on all three.
                    for step in 0..Arm::ALL.len() {
                        let place = (run + step) % Arm::ALL.len();
                        let cost = runtime.block_on(measure(
                            Arm::ALL[place],
                            &payloads,
                            gzip,
                            &options,
                        ))?;
                        costs[place].push(cost);
                    }
                }
                let of = |place: usize, part: fn(&Cost) -> f64| -> Vec<f64> {
                    costs[place].iter().map(part).collect()
                };
                let native_receive = median(of(0, |c| c.receive));
                let native_send = median(of(0, |c| c.send));
                for (place, arm) in Arm::ALL.iter().enumerate() {
                    let receive = median(of(place, |c| c.receive));
                    let send = median(of(place, |c| c.send));
                    println!(
                        "| {cell} | {} | {} | {send:.3} | {receive:.3} | {:.1} | {:.1} | {:+.1}% | {:+.1}% |",
                        if gzip { "yes" } else { "no" },
                        arm.name(),
                        spread(&of(place, |c| c.receive)),
                        median(of(place, |c| c.wire)),
                        (receive / native_receive - 1.0) * 100.0,
                        (send / native_send - 1.0) * 100.0,
                    );
                }
            }
        }
        Ok(())
    }
}

#[cfg(target_os = "linux")]
fn main() -> Result<(), Box<dyn std::error::Error>> {
    bench::main()
}

#[cfg(not(target_os = "linux"))]
fn main() {}
