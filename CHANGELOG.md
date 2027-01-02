# Changelog

Rendered by CI and committed back at the end of a release -- do not edit by
hand. Release notes also appear on the GitHub Releases page, one per tag.

## [2.15.7](https://github.com/hyperi-io/scalo-rs/compare/v2.15.6...v2.15.7) (2027-01-02)

### Bug Fixes

* build an HTTP or gRPC sender with no server in the binary ([a6b3d5c](https://github.com/hyperi-io/scalo-rs/commit/a6b3d5cc59cf0a09d3c03b76b17e3164e2929db8))

## [2.15.6](https://github.com/hyperi-io/scalo-rs/compare/v2.15.5...v2.15.6) (2027-01-02)

### Bug Fixes

* count a record service's messages in its memory budget ([c1545d7](https://github.com/hyperi-io/scalo-rs/commit/c1545d745fdc01bfc9da772535af536b99cbf89d))

## [2.15.5](https://github.com/hyperi-io/scalo-rs/compare/v2.15.4...v2.15.5) (2026-12-31)

### Bug Fixes

* serve HTTP, gRPC and OTLP through one server ([594e18e](https://github.com/hyperi-io/scalo-rs/commit/594e18ec433884da2b41dea03aba05a191104e76))

## [2.15.4](https://github.com/hyperi-io/scalo-rs/compare/v2.15.3...v2.15.4) (2026-12-31)

### Bug Fixes

* count HTTP responses, name what isn't ready, log a panic ([b59c154](https://github.com/hyperi-io/scalo-rs/commit/b59c154a289a205bc92ee433da65be6f0d0dcf8f))
* move the code to crates/ for the OCD release ([9232070](https://github.com/hyperi-io/scalo-rs/commit/9232070d7c6fea69cbf4cf75abe0f03575e51a57))
* prove the byte decoders with Kani ([b8d1e1f](https://github.com/hyperi-io/scalo-rs/commit/b8d1e1f9f89b28fff60564b9b39c1ebd3fc77452)), closes [#1012](https://github.com/hyperi-io/scalo-rs/issues/1012)

## [2.15.3](https://github.com/hyperi-io/scalo-rs/compare/v2.15.2...v2.15.3) (2026-12-29)

### Bug Fixes

* name lost spool files, wrong keys and full disks ([1dca464](https://github.com/hyperi-io/scalo-rs/commit/1dca4646009a9905c2872dfd71a72dc11b3669be))

## [2.15.2](https://github.com/hyperi-io/scalo-rs/compare/v2.15.1...v2.15.2) (2026-12-29)

### Bug Fixes

* send records over a one-way link in signed files ([5a389dc](https://github.com/hyperi-io/scalo-rs/commit/5a389dc1d8ae3ffbf4d270ce768bfb7b39f0a8ce)), closes [#141](https://github.com/hyperi-io/scalo-rs/issues/141)

## [2.15.1](https://github.com/hyperi-io/scalo-rs/compare/v2.15.0...v2.15.1) (2026-12-29)

### Bug Fixes

* keep a relay's records on disk through an outage ([47d4e09](https://github.com/hyperi-io/scalo-rs/commit/47d4e091429225de8d7ae93936da3da5bc7d56fc)), closes [#1017](https://github.com/hyperi-io/scalo-rs/issues/1017) [#1049](https://github.com/hyperi-io/scalo-rs/issues/1049)

## [2.15.0](https://github.com/hyperi-io/scalo-rs/compare/v2.14.92...v2.15.0) (2026-12-28)

### Features

* receive OTLP and send one way over UDP ([c9f8344](https://github.com/hyperi-io/scalo-rs/commit/c9f8344917ed4c9b9bd7138a412030110c0ed173)), closes [#76](https://github.com/hyperi-io/scalo-rs/issues/76) [#782](https://github.com/hyperi-io/scalo-rs/issues/782) [#1020](https://github.com/hyperi-io/scalo-rs/issues/1020)

## [2.14.92](https://github.com/hyperi-io/scalo-rs/compare/v2.14.91...v2.14.92) (2026-12-28)

### Bug Fixes

* **spool:** keep a queue locked when its lock files are deleted ([37363fa](https://github.com/hyperi-io/scalo-rs/commit/37363fa351f47ffee27b934872fd364997b2dd9c))

## [2.14.91](https://github.com/hyperi-io/scalo-rs/compare/v2.14.90...v2.14.91) (2026-12-27)

### Bug Fixes

* let an app hand a TLS listener its client CAs ([977805f](https://github.com/hyperi-io/scalo-rs/commit/977805f204303f4148130fbc3d65b4db53d357a1))

## [2.14.90](https://github.com/hyperi-io/scalo-rs/compare/v2.14.89...v2.14.90) (2026-12-27)

### Bug Fixes

* report certificate expiry and correct spill delivery status ([cc63b48](https://github.com/hyperi-io/scalo-rs/commit/cc63b48439d59d8d551efc2fa7052eef92178db8))

## [2.14.89](https://github.com/hyperi-io/scalo-rs/compare/v2.14.88...v2.14.89) (2026-12-27)

### Bug Fixes

* pin the APT signing key and private spool files ([a623c49](https://github.com/hyperi-io/scalo-rs/commit/a623c4929c4711ed36054210145a798b2e7f075f))
* publish the pinned APT signing key ([1b85075](https://github.com/hyperi-io/scalo-rs/commit/1b85075bf44adcbbf8e9773a66753a67ecc9ba93))
* publish the pinned APT signing key ([17ee88b](https://github.com/hyperi-io/scalo-rs/commit/17ee88bba0f87a095d6b0ac085a32a467280681c))

## [2.14.88](https://github.com/hyperi-io/scalo-rs/compare/v2.14.87...v2.14.88) (2026-12-27)

### Bug Fixes

* **ci:** give a fork's pull request a runner ([db17a4f](https://github.com/hyperi-io/scalo-rs/commit/db17a4fadb5bce011a4cc277b6dbae57d0711953))
* report a spool that can't be counted at start ([ad97b48](https://github.com/hyperi-io/scalo-rs/commit/ad97b487361ad2c8ae3d496fa75cea5f5f440252))
* **spool:** hold a record that can't be read until it is set aside ([30aeafe](https://github.com/hyperi-io/scalo-rs/commit/30aeafe42625a54e41851a5287155980e347a532))
* **tls:** trust roots held in memory ([246aa90](https://github.com/hyperi-io/scalo-rs/commit/246aa901f64e8054eed8bf00d8e675400d6031fa))
* **transport:** size receive buffers ([3917c4d](https://github.com/hyperi-io/scalo-rs/commit/3917c4d7d8ca781800e2f58d32efce2e0ba0c2d6)), closes [#1030](https://github.com/hyperi-io/scalo-rs/issues/1030)

## [2.14.87](https://github.com/hyperi-io/scalo-rs/compare/v2.14.86...v2.14.87) (2026-12-26)

### Bug Fixes

* **chart:** name each ConfigMap by its content ([672ac9e](https://github.com/hyperi-io/scalo-rs/commit/672ac9e54c87c91eb9c5bce0dfe1b35a1c2c5664))
* **config:** apply an edit made while a service starts ([6a4e011](https://github.com/hyperi-io/scalo-rs/commit/6a4e011275a6b18b969a3fcd9ae124fcf700c42a))
* **config:** report an env var that can't be read ([a2b730a](https://github.com/hyperi-io/scalo-rs/commit/a2b730aa757e0f8fc25be5789b6e934ecc175800))
* **dlq:** reject a DLQ config with no backend ([f8e5112](https://github.com/hyperi-io/scalo-rs/commit/f8e51126c086da66683624a4ae35acb6c81cd074))
* **grippo:** add a grippo-html feature ([90497f7](https://github.com/hyperi-io/scalo-rs/commit/90497f741115d3cf6a01a2f2c903ac4cfdf94254))
* **grpc:** keep headers and send one call for send_batch_each ([17f11f1](https://github.com/hyperi-io/scalo-rs/commit/17f11f17150bd1466c6dc062ac1c629c0c37e385))
* **kafka:** drop the admin's own consumer group ([b6c80a8](https://github.com/hyperi-io/scalo-rs/commit/b6c80a8ff66435a40bb21a920bc0d84a55fd9ae8))
* **kafka:** retry a test broker that lost its port ([94c9a95](https://github.com/hyperi-io/scalo-rs/commit/94c9a952908766d2c438d836c4a92d87f1b00952))
* **kafka:** warn when the password is a secret reference ([b3dff44](https://github.com/hyperi-io/scalo-rs/commit/b3dff4492dee8f387bf2fcfbaefdba1aa9416bc0))
* let apps drop the metrics dependency and prime a config watch ([0ea426e](https://github.com/hyperi-io/scalo-rs/commit/0ea426ed54d8d903a3e59b2d533ff602e7a94994))
* **logger:** limit line length during scrubbing ([0537c26](https://github.com/hyperi-io/scalo-rs/commit/0537c26fe86cae52fe2815c3d4420dca4b2da61a))
* **metrics:** label the delivery guarantee by source ([9887c25](https://github.com/hyperi-io/scalo-rs/commit/9887c250d39ee5d655c177642b8639161b03a63e))
* **otel:** skip exports to the app's OTLP listener ([e7902f2](https://github.com/hyperi-io/scalo-rs/commit/e7902f2f6a946784286af6becb578bda4598a93c))
* **otlp:** keep maps and arrays with non-finite values ([187a908](https://github.com/hyperi-io/scalo-rs/commit/187a908349f894c50c82ee04969d7d14baae8bc3))
* **otlp:** write a repeated attribute key once ([c6f115d](https://github.com/hyperi-io/scalo-rs/commit/c6f115d63352e0e0e45759c43a309cd6b593c9d8))
* rust DevOps in a crate. Why not just call it what it is? Thanks Lee ([816b88c](https://github.com/hyperi-io/scalo-rs/commit/816b88caab204a0b44c9b267eb2fdc3d175b2332))

## [2.14.86](https://github.com/hyperi-io/scalo-rs/compare/v2.14.85...v2.14.86) (2026-12-22)

### Bug Fixes

* **cli:** run artefact commands on a read-only disk ([a4fcbdf](https://github.com/hyperi-io/scalo-rs/commit/a4fcbdfa1b4ab0b5f27034ead9f98730bae93cd9))
* **kafka:** stop the topic refresh logging errors ([0c05867](https://github.com/hyperi-io/scalo-rs/commit/0c0586760e9b2445645c7cecb5001e6aa7c3c66a))
* **logger:** reject an unknown log level in setup_default ([80c8c85](https://github.com/hyperi-io/scalo-rs/commit/80c8c85570a4a40f49a9341856a97be06a9a2147))

## [2.14.85](https://github.com/hyperi-io/scalo-rs/compare/v2.14.84...v2.14.85) (2026-12-22)

### Bug Fixes

* **cli:** keep the probes up until run_service ends ([d53753f](https://github.com/hyperi-io/scalo-rs/commit/d53753ffa9b33209e8f5933d038acef0c6fa3d6f))
* **deployment:** keep the metrics port off the Compose host ([e16d4e7](https://github.com/hyperi-io/scalo-rs/commit/e16d4e7dd764cfef2d8fb93397ffe8f8daf6f6aa))
* handle an actor's queued commands on shutdown ([1dcbac3](https://github.com/hyperi-io/scalo-rs/commit/1dcbac3aaf3eff86ac4fd1a9610e4c7069a932bc))
* **kafka:** move every partition in an admin offset reset ([7e29a82](https://github.com/hyperi-io/scalo-rs/commit/7e29a82337033201ac340113d10dc29d36758a56))
* keep the log text, cut long fields and split cached logins ([5dbb008](https://github.com/hyperi-io/scalo-rs/commit/5dbb008d1e702b9e3499dfccbbbe117a65816008))
* **security:** drop the value from a YAML enum error ([20a5056](https://github.com/hyperi-io/scalo-rs/commit/20a50564164c693bc941c0a141d221bae50e0098))
* **security:** mask secrets in exported trace spans ([0e20766](https://github.com/hyperi-io/scalo-rs/commit/0e20766213d6b5b7a892f74598a748a31fa3016f))

## [2.14.84](https://github.com/hyperi-io/scalo-rs/compare/v2.14.83...v2.14.84) (2026-12-22)

### Bug Fixes

* accept the 2.14.84 API changes in cargo-semver-checks ([56482e2](https://github.com/hyperi-io/scalo-rs/commit/56482e260ef19761145ea9de83be2c958e99dcfd))
* **deps:** drop stale advisory ignores and the cel cap ([dd7fbd9](https://github.com/hyperi-io/scalo-rs/commit/dd7fbd9b285a62546c2574631342fb1aa6793735))
* **deps:** take grippo 0.5.10 ([fe8f184](https://github.com/hyperi-io/scalo-rs/commit/fe8f184437a4183c02bc0df5bdf048772a119633))
* **deps:** take grippo 0.5.9 ([dc60209](https://github.com/hyperi-io/scalo-rs/commit/dc60209ef0a364ae1ec3768e3a4628728f5ecabd))
* **deps:** update aws-sdk ([4a09013](https://github.com/hyperi-io/scalo-rs/commit/4a09013e86a99d1f803b2b2abf0485b48f1b011f))
* **deps:** update dtolnay/rust-toolchain digest to d915a31 ([53fd9da](https://github.com/hyperi-io/scalo-rs/commit/53fd9dadab492b95c965d1da1de36a10717e5c13))
* **deps:** update rust-dependencies ([87933ba](https://github.com/hyperi-io/scalo-rs/commit/87933ba92d7864d509686404ef516b65133c3567))
* **deps:** update tonic-prost to >=0.14.10, <0.15 ([b229ea9](https://github.com/hyperi-io/scalo-rs/commit/b229ea95333af207e56189484eed9cc0372af0e4))
* feed scaling pressure from the runtime, opt-in ([8282496](https://github.com/hyperi-io/scalo-rs/commit/8282496b049d76aa9f2a445c19ffb8eb94c0e99f))
* fetch a pinned add-on binary into the image ([b4de467](https://github.com/hyperi-io/scalo-rs/commit/b4de467cc921533af85ca6be81261c5af37a21fb))
* **framing:** report a missing comma in json_array as malformed ([2235e07](https://github.com/hyperi-io/scalo-rs/commit/2235e073f1e1c94657a8fded70642db06f8769c7))
* **logger:** mask coloured text lines on grippo 0.5.8 ([1461417](https://github.com/hyperi-io/scalo-rs/commit/1461417c2989bb81dca01fe044ed14b633d07290))

## [2.14.83](https://github.com/hyperi-io/scalo-rs/compare/v2.14.82...v2.14.83) (2026-12-20)

### Bug Fixes

* add a GeoIP lookup reader with a bounded cache ([b7366c9](https://github.com/hyperi-io/scalo-rs/commit/b7366c96716ed1eb0d5a9e32ccf05ceb36846580))
* await an inbound gate and reload its band ([7801b3e](https://github.com/hyperi-io/scalo-rs/commit/7801b3e2930314ba5c967dc762c36069e61a076c))
* build an HTTPS connector from ClientTls ([8c05f96](https://github.com/hyperi-io/scalo-rs/commit/8c05f9681eedaac08688a3f17e1d5613ebcf0880))
* **deps:** take grippo 0.5.7 ([45c97ff](https://github.com/hyperi-io/scalo-rs/commit/45c97ffa99c155443bf989972f95a14a95aeca20))
* **deps:** take testcontainers 0.29 ([8963046](https://github.com/hyperi-io/scalo-rs/commit/896304621d64bac42bd231429f6368eeefac6950))
* detect codecs for compressed async streams ([56e87cc](https://github.com/hyperi-io/scalo-rs/commit/56e87cc86c3e9d481db87a52cdd1dc2add2a2315))
* gate the default hold constant to its users ([8c12696](https://github.com/hyperi-io/scalo-rs/commit/8c12696c0f3ee7bc213b272b1aad274ddee6e796))
* hooks for each HttpClient send_signed call ([a404f0f](https://github.com/hyperi-io/scalo-rs/commit/a404f0fd449dc79e919875d4fdd8cc57b3bcd532))
* **otlp:** map log records to exporter table rows ([755683f](https://github.com/hyperi-io/scalo-rs/commit/755683f496c8dc2e7378b55ccea72a02acfcfc0d))
* print the Dockerfile, compose file and contract ([eacaf89](https://github.com/hyperi-io/scalo-rs/commit/eacaf89f9231c8a799dbbfa6029c9374b10855c9))
* release lease bytes from their own window ([f9ca3e3](https://github.com/hyperi-io/scalo-rs/commit/f9ca3e328e8e91027dc6fe173cf525eaa2c9c5db))
* require a bearer token or signature on HTTP receive ([314c73c](https://github.com/hyperi-io/scalo-rs/commit/314c73cf2b90f99803d527504624ced24b85754b))
* send a record's partition key as the Kafka message key ([5a3d280](https://github.com/hyperi-io/scalo-rs/commit/5a3d2802f99fd451eeaee0a0488691393f38ef1a))

## [2.14.82](https://github.com/hyperi-io/scalo-rs/compare/v2.14.81...v2.14.82) (2026-12-19)

### Bug Fixes

* add io::write_durable for crash-safe file replacement ([54cba39](https://github.com/hyperi-io/scalo-rs/commit/54cba39ff946105ebecf9e9f8cd02121e7023188))
* add the public-rest TLS exception preset ([303c484](https://github.com/hyperi-io/scalo-rs/commit/303c484487af6b1993c7d945cab15e475a8df588))
* arm a governed HTTP receiver from ReceiverOptions ([2874aaa](https://github.com/hyperi-io/scalo-rs/commit/2874aaa014046ee4a14f43d8d03a5eabfaea7b28))
* arm a governed receiver on the hold ladder ([e18eea1](https://github.com/hyperi-io/scalo-rs/commit/e18eea1231e96e4b0f6a6372a40137f062d35d29))
* ask a Kafka sender if one topic is missing ([1f17ac2](https://github.com/hyperi-io/scalo-rs/commit/1f17ac285b617428343e99f87c5a0d7c94e95384))
* bisect a refused block in the sink stack ([91b6f48](https://github.com/hyperi-io/scalo-rs/commit/91b6f48b781268abda5fe339551514a5f3715355))
* bound the syslog queue by bytes and pressure ([6672725](https://github.com/hyperi-io/scalo-rs/commit/667272510bda6ff2afc11526cb04ab9e65bb7dba))
* build a Kafka sender config with no broker guess ([59d4e9b](https://github.com/hyperi-io/scalo-rs/commit/59d4e9beb888d725c418e9e94c1bddaf86031ca7))
* build token exchanges from public endpoint checks ([d265614](https://github.com/hyperi-io/scalo-rs/commit/d265614f960b760d9017777c7997c22d0156934b))
* check the CEL profile tests with grippo's parser ([4591699](https://github.com/hyperi-io/scalo-rs/commit/459169905beb7dbba797396d5a61fe28f619099a))
* compare DLQ config with == ([9c4215c](https://github.com/hyperi-io/scalo-rs/commit/9c4215c8280cbbb0d9f40f1cba6339861b641644))
* **compression:** check lz4 and zstd content and refuse cut frames ([7b11a80](https://github.com/hyperi-io/scalo-rs/commit/7b11a800a2a68ade0959fd6738c7034f033da987))
* correct config and logger behaviour and docs ([781c71a](https://github.com/hyperi-io/scalo-rs/commit/781c71af61d008ca06030e41dbcf22eaeb468361))
* correct five doc comments against the code ([b35bc05](https://github.com/hyperi-io/scalo-rs/commit/b35bc059209e7f3694bc51e3e12929bfe77ded37))
* dead-letter a Kafka record the broker refuses ([0c6fabe](https://github.com/hyperi-io/scalo-rs/commit/0c6fabeb083267570bb0894fa8007c40e38f3569))
* decode every frame of a multi-flush stream ([d07b4b6](https://github.com/hyperi-io/scalo-rs/commit/d07b4b63b7e3916a0cb30a56304e31dc495ac013))
* **deployment:** blank secret defaults in config schemas ([a5625b5](https://github.com/hyperi-io/scalo-rs/commit/a5625b544f56712c85abc53307d94090ab8bda7d)), closes [scalo-py#336](https://github.com/hyperi-io/scalo-py/issues/336)
* deprecate the two HttpServerConfig fields that do nothing ([c5da354](https://github.com/hyperi-io/scalo-rs/commit/c5da354baa87bf6989e7152260735575a8890e02))
* **deps:** take grippo 0.5.1 ([f5411d2](https://github.com/hyperi-io/scalo-rs/commit/f5411d2d161ec3777af9e992c30540a2bd2235e4))
* **deps:** take grippo 0.5.2 ([c63dcc8](https://github.com/hyperi-io/scalo-rs/commit/c63dcc85262fbf67321d9bf7d1f9df649129dbdb))
* **deps:** take grippo 0.5.3 ([34ae7ab](https://github.com/hyperi-io/scalo-rs/commit/34ae7abc4eba05a2d2d0e674867812575fb9e4ce))
* **deps:** take grippo 0.5.4 and wasmtime 48.0.12 ([26886f5](https://github.com/hyperi-io/scalo-rs/commit/26886f554d66e644f7cc135492177546444f70d4))
* **deps:** take grippo 0.5.5 ([3cb8fe9](https://github.com/hyperi-io/scalo-rs/commit/3cb8fe9bd3db3d79e6a467d0ffb3d44d68532357))
* **deps:** take grippo 0.5.6 ([01341d5](https://github.com/hyperi-io/scalo-rs/commit/01341d5c63fffdb5e832250e586cbbbd7e797c31))
* **deps:** take system-configuration 0.8 ([d73d18e](https://github.com/hyperi-io/scalo-rs/commit/d73d18eae8d6604479ae2263038d058b6aa0c260))
* **deps:** update dependency vectordotdev/vector to v0.63.0 ([e1259ee](https://github.com/hyperi-io/scalo-rs/commit/e1259eecadf46ae76ab2e3d307e23e5b4d295e6f))
* **deps:** update rust-dependencies ([9dd138e](https://github.com/hyperi-io/scalo-rs/commit/9dd138ea80db264018ef076aadc756894e25c85f))
* fail readiness when a syslog listener ends ([b7c6737](https://github.com/hyperi-io/scalo-rs/commit/b7c67376b2696136ab8d201d31efaebaefa181ba))
* **framing:** decode JSON streams on grippo's scanner ([df1dcd0](https://github.com/hyperi-io/scalo-rs/commit/df1dcd0903d659761406861885a70fd13edcd7b6))
* give up on a stalled geoip download ([4391c32](https://github.com/hyperi-io/scalo-rs/commit/4391c32f50c4deb6f621d0675bac0ebd2c5d6e5d))
* **http_client:** add a read timeout ([069cd83](https://github.com/hyperi-io/scalo-rs/commit/069cd83600a050b973a2c8b19db42eefb9378cfa))
* keep one list of restricted CEL functions ([18c5eeb](https://github.com/hyperi-io/scalo-rs/commit/18c5eeb1c87470c64fdf235111f7ec86e46707ca))
* keep the value out of a config extraction error ([c52536b](https://github.com/hyperi-io/scalo-rs/commit/c52536baaa4ea01a65166351dbbe7c572d79e072))
* layer the flat env names onto Kafka and DLQ config ([69d7c47](https://github.com/hyperi-io/scalo-rs/commit/69d7c476d93b09f83f86e85210df476db41981f0))
* let a component report without failing readiness ([5872784](https://github.com/hyperi-io/scalo-rs/commit/5872784823443c2c50d200e156600a0b5a0304ef))
* let a supervisor read the drain deadline ([c944b35](https://github.com/hyperi-io/scalo-rs/commit/c944b3591e3247aab4dd3e5265ddb6ef29f08397))
* let an app set the default geoip data_dir ([bf1f4dc](https://github.com/hyperi-io/scalo-rs/commit/bf1f4dc1246db72a72731c9ebccbb6ad88845739))
* let callers set empty env options ([06f15ff](https://github.com/hyperi-io/scalo-rs/commit/06f15ff477af6e901b6496e40864a738082bfb64))
* let config name the env vars whose empty value is set ([66b445d](https://github.com/hyperi-io/scalo-rs/commit/66b445dea37f646ea8f4afd5459a07a3965d9371))
* list the compiled features that need a native package ([005ad62](https://github.com/hyperi-io/scalo-rs/commit/005ad6276a2d83ee24ef39684de4dc538b9d1cdf))
* list the sections a config reload changed ([79fbd35](https://github.com/hyperi-io/scalo-rs/commit/79fbd35718385d50b2d31e90086a621f194de692))
* log a disabled span export at debug ([b2a658b](https://github.com/hyperi-io/scalo-rs/commit/b2a658b96f80415f8a3d5a01dd02d31843af581e))
* **logger:** buffer log writes and use a level-aware queue ([1e7af14](https://github.com/hyperi-io/scalo-rs/commit/1e7af1421f3f65511a85d091950fbbb95cc3d982))
* **memory:** give each producer its own byte cap ([726c508](https://github.com/hyperi-io/scalo-rs/commit/726c508262937d82c6cd7cd276ce325e721fc9b7)), closes [#89](https://github.com/hyperi-io/scalo-rs/issues/89)
* merge raw librdkafka maps with alias handling ([dfd74fc](https://github.com/hyperi-io/scalo-rs/commit/dfd74fc328a5db7f686b8f930b2ff59ca48c74b9))
* pin Kafka topics that topic_exclude would drop ([ddb860e](https://github.com/hyperi-io/scalo-rs/commit/ddb860e986e23d59f0798cd2862af24f912bd1c3))
* place dead letters in the DLQ with one call ([52b13e8](https://github.com/hyperi-io/scalo-rs/commit/52b13e863e853eae7fbc35ae63d7dd7fbab34e51))
* point the Dockerfile floor comment at tls-kafka.md ([2040e7c](https://github.com/hyperi-io/scalo-rs/commit/2040e7cf3bb57118e32f1d8d5d7c5499e69fb054))
* pull tracing-opentelemetry only with otel-tracing ([c1c9b53](https://github.com/hyperi-io/scalo-rs/commit/c1c9b53bb79b276a108bb41a261b590da797b4f4))
* re-export grippo's CarriageReturns from framing ([6e90a0b](https://github.com/hyperi-io/scalo-rs/commit/6e90a0b51acfa4020a3874fbbaaf2a1dc64a5808))
* reach loopback directly from HttpClient ([bfbcbea](https://github.com/hyperi-io/scalo-rs/commit/bfbcbeaef35e0c9bd0dfd907fc0e360879da6909))
* read Kafka position lag from an AnyReceiver ([bfc0ebe](https://github.com/hyperi-io/scalo-rs/commit/bfc0ebec4b55c681af86909634c341d945aa0175))
* read top's scrape with grippo's Prometheus reader ([a5f766b](https://github.com/hyperi-io/scalo-rs/commit/a5f766bd18badd74121223241759328c04e0ff6d))
* refresh a stale sender and send its block again ([9ff09a6](https://github.com/hyperi-io/scalo-rs/commit/9ff09a624df63ad0640098fa08a23b08172a0477))
* refuse a plaintext HTTP endpoint off loopback ([82cc8ce](https://github.com/hyperi-io/scalo-rs/commit/82cc8ce697524538ccbeaff9af6403c28ed4a2a4))
* reject SASL mechanisms on non-SASL protocols ([c29c8c5](https://github.com/hyperi-io/scalo-rs/commit/c29c8c5645b946aee923f44c14a837d02245398e))
* report dropped records and dead letters from process ([e79e3a2](https://github.com/hyperi-io/scalo-rs/commit/e79e3a206bbb331b4dc81d59826c923aa75a196e))
* resolve a secret spec as a reference only ([f2785af](https://github.com/hyperi-io/scalo-rs/commit/f2785af4bb3f0edacd366e7de50f82855ae590a9))
* resolve enrichment series once per table ([62d09ae](https://github.com/hyperi-io/scalo-rs/commit/62d09ae315784f291a397b1426f9e70d11c0d36c))
* resume a fan-out past the destinations that accepted ([1ae7482](https://github.com/hyperi-io/scalo-rs/commit/1ae7482c2ce5940761fa53a917dabf77f0b52312))
* return from stop_server once the listener is closed ([8e7ffda](https://github.com/hyperi-io/scalo-rs/commit/8e7ffda8cfcb246a38a5bc5e41fbd34ee3d1a34b))
* return one SendResult per record from a block send ([d647983](https://github.com/hyperi-io/scalo-rs/commit/d6479831504e7afa45976bf3ed6c168eaac8e142))
* run blocking work through grippo off_worker ([0e4f2c1](https://github.com/hyperi-io/scalo-rs/commit/0e4f2c1e8743f60e0020da466444d4961035f40a))
* send records through a Vector-compatible client ([f355e07](https://github.com/hyperi-io/scalo-rs/commit/f355e07d80be24a8fcf83dc57e2d32e50ef135dd))
* set a rate limit as one call per interval ([0e79060](https://github.com/hyperi-io/scalo-rs/commit/0e7906050969d414b34d4a84076d229eb2008721))
* size the Tokio runtime with a floor of 2 workers ([fbd5f6a](https://github.com/hyperi-io/scalo-rs/commit/fbd5f6a233e1d8a05e25c37fb3c1788a4b7b30c2))
* space calls at a fractional rate ([e573a19](https://github.com/hyperi-io/scalo-rs/commit/e573a19ff6801237dc28c650f9695b86393adb54))
* **transport:** reach loopback directly under proxy: system ([6d8953b](https://github.com/hyperi-io/scalo-rs/commit/6d8953bb6202a6d14c746d5e25f6ed5a41804381))
* use grippo's number_form in rules ([a80d301](https://github.com/hyperi-io/scalo-rs/commit/a80d3018f91e74527f372a141d677d8e7646423c))

## [2.14.81](https://github.com/hyperi-io/scalo-rs/compare/v2.14.80...v2.14.81) (2026-12-17)

### Bug Fixes

* **bench:** count outbound filter and sink wrapper instructions ([d9ac224](https://github.com/hyperi-io/scalo-rs/commit/d9ac224a8a612fa282f1f78b4821fca86dee48e2))
* **bench:** count tiered spill instructions ([f680c90](https://github.com/hyperi-io/scalo-rs/commit/f680c90ec530cdae3a90df62b35dc321b6a1dec5))
* **build:** deny lint warnings with build.warnings ([ef125a5](https://github.com/hyperi-io/scalo-rs/commit/ef125a5610b311c4ed98e64fd366e8550149c9ec))
* **ci:** abort tests after two stalled heartbeats ([ee15f0f](https://github.com/hyperi-io/scalo-rs/commit/ee15f0f1932038c4bfdf7d70718b32e891c54849))
* **ci:** count memory stalls at 64 MiB of anon refaults ([1c0686d](https://github.com/hyperi-io/scalo-rs/commit/1c0686dd30943f94384a33178042e0d1ee1e1ea0))
* **ci:** hold the memory-watch abort for four stalled heartbeats ([2ec6ee7](https://github.com/hyperi-io/scalo-rs/commit/2ec6ee7355460f648496527ee703361aa67858e6)), closes [#548](https://github.com/hyperi-io/scalo-rs/issues/548)
* **ci:** stop stalled tests before runner loss ([2c07d93](https://github.com/hyperi-io/scalo-rs/commit/2c07d934616d70b0e8bc6fed14c48b2a756e37b9)), closes [#548](https://github.com/hyperi-io/scalo-rs/issues/548) [#548](https://github.com/hyperi-io/scalo-rs/issues/548) [#548](https://github.com/hyperi-io/scalo-rs/issues/548)
* **deps:** move to grippo 0.5.0 ([3023d30](https://github.com/hyperi-io/scalo-rs/commit/3023d30765960a6635b093f2444a43b1e21f68f4))
* **deps:** raise minimum grippo version to 0.4.6 ([fd313db](https://github.com/hyperi-io/scalo-rs/commit/fd313db7c5012e760cc45670555caf376aa8a196))
* **governor:** expose per-receive saturation ([b79f3e9](https://github.com/hyperi-io/scalo-rs/commit/b79f3e9b7de7e3e4318f43082a5d6b5f22f155c7)), closes [#224](https://github.com/hyperi-io/scalo-rs/issues/224)
* **grpc:** cap entries per Vector PushEvents ([70da8ee](https://github.com/hyperi-io/scalo-rs/commit/70da8ee8569a4ba9011dbcbf20dba23b51ae1a9f))
* **grpc:** cap records and headers per RouteBatch ([0c8ec9a](https://github.com/hyperi-io/scalo-rs/commit/0c8ec9a47b956f0fdd6348f6dbec476ad0f58246))
* **grpc:** saturate Vector timestamp millis at the i64 bounds ([10bc6bf](https://github.com/hyperi-io/scalo-rs/commit/10bc6bfbb32ab348aa5e377ed105b064a631d2f6))
* **http:** cap open connections and header read timeouts ([776d577](https://github.com/hyperi-io/scalo-rs/commit/776d577dcf2ccd1be6770a142017d11e28ff08fa))
* limit gRPC connections, pipe lines and file reads ([8350698](https://github.com/hyperi-io/scalo-rs/commit/8350698f0e26efdf9f47daaa0da9a3cd0fec9f5d))
* prevent stack overflow on nested env values ([11822fc](https://github.com/hyperi-io/scalo-rs/commit/11822fc715029a23035b68f648dad4bfc10999bc))
* record the MIT JSONTestSuite cases in NOTICE ([18370ea](https://github.com/hyperi-io/scalo-rs/commit/18370ead33ec1a1c5120aa2d6c7fb5a3df519184))
* **rules:** cap all nesting at 16 levels ([3bf0b9b](https://github.com/hyperi-io/scalo-rs/commit/3bf0b9bb8f9f3e3ed76e9fb64ea8e53058b3f483))
* **security:** bound zstd size claims and MMDB metadata walks ([2cc8219](https://github.com/hyperi-io/scalo-rs/commit/2cc8219451a8359395bb9ea4b01073bcc9cfba36))
* share headers and pass BatchScope to process ([cdbdcc8](https://github.com/hyperi-io/scalo-rs/commit/cdbdcc8eac1c9703caa13bbbd19e519373ab1666)), closes [#798](https://github.com/hyperi-io/scalo-rs/issues/798)
* use std APIs stabilised in Rust 1.96 to 1.100 ([1c97c01](https://github.com/hyperi-io/scalo-rs/commit/1c97c019fdec28f48970ee07ef90dc75df922c0c))

## [2.14.80](https://github.com/hyperi-io/scalo-rs/compare/v2.14.79...v2.14.80) (2026-12-12)

### Bug Fixes

* **bench:** count DLQ and spill codec instructions ([f289cdb](https://github.com/hyperi-io/scalo-rs/commit/f289cdb6082df10d4623b91cb25ae3cd8b367d45))
* **bench:** count transport instructions with Gungraun ([fac22a5](https://github.com/hyperi-io/scalo-rs/commit/fac22a50d292167b0b44e1372a6ac8c53a3f7e02))
* **ci:** forward the optimisation dispatch inputs ([fcfcc31](https://github.com/hyperi-io/scalo-rs/commit/fcfcc31b1b4d62192b59595f0032d02ee26103b0))
* **concurrency:** test empty flush with paused time ([8006c74](https://github.com/hyperi-io/scalo-rs/commit/8006c74577016cb6c5bf41d77efecf5f3c619f0a))
* **config:** warn on a single-underscore env name for a config section ([0195f05](https://github.com/hyperi-io/scalo-rs/commit/0195f0531808739dfa674ea4f08ceb0ebe1a24ff))
* **config:** watch extra files and directories for a reload ([8026d97](https://github.com/hyperi-io/scalo-rs/commit/8026d9741597dab369977daa82908b4d49a17d2d))
* **deps:** commit Cargo.lock and refresh it weekly ([d6feb72](https://github.com/hyperi-io/scalo-rs/commit/d6feb72d52a41eaace41df0438f93f766719ced0))
* **deps:** raise the grippo floor to 0.4.5 ([2878cc2](https://github.com/hyperi-io/scalo-rs/commit/2878cc2e1c2c471f55b8159be8cf00bd6c135213))
* **dlq:** screen entries before a DLQ write ([541e78d](https://github.com/hyperi-io/scalo-rs/commit/541e78d0b64bc787eaeda0b38a8494c2d2b79fa4))
* **http:** make capped body reads public ([7202fad](https://github.com/hyperi-io/scalo-rs/commit/7202fad411fdd4356a971f8730dbfdf981fcd178))
* **metrics:** re-export metrics types and macros ([f1e0965](https://github.com/hyperi-io/scalo-rs/commit/f1e0965a5a358283a5151657d1c9df3e22369866))
* **secrets:** check a credential reference without resolving it ([ffe1590](https://github.com/hyperi-io/scalo-rs/commit/ffe1590dfffcb0f5032ae8f7bbad603a6cba513d))
* **worker:** read pre-route fields with grippo's Json record ([d1ff530](https://github.com/hyperi-io/scalo-rs/commit/d1ff53058c110ffa7a081b583179fb5c44b3e62d))

### Performance Improvements

* **dlq:** borrow JSON text when writing entries ([f379e16](https://github.com/hyperi-io/scalo-rs/commit/f379e16287e940ad4fbc40dd9b96ae3cad09f115))

## [2.14.79](https://github.com/hyperi-io/scalo-rs/compare/v2.14.78...v2.14.79) (2026-12-10)

### Bug Fixes

* **ci:** pick runners by repo visibility ([dc07068](https://github.com/hyperi-io/scalo-rs/commit/dc07068c9a1141dd32aa5a2a10adb931dd02d654))
* **deps:** update Rust crate windows to >=0.101.0, <0.102 ([965bb2c](https://github.com/hyperi-io/scalo-rs/commit/965bb2ce5c24f0cb9ecd0c96595916bab763be2e))
* **test:** rename the Kafka start script into place ([fd0f442](https://github.com/hyperi-io/scalo-rs/commit/fd0f44247422c344fdd4455b3fae1c64c54141c6))

## [2.14.78](https://github.com/hyperi-io/scalo-rs/compare/v2.14.77...v2.14.78) (2026-12-10)

### Bug Fixes

* **kafka:** self-test the OpenSSL config librdkafka runs on ([9740705](https://github.com/hyperi-io/scalo-rs/commit/974070520230c66e913f9af0341bebd4b0ff47f6))

## [2.14.77](https://github.com/hyperi-io/scalo-rs/compare/v2.14.76...v2.14.77) (2026-12-09)

### Bug Fixes

* **ci:** accept the 2.14.76 API changes ([d797003](https://github.com/hyperi-io/scalo-rs/commit/d797003297cb85ee2cd66ef7c33fd6012d33603e))
* **deps:** raise the grippo floor to 0.4.2 ([e77a87e](https://github.com/hyperi-io/scalo-rs/commit/e77a87e2ad09671f9455ac28be056d395119175d))
* **test:** extend group session timeouts in outage tests ([63a07c7](https://github.com/hyperi-io/scalo-rs/commit/63a07c71b9e1099387e094872f12a68a33678f28))

## [2.14.76](https://github.com/hyperi-io/scalo-rs/compare/v2.14.75...v2.14.76) (2026-12-09)

### Bug Fixes

* correct DLQ counts, hash log values and retry TlsBroker ports ([382597f](https://github.com/hyperi-io/scalo-rs/commit/382597ff96cc50f8acb60e7279c88b543787c267)), closes [#782](https://github.com/hyperi-io/scalo-rs/issues/782) [#780](https://github.com/hyperi-io/scalo-rs/issues/780)
* **deps:** raise the grippo floor to 0.4.1 ([7fc5ed7](https://github.com/hyperi-io/scalo-rs/commit/7fc5ed71d9964476d78e7e30378760642ad87a42))
* **dlq:** correct drop count expectations for rejected writes ([f0f88c7](https://github.com/hyperi-io/scalo-rs/commit/f0f88c7b112f004a65b95b9d4ee8e3b2dd7f7b4a))
* reserve profile names as TLS exception names ([85cac8c](https://github.com/hyperi-io/scalo-rs/commit/85cac8ce99cdb60977a93eda11f41c9499c595f5))
* split lf, ndjson and octet frames with grippo ([d7ee02b](https://github.com/hyperi-io/scalo-rs/commit/d7ee02bc7445dcc976847c4fd957c07c32c593ac)), closes [#644](https://github.com/hyperi-io/scalo-rs/issues/644)
* **tls:** let an exception extend a published config ([454f7f7](https://github.com/hyperi-io/scalo-rs/commit/454f7f731b4c5f59ca2cfe25039b9db346efd75c))
* use the TLS profile for OpenBao connections ([f9688f8](https://github.com/hyperi-io/scalo-rs/commit/f9688f868deec4a061ea9094e013e8c4dfc9d370))

## [2.14.75](https://github.com/hyperi-io/scalo-rs/compare/v2.14.74...v2.14.75) (2026-12-09)

### Bug Fixes

* scope TLS exceptions to their origins, update dependencies ([6c44c9a](https://github.com/hyperi-io/scalo-rs/commit/6c44c9aaf6a41e16fdc988d407fb702b31aaff74))

## [2.14.74](https://github.com/hyperi-io/scalo-rs/compare/v2.14.73...v2.14.74) (2026-12-08)

### Bug Fixes

* build on grippo 0.4.0 ([0bdab4f](https://github.com/hyperi-io/scalo-rs/commit/0bdab4f67c2fbba56e2b1d7c0d367c143840a2e7))
* **ci:** accept grippo 0.4.0 API changes in 2.14.74 ([dbc034c](https://github.com/hyperi-io/scalo-rs/commit/dbc034c785e7d1b3f7af8e51d2cefc3f47a3755c))
* **tls:** add the client-only public-web profile ([8aca940](https://github.com/hyperi-io/scalo-rs/commit/8aca940624514ae42ca0ad11117250a38f7297b2))

## [2.14.73](https://github.com/hyperi-io/scalo-rs/compare/v2.14.72...v2.14.73) (2026-12-08)

### Bug Fixes

* **deps:** raise the serde_json floor to 1.0.157 ([5faf63f](https://github.com/hyperi-io/scalo-rs/commit/5faf63fc016fc9d500929acbbff0d191258d5306))
* **grpc:** frame batch records without copying their headers ([b09e9fa](https://github.com/hyperi-io/scalo-rs/commit/b09e9fa1149ac2b7fbcfebb11834fd08a4d28939)), closes [#523](https://github.com/hyperi-io/scalo-rs/issues/523)
* **logger:** remove Australian ID references ([0ce79ed](https://github.com/hyperi-io/scalo-rs/commit/0ce79ed0ddd6a0ebf3c032e73e46f94882497f01))
* read Retry-After HTTP dates ([2a7fa5b](https://github.com/hyperi-io/scalo-rs/commit/2a7fa5b7bee724832b6a413734087e50a85d298a))
* release stuck breaker probes, skip lock when closed ([06e48c8](https://github.com/hyperi-io/scalo-rs/commit/06e48c8594e2c0d368044e1d4193f0e1db046c51)), closes [#682](https://github.com/hyperi-io/scalo-rs/issues/682)
* **tls:** copy interop test files into the openssl container ([51b7765](https://github.com/hyperi-io/scalo-rs/commit/51b7765805a3da8617512d262cd95014f401d18e))
* **tls:** default to cnsa2 with per-connection exceptions ([385584e](https://github.com/hyperi-io/scalo-rs/commit/385584e33fb8fbbce71ec93b4a6c9b1994fe233c))
* write to the DLQ rejection test topic before the drain ([e9e74ff](https://github.com/hyperi-io/scalo-rs/commit/e9e74ff8c429a278135a3becd76d6ebf041209e3))

## [2.14.72](https://github.com/hyperi-io/scalo-rs/compare/v2.14.71...v2.14.72) (2026-12-07)

### Bug Fixes

* cut per-call writes and scans in log_state_change and RateWindow ([6d1a085](https://github.com/hyperi-io/scalo-rs/commit/6d1a0850bf62464b31dd2d898873106d3e6a1f3d)), closes [#682](https://github.com/hyperi-io/scalo-rs/issues/682)
* hand off blocking work only from a runtime worker ([12f2956](https://github.com/hyperi-io/scalo-rs/commit/12f2956426d9008c82abaca43b41573accb2f598)), closes [#761](https://github.com/hyperi-io/scalo-rs/issues/761)
* mark wat used outside the wasm tests ([4989a3a](https://github.com/hyperi-io/scalo-rs/commit/4989a3a9132b2dcd850f44f39ebd25e999ce9da2))

## [2.14.71](https://github.com/hyperi-io/scalo-rs/compare/v2.14.70...v2.14.71) (2026-12-06)

### Bug Fixes

* **kafka:** store and restore a token's assignment ([0ac32b4](https://github.com/hyperi-io/scalo-rs/commit/0ac32b42ff75e33114607524e54065af198e0873))

## [2.14.70](https://github.com/hyperi-io/scalo-rs/compare/v2.14.69...v2.14.70) (2026-12-06)

### Bug Fixes

* expose Kafka TLS settings and take caller-checked config ([bb98d83](https://github.com/hyperi-io/scalo-rs/commit/bb98d83ff80ad07f3eb548dd915f197ebf4e6140))
* **kafka:** ignore releases from an older assignment ([980637a](https://github.com/hyperi-io/scalo-rs/commit/980637a0694fd8c6c7db6654dda4496997303c18)), closes [#641](https://github.com/hyperi-io/scalo-rs/issues/641)
* return held bytes and expire holds without a gate ([de85536](https://github.com/hyperi-io/scalo-rs/commit/de85536c2be636c41af369cdbd0d66afd4c92259)), closes [#643](https://github.com/hyperi-io/scalo-rs/issues/643) [#643](https://github.com/hyperi-io/scalo-rs/issues/643)
* size pods from the contract memory profile ([740452f](https://github.com/hyperi-io/scalo-rs/commit/740452f5da2b0dce5d816e863fa24b9abf727259)), closes [#639](https://github.com/hyperi-io/scalo-rs/issues/639)

## [2.14.69](https://github.com/hyperi-io/scalo-rs/compare/v2.14.68...v2.14.69) (2026-12-04)

### Bug Fixes

* **kafka:** reject clients that can't meet their TLS floor ([26ece09](https://github.com/hyperi-io/scalo-rs/commit/26ece099669dbae72455d76a7c688bb3015b0f59)), closes [#254](https://github.com/hyperi-io/scalo-rs/issues/254) [#256](https://github.com/hyperi-io/scalo-rs/issues/256)

## [2.14.68](https://github.com/hyperi-io/scalo-rs/compare/v2.14.67...v2.14.68) (2026-12-04)

### Bug Fixes

* **deployment:** correct the native deps doctests ([f76523c](https://github.com/hyperi-io/scalo-rs/commit/f76523c9e963c6004e42bf81bd6b9151f5848f73))
* **deps:** move to grippo 0.3 and cel 0.16 ([1f7f210](https://github.com/hyperi-io/scalo-rs/commit/1f7f2102ecbf04b1e551898bf83c4c0dcb8d4b59))

## [2.14.67](https://github.com/hyperi-io/scalo-rs/compare/v2.14.66...v2.14.67) (2026-12-04)

### Bug Fixes

* define TLS profiles and reject plaintext gRPC ([8771a4a](https://github.com/hyperi-io/scalo-rs/commit/8771a4abbe1b66814da300ebaa1e1f6bb704b26a))
* **otel:** export OTLP over scalo's client TLS ([07ee8fe](https://github.com/hyperi-io/scalo-rs/commit/07ee8fe2a2c745119aaafec9995f30565f6c1604))
* **tls:** pin OpenSSL 3.5 for interop tests ([e2c3aa3](https://github.com/hyperi-io/scalo-rs/commit/e2c3aa3e66ae69481cd02c2d1499a3f952027fff))

## [2.14.66](https://github.com/hyperi-io/scalo-rs/compare/v2.14.65...v2.14.66) (2026-12-04)

### Bug Fixes

* end every probe body with a newline ([cbcc75f](https://github.com/hyperi-io/scalo-rs/commit/cbcc75f5fde7d16ae7343423f7f8942a66229f00))
* print CEL parse and YAML errors once and on one line ([4a8ac78](https://github.com/hyperi-io/scalo-rs/commit/4a8ac783463c4269e4895c5ff1c96d83d7dc0f1b))
* **transport:** build the drop-each-poll test helper on unix only ([868c870](https://github.com/hyperi-io/scalo-rs/commit/868c8705366a73e9a952ebc844f75766080e5c1a))
* **transport:** keep file open tasks across dropped recv calls ([66e2914](https://github.com/hyperi-io/scalo-rs/commit/66e29148a4a056c1478d68d6f86fbbce955a387a))

## [2.14.65](https://github.com/hyperi-io/scalo-rs/compare/v2.14.64...v2.14.65) (2026-12-02)

### Bug Fixes

* **metrics:** warn when two metric names map to one series ([8ef31f1](https://github.com/hyperi-io/scalo-rs/commit/8ef31f16966ec9c4b81c1cd89aae7d23af1a4388))
* **transport:** count dropped syslog header bytes ([417db8d](https://github.com/hyperi-io/scalo-rs/commit/417db8dd10f1cbb96cb5858f3f007ea0a135ef94))

## [2.14.64](https://github.com/hyperi-io/scalo-rs/compare/v2.14.63...v2.14.64) (2026-12-02)

### Bug Fixes

* **config:** keep quoted non-ASCII env values out of figment's unescape ([53170e4](https://github.com/hyperi-io/scalo-rs/commit/53170e4fbf0f59b440fd6ba865a8d3f1674b0373))
* **config:** read no env vars when the env prefix is empty ([438bea6](https://github.com/hyperi-io/scalo-rs/commit/438bea6b874c8528d30e2d098dd3f28107230626))
* **config:** warn and treat non-UTF-8 env values as unset ([d9a42bc](https://github.com/hyperi-io/scalo-rs/commit/d9a42bc2373a35a41d2586ba5e4e3e0565225397))
* handle BOMs and non-ASCII names in parsing, masking and config ([4ac0f8f](https://github.com/hyperi-io/scalo-rs/commit/4ac0f8fdfbb4741dd9288a775681cd888e79b213))
* **logger:** escape C1 controls and line separators in JSON lines ([1b26d8c](https://github.com/hyperi-io/scalo-rs/commit/1b26d8ca6ba6abf264e8e159bcb5f3c013fff616))
* **transport:** read Kafka header names without rdkafka's UTF-8 unwrap ([213c4c0](https://github.com/hyperi-io/scalo-rs/commit/213c4c044a865ea5c8bb248f655e7494a30c5ff3))
* **transport:** treat valid UTF-8 as text ([a0d98f9](https://github.com/hyperi-io/scalo-rs/commit/a0d98f9e15adf0be0b5e39e0182be69513e03968))

## [2.14.63](https://github.com/hyperi-io/scalo-rs/compare/v2.14.62...v2.14.63) (2026-12-02)

### Bug Fixes

* **grippo:** pass through grippo's kv and csv parsers ([80a98cb](https://github.com/hyperi-io/scalo-rs/commit/80a98cb625bb3ad6a275fd47ab63cc6add3f4cfb))
* **transport:** compile a tier 1 filter once ([e4e82dd](https://github.com/hyperi-io/scalo-rs/commit/e4e82ddb61222a799628030d36ce25fdff07627c))

## [2.14.62](https://github.com/hyperi-io/scalo-rs/compare/v2.14.61...v2.14.62) (2026-12-02)

### Bug Fixes

* **deployment:** let an apt repo set env vars for its install ([a79d940](https://github.com/hyperi-io/scalo-rs/commit/a79d94015a21c19077fdf13819a5072fa76f1a79))
* **secrets:** drop a cached secret the provider says is gone ([d0c61cb](https://github.com/hyperi-io/scalo-rs/commit/d0c61cb5093e821e4b994ba775f07d017b0bc645))

## [2.14.61](https://github.com/hyperi-io/scalo-rs/compare/v2.14.60...v2.14.61) (2026-12-01)

### Bug Fixes

* **deps:** raise the grippo floor to 0.2.3 ([8592738](https://github.com/hyperi-io/scalo-rs/commit/85927387eaf796eb2b4c8e7f820aeea625a3fba2))

## [2.14.60](https://github.com/hyperi-io/scalo-rs/compare/v2.14.59...v2.14.60) (2026-12-01)

### Bug Fixes

* mask JSON log lines in place ([97c6823](https://github.com/hyperi-io/scalo-rs/commit/97c6823c90250d9e974bdb571147b3919dd4e6c3))

## [2.14.59](https://github.com/hyperi-io/scalo-rs/compare/v2.14.58...v2.14.59) (2026-12-01)

### Bug Fixes

* add grippo framing, backtracking and syslog passthroughs ([67b8f5d](https://github.com/hyperi-io/scalo-rs/commit/67b8f5dc406c4cdc8eef21ebaa46785f340a9cdc))

## [2.14.58](https://github.com/hyperi-io/scalo-rs/compare/v2.14.57...v2.14.58) (2026-12-01)

### Bug Fixes

* reload on any config file change and use grippo's CEL names ([ea0aa54](https://github.com/hyperi-io/scalo-rs/commit/ea0aa54e71d42f06df374e2825778b79dc6f7f12))

## [2.14.57](https://github.com/hyperi-io/scalo-rs/compare/v2.14.56...v2.14.57) (2026-12-01)

### Bug Fixes

* take grippo 0.2 and fix differences with scalo-py ([99cad65](https://github.com/hyperi-io/scalo-rs/commit/99cad65f7b947269782fc99afd427bbf9a82fc49))

## [2.14.56](https://github.com/hyperi-io/scalo-rs/compare/v2.14.55...v2.14.56) (2026-12-01)

### Bug Fixes

* **logger:** make phone masking opt-in ([7c8db95](https://github.com/hyperi-io/scalo-rs/commit/7c8db9546a158d488bbb68ed711ecdb5908f3e69))
* re-export grippo and mask PII in log lines ([d9cce30](https://github.com/hyperi-io/scalo-rs/commit/d9cce302517368cc332866e71e8792852da605ba))

## [2.14.55](https://github.com/hyperi-io/scalo-rs/compare/v2.14.54...v2.14.55) (2026-11-30)

### Bug Fixes

* **parse:** take grippo 0.1.3 and its stock parsers ([9361195](https://github.com/hyperi-io/scalo-rs/commit/9361195fca17101bca49577b1d792273db5170d0))
* **transport:** cache the filter match counters ([27f84ea](https://github.com/hyperi-io/scalo-rs/commit/27f84ea00b6c3b477d37f004b25de3ec9e818c46))
* **wasm:** run a guest as a grippo parser ([6547f15](https://github.com/hyperi-io/scalo-rs/commit/6547f156104e6d6bddc8bcd1efda029cd8cc61c3))

## [2.14.54](https://github.com/hyperi-io/scalo-rs/compare/v2.14.53...v2.14.54) (2026-11-30)

### Bug Fixes

* move matching and masking onto grippo ([218af9c](https://github.com/hyperi-io/scalo-rs/commit/218af9c082af649f7c6927af62ea724b2cd7c33a))

## [2.14.53](https://github.com/hyperi-io/scalo-rs/compare/v2.14.52...v2.14.53) (2026-11-30)

### Bug Fixes

* **rules:** read numbers as serde_json prints them ([98842c5](https://github.com/hyperi-io/scalo-rs/commit/98842c5846deb2d108a2b8f27306eba4180637f7))

## [2.14.52](https://github.com/hyperi-io/scalo-rs/compare/v2.14.51...v2.14.52) (2026-11-30)

### Bug Fixes

* **deps:** use registry 3 and keep wasmtime LTS ([2964007](https://github.com/hyperi-io/scalo-rs/commit/2964007b04b76e5ad0c0f844a863e707e93aabcb))
* **transport:** keep the filter engine UnwindSafe ([1872b33](https://github.com/hyperi-io/scalo-rs/commit/1872b339779e326a418a87bac9adda4852eafd4f))

## [2.14.51](https://github.com/hyperi-io/scalo-rs/compare/v2.14.50...v2.14.51) (2026-11-30)

### Bug Fixes

* **deps:** vector 0.62.0 for the compat tests ([ffeae8f](https://github.com/hyperi-io/scalo-rs/commit/ffeae8f120100bc46edb2375f4a3dba3628919c0))
* **strmatch:** anchored sets, tier-1 quotes ([d04fc91](https://github.com/hyperi-io/scalo-rs/commit/d04fc9118649036c843bc5d3d44ac2ac389225db))

## [2.14.50](https://github.com/hyperi-io/scalo-rs/compare/v2.14.49...v2.14.50) (2026-11-30)

### Bug Fixes

* **transport:** filter eval counts, has, escapes ([4885ba2](https://github.com/hyperi-io/scalo-rs/commit/4885ba24dbfc661eadd2e9190ce8c5cf1acdd5f7))

## [2.14.49](https://github.com/hyperi-io/scalo-rs/compare/v2.14.48...v2.14.49) (2026-11-29)

### Bug Fixes

* **deployment:** suggest values for open fields ([28f200b](https://github.com/hyperi-io/scalo-rs/commit/28f200bcccc9c916d96397683382bdb19f0b41ec))

## [2.14.48](https://github.com/hyperi-io/scalo-rs/compare/v2.14.47...v2.14.48) (2026-11-28)

### Bug Fixes

* **auth:** take tokio Instant for credential renewal ([94c83e3](https://github.com/hyperi-io/scalo-rs/commit/94c83e3e21a1ed61a42113d5fa4264b1c5f8385d)), closes [#678](https://github.com/hyperi-io/scalo-rs/issues/678)
* **governor:** wait for rate limit tokens on tokio's timer ([f871176](https://github.com/hyperi-io/scalo-rs/commit/f87117682a3dce803614db3ecc0094f55e50a287)), closes [#679](https://github.com/hyperi-io/scalo-rs/issues/679)
* **http:** compress outbound bodies off the runtime worker ([9ae7cf8](https://github.com/hyperi-io/scalo-rs/commit/9ae7cf8fdcc8f6a84d779d397f793a420e47fad1)), closes [#672](https://github.com/hyperi-io/scalo-rs/issues/672)
* **http:** move body splitting off the runtime worker ([43700b1](https://github.com/hyperi-io/scalo-rs/commit/43700b1112bd844cee498c6a3d045077e65ff811)), closes [#673](https://github.com/hyperi-io/scalo-rs/issues/673)
* **kafka:** find a released offset's run by binary search ([eb9f58c](https://github.com/hyperi-io/scalo-rs/commit/eb9f58c38ac57557aa3aea5729ebf0a975554ffe)), closes [#676](https://github.com/hyperi-io/scalo-rs/issues/676)
* **logger:** write log lines from one thread ([8e41d6c](https://github.com/hyperi-io/scalo-rs/commit/8e41d6ca148c87c34482727f8331f77303a92fb1)), closes [#674](https://github.com/hyperi-io/scalo-rs/issues/674)
* **metrics:** refresh process gauges off the runtime worker ([8b694a1](https://github.com/hyperi-io/scalo-rs/commit/8b694a145b1ed35c1b6b6ccc63afce0186567a3b)), closes [#677](https://github.com/hyperi-io/scalo-rs/issues/677)
* **runtime:** refuse to start below the x86_64 CPU floor ([661f191](https://github.com/hyperi-io/scalo-rs/commit/661f19104ccb2696685b25d7ce1b0fbdce78a2ac))
* **test:** add tokio compatibility checks ([cefa07c](https://github.com/hyperi-io/scalo-rs/commit/cefa07cc5a426f89380243f452e88625a6be297b))
* **transport:** take tokio Instant for deadlines ([4932b45](https://github.com/hyperi-io/scalo-rs/commit/4932b45d91da0367352c4af292c41cad90c2ba8a)), closes [#678](https://github.com/hyperi-io/scalo-rs/issues/678)
* **worker:** lease the pool semaphore per split ([eab390c](https://github.com/hyperi-io/scalo-rs/commit/eab390ce701c96c73b589a2cc5f6b94620e3f383)), closes [#671](https://github.com/hyperi-io/scalo-rs/issues/671)

## [2.14.47](https://github.com/hyperi-io/scalo-rs/compare/v2.14.46...v2.14.47) (2026-11-27)

### Bug Fixes

* **grpc:** reserve coalescer room before framing a block ([b24e30f](https://github.com/hyperi-io/scalo-rs/commit/b24e30ff795d6e413b95ed2db989bccdc8afd625)), closes [#523](https://github.com/hyperi-io/scalo-rs/issues/523)
* **http:** add a request body timeout ([4afcb4e](https://github.com/hyperi-io/scalo-rs/commit/4afcb4ec5083e7629ecc6bdea40fedeee31084ac)), closes [#643](https://github.com/hyperi-io/scalo-rs/issues/643)
* **metrics:** reuse recorder and warn on settings mismatch ([71813d4](https://github.com/hyperi-io/scalo-rs/commit/71813d40f5fb6a9313a7f34dadb81f8547f94912)), closes [#645](https://github.com/hyperi-io/scalo-rs/issues/645)
* **syslog:** cap the UDP batch and count cut-off TCP frames ([6542c9e](https://github.com/hyperi-io/scalo-rs/commit/6542c9ee0db93fe341e97adbd8cb117b1dd7ed72)), closes [#644](https://github.com/hyperi-io/scalo-rs/issues/644)
* **test:** check that slow processes run off the worker ([dbfe5bd](https://github.com/hyperi-io/scalo-rs/commit/dbfe5bddee8bcc5be62a9e5dea4240bcd0b2a3eb)), closes [#642](https://github.com/hyperi-io/scalo-rs/issues/642)

## [2.14.46](https://github.com/hyperi-io/scalo-rs/compare/v2.14.45...v2.14.46) (2026-11-27)

### Bug Fixes

* **config:** add load_typed_strict for misspelt keys ([b6079d3](https://github.com/hyperi-io/scalo-rs/commit/b6079d334aa55b4dc2910724deae82e6f93618cd)), closes [#517](https://github.com/hyperi-io/scalo-rs/issues/517)
* **deployment:** build runtime images on ubuntu:26.04 ([25444ea](https://github.com/hyperi-io/scalo-rs/commit/25444ea3c347fc98539ace77125cbc71b54ae723)), closes [#519](https://github.com/hyperi-io/scalo-rs/issues/519)
* **deployment:** retry image pulls before creating test containers ([b511d46](https://github.com/hyperi-io/scalo-rs/commit/b511d46bc3590c0954f8208cf10a17da5ee23279)), closes [#435](https://github.com/hyperi-io/scalo-rs/issues/435)
* **dlq:** mark DlqError non_exhaustive ([0737480](https://github.com/hyperi-io/scalo-rs/commit/0737480e2f9d566bce8fb04aeb0901bab79567e5)), closes [#518](https://github.com/hyperi-io/scalo-rs/issues/518)
* **grpc:** withdraw expired joined blocks ([f6e4230](https://github.com/hyperi-io/scalo-rs/commit/f6e42303327232c5ccc645285fc7f6b62a540da6)), closes [#523](https://github.com/hyperi-io/scalo-rs/issues/523)
* **kafka:** remove ssl_skip_verify ([9ecbcc9](https://github.com/hyperi-io/scalo-rs/commit/9ecbcc9cff2b14e3da29af27c88419be041d29fa))
* **shutdown:** read the shutdown section at the first signal ([dc4732a](https://github.com/hyperi-io/scalo-rs/commit/dc4732a2e0b014e676f108358260426713ddfc54))
* **transport:** read the new file on the first pass after rotation ([59f954d](https://github.com/hyperi-io/scalo-rs/commit/59f954d96cd6fdc85fcaaba5fe22d30e457e0f6e))

## [2.14.45](https://github.com/hyperi-io/scalo-rs/compare/v2.14.44...v2.14.45) (2026-11-27)

### Bug Fixes

* **grpc:** limit a listener's queued bytes, streams and requests ([027fdfa](https://github.com/hyperi-io/scalo-rs/commit/027fdfa01098e85c4410b3078f35e093c548e4ca)), closes [#651](https://github.com/hyperi-io/scalo-rs/issues/651)
* **kafka:** keep a sender ready while another topic delivers ([6ba3bc1](https://github.com/hyperi-io/scalo-rs/commit/6ba3bc1519c478e6957c43f2967f34d4c46e5a44)), closes [#650](https://github.com/hyperi-io/scalo-rs/issues/650)

## [2.14.44](https://github.com/hyperi-io/scalo-rs/compare/v2.14.43...v2.14.44) (2026-11-27)

### Bug Fixes

* **auth:** cap token and OTLP response bodies ([f14bd7e](https://github.com/hyperi-io/scalo-rs/commit/f14bd7eddedeab6e58d288886845612b921f1231))

## [2.14.43](https://github.com/hyperi-io/scalo-rs/compare/v2.14.42...v2.14.43) (2026-11-27)

### Bug Fixes

* config deadlock, CEL MsgPack filtering, docs ([e4e4318](https://github.com/hyperi-io/scalo-rs/commit/e4e4318c283d3d3b8b978ef7b9172e8009b6a977))

## [2.14.42](https://github.com/hyperi-io/scalo-rs/compare/v2.14.41...v2.14.42) (2026-11-27)

### Bug Fixes

* **chart:** let an overlay replace a platform's env in scalo-service ([6ea34da](https://github.com/hyperi-io/scalo-rs/commit/6ea34dab7214ed0a24c8f50674629c6a022dd520))
* **chart:** spread scalo-service pods across nodes by default ([331efd5](https://github.com/hyperi-io/scalo-rs/commit/331efd59e5e0acc70cea0d30ae84e2122e08b06d))
* **config:** snapshot version with its config ([57c5975](https://github.com/hyperi-io/scalo-rs/commit/57c5975813058312ff6ccc2af665b1ac1777ebe2)), closes [#427](https://github.com/hyperi-io/scalo-rs/issues/427)
* **deployment:** add memory profiles to contracts ([eccd9ba](https://github.com/hyperi-io/scalo-rs/commit/eccd9baca92dc1673e2854784417a394ae05f31a)), closes [#384](https://github.com/hyperi-io/scalo-rs/issues/384)
* **engine:** run process off the runtime worker ([1f6239f](https://github.com/hyperi-io/scalo-rs/commit/1f6239f1383a5c836bb65934d9e4f5778fda06b7)), closes [#431](https://github.com/hyperi-io/scalo-rs/issues/431)
* **file:** save the read position in file order ([da08148](https://github.com/hyperi-io/scalo-rs/commit/da08148f4a190b4e7bf26fea790c11014b768bf2)), closes [#270](https://github.com/hyperi-io/scalo-rs/issues/270)
* **file:** wait at EOF before returning an empty batch ([342721c](https://github.com/hyperi-io/scalo-rs/commit/342721c5a7951dc9f27fc53db47e46c92a7918af)), closes [#619](https://github.com/hyperi-io/scalo-rs/issues/619)
* **governor:** remove gate health entry on drop ([f970c88](https://github.com/hyperi-io/scalo-rs/commit/f970c8830ebb62b1245d1f4d8c27daffd7916028)), closes [#428](https://github.com/hyperi-io/scalo-rs/issues/428)
* **governor:** use the start budget for release window receives ([f1ef789](https://github.com/hyperi-io/scalo-rs/commit/f1ef7897e5e20b53d601cfeaedc54c008b41267b))
* **grpc:** serve TLS on the Push listener ([4f095af](https://github.com/hyperi-io/scalo-rs/commit/4f095af7ec377f1beea4a079de1f678312044c4b))
* **http:** hold POST responses until records are released ([16c0801](https://github.com/hyperi-io/scalo-rs/commit/16c0801969579f7dd38f283908c77897fb241108)), closes [#270](https://github.com/hyperi-io/scalo-rs/issues/270)
* **kafka:** hold acknowledged offsets as ranges ([68f34c8](https://github.com/hyperi-io/scalo-rs/commit/68f34c8669164ddbd6499821be755ef24cb7b809)), closes [#208](https://github.com/hyperi-io/scalo-rs/issues/208)
* **kafka:** rebuild the consumer on the blocking pool ([4d2dfae](https://github.com/hyperi-io/scalo-rs/commit/4d2dfae2ebf16ea7bdffc8d02d437b1940b9d297)), closes [#230](https://github.com/hyperi-io/scalo-rs/issues/230)
* **metrics:** add per-org ingest usage group ([966179e](https://github.com/hyperi-io/scalo-rs/commit/966179e83387f07d384e493656ba93dc207b5fc1)), closes [#373](https://github.com/hyperi-io/scalo-rs/issues/373)
* **metrics:** expire idle counters and histograms ([259030a](https://github.com/hyperi-io/scalo-rs/commit/259030a2793e5b023e02e7f1dea976f0f9d99f07)), closes [#432](https://github.com/hyperi-io/scalo-rs/issues/432)
* replace DFE and HyperI example names ([4a56137](https://github.com/hyperi-io/scalo-rs/commit/4a561373de631ad0cf0a341a5bcf93fdb1223338))
* **shutdown:** add a drain deadline and a second signal exit ([321df2a](https://github.com/hyperi-io/scalo-rs/commit/321df2a271f65ed250bad77effd7065c96ebb153))
* **tls:** let an app set the TLS profile defaults ([d512e0b](https://github.com/hyperi-io/scalo-rs/commit/d512e0b250df8f5d3109b87e67876e67020a7b06))
* **tls:** warn about TLS 1.2 once an hour per role and profile ([c84bd32](https://github.com/hyperi-io/scalo-rs/commit/c84bd32f3a7ba2c3e46a28cb58081d009b1af3b0))

## [2.14.41](https://github.com/hyperi-io/scalo-rs/compare/v2.14.40...v2.14.41) (2026-11-26)

### Bug Fixes

* **build:** line-tables-only debuginfo for tests ([1b297b2](https://github.com/hyperi-io/scalo-rs/commit/1b297b2a8ebc07903f316908ec95c1f0f8fdab47))
* **ci:** fail the quality stage on any rustdoc warning ([dbc6880](https://github.com/hyperi-io/scalo-rs/commit/dbc6880070ed71db9ad6c860cbee4c57d91151a4))
* **concurrency:** split batches at the byte limit ([d374235](https://github.com/hyperi-io/scalo-rs/commit/d374235d26d661dd5b2ea4235d94e1d6c35ec96a))
* **deployment:** join each catalogue field to its schema option ([2473a41](https://github.com/hyperi-io/scalo-rs/commit/2473a41033ca84a5cef662220c193d7dbcd76a44))
* **docs:** make doc links resolve in every feature build ([afaa943](https://github.com/hyperi-io/scalo-rs/commit/afaa943fbf16d27ee588d67d78eaad241c6f5d00))
* **filter:** support CEL rule actions on evaluation errors ([96e8dc0](https://github.com/hyperi-io/scalo-rs/commit/96e8dc00a043fce9073ab4f185f56f044eec5863))
* **kafka:** preserve record headers across a hop ([220eac2](https://github.com/hyperi-io/scalo-rs/commit/220eac23d0c61f71f973a1e1c9cd7e82814d24ba))
* **kafka:** set the message timestamp from the record ([13aede1](https://github.com/hyperi-io/scalo-rs/commit/13aede1a7800f48d5ab911ce1134995d70ee2369))
* **metrics:** describe every series scalo writes in the manifest ([6ac3128](https://github.com/hyperi-io/scalo-rs/commit/6ac31282236905079e964ee61537a6b1744a3dbe)), closes [#137](https://github.com/hyperi-io/scalo-rs/issues/137)
* **metrics:** render the installed recorder from a later manager ([27bd43f](https://github.com/hyperi-io/scalo-rs/commit/27bd43f26e2c757da2996a919af73ec3c46f41f3))
* **secrets:** key each cached source on what it reads ([d686764](https://github.com/hyperi-io/scalo-rs/commit/d6867648ed011fa8e900d02751bc4006feea5823))
* **secrets:** reuse one logged-in Vault client per connection ([702ec9d](https://github.com/hyperi-io/scalo-rs/commit/702ec9debccf8e13e324df9d590ff27fbe092a7a))
* **secrets:** share one AWS client across one-off lookups ([f5008b9](https://github.com/hyperi-io/scalo-rs/commit/f5008b9ee250e281bed7a53b5cd8bfd05f795c58))
* **syslog:** use the time_unix_nano header for timestamps ([3e7546e](https://github.com/hyperi-io/scalo-rs/commit/3e7546e8195ccc0dc07ec3b3e94194216e1283c2))
* **transport:** add syslog receiver limits and UDP batching ([a2c786a](https://github.com/hyperi-io/scalo-rs/commit/a2c786a8894a45ca2670ba1b417399e1778162ba))
* **transport:** add UDP syslog sender and listener examples ([fd6bfc6](https://github.com/hyperi-io/scalo-rs/commit/fd6bfc6b7b7fc9d4cd75c094e341fd8ede3c72df))
* **transport:** split HTTP bodies by framing ([1f6b4b4](https://github.com/hyperi-io/scalo-rs/commit/1f6b4b47cf37059babc5104fa3c03a1a36e06060))
* **transport:** syslog resolver and numbered DLQ ([29935b7](https://github.com/hyperi-io/scalo-rs/commit/29935b7eb708fa9cbccf64e27ccd1d5e4bc5918b))
* **wasm:** host signed WebAssembly component plugins under limits ([fb3d4ab](https://github.com/hyperi-io/scalo-rs/commit/fb3d4ab99260a0d5b9595fd13184aea53ad69cc2))
* **wasm:** log a guest's stdout and stderr with its plugin name ([8b03a33](https://github.com/hyperi-io/scalo-rs/commit/8b03a334baf5db8bd259b96d19a47db7bd59afd0))
* **wasm:** pull plugins from an OCI registry ([dcbf58c](https://github.com/hyperi-io/scalo-rs/commit/dcbf58c78bd586cb493bcf173abeecafeafe00c0))

## [2.14.40](https://github.com/hyperi-io/scalo-rs/compare/v2.14.39...v2.14.40) (2026-11-26)

### Bug Fixes

* **deps:** raise jiff to 1.0.3, test timestamps ([#576](https://github.com/hyperi-io/scalo-rs/issues/576)) ([94dd715](https://github.com/hyperi-io/scalo-rs/commit/94dd715165fda19d5eafb942e27993ac45130b0e)), closes [BurntSushi/jiff#723](https://github.com/BurntSushi/jiff/issues/723)
* **deps:** update dependencies, pin Rust 1.100 ([c09ade5](https://github.com/hyperi-io/scalo-rs/commit/c09ade51b1f7a2742ae2f88ccd22e5c23c9c3125))
* **io:** use shared backoff for ndjson writer retries ([26a9df7](https://github.com/hyperi-io/scalo-rs/commit/26a9df7f1c3418c4e612ff27cec97a83b44d8a97))
* **kafka:** resume partitions reassigned after a hold ([abbbad2](https://github.com/hyperi-io/scalo-rs/commit/abbbad24c6d8aaad2789c5e1f7f729069916b801))
* **kafka:** wait for deleted topics to return ([45e81ba](https://github.com/hyperi-io/scalo-rs/commit/45e81ba43f912d86eddfe297c916f05811935634))
* **logger:** support extra tracing layers ([60a9ad6](https://github.com/hyperi-io/scalo-rs/commit/60a9ad67cd9d915087ed1bba8df6d0013612f192)), closes [tokio-rs/tracing#2519](https://github.com/tokio-rs/tracing/issues/2519)
* **metrics:** register metrics through one helper ([1845c26](https://github.com/hyperi-io/scalo-rs/commit/1845c262e887bca87caacba87b23e664c445c133))
* **metrics:** report byte and time units over OTLP ([9be925a](https://github.com/hyperi-io/scalo-rs/commit/9be925a04932ccbc636926f07a4a13f3978f2d97))
* **runtime:** stop three listener and drop bugs ([00a95bf](https://github.com/hyperi-io/scalo-rs/commit/00a95bff0652d8e76f19bf844bbf48ad51af5654))
* **spool:** return a typed error for spools with live owners ([0df9af1](https://github.com/hyperi-io/scalo-rs/commit/0df9af17b89b9b4a487ad127dc90918707c862cc))
* **tls:** set OPENSSL_CONF from the deployment contract ([77892cb](https://github.com/hyperi-io/scalo-rs/commit/77892cb43c312c93c3639c7c8816701cefe6f75b))
* **tls:** use one tls section and profiles ([e8a3c79](https://github.com/hyperi-io/scalo-rs/commit/e8a3c79aeacfc5a5739368d29ff30de2661c5fff))
* **transport:** add a syslog receiver ([92fa539](https://github.com/hyperi-io/scalo-rs/commit/92fa539819667b1332174364a2827144f011278b)), closes [#557](https://github.com/hyperi-io/scalo-rs/issues/557)
* **transport:** add resolver and numbered rotation ([49f5a32](https://github.com/hyperi-io/scalo-rs/commit/49f5a324c469c1ec9b5b9c3f2c25a1ba99537a0d))
* **transport:** share one held-bytes ledger across ack paths ([d4073a7](https://github.com/hyperi-io/scalo-rs/commit/d4073a7246529ed67a9b812bb8b70f56799546d5))
* **worker:** register the worker config sections ([1748360](https://github.com/hyperi-io/scalo-rs/commit/17483605d67244c09187ffb8c2ef590db3b9e812))

## [2.14.39](https://github.com/hyperi-io/scalo-rs/compare/v2.14.38...v2.14.39) (2026-11-25)

### Bug Fixes

* **metrics:** edge app process gauges and Windows and macOS fallbacks ([dba1f24](https://github.com/hyperi-io/scalo-rs/commit/dba1f24e1a1e31b55c5af840419e0b2a140ea83d))
* **spool:** batch spills and acknowledge after disk sync ([147c7fd](https://github.com/hyperi-io/scalo-rs/commit/147c7fdbde113482c684ee9f5adc364ed59faa88))
* **spool:** repair the yaque queue and tag each record ([a2dd345](https://github.com/hyperi-io/scalo-rs/commit/a2dd345a199f73fddb842a01ea21f6b21d783b00))
* **transport:** send metrics over OTLP transport ([e960176](https://github.com/hyperi-io/scalo-rs/commit/e960176cb4e0a2d30ddbe2c8cef447c44c17b201))

## [2.14.38](https://github.com/hyperi-io/scalo-rs/compare/v2.14.37...v2.14.38) (2026-11-24)

### Bug Fixes

* **backoff:** use Backoff in backon's retry loop ([b52a643](https://github.com/hyperi-io/scalo-rs/commit/b52a643cf427c120f1c391724ce50f3bca077275))
* **runtime:** move timer loops to PeriodicWorker ([7aec198](https://github.com/hyperi-io/scalo-rs/commit/7aec1984759a67031642805b56c7f75878d41712))

## [2.14.37](https://github.com/hyperi-io/scalo-rs/compare/v2.14.36...v2.14.37) (2026-11-24)

### Bug Fixes

* **kafka:** one set of client profiles ([4d052c5](https://github.com/hyperi-io/scalo-rs/commit/4d052c5e445f6fe8d50d2815e394250a18dc0115))
* **transport:** count screened CEL skips once ([#567](https://github.com/hyperi-io/scalo-rs/issues/567)) ([0f5f5ac](https://github.com/hyperi-io/scalo-rs/commit/0f5f5ac43476eb2ad9a58289b5067387f5365ff0))
* **transport:** link zstd for gRPC only with compression ([#563](https://github.com/hyperi-io/scalo-rs/issues/563)) ([5cb8155](https://github.com/hyperi-io/scalo-rs/commit/5cb8155b1587c3cd2f28fc40cd3a4598ecbbf347))
* **transport:** share send code across transports ([db3dffb](https://github.com/hyperi-io/scalo-rs/commit/db3dffb4c33d48bd379a099492c3fcabf852ae05))

## [2.14.36](https://github.com/hyperi-io/scalo-rs/compare/v2.14.35...v2.14.36) (2026-11-24)

### Bug Fixes

* **compression:** share codec settings and engines ([#562](https://github.com/hyperi-io/scalo-rs/issues/562)) ([a3c8041](https://github.com/hyperi-io/scalo-rs/commit/a3c8041352f3cfcb004a9e9a34b6fa0c296b86b8))

## [2.14.35](https://github.com/hyperi-io/scalo-rs/compare/v2.14.34...v2.14.35) (2026-11-24)

### Bug Fixes

* **otlp:** redact OTLP header values in Debug ([#559](https://github.com/hyperi-io/scalo-rs/issues/559)) ([ca196b9](https://github.com/hyperi-io/scalo-rs/commit/ca196b9f1a9d44b523600a3618fd9af21f733f42))
* **spool:** use a copy of yaque 0.6.6 for spool and tiered-sink ([#560](https://github.com/hyperi-io/scalo-rs/issues/560)) ([cd91f4d](https://github.com/hyperi-io/scalo-rs/commit/cd91f4d1e97ee6b412e11123f84d4efc630e57e0))
* **transport:** fail gRPC on server cert or name rejection ([902bf05](https://github.com/hyperi-io/scalo-rs/commit/902bf05a84fc4a3c99cbcae387ff28849d81affe))
* **transport:** hold records on proxy refusal ([#558](https://github.com/hyperi-io/scalo-rs/issues/558)) ([2333b86](https://github.com/hyperi-io/scalo-rs/commit/2333b866b65cfc084856a67251c2304e53fa74c5))

## [2.14.34](https://github.com/hyperi-io/scalo-rs/compare/v2.14.33...v2.14.34) (2026-11-23)

### Bug Fixes

* **config:** keep env text and return a separate cascade ([bf5a387](https://github.com/hyperi-io/scalo-rs/commit/bf5a387f2307c5a1d8f00e5f64e234d58beb6100))
* **config:** read Group Policy and MDM settings ([0e539c9](https://github.com/hyperi-io/scalo-rs/commit/0e539c97bca7bee91775e77646c457a56fb3298a))
* **deps:** raise aws-sdk minimum versions ([fdd7406](https://github.com/hyperi-io/scalo-rs/commit/fdd7406ee6b20186c31dbfb3dc485d07e53b2abb))
* **deps:** replace chrono with jiff and std ([ce578d4](https://github.com/hyperi-io/scalo-rs/commit/ce578d44230569f84aec37331a50bd34815d518f))
* **deps:** update rdkafka to >=0.40.0, <0.41 ([4898e84](https://github.com/hyperi-io/scalo-rs/commit/4898e845fa822901d9807fddc56ca086564d7d87))
* **deps:** update rust-dependencies ([1bebda2](https://github.com/hyperi-io/scalo-rs/commit/1bebda24f44b69f2d2791099993d44f15c382edf))
* **deps:** update tonic-prost to >=0.14.6, <0.15 ([adc5d8c](https://github.com/hyperi-io/scalo-rs/commit/adc5d8c12483ce065d0fd1dae162ec186d2992b1))
* **filter:** match CEL rules on nested fields ([8a3ddc8](https://github.com/hyperi-io/scalo-rs/commit/8a3ddc8170b4d9d4e1196f994c859182e0c189f9))
* **framing:** use one trait for batch framing ([996e2e4](https://github.com/hyperi-io/scalo-rs/commit/996e2e4d4689edaa95a1482521f5f70898a1143c))
* **grpc:** coalesce small send_batch blocks ([3f64922](https://github.com/hyperi-io/scalo-rs/commit/3f64922c4b6e6e0c21931b6287a0226ec0d1b93d))
* **http:** skip retry on TLS cert and pin errors ([24dfbb3](https://github.com/hyperi-io/scalo-rs/commit/24dfbb3342e1b74709209bc3acf9e57498212baf))
* **io:** rotate by size, sync, cut partial lines ([53d1b14](https://github.com/hyperi-io/scalo-rs/commit/53d1b14b5df775bcfda6561ac241e2107c72ad49))
* **logger:** change the log level at run time ([a7d9a15](https://github.com/hyperi-io/scalo-rs/commit/a7d9a151e9ba4fb566804187acfec19a2bedcc8b))
* **memory:** read usage on Windows and macOS ([1f1456c](https://github.com/hyperi-io/scalo-rs/commit/1f1456c78e820e9fa1986e89ddc0a2b7d84efd53))
* **test:** hold the macOS dial clock and pick the Vector asset ([57e5fcb](https://github.com/hyperi-io/scalo-rs/commit/57e5fcb0e041294ed39b10280ac3c5f1e40a2049)), closes [#550](https://github.com/hyperi-io/scalo-rs/issues/550)
* **tls:** add client certs, CA pin and trust modes ([4123d69](https://github.com/hyperi-io/scalo-rs/commit/4123d696f2582f7b58f1fa48ce4239bdaa1fa63a))
* **tls:** pin the server's public key ([6020759](https://github.com/hyperi-io/scalo-rs/commit/6020759acdfb11317c14aaba94ae83016324c31f))
* **transport:** add custom senders, check delivery ([c5e7d4c](https://github.com/hyperi-io/scalo-rs/commit/c5e7d4cf454b88308589123cc0c99d6bde37de67))
* **transport:** add HTTP auth, framing, failover ([99493ab](https://github.com/hyperi-io/scalo-rs/commit/99493ab13a9020c6d5d2c18d28bdb3e0b5933abc))
* **transport:** send logs over OTLP ([d52d2b8](https://github.com/hyperi-io/scalo-rs/commit/d52d2b8119a1d25d6198e03a11520ce5a22c0208))
* **transport:** send OTLP through the egress proxy ([93a6254](https://github.com/hyperi-io/scalo-rs/commit/93a62547c29a1a61c39273372748cfdc2e3b182c))
* **transport:** send records to syslog receivers ([3fd804c](https://github.com/hyperi-io/scalo-rs/commit/3fd804ca88e339bb4e0fd1505e0606a43260b32a))
* **transport:** share one egress proxy setting ([08213cf](https://github.com/hyperi-io/scalo-rs/commit/08213cf8adad6afcd076375722967ee40c8fc783))

## [2.14.33](https://github.com/hyperi-io/scalo-rs/compare/v2.14.32...v2.14.33) (2026-11-21)

### Bug Fixes

* **cli:** read the file <PREFIX>_CONFIG names ([b415588](https://github.com/hyperi-io/scalo-rs/commit/b415588bb7a04eb77df17b0235dc3ec4d5bffcb4))
* **config:** skip standard paths when given a config file ([619e706](https://github.com/hyperi-io/scalo-rs/commit/619e7064e8f4a56c72452441c9c9134d9d843a3b))
* **dlq:** drop a dead letter the broker rejects ([ecb7407](https://github.com/hyperi-io/scalo-rs/commit/ecb7407900e9b2f1fb2ffa13779b61dbc6ca7579))
* **docs:** correct docs for KEDA lagThreshold and enabled ([30dfab2](https://github.com/hyperi-io/scalo-rs/commit/30dfab27de27b1c85cffbfb47169b032ad18c141))
* **grpc:** set TCP_NODELAY on accepted connections ([98ad9c4](https://github.com/hyperi-io/scalo-rs/commit/98ad9c44a7156fb931eec0c41ffe0dcf1369e882))
* **kafka:** cap each receive at max_poll_records ([10d0bcc](https://github.com/hyperi-io/scalo-rs/commit/10d0bcca163992fcabce0047da4b0627aad6b5bb))
* **kafka:** publish series for the lowest 256 partitions ([b28e8b6](https://github.com/hyperi-io/scalo-rs/commit/b28e8b67afb3fe6aacafdc5d6946acb4eca6d6fb))
* **kafka:** size the recv arena when there is no byte cap ([86c4579](https://github.com/hyperi-io/scalo-rs/commit/86c4579c4ca1df75007757f912e6563f718559f4))
* **kafka:** wait for the rebuilt producer in the refusal test ([027d838](https://github.com/hyperi-io/scalo-rs/commit/027d8380314bbb873571125004515ec012d4c9cc))
* **spool:** recover lost receive positions and add push sync ([352db1f](https://github.com/hyperi-io/scalo-rs/commit/352db1f9da828c4d247789cce7b4767f0080c8ca))
* **spool:** reject bad queue files before yaque ([b046bda](https://github.com/hyperi-io/scalo-rs/commit/b046bda2f96aef9fa0b9bf6bf60828bbce7c63c9))
* **tiered-sink:** drop a dead letter the DLQ broker rejects ([4b0d48f](https://github.com/hyperi-io/scalo-rs/commit/4b0d48ff471fa248cc501ad1b71e88784541462a))
* **tiered-sink:** sync spills before accepting them when configured ([593542d](https://github.com/hyperi-io/scalo-rs/commit/593542d21f443b152e9c73e8f58cfe5d9da82620))
* **vector-compat:** add TLS to VectorCompatClient ([ca0c81c](https://github.com/hyperi-io/scalo-rs/commit/ca0c81c6d507d9160d9c4cc88a49fbc0e7fed71a))

## [2.14.32](https://github.com/hyperi-io/scalo-rs/compare/v2.14.31...v2.14.32) (2026-11-19)

### Bug Fixes

* **health:** check transports and first Kafka connection ([#487](https://github.com/hyperi-io/scalo-rs/issues/487)) ([99e1af3](https://github.com/hyperi-io/scalo-rs/commit/99e1af367487b3f68407c4710cca7ea4391263ec)), closes [#8](https://github.com/hyperi-io/scalo-rs/issues/8) [#430](https://github.com/hyperi-io/scalo-rs/issues/430)
* **kafka:** add strimzi-no-tls and redpanda-no-tls providers ([#489](https://github.com/hyperi-io/scalo-rs/issues/489)) ([00d7dfb](https://github.com/hyperi-io/scalo-rs/commit/00d7dfb4b85bbc96320def3a7009cca9721a9b32)), closes [#456](https://github.com/hyperi-io/scalo-rs/issues/456)
* **kafka:** mark clients refused after the auth grace ([#495](https://github.com/hyperi-io/scalo-rs/issues/495)) ([bc0ce91](https://github.com/hyperi-io/scalo-rs/commit/bc0ce916ca93fb9dc778634aa4e11f7065dee48b)), closes [#436](https://github.com/hyperi-io/scalo-rs/issues/436)
* **kafka:** stay up on broker rejection ([#493](https://github.com/hyperi-io/scalo-rs/issues/493)) ([448b6c0](https://github.com/hyperi-io/scalo-rs/commit/448b6c042fa5db9c98c10740a72318aa73b93c6c)), closes [#436](https://github.com/hyperi-io/scalo-rs/issues/436)
* **kafka:** stop false spool success and stale refusals ([#496](https://github.com/hyperi-io/scalo-rs/issues/496)) ([b5358fa](https://github.com/hyperi-io/scalo-rs/commit/b5358fa782bae7c00a0b8ec77216e06892830061)), closes [#436](https://github.com/hyperi-io/scalo-rs/issues/436) [#481](https://github.com/hyperi-io/scalo-rs/issues/481)
* **kafka:** stop producers re-creating deleted topics by default ([#490](https://github.com/hyperi-io/scalo-rs/issues/490)) ([af7d802](https://github.com/hyperi-io/scalo-rs/commit/af7d80295cb08a2a0b6028846fd85612243bfa8c)), closes [#458](https://github.com/hyperi-io/scalo-rs/issues/458)
* **kafka:** track acceptance per client role ([#497](https://github.com/hyperi-io/scalo-rs/issues/497)) ([be88d69](https://github.com/hyperi-io/scalo-rs/commit/be88d69a3ce1e02c9485e91a8db49fccc36215a1)), closes [#436](https://github.com/hyperi-io/scalo-rs/issues/436)
* **pipeline:** send sink rejections to the DLQ ([#488](https://github.com/hyperi-io/scalo-rs/issues/488)) ([5d7df5e](https://github.com/hyperi-io/scalo-rs/commit/5d7df5e06c38b0126818c9dbdba360d1ad703664))
* **rules:** let records hide unassigned targets from other rows ([#492](https://github.com/hyperi-io/scalo-rs/issues/492)) ([5c51478](https://github.com/hyperi-io/scalo-rs/commit/5c51478619231c48688b55f423fb4cfee10ce360)), closes [#379](https://github.com/hyperi-io/scalo-rs/issues/379)
* **tiered-sink:** remove drop_oldest ([#494](https://github.com/hyperi-io/scalo-rs/issues/494)) ([34b1b94](https://github.com/hyperi-io/scalo-rs/commit/34b1b945ea4e5c0c9183b65204bb7b80e4a8bd7c)), closes [#481](https://github.com/hyperi-io/scalo-rs/issues/481)
* **transport:** derive hop holds from depth ([#486](https://github.com/hyperi-io/scalo-rs/issues/486)) ([882e241](https://github.com/hyperi-io/scalo-rs/commit/882e2416134a7f25182b9358e2746455fed84582)), closes [#457](https://github.com/hyperi-io/scalo-rs/issues/457)
* **transport:** return FilteredDlq for blocks with dead letters ([#491](https://github.com/hyperi-io/scalo-rs/issues/491)) ([bc52de3](https://github.com/hyperi-io/scalo-rs/commit/bc52de323b59feb6254d20791ffc23656579b813))

## [2.14.31](https://github.com/hyperi-io/scalo-rs/compare/v2.14.30...v2.14.31) (2026-11-17)

### Bug Fixes

* **build:** gate the config and logger benches on their features ([e03958d](https://github.com/hyperi-io/scalo-rs/commit/e03958d6e74eb04fe25f6177b770f4c3c5631c31))
* **deps:** move the OpenTelemetry stack to 0.33 ([fdb2b50](https://github.com/hyperi-io/scalo-rs/commit/fdb2b50a473d822044a4079046360d0c80d0f624)), closes [#473](https://github.com/hyperi-io/scalo-rs/issues/473)
* **deps:** update rust-dependencies ([773bf38](https://github.com/hyperi-io/scalo-rs/commit/773bf3886602c965005e2cfe91cddd49774a774d))
* **test-support:** pull Docker Hub test images via GHCR mirror ([#479](https://github.com/hyperi-io/scalo-rs/issues/479)) ([24535a0](https://github.com/hyperi-io/scalo-rs/commit/24535a02359ce8303564d70e4df08484abfc3137))
* **tls:** reload server certificates from file or secret ([#472](https://github.com/hyperi-io/scalo-rs/issues/472)) ([77f9039](https://github.com/hyperi-io/scalo-rs/commit/77f9039972f606275d1451cd9370b719d91649ff))

## [2.14.30](https://github.com/hyperi-io/scalo-rs/compare/v2.14.29...v2.14.30) (2026-11-14)

### Bug Fixes

* **chart:** pace KEDA scale-down at 25 percent a minute ([f5a7b9f](https://github.com/hyperi-io/scalo-rs/commit/f5a7b9f12d587c0f9154dfc5ed2e81fdd5889e1b))
* **deployment:** iterate the acknowledged payloads directly ([#463](https://github.com/hyperi-io/scalo-rs/issues/463)) ([140b4fe](https://github.com/hyperi-io/scalo-rs/commit/140b4fe97e383c7522f3efa685945f81ebc394f6))
* **worker:** report saturation as leased over max ([#461](https://github.com/hyperi-io/scalo-rs/issues/461)) ([41edd9a](https://github.com/hyperi-io/scalo-rs/commit/41edd9a010005ef91b96107aa082a798f4841427))

## [2.14.29](https://github.com/hyperi-io/scalo-rs/compare/v2.14.28...v2.14.29) (2026-11-10)

### Bug Fixes

* **dlq:** use TLS for the test broker to pass the production check ([03e31a9](https://github.com/hyperi-io/scalo-rs/commit/03e31a966d005da4f06de1a4c471ad995c9a577f))
* **kafka:** skip the Kafka ecosystem's internal topics in discovery ([a58ef61](https://github.com/hyperi-io/scalo-rs/commit/a58ef610a30e8ddfbd72f936354fc26180fb3778))
* **kafka:** unsubscribe when discovery lists no topic ([8f84ad7](https://github.com/hyperi-io/scalo-rs/commit/8f84ad72e87f0e2d2fe5bf79d61c24a10b2f5905))

## [2.14.28](https://github.com/hyperi-io/scalo-rs/compare/v2.14.27...v2.14.28) (2026-11-10)

### Bug Fixes

* **ci:** give the operational tests time to build their image ([81c6a08](https://github.com/hyperi-io/scalo-rs/commit/81c6a0896fc714e6dbefd37b5518329f2424bcc8))
* **dlq,otel:** validate DLQ JSON, keep OTel units ([#452](https://github.com/hyperi-io/scalo-rs/issues/452)) ([655f468](https://github.com/hyperi-io/scalo-rs/commit/655f46869b4c399fae211039f07309573e3c3240))
* **dlq:** write the entry as a DFE event, original under _json ([3b03671](https://github.com/hyperi-io/scalo-rs/commit/3b036717b774a6020651059cb0c38dc20698aeec)), closes [#442](https://github.com/hyperi-io/scalo-rs/issues/442)
* **otel:** export one steady stream per metric ([7651f44](https://github.com/hyperi-io/scalo-rs/commit/7651f444a628eef62d75749cdbac92213719bbfc))

## [2.14.27](https://github.com/hyperi-io/scalo-rs/compare/v2.14.26...v2.14.27) (2026-11-09)

### Bug Fixes

* **build:** fix macOS linking and 1-CPU panic, ignore RUSTSEC-2026-0440 ([f38de37](https://github.com/hyperi-io/scalo-rs/commit/f38de3702f8be302c6e311c943f0c8ac1bc62cb1)), closes [#440](https://github.com/hyperi-io/scalo-rs/issues/440)
* **deps:** update dependency vectordotdev/vector to v0.61.0 ([#446](https://github.com/hyperi-io/scalo-rs/issues/446)) ([52a413a](https://github.com/hyperi-io/scalo-rs/commit/52a413a79066bc19f5e4bb72c7d3b81404f84360))
* **deps:** update Rust crate aws-sdk-secretsmanager to >=1.125.0, <2 ([#447](https://github.com/hyperi-io/scalo-rs/issues/447)) ([a94eb17](https://github.com/hyperi-io/scalo-rs/commit/a94eb1764f737adab722c15c333c2fd3699bd6a7))
* **deps:** update rust-dependencies ([#444](https://github.com/hyperi-io/scalo-rs/issues/444)) ([f55a14b](https://github.com/hyperi-io/scalo-rs/commit/f55a14bd9a41f2fdcdeeb015ae3bc2f0323d8619))
* **deps:** update tonic-prost to >=0.14.9, <0.15 ([#445](https://github.com/hyperi-io/scalo-rs/issues/445)) ([f59ef15](https://github.com/hyperi-io/scalo-rs/commit/f59ef15943b04530b39349d0588f7216f552a442))
* **yaml:** read an empty document as the type's defaults again ([#438](https://github.com/hyperi-io/scalo-rs/issues/438)) ([858f6b2](https://github.com/hyperi-io/scalo-rs/commit/858f6b2ef442aa66157904f91bd769bb61d1991f))

## [2.14.26](https://github.com/hyperi-io/scalo-rs/compare/v2.14.25...v2.14.26) (2026-11-03)

### Bug Fixes

* **kafka:** consume past a deleted topic's errors ([#437](https://github.com/hyperi-io/scalo-rs/issues/437)) ([be1c14f](https://github.com/hyperi-io/scalo-rs/commit/be1c14f36a8ba787a92173a921e2c65887935fb5))

## [2.14.25](https://github.com/hyperi-io/scalo-rs/compare/v2.14.24...v2.14.25) (2026-11-01)

### Bug Fixes

* **ci:** clear lint and doc-path warnings ([#434](https://github.com/hyperi-io/scalo-rs/issues/434)) ([65c2dff](https://github.com/hyperi-io/scalo-rs/commit/65c2dff4382107ddf5dc91a2cdd6e57b63a55b9a))
* **kafka:** trust SSL_CERT_FILE before probing system CAs ([#429](https://github.com/hyperi-io/scalo-rs/issues/429)) ([4b7d574](https://github.com/hyperi-io/scalo-rs/commit/4b7d57445771aa9d6d487f702c67506364494019))

## [2.14.24](https://github.com/hyperi-io/scalo-rs/compare/v2.14.23...v2.14.24) (2026-11-01)

### Bug Fixes

* share test services per run, refresh secrets, and install no C libraries in app images ([#426](https://github.com/hyperi-io/scalo-rs/issues/426)) ([ee176bf](https://github.com/hyperi-io/scalo-rs/commit/ee176bf521f78800ea60e79c21044a55d4db5b8c))

## [2.14.23](https://github.com/hyperi-io/scalo-rs/compare/v2.14.22...v2.14.23) (2026-10-31)

### Bug Fixes

* a service named by --config no longer reads ./.env ([#419](https://github.com/hyperi-io/scalo-rs/issues/419)) ([6f321ef](https://github.com/hyperi-io/scalo-rs/commit/6f321eff2d7f524d12e06af025310e05f0ef3aa3))
* build test helpers only with the tests that call them ([#421](https://github.com/hyperi-io/scalo-rs/issues/421)) ([999cc5c](https://github.com/hyperi-io/scalo-rs/commit/999cc5c7b5bebdb10ed28a30e0a38a129c97157a))
* close the startup and recovery holes the tests never reached ([#420](https://github.com/hyperi-io/scalo-rs/issues/420)) ([0ccd05f](https://github.com/hyperi-io/scalo-rs/commit/0ccd05fb610f3a92ca952a8183e5e0c88c1b4d61))
* narrow cli-service, block per-feature CI warnings, drop null chart config ([#422](https://github.com/hyperi-io/scalo-rs/issues/422)) ([8647b99](https://github.com/hyperi-io/scalo-rs/commit/8647b99d554dad9c8968b6b5d00a49e16a8b5a7f)), closes [#142](https://github.com/hyperi-io/scalo-rs/issues/142) [#144](https://github.com/hyperi-io/scalo-rs/issues/144) [#351](https://github.com/hyperi-io/scalo-rs/issues/351) [#328](https://github.com/hyperi-io/scalo-rs/issues/328)

## [2.14.22](https://github.com/hyperi-io/scalo-rs/compare/v2.14.21...v2.14.22) (2026-10-29)

### Bug Fixes

* /readyz waits for the handoff, the app's check and the gate ([#397](https://github.com/hyperi-io/scalo-rs/issues/397)) ([16fef49](https://github.com/hyperi-io/scalo-rs/commit/16fef49947d2f8342b912ae53f069bc55ed33a67)), closes [#8](https://github.com/hyperi-io/scalo-rs/issues/8) [#211](https://github.com/hyperi-io/scalo-rs/issues/211) [#170](https://github.com/hyperi-io/scalo-rs/issues/170)
* backpressure a Kafka send to a missing topic instead of failing ([#417](https://github.com/hyperi-io/scalo-rs/issues/417)) ([4e69ed8](https://github.com/hyperi-io/scalo-rs/commit/4e69ed85332f2e0e300faf2344974e1a860582e9)), closes [#406](https://github.com/hyperi-io/scalo-rs/issues/406)
* build Kafka config types without librdkafka ([#403](https://github.com/hyperi-io/scalo-rs/issues/403)) ([912ee16](https://github.com/hyperi-io/scalo-rs/commit/912ee16cb556a460dbe8c7fa019cd9349422cdd5))
* build only the Kafka clients a transport's directions use ([#402](https://github.com/hyperi-io/scalo-rs/issues/402)) ([2f62023](https://github.com/hyperi-io/scalo-rs/commit/2f62023c87ee661a8f369a509a654f0c82da4dc8)), closes [#396](https://github.com/hyperi-io/scalo-rs/issues/396)
* build the Prometheus exporter without its push gateway ([#401](https://github.com/hyperi-io/scalo-rs/issues/401)) ([0fdf700](https://github.com/hyperi-io/scalo-rs/commit/0fdf700bfd7d5831b6a99f55350d5c8ca3555d5c))
* cap DLQ entry payloads so an oversize dead letter still lands ([#408](https://github.com/hyperi-io/scalo-rs/issues/408)) ([9f038ba](https://github.com/hyperi-io/scalo-rs/commit/9f038ba744ba425374914645c8266d1d947f3cb1)), closes [#80](https://github.com/hyperi-io/scalo-rs/issues/80)
* contract defaults, refusing generators and a leaner image ([#399](https://github.com/hyperi-io/scalo-rs/issues/399)) ([36b27b5](https://github.com/hyperi-io/scalo-rs/commit/36b27b5a7b02194bb9c52ce1c70405bc45cff4ce)), closes [#329](https://github.com/hyperi-io/scalo-rs/issues/329) [#148](https://github.com/hyperi-io/scalo-rs/issues/148) [#107](https://github.com/hyperi-io/scalo-rs/issues/107) [#93](https://github.com/hyperi-io/scalo-rs/issues/93)
* hold a test's memory to the contract's request and limit ([#410](https://github.com/hyperi-io/scalo-rs/issues/410)) ([47387f0](https://github.com/hyperi-io/scalo-rs/commit/47387f0be6342b60a12bc2262351992a5f762a4f)), closes [#409](https://github.com/hyperi-io/scalo-rs/issues/409)
* idle Kafka apps stop growing their heap ([#400](https://github.com/hyperi-io/scalo-rs/issues/400)) ([2e28d27](https://github.com/hyperi-io/scalo-rs/commit/2e28d276f59274707efaedb64b3cc1e7ed5a2f99)), closes [#396](https://github.com/hyperi-io/scalo-rs/issues/396)
* make Kafka lag follow the broker while the local queue is full ([#404](https://github.com/hyperi-io/scalo-rs/issues/404)) ([564232d](https://github.com/hyperi-io/scalo-rs/commit/564232d4dcc90762c8a01e9a3ef31296e29d2119)), closes [#223](https://github.com/hyperi-io/scalo-rs/issues/223)
* read a registered heap source beside the cgroup, not instead of it ([#411](https://github.com/hyperi-io/scalo-rs/issues/411)) ([86246a6](https://github.com/hyperi-io/scalo-rs/commit/86246a6e3ad002855ec5c11fa15e4631cdf9b642)), closes [#146](https://github.com/hyperi-io/scalo-rs/issues/146)
* report config warnings before the idle gate ([#415](https://github.com/hyperi-io/scalo-rs/issues/415)) ([ac93af4](https://github.com/hyperi-io/scalo-rs/commit/ac93af441318ceb39a185b3f4463f2e3354c70d3)), closes [#69](https://github.com/hyperi-io/scalo-rs/issues/69)
* run at most three Kafka broker tests at once ([#412](https://github.com/hyperi-io/scalo-rs/issues/412)) ([24bd5b7](https://github.com/hyperi-io/scalo-rs/commit/24bd5b702c58a1fd212c1bc70bd6685c50710211)), closes [#395](https://github.com/hyperi-io/scalo-rs/issues/395)
* set up the config cascade in run_app ([#414](https://github.com/hyperi-io/scalo-rs/issues/414)) ([5f01de4](https://github.com/hyperi-io/scalo-rs/commit/5f01de4b05d8404386006473946cd2ecd88733ee)), closes [#242](https://github.com/hyperi-io/scalo-rs/issues/242)
* wait for a missing Kafka topic instead of ending the consumer ([#405](https://github.com/hyperi-io/scalo-rs/issues/405)) ([af6463f](https://github.com/hyperi-io/scalo-rs/commit/af6463fd8776da4ee26e5b56a61584e86adf7cc8)), closes [#288](https://github.com/hyperi-io/scalo-rs/issues/288)

## [2.14.21](https://github.com/hyperi-io/scalo-rs/compare/v2.14.20...v2.14.21) (2026-10-28)

### Bug Fixes

* accept the block-buffer advisory, unreachable here ([#387](https://github.com/hyperi-io/scalo-rs/issues/387)) ([c98d940](https://github.com/hyperi-io/scalo-rs/commit/c98d9408486bd959d14e691cd8506731727801d8))
* add tls::install_default_provider for an app's main ([#386](https://github.com/hyperi-io/scalo-rs/issues/386)) ([4df0265](https://github.com/hyperi-io/scalo-rs/commit/4df02659f6b8cca913b02865101f1f9dbc1eff69)), closes [hyperi-io/dfe-receiver#216](https://github.com/hyperi-io/dfe-receiver/issues/216)
* cap the OpenTelemetry crates in Renovate at the lockstep ceiling ([#377](https://github.com/hyperi-io/scalo-rs/issues/377)) ([d101bd4](https://github.com/hyperi-io/scalo-rs/commit/d101bd4f7f19f986bf55747f684acb17ec3030d6))
* **deps:** take the pending bumps, hold cel and testcontainers ([#380](https://github.com/hyperi-io/scalo-rs/issues/380)) ([4dd78b2](https://github.com/hyperi-io/scalo-rs/commit/4dd78b2a3becb868a3c1184f62871a05d4771813))
* **deps:** update Rust crate opentelemetry-otlp to >=0.31.1, <0.32 ([#383](https://github.com/hyperi-io/scalo-rs/issues/383)) ([ea66ef0](https://github.com/hyperi-io/scalo-rs/commit/ea66ef0437ac3622045da210d8e20b36c0e52cb8))
* **deps:** update rust-dependencies ([#381](https://github.com/hyperi-io/scalo-rs/issues/381)) ([7cedc27](https://github.com/hyperi-io/scalo-rs/commit/7cedc279479ed4c4a9fe67ca41543570af7e31a1))
* give the OpenTelemetry ceiling rules their own Renovate release age ([#378](https://github.com/hyperi-io/scalo-rs/issues/378)) ([59b92ab](https://github.com/hyperi-io/scalo-rs/commit/59b92ab136a52d2390831a7ea750f091e064ff4b))
* judge the slow-drain test against the drain it simulates ([#394](https://github.com/hyperi-io/scalo-rs/issues/394)) ([d2e50f2](https://github.com/hyperi-io/scalo-rs/commit/d2e50f2879f5cb1539ba0429551e1574a5a2d539))
* keep the unpolled-consumer outage test inside the group session ([#393](https://github.com/hyperi-io/scalo-rs/issues/393)) ([f308061](https://github.com/hyperi-io/scalo-rs/commit/f30806117b2d86ac1ecdb9a37a8e32b77e8093b4))
* log why a secrets provider health check failed ([#391](https://github.com/hyperi-io/scalo-rs/issues/391)) ([03adc71](https://github.com/hyperi-io/scalo-rs/commit/03adc717d5934a6d5eeae99b3de3b637701771a7))
* read the OpenBao token from VAULT_TOKEN_FILE or ~/.vault-token ([#392](https://github.com/hyperi-io/scalo-rs/issues/392)) ([2331331](https://github.com/hyperi-io/scalo-rs/commit/2331331fd5366e0901a3a2ecc338ad1a0e620003))
* report refused Kafka credentials and TLS as fatal, not backpressure ([#389](https://github.com/hyperi-io/scalo-rs/issues/389)) ([4bd3f86](https://github.com/hyperi-io/scalo-rs/commit/4bd3f863ef81a555ba08b7a354b88811cb7e4bbc))
* share the Kafka test fixtures and run the Kafka tests in CI ([#390](https://github.com/hyperi-io/scalo-rs/issues/390)) ([95d5945](https://github.com/hyperi-io/scalo-rs/commit/95d59456b5be4c20f2fd6077937bfb83201dced1))
* test the Kafka transport against a real TLS broker ([#388](https://github.com/hyperi-io/scalo-rs/issues/388)) ([06311ec](https://github.com/hyperi-io/scalo-rs/commit/06311ecb7137f22a2f150b51bdc98775d3a3658e))

## [2.14.20](https://github.com/hyperi-io/scalo-rs/compare/v2.14.19...v2.14.20) (2026-10-24)

### Bug Fixes

* move the default base image to the current trixie-slim digest ([#376](https://github.com/hyperi-io/scalo-rs/issues/376)) ([a2598c6](https://github.com/hyperi-io/scalo-rs/commit/a2598c61bbc3a500cd07f30f09bc297c88d1eaf6))

## [2.14.19](https://github.com/hyperi-io/scalo-rs/compare/v2.14.18...v2.14.19) (2026-10-21)

### Bug Fixes

* harden CEL lexing, Kafka errors, geoip ([#371](https://github.com/hyperi-io/scalo-rs/issues/371)) ([cfd166d](https://github.com/hyperi-io/scalo-rs/commit/cfd166dbbed435eb230228186d223c8729066753))

## [2.14.18](https://github.com/hyperi-io/scalo-rs/compare/v2.14.17...v2.14.18) (2026-10-20)

### Bug Fixes

* add the rules engine and contract hot paths ([#370](https://github.com/hyperi-io/scalo-rs/issues/370)) ([e11f3ce](https://github.com/hyperi-io/scalo-rs/commit/e11f3ce696ce2cfca25e2510a2c2793863fdfc97))
* **deps:** update rust:1-trixie Docker digest to e259494 ([#365](https://github.com/hyperi-io/scalo-rs/issues/365)) ([bea6e46](https://github.com/hyperi-io/scalo-rs/commit/bea6e46e8374ddc682b4e5518ac601595682e16b))
* start Kafka auto-discovery with broker down ([#364](https://github.com/hyperi-io/scalo-rs/issues/364)) ([a09fb85](https://github.com/hyperi-io/scalo-rs/commit/a09fb85a019a3dc4413fa215435dafb21dd661bb))

## [2.14.17](https://github.com/hyperi-io/scalo-rs/compare/v2.14.16...v2.14.17) (2026-10-17)

### Bug Fixes

* **security:** mask scheme values and key:: ([#362](https://github.com/hyperi-io/scalo-rs/issues/362)) ([4eca4cd](https://github.com/hyperi-io/scalo-rs/commit/4eca4cd3becd433079274f3962582fbaaa3644ad))

## [2.14.16](https://github.com/hyperi-io/scalo-rs/compare/v2.14.15...v2.14.16) (2026-10-17)

### Bug Fixes

* **security:** mask whole Authorization values ([#361](https://github.com/hyperi-io/scalo-rs/issues/361)) ([48193f9](https://github.com/hyperi-io/scalo-rs/commit/48193f93fd50290235fd9b81f71aa9d525b20ea2))

## [2.14.15](https://github.com/hyperi-io/scalo-rs/compare/v2.14.14...v2.14.15) (2026-10-14)

### Bug Fixes

* mask credential values that never close ([#360](https://github.com/hyperi-io/scalo-rs/issues/360)) ([c29eff7](https://github.com/hyperi-io/scalo-rs/commit/c29eff75386090a7965412ce6a9223692e200cad))

## [2.14.14](https://github.com/hyperi-io/scalo-rs/compare/v2.14.13...v2.14.14) (2026-10-14)

### Bug Fixes

* credential masking parity with scalo-py ([#358](https://github.com/hyperi-io/scalo-rs/issues/358)) ([263f080](https://github.com/hyperi-io/scalo-rs/commit/263f0805d85c0be75f86f708b2eb6d195161623d)), closes [#357](https://github.com/hyperi-io/scalo-rs/issues/357)
* mask a quoted value an escape leaves unclosed ([#359](https://github.com/hyperi-io/scalo-rs/issues/359)) ([23d4a9d](https://github.com/hyperi-io/scalo-rs/commit/23d4a9dad2ea409619b3be744ee04477373eb978))

## [2.14.13](https://github.com/hyperi-io/scalo-rs/compare/v2.14.12...v2.14.13) (2026-10-14)

### Bug Fixes

* **deps:** update dependency ubuntu to v26 ([#353](https://github.com/hyperi-io/scalo-rs/issues/353)) ([e677753](https://github.com/hyperi-io/scalo-rs/commit/e67775347b70820e7738f3b30504179b24ff055b))
* **deps:** update rust:1-trixie Docker digest to 8101567 ([#352](https://github.com/hyperi-io/scalo-rs/issues/352)) ([dfa3b01](https://github.com/hyperi-io/scalo-rs/commit/dfa3b013e426329c602ea5c6174cbff1e436bebe))
* parse YAML through serde-saphyr and drop unsafe-libyaml ([#355](https://github.com/hyperi-io/scalo-rs/issues/355)) ([cad2f07](https://github.com/hyperi-io/scalo-rs/commit/cad2f079142e7525e2b60fcfacccfcf9bf8d0ed9))

## [2.14.12](https://github.com/hyperi-io/scalo-rs/compare/v2.14.11...v2.14.12) (2026-10-13)

### Bug Fixes

* make the tiered sink's docs and metric manifest match the code ([#349](https://github.com/hyperi-io/scalo-rs/issues/349)) ([42d97df](https://github.com/hyperi-io/scalo-rs/commit/42d97df1cdbfd54b4261e8b024eef2921c3bef5d))

## [2.14.11](https://github.com/hyperi-io/scalo-rs/compare/v2.14.10...v2.14.11) (2026-10-13)

### Bug Fixes

* **deps:** update aws-sdk ([#338](https://github.com/hyperi-io/scalo-rs/issues/338)) ([331e8ec](https://github.com/hyperi-io/scalo-rs/commit/331e8ecc1c5d6ad1d073c8df5606c6d57177a35a))
* **deps:** update dependency vectordotdev/vector to v0.58.0 ([#339](https://github.com/hyperi-io/scalo-rs/issues/339)) ([af9da27](https://github.com/hyperi-io/scalo-rs/commit/af9da2784af8a9deab854ebfce4af1f8b64bc750))
* **deps:** update Rust crate metrics-util to >=0.20.4, <0.21 ([#335](https://github.com/hyperi-io/scalo-rs/issues/335)) ([ea5fed9](https://github.com/hyperi-io/scalo-rs/commit/ea5fed9595e5cdce5ac3f78af05c9ffecbf32222))
* **deps:** update tonic-prost ([#336](https://github.com/hyperi-io/scalo-rs/issues/336)) ([443ed47](https://github.com/hyperi-io/scalo-rs/commit/443ed47ad86b64547bc2f5610bf3cb8e93719e2e))
* **deps:** update tracing ([#337](https://github.com/hyperi-io/scalo-rs/issues/337)) ([1ec365d](https://github.com/hyperi-io/scalo-rs/commit/1ec365db758b9c086ebb325955c76bdfdada0f28))
* stop reporting a tiered sink shutdown as a drop ([#347](https://github.com/hyperi-io/scalo-rs/issues/347)) ([81758ca](https://github.com/hyperi-io/scalo-rs/commit/81758caa44e5b30c5bdaa0d80a807c7e08604ea1))

## [2.14.10](https://github.com/hyperi-io/scalo-rs/compare/v2.14.9...v2.14.10) (2026-10-13)

### Bug Fixes

* bound the tiered sink drain send by send_timeout ([#345](https://github.com/hyperi-io/scalo-rs/issues/345)) ([4c11997](https://github.com/hyperi-io/scalo-rs/commit/4c11997a6e9d263c997e1e33f9d0a37b428f2e3e))
* compare the committed contract schema as JSON values ([#343](https://github.com/hyperi-io/scalo-rs/issues/343)) ([5248b18](https://github.com/hyperi-io/scalo-rs/commit/5248b18700b223f7037f3d4e5a50e5fcc2b840d9))
* stop both tiered sink tasks on shutdown ([#344](https://github.com/hyperi-io/scalo-rs/issues/344)) ([1e00c5d](https://github.com/hyperi-io/scalo-rs/commit/1e00c5d938994dd56e807e18a5ffadc47c4f8d8a))

## [2.14.9](https://github.com/hyperi-io/scalo-rs/compare/v2.14.8...v2.14.9) (2026-10-11)

### Bug Fixes

* move the default runtime base image to the current debian:trixie-slim digest ([#334](https://github.com/hyperi-io/scalo-rs/issues/334)) ([d559c81](https://github.com/hyperi-io/scalo-rs/commit/d559c81ae07da560eee0638f8a0238f1c7bcc2fa))

## [2.14.8](https://github.com/hyperi-io/scalo-rs/compare/v2.14.7...v2.14.8) (2026-10-11)

### Bug Fixes

* **deps:** update docker-images ([#332](https://github.com/hyperi-io/scalo-rs/issues/332)) ([21e111e](https://github.com/hyperi-io/scalo-rs/commit/21e111e55a207590828c3617ca5794f866a2d322))
* post OTLP/HTTP spans and metrics to the signal path ([#330](https://github.com/hyperi-io/scalo-rs/issues/330)) ([3d438e2](https://github.com/hyperi-io/scalo-rs/commit/3d438e20331ac99a0770b54863e91833fd94efb0))
* runtime writes the scaling pressure gauge ([#331](https://github.com/hyperi-io/scalo-rs/issues/331)) ([dce9849](https://github.com/hyperi-io/scalo-rs/commit/dce98491f753f17054e5a71fbad05d7e74a499ff))

## [2.14.7](https://github.com/hyperi-io/scalo-rs/compare/v2.14.6...v2.14.7) (2026-10-11)

### Bug Fixes

* publish the current one-line description ([#327](https://github.com/hyperi-io/scalo-rs/issues/327)) ([41b27d1](https://github.com/hyperi-io/scalo-rs/commit/41b27d1d2787ecca28ec3bdad202872f85c73bab))

## [2.14.6](https://github.com/hyperi-io/scalo-rs/compare/v2.14.5...v2.14.6) (2026-10-11)

### Bug Fixes

* refresh_all re-fetches and reports rotations ([#319](https://github.com/hyperi-io/scalo-rs/issues/319)) ([a94e193](https://github.com/hyperi-io/scalo-rs/commit/a94e19301d9022924f7d537975ebee06e34ac074))
* report a rotation seen by get ([#323](https://github.com/hyperi-io/scalo-rs/issues/323)) ([4604e63](https://github.com/hyperi-io/scalo-rs/commit/4604e637a1ce7122e17c4e5a9f03065c6c8b370f))
* retire the chart and argocd generators ([#324](https://github.com/hyperi-io/scalo-rs/issues/324)) ([239e68a](https://github.com/hyperi-io/scalo-rs/commit/239e68a97125a6a7aaaaf0f68d802615f6c5b7a8)), closes [#149](https://github.com/hyperi-io/scalo-rs/issues/149) [#287](https://github.com/hyperi-io/scalo-rs/issues/287)

## [2.14.5](https://github.com/hyperi-io/scalo-rs/compare/v2.14.4...v2.14.5) (2026-10-10)

### Bug Fixes

* describe how the config cascade really finds its YAML files ([#315](https://github.com/hyperi-io/scalo-rs/issues/315)) ([e5fcb27](https://github.com/hyperi-io/scalo-rs/commit/e5fcb273d6aa7de15b60bda1dccca92fe9728deb))
* let a contract opt out of its ServiceAccount ([#317](https://github.com/hyperi-io/scalo-rs/issues/317)) ([ae6b3d3](https://github.com/hyperi-io/scalo-rs/commit/ae6b3d3bd2ba936504cf03b479cb42fd3f9e5fe7))
* read every rotated DLQ file in the orchestrator tests ([#311](https://github.com/hyperi-io/scalo-rs/issues/311)) ([011535b](https://github.com/hyperi-io/scalo-rs/commit/011535bde037004121edcb7409ba3500d925ffaf)), closes [#310](https://github.com/hyperi-io/scalo-rs/issues/310) [#310](https://github.com/hyperi-io/scalo-rs/issues/310)
* wait on an ack backlog in the HTTP close test ([#308](https://github.com/hyperi-io/scalo-rs/issues/308)) ([7f74d76](https://github.com/hyperi-io/scalo-rs/commit/7f74d766f05ccbeb63ec6461e3b8f2fcce2f5c38)), closes [#307](https://github.com/hyperi-io/scalo-rs/issues/307) [#307](https://github.com/hyperi-io/scalo-rs/issues/307)

## [2.14.4](https://github.com/hyperi-io/scalo-rs/compare/v2.14.3...v2.14.4) (2026-10-08)

### Bug Fixes

* pin loadBalancerIP on the TCP Service only ([#306](https://github.com/hyperi-io/scalo-rs/issues/306)) ([7d04426](https://github.com/hyperi-io/scalo-rs/commit/7d04426bb97a9de26e928bfaf9cd29778635c884))

## [2.14.3](https://github.com/hyperi-io/scalo-rs/compare/v2.14.2...v2.14.3) (2026-10-08)

### Bug Fixes

* contract schema v4 and scalo-service chart ([#298](https://github.com/hyperi-io/scalo-rs/issues/298)) ([108b1aa](https://github.com/hyperi-io/scalo-rs/commit/108b1aa3b583c7d80f7036cd7f4893e3003e4351))
* detect containers from container evidence only ([#292](https://github.com/hyperi-io/scalo-rs/issues/292)) ([0293574](https://github.com/hyperi-io/scalo-rs/commit/029357469030eaed2c85de4b3bb1a514a7b89b3f)), closes [hyperi-io/scalo-py#85](https://github.com/hyperi-io/scalo-py/issues/85)
* drop x-dfe-secret and pin the contract shape ([#293](https://github.com/hyperi-io/scalo-rs/issues/293)) ([ba80a56](https://github.com/hyperi-io/scalo-rs/commit/ba80a563951fb10f53f95ef63188bbcfe3e293d9))
* make the queued-error drain test independent of timing ([#291](https://github.com/hyperi-io/scalo-rs/issues/291)) ([02fd08b](https://github.com/hyperi-io/scalo-rs/commit/02fd08bc7fbf3226b7660a1cc1a6fafcc60e89e5)), closes [#290](https://github.com/hyperi-io/scalo-rs/issues/290)
* name rules, namespace, templated values and lint skips in scalo-service ([#304](https://github.com/hyperi-io/scalo-rs/issues/304)) ([9294e32](https://github.com/hyperi-io/scalo-rs/commit/9294e3290ecfbfcd190e53a4345fcef9526271fb))
* publish the scalo-service library chart on release ([#302](https://github.com/hyperi-io/scalo-rs/issues/302)) ([8239137](https://github.com/hyperi-io/scalo-rs/commit/8239137f0d73d1c8ded1bdf72302ce510be6ca23))
* refuse a dial whose path holds a name that is not a Helm value key ([#305](https://github.com/hyperi-io/scalo-rs/issues/305)) ([4382552](https://github.com/hyperi-io/scalo-rs/commit/4382552aa7af945eafd69ce58aea42d35ecefe13))
* stop stale guard releases erasing new charges ([#299](https://github.com/hyperi-io/scalo-rs/issues/299)) ([541db4c](https://github.com/hyperi-io/scalo-rs/commit/541db4c5e0dd8fc5f766e051a7bc4d0ee489769f)), closes [#297](https://github.com/hyperi-io/scalo-rs/issues/297)
* take the timing out of two flaky tests ([#296](https://github.com/hyperi-io/scalo-rs/issues/296)) ([fff0149](https://github.com/hyperi-io/scalo-rs/commit/fff014905d70b1c338687c0bd05b8cc60972995e))
* wait on the drain in tiered_sink tests instead of a fixed sleep ([#303](https://github.com/hyperi-io/scalo-rs/issues/303)) ([71f6916](https://github.com/hyperi-io/scalo-rs/commit/71f6916f9dee465a8ecb1b3041d4f95351c7306f))

## [2.14.2](https://github.com/hyperi-io/scalo-rs/compare/v2.14.1...v2.14.2) (2026-10-07)

### Bug Fixes

* read only the working directory's .env, never a parent's ([#289](https://github.com/hyperi-io/scalo-rs/issues/289)) ([e11019c](https://github.com/hyperi-io/scalo-rs/commit/e11019cd0797f308e88a0a043c10a59ea686f994)), closes [scalo-py#80](https://github.com/hyperi-io/scalo-py/issues/80)

## [2.14.1](https://github.com/hyperi-io/scalo-rs/compare/v2.14.0...v2.14.1) (2026-10-06)

### Bug Fixes

* **deps:** update dependencies for GA ([#282](https://github.com/hyperi-io/scalo-rs/issues/282)) ([48a716e](https://github.com/hyperi-io/scalo-rs/commit/48a716e861d43e95ed6f6004c90b04661418d5b6)), closes [#281](https://github.com/hyperi-io/scalo-rs/issues/281)

## [2.14.0](https://github.com/hyperi-io/scalo-rs/compare/v2.13.3...v2.14.0) (2026-10-05)

### Features

* **contract:** no vendor or product defaults ([#272](https://github.com/hyperi-io/scalo-rs/issues/272)) ([d76c5d1](https://github.com/hyperi-io/scalo-rs/commit/d76c5d1174e1fdee1d213077619767716b6186c6))

### Bug Fixes

* build lib tests without default features and drop set_var from env tests ([#260](https://github.com/hyperi-io/scalo-rs/issues/260)) ([80a6779](https://github.com/hyperi-io/scalo-rs/commit/80a67794383fb38e8e64d463223fb81d5e81fe3c))
* clear the clippy 1.99 is_empty assert lint ([#274](https://github.com/hyperi-io/scalo-rs/issues/274)) ([16e635c](https://github.com/hyperi-io/scalo-rs/commit/16e635ce1cf54f2b848094c091508853d13ecff2))
* clear the remaining 983 markdownlint warnings ([#269](https://github.com/hyperi-io/scalo-rs/issues/269)) ([3565c7a](https://github.com/hyperi-io/scalo-rs/commit/3565c7aaf27d7ee61c1f5f043dd52892996cfab2))
* disable MD013 in the repo's own markdownlint config ([#268](https://github.com/hyperi-io/scalo-rs/issues/268)) ([d943342](https://github.com/hyperi-io/scalo-rs/commit/d943342a34910be799df2c795eaaa3a17bcf9359))
* drop DFE and HyperI names left in scalo ([#275](https://github.com/hyperi-io/scalo-rs/issues/275)) ([f9954ad](https://github.com/hyperi-io/scalo-rs/commit/f9954ade8279c182324cdebe97df7470859a14ea))
* drop DFE-internal references from public docs and comments ([#279](https://github.com/hyperi-io/scalo-rs/issues/279)) ([412f134](https://github.com/hyperi-io/scalo-rs/commit/412f134b7e5e54bcc02b397fe7208574d0370d54))
* judge kafka overrides in the security floor ([#263](https://github.com/hyperi-io/scalo-rs/issues/263)) ([baae1f0](https://github.com/hyperi-io/scalo-rs/commit/baae1f030ba055275d174c43711fb145cbb09a95))
* keep product names out of comments and docs ([#261](https://github.com/hyperi-io/scalo-rs/issues/261)) ([f19e817](https://github.com/hyperi-io/scalo-rs/commit/f19e81703463f5d592645f63758a14046e65f2a4))
* keep tests, benches and docs ASCII ([#278](https://github.com/hyperi-io/scalo-rs/issues/278)) ([07550f2](https://github.com/hyperi-io/scalo-rs/commit/07550f2c3d47ac7a22cf8dd215ed13d1a3758805)), closes [#143](https://github.com/hyperi-io/scalo-rs/issues/143)
* **logger:** resolve format and colour as scalo-py ([#267](https://github.com/hyperi-io/scalo-rs/issues/267)) ([3eecfb2](https://github.com/hyperi-io/scalo-rs/commit/3eecfb2ad44729f0c54b569eab915828d86f55b6))
* memory guard races, body limit, secret reads ([#277](https://github.com/hyperi-io/scalo-rs/issues/277)) ([a610ed3](https://github.com/hyperi-io/scalo-rs/commit/a610ed361d566b660c88b0703ec7177ff3b3bbb2)), closes [#71](https://github.com/hyperi-io/scalo-rs/issues/71) [#72](https://github.com/hyperi-io/scalo-rs/issues/72) [#73](https://github.com/hyperi-io/scalo-rs/issues/73) [#57](https://github.com/hyperi-io/scalo-rs/issues/57) [#77](https://github.com/hyperi-io/scalo-rs/issues/77) [#32](https://github.com/hyperi-io/scalo-rs/issues/32) [#104](https://github.com/hyperi-io/scalo-rs/issues/104) [#110](https://github.com/hyperi-io/scalo-rs/issues/110) [#116](https://github.com/hyperi-io/scalo-rs/issues/116) [#71](https://github.com/hyperi-io/scalo-rs/issues/71) [#72](https://github.com/hyperi-io/scalo-rs/issues/72) [#73](https://github.com/hyperi-io/scalo-rs/issues/73) [#57](https://github.com/hyperi-io/scalo-rs/issues/57) [#77](https://github.com/hyperi-io/scalo-rs/issues/77) [#32](https://github.com/hyperi-io/scalo-rs/issues/32) [#104](https://github.com/hyperi-io/scalo-rs/issues/104) [#110](https://github.com/hyperi-io/scalo-rs/issues/110) [#116](https://github.com/hyperi-io/scalo-rs/issues/116)
* move env tests onto temp_env and drop the dead env lock ([#262](https://github.com/hyperi-io/scalo-rs/issues/262)) ([10a87e5](https://github.com/hyperi-io/scalo-rs/commit/10a87e5bd6bfa344b9c22cb83a19fd4cbda07348))
* rename atomic fetch_update to try_update for rustc 1.99 ([#273](https://github.com/hyperi-io/scalo-rs/issues/273)) ([402752d](https://github.com/hyperi-io/scalo-rs/commit/402752da8c282f4054a6a56080ce7905e0713d40))
* state contributions are Apache-2.0 in CONTRIBUTING ([#280](https://github.com/hyperi-io/scalo-rs/issues/280)) ([93327b0](https://github.com/hyperi-io/scalo-rs/commit/93327b06a437e01f848333ecb11143d12b9dec05))
* track only this process, and report cpu seconds as time ([#255](https://github.com/hyperi-io/scalo-rs/issues/255)) ([dc3bbcc](https://github.com/hyperi-io/scalo-rs/commit/dc3bbcc3c4b28a27f39411e9202e3852c0bf47f5))
* **transport:** warn on ignored HTTP/file acks ([#271](https://github.com/hyperi-io/scalo-rs/issues/271)) ([733f7fe](https://github.com/hyperi-io/scalo-rs/commit/733f7fe4f467be47f724ae437fb7f33d9cf19c77))
* trim app env and harden the Kafka floor ([#264](https://github.com/hyperi-io/scalo-rs/issues/264)) ([83c9082](https://github.com/hyperi-io/scalo-rs/commit/83c90820cb83a2a03e7ff00a0d5c24866b56aabd))
* twelve small defects from the issue backlog ([#276](https://github.com/hyperi-io/scalo-rs/issues/276)) ([639891a](https://github.com/hyperi-io/scalo-rs/commit/639891a29340e771b285dcc27112a2f7789cd416)), closes [#145](https://github.com/hyperi-io/scalo-rs/issues/145) [#115](https://github.com/hyperi-io/scalo-rs/issues/115) [#120](https://github.com/hyperi-io/scalo-rs/issues/120) [#111](https://github.com/hyperi-io/scalo-rs/issues/111) [#131](https://github.com/hyperi-io/scalo-rs/issues/131) [#90](https://github.com/hyperi-io/scalo-rs/issues/90) [#61](https://github.com/hyperi-io/scalo-rs/issues/61) [#109](https://github.com/hyperi-io/scalo-rs/issues/109) [#122](https://github.com/hyperi-io/scalo-rs/issues/122) [#225](https://github.com/hyperi-io/scalo-rs/issues/225) [#66](https://github.com/hyperi-io/scalo-rs/issues/66) [#24](https://github.com/hyperi-io/scalo-rs/issues/24) [#145](https://github.com/hyperi-io/scalo-rs/issues/145) [#115](https://github.com/hyperi-io/scalo-rs/issues/115) [#120](https://github.com/hyperi-io/scalo-rs/issues/120) [#111](https://github.com/hyperi-io/scalo-rs/issues/111) [#131](https://github.com/hyperi-io/scalo-rs/issues/131) [#90](https://github.com/hyperi-io/scalo-rs/issues/90) [#61](https://github.com/hyperi-io/scalo-rs/issues/61) [#109](https://github.com/hyperi-io/scalo-rs/issues/109) [#122](https://github.com/hyperi-io/scalo-rs/issues/122) [#225](https://github.com/hyperi-io/scalo-rs/issues/225) [#66](https://github.com/hyperi-io/scalo-rs/issues/66) [#24](https://github.com/hyperi-io/scalo-rs/issues/24)
* validate kafka config on the producer, dlq and admin paths ([#259](https://github.com/hyperi-io/scalo-rs/issues/259)) ([a61287d](https://github.com/hyperi-io/scalo-rs/commit/a61287dd1dc719cbdd90cbf01740b41fdd3e3250))
* warn on the default app environment ([#257](https://github.com/hyperi-io/scalo-rs/issues/257)) ([#258](https://github.com/hyperi-io/scalo-rs/issues/258)) ([c3d8ef7](https://github.com/hyperi-io/scalo-rs/commit/c3d8ef71581932a800793d9280572501ce0f5efe))

## [2.13.3](https://github.com/hyperi-io/scalo-rs/compare/v2.13.2...v2.13.3) (2026-09-29)

### Bug Fixes

* bound the fetch and admit on a hold release ([#251](https://github.com/hyperi-io/scalo-rs/issues/251)) ([35595f8](https://github.com/hyperi-io/scalo-rs/commit/35595f8e6d3b0284b1dc8b7805c08d27cb298b2e))
* bound the memory hold and stop an idle leak ([#247](https://github.com/hyperi-io/scalo-rs/issues/247)) ([551e8c3](https://github.com/hyperi-io/scalo-rs/commit/551e8c3c82b3d2301be2004c1372258c2240c8e5))
* neutral names in kafka/vector docs and tests ([#252](https://github.com/hyperi-io/scalo-rs/issues/252)) ([f47d353](https://github.com/hyperi-io/scalo-rs/commit/f47d353b3a38b7f8c802f73cdefc49ecaed88a58))
* neutral names in scalo's docs and tests ([#249](https://github.com/hyperi-io/scalo-rs/issues/249)) ([7728660](https://github.com/hyperi-io/scalo-rs/commit/772866060f893c25ae55051a497500ca9c02705d))
* shrink the byte budget only under memory ([#250](https://github.com/hyperi-io/scalo-rs/issues/250)) ([2222054](https://github.com/hyperi-io/scalo-rs/commit/2222054f562766866c4b2dcf9501880c23d5fc7a))

## [2.13.2](https://github.com/hyperi-io/scalo-rs/compare/v2.13.1...v2.13.2) (2026-09-29)

### Bug Fixes

* **chart:** instance id survives a pod restart ([#236](https://github.com/hyperi-io/scalo-rs/issues/236)) ([7933ecc](https://github.com/hyperi-io/scalo-rs/commit/7933eccb3e1691a05fc1c93ff47896282f355a2a))
* **kafka:** label rdkafka_ by client, lag to LSO ([#237](https://github.com/hyperi-io/scalo-rs/issues/237)) ([3859405](https://github.com/hyperi-io/scalo-rs/commit/3859405358afd1e18d0734652fb42f63bf4e9635))
* **kafka:** publish consumer lag and assignment from the first assignment ([#231](https://github.com/hyperi-io/scalo-rs/issues/231)) ([0ce5780](https://github.com/hyperi-io/scalo-rs/commit/0ce5780d0c267e23f5263995cd4f2bb6db325641))
* **kafka:** tell the caller when a revoke ends its claim on a partition ([#244](https://github.com/hyperi-io/scalo-rs/issues/244)) ([cb1f151](https://github.com/hyperi-io/scalo-rs/commit/cb1f151afbc8b50256a436b4f5e2255c22bf7058))
* **metrics:** fill the consumer series scalo registers, and drop a revoked partition's offsets ([#234](https://github.com/hyperi-io/scalo-rs/issues/234)) ([787c6eb](https://github.com/hyperi-io/scalo-rs/commit/787c6eb61344a265c561a093b487a0fbe2aa3399)), closes [#232](https://github.com/hyperi-io/scalo-rs/issues/232)
* **metrics:** label consumer series by group ([#239](https://github.com/hyperi-io/scalo-rs/issues/239)) ([f302165](https://github.com/hyperi-io/scalo-rs/commit/f302165cdea88222220d0d2f256123b88f0c238d)), closes [#238](https://github.com/hyperi-io/scalo-rs/issues/238)
* reduced-feature lint and doc drift ([#246](https://github.com/hyperi-io/scalo-rs/issues/246)) ([95ce828](https://github.com/hyperi-io/scalo-rs/commit/95ce828ee2315b56ecd6b7e82455bc13db1ce59a)), closes [#144](https://github.com/hyperi-io/scalo-rs/issues/144) [#225](https://github.com/hyperi-io/scalo-rs/issues/225) [hyperi-io/dfe-fetcher#206](https://github.com/hyperi-io/dfe-fetcher/issues/206)
* serve /scaling/pressure on start_server ([#245](https://github.com/hyperi-io/scalo-rs/issues/245)) ([b761c95](https://github.com/hyperi-io/scalo-rs/commit/b761c959c89b58e3b4526ce2396d639c5efc9e73)), closes [#168](https://github.com/hyperi-io/scalo-rs/issues/168)
* **test:** run the Kafka test brokers on the JVM image ([#243](https://github.com/hyperi-io/scalo-rs/issues/243)) ([0024d77](https://github.com/hyperi-io/scalo-rs/commit/0024d778e97b25a5b3a27af38cc7db8f8d58053e))
* **transport:** clippy clean with no backend on ([#241](https://github.com/hyperi-io/scalo-rs/issues/241)) ([1f73b6e](https://github.com/hyperi-io/scalo-rs/commit/1f73b6ef589479b7bbcb73a905495b81feb6a0c7)), closes [#240](https://github.com/hyperi-io/scalo-rs/issues/240)

## [2.13.1](https://github.com/hyperi-io/scalo-rs/compare/v2.13.0...v2.13.1) (2026-09-27)

### Bug Fixes

* **kafka:** rebuild a fatal consumer; classic is the default group protocol ([#228](https://github.com/hyperi-io/scalo-rs/issues/228)) ([cd441e1](https://github.com/hyperi-io/scalo-rs/commit/cd441e1c9aa87799f02443b0e247981456ade4ea))

## [2.13.0](https://github.com/hyperi-io/scalo-rs/compare/v2.12.11...v2.13.0) (2026-09-26)

### Features

* hold source acknowledgements until delivery ([#204](https://github.com/hyperi-io/scalo-rs/issues/204)) ([c4656b0](https://github.com/hyperi-io/scalo-rs/commit/c4656b08f847982c0ce71ac61409d15a15798c7b))

### Bug Fixes

* **build:** apply -D warnings alongside target rustflags ([#219](https://github.com/hyperi-io/scalo-rs/issues/219)) ([92bec98](https://github.com/hyperi-io/scalo-rs/commit/92bec986d0a558bb8f83a697f67268032b51bfed))
* **dlq:** cascade hands a failed Kafka delivery to the next backend ([#214](https://github.com/hyperi-io/scalo-rs/issues/214)) ([a30a3c8](https://github.com/hyperi-io/scalo-rs/commit/a30a3c818802ad3ae12f0876d2489518aca570f1)), closes [#213](https://github.com/hyperi-io/scalo-rs/issues/213)
* **dlq:** label overflow drops, clear CI warnings ([#221](https://github.com/hyperi-io/scalo-rs/issues/221)) ([ba22aea](https://github.com/hyperi-io/scalo-rs/commit/ba22aeaef883c78c299c3cf68e6b887d417980eb))
* **docs:** architecture.md states the feature edges Cargo.toml has ([#216](https://github.com/hyperi-io/scalo-rs/issues/216)) ([6ee6d33](https://github.com/hyperi-io/scalo-rs/commit/6ee6d335cb3cd372356fdffee7dff7efcf2b5615))
* **docs:** resolve feature-gated intra-doc links ([#217](https://github.com/hyperi-io/scalo-rs/issues/217)) ([427a159](https://github.com/hyperi-io/scalo-rs/commit/427a1595517fc9068cc7c9a154951a7faf58dd60))
* note why each flagged scanner line holds no secret ([#220](https://github.com/hyperi-io/scalo-rs/issues/220)) ([46660e4](https://github.com/hyperi-io/scalo-rs/commit/46660e4cffa70de518ed4565cb94004810366114))
* **tiered-sink:** export the corruption policy its config takes ([#218](https://github.com/hyperi-io/scalo-rs/issues/218)) ([67b48ea](https://github.com/hyperi-io/scalo-rs/commit/67b48ea0bace0aa2cb1f4a48d1b513471108f88f))
* zstd producer default, overrides last, one winner per librdkafka name ([#212](https://github.com/hyperi-io/scalo-rs/issues/212)) ([6b6319a](https://github.com/hyperi-io/scalo-rs/commit/6b6319a236ae73fb76a613b81ee32d9f3e07aab6))

### Performance Improvements

* **parse_guard:** block scan, same verdicts ([#215](https://github.com/hyperi-io/scalo-rs/issues/215)) ([6a2eb8a](https://github.com/hyperi-io/scalo-rs/commit/6a2eb8a5c9dcddb4bdb56314075973054d20a141))

## [2.12.11](https://github.com/hyperi-io/scalo-rs/compare/v2.12.10...v2.12.11) (2026-09-25)

### Bug Fixes

* **dlq:** settle Kafka at shutdown, wire send_timeout_ms, follow-ups ([#195](https://github.com/hyperi-io/scalo-rs/issues/195)) ([96aa959](https://github.com/hyperi-io/scalo-rs/commit/96aa9597ae9861e34a1b1e1b24cf3584201bfe4c))
* gRPC resilience and metric double counts ([#199](https://github.com/hyperi-io/scalo-rs/issues/199)) ([b25afc5](https://github.com/hyperi-io/scalo-rs/commit/b25afc539a007eb522d39e1d39969d36b2d2e66e))
* **grpc:** keep acked records at close ([#196](https://github.com/hyperi-io/scalo-rs/issues/196)) ([ddff0c8](https://github.com/hyperi-io/scalo-rs/commit/ddff0c8d05eb3b8e58d22ebb416907b394abb2c8))
* keep acked records at shutdown ([#198](https://github.com/hyperi-io/scalo-rs/issues/198)) ([159e411](https://github.com/hyperi-io/scalo-rs/commit/159e4117369d9fcba5f79808fbe1d140d85b84ae)), closes [#196](https://github.com/hyperi-io/scalo-rs/issues/196) [#196](https://github.com/hyperi-io/scalo-rs/issues/196)

## [2.12.10](https://github.com/hyperi-io/scalo-rs/compare/v2.12.9...v2.12.10) (2026-09-24)

### Bug Fixes

* **dlq:** durable Kafka flush, no rotation panic ([#194](https://github.com/hyperi-io/scalo-rs/issues/194)) ([ee29ebd](https://github.com/hyperi-io/scalo-rs/commit/ee29ebdba14f7c81df6be0e713d4f65883b93777))
* **dlq:** flush() fails when any batch since the last flush was refused ([#193](https://github.com/hyperi-io/scalo-rs/issues/193)) ([64e4616](https://github.com/hyperi-io/scalo-rs/commit/64e461688cbf2158b8326ebd560b68f23cc025f3)), closes [#187](https://github.com/hyperi-io/scalo-rs/issues/187)

## [2.12.9](https://github.com/hyperi-io/scalo-rs/compare/v2.12.8...v2.12.9) (2026-09-24)

### Bug Fixes

* **deployment:** pin base digest, hadolint-clean ([#186](https://github.com/hyperi-io/scalo-rs/issues/186)) ([7fb8e39](https://github.com/hyperi-io/scalo-rs/commit/7fb8e3973af5b9f18bb9ea99ea78dbc78638824e))
* **kafka:** clear queued poll errors in one receive ([#192](https://github.com/hyperi-io/scalo-rs/issues/192)) ([13c5d96](https://github.com/hyperi-io/scalo-rs/commit/13c5d96a529e4273db39ecc99e71edeef3cb24cd)), closes [#184](https://github.com/hyperi-io/scalo-rs/issues/184)
* pipe filter tiers and false doc strings ([#182](https://github.com/hyperi-io/scalo-rs/issues/182)) ([f96b72b](https://github.com/hyperi-io/scalo-rs/commit/f96b72b3ef4f2ab69bf3a4557ab7a447dd969a0e))
* poll Kafka off the runtime so recv yields ([#183](https://github.com/hyperi-io/scalo-rs/issues/183)) ([4ee6573](https://github.com/hyperi-io/scalo-rs/commit/4ee6573b689340527c6ee7d27745398f9b29e6ef))
* **scripts:** pin loadgen images, run as uid 1000 ([#190](https://github.com/hyperi-io/scalo-rs/issues/190)) ([73e9610](https://github.com/hyperi-io/scalo-rs/commit/73e9610fd4a4d0051c90a24e39c66da22e5455ac))
* **transport:** cancel-safe pipe and file recv ([#189](https://github.com/hyperi-io/scalo-rs/issues/189)) ([88909b5](https://github.com/hyperi-io/scalo-rs/commit/88909b5fdb6af1ae761daa5ebee55b2984475511))
* **transport:** dead-letter an over-limit gRPC send instead of retrying it ([#188](https://github.com/hyperi-io/scalo-rs/issues/188)) ([72660b3](https://github.com/hyperi-io/scalo-rs/commit/72660b3863422c71e1610495715237bf307aa3ba))

## [2.12.8](https://github.com/hyperi-io/scalo-rs/compare/v2.12.7...v2.12.8) (2026-09-24)

### Bug Fixes

* remove the Redis transport and DLQ backend ([#179](https://github.com/hyperi-io/scalo-rs/issues/179)) ([846fa93](https://github.com/hyperi-io/scalo-rs/commit/846fa93e05cb9caa45768882a94d0458682c401b))

## [2.12.7](https://github.com/hyperi-io/scalo-rs/compare/v2.12.6...v2.12.7) (2026-09-24)

### Bug Fixes

* **transport:** a transient broker outage no longer ends the consumer ([#177](https://github.com/hyperi-io/scalo-rs/issues/177)) ([2aabeb3](https://github.com/hyperi-io/scalo-rs/commit/2aabeb3e415cfb7fc7084c08d01cbb598b5a8416)), closes [#176](https://github.com/hyperi-io/scalo-rs/issues/176) [#176](https://github.com/hyperi-io/scalo-rs/issues/176)
* **transport:** bind http test receivers on port 0 with no rebind race ([#175](https://github.com/hyperi-io/scalo-rs/issues/175)) ([07c693f](https://github.com/hyperi-io/scalo-rs/commit/07c693f8be99cf0eef114097f608ede04fba5e2d))

## [2.12.6](https://github.com/hyperi-io/scalo-rs/compare/v2.12.5...v2.12.6) (2026-09-24)

### Bug Fixes

* **kafka:** pipeline send_batch instead of awaiting each record ([#174](https://github.com/hyperi-io/scalo-rs/issues/174)) ([ad26203](https://github.com/hyperi-io/scalo-rs/commit/ad262037d10ec737f4d4778a11893514c83c2ece))

## [2.12.5](https://github.com/hyperi-io/scalo-rs/compare/v2.12.4...v2.12.5) (2026-09-24)

### Bug Fixes

* **ci:** move .hyperi-ci.yaml to the release vocabulary ([#173](https://github.com/hyperi-io/scalo-rs/issues/173)) ([abb5e97](https://github.com/hyperi-io/scalo-rs/commit/abb5e97578947b3d43b90e83fd96e3b5044c5457))
* **docs:** name scalo-py, not pylib or golib ([#169](https://github.com/hyperi-io/scalo-rs/issues/169)) ([25c6582](https://github.com/hyperi-io/scalo-rs/commit/25c658213a43d06e4d6b07465cfd3167e4420dde))
* **kafka:** derive internal group ids from config ([#171](https://github.com/hyperi-io/scalo-rs/issues/171)) ([387c6b1](https://github.com/hyperi-io/scalo-rs/commit/387c6b1faad66a191d0ef2dc013e7782c7c7e41f)), closes [#106](https://github.com/hyperi-io/scalo-rs/issues/106)

## [2.12.4](https://github.com/hyperi-io/scalo-rs/compare/v2.12.3...v2.12.4) (2026-09-23)

### Bug Fixes

* **auth:** assert the credential cache hit allocates nothing ([#128](https://github.com/hyperi-io/scalo-rs/issues/128)) ([eed1354](https://github.com/hyperi-io/scalo-rs/commit/eed13541cc7fe7caeb94212fd66fb8f2d98db4f6))
* **build:** let the .cargo negations apply ([#153](https://github.com/hyperi-io/scalo-rs/issues/153)) ([6e1f3d6](https://github.com/hyperi-io/scalo-rs/commit/6e1f3d65c880cff435f8bf3f695ac094c77ba01f))
* **build:** track the .cargo config files ([15feee4](https://github.com/hyperi-io/scalo-rs/commit/15feee48687fcda2104ba4d465163e8dd46bfe67)), closes [#178](https://github.com/hyperi-io/scalo-rs/issues/178)
* **deps:** empty the dead cargo-audit ignore list ([5fa546c](https://github.com/hyperi-io/scalo-rs/commit/5fa546c7c5e32fe824d197d9bd00d6acd1756289))
* **deps:** raise floors off three live advisories ([#163](https://github.com/hyperi-io/scalo-rs/issues/163)) ([d19f3af](https://github.com/hyperi-io/scalo-rs/commit/d19f3af35b005fd80e99d1ccdbd153b1864fb6d1))
* **deps:** raise the floors that cannot resolve ([#166](https://github.com/hyperi-io/scalo-rs/issues/166)) ([cb2526d](https://github.com/hyperi-io/scalo-rs/commit/cb2526d62b3e7b3780a7e363898f7481717dd723)), closes [#164](https://github.com/hyperi-io/scalo-rs/issues/164)
* **docs:** add the README `## Context` section, and stop duplicating native-deps ([#151](https://github.com/hyperi-io/scalo-rs/issues/151)) ([fa40885](https://github.com/hyperi-io/scalo-rs/commit/fa408858e9454e7ef641f31634b13551d193aef9))
* **kafka:** classify produce failures by error code, and record deliveries ([2f47b44](https://github.com/hyperi-io/scalo-rs/commit/2f47b449c29b02af6cd007d6a0065ad16421b7ce))
* **kafka:** KIP-848 by default, the 16 MiB record chain, and the oversize-record loss path ([#74](https://github.com/hyperi-io/scalo-rs/issues/74)) ([6d53e2f](https://github.com/hyperi-io/scalo-rs/commit/6d53e2f48353b38ac650a0001a76425cda285ae4))
* lead with the hero line, and cut the README to it ([#152](https://github.com/hyperi-io/scalo-rs/issues/152)) ([71c05e6](https://github.com/hyperi-io/scalo-rs/commit/71c05e6722890e331ad8c0334fc4fd0a80c52f1a))
* **tests:** make the smoke test boot something ([#167](https://github.com/hyperi-io/scalo-rs/issues/167)) ([77153ef](https://github.com/hyperi-io/scalo-rs/commit/77153ef00ea5c7082d7c0d70ab902d16d9ab90cd)), closes [#161](https://github.com/hyperi-io/scalo-rs/issues/161)
* thirteen consumer fixes, one release ([930c881](https://github.com/hyperi-io/scalo-rs/commit/930c88139c5f9fc596d30d06ebdd55dca88bfb4e)), closes [#124](https://github.com/hyperi-io/scalo-rs/issues/124) [#129](https://github.com/hyperi-io/scalo-rs/issues/129) [#135](https://github.com/hyperi-io/scalo-rs/issues/135) [#133](https://github.com/hyperi-io/scalo-rs/issues/133) [#102](https://github.com/hyperi-io/scalo-rs/issues/102) [#125](https://github.com/hyperi-io/scalo-rs/issues/125) [#139](https://github.com/hyperi-io/scalo-rs/issues/139) [#62](https://github.com/hyperi-io/scalo-rs/issues/62) [#134](https://github.com/hyperi-io/scalo-rs/issues/134) [#140](https://github.com/hyperi-io/scalo-rs/issues/140) [#130](https://github.com/hyperi-io/scalo-rs/issues/130) [#132](https://github.com/hyperi-io/scalo-rs/issues/132) [#127](https://github.com/hyperi-io/scalo-rs/issues/127)
* two silent failures -- a dropped config write and an inert setter ([#165](https://github.com/hyperi-io/scalo-rs/issues/165)) ([85d1a37](https://github.com/hyperi-io/scalo-rs/commit/85d1a3718ff74da7e16f0a06c0957ac9e4106a37)), closes [#158](https://github.com/hyperi-io/scalo-rs/issues/158) [#157](https://github.com/hyperi-io/scalo-rs/issues/157)

## [2.12.3](https://github.com/hyperi-io/scalo-rs/compare/v2.12.2...v2.12.3) (2026-09-16)

### Bug Fixes

* **auth:** shared credential sources and request signers under one retry loop ([183700f](https://github.com/hyperi-io/scalo-rs/commit/183700f59d5ef7a1823b96099d5f503dd894daab)), closes [#88](https://github.com/hyperi-io/scalo-rs/issues/88)
* **concurrency:** count periodic ticks on a paused clock, not real time ([3e79150](https://github.com/hyperi-io/scalo-rs/commit/3e7915023308332f628c4d96e47a687296dfa83b)), closes [#113](https://github.com/hyperi-io/scalo-rs/issues/113)
* **config:** accept the nested env spelling charts actually emit ([cb7d888](https://github.com/hyperi-io/scalo-rs/commit/cb7d8889aacfba25b9f48585e1169aae4b9bbfe8))
* **config:** let a file passed to --config reach the cascade ([6ce361a](https://github.com/hyperi-io/scalo-rs/commit/6ce361a6c2212b23ee85ffd38f5c316b15f760a6))
* **config:** say so when the cascade was never initialised ([a04441e](https://github.com/hyperi-io/scalo-rs/commit/a04441e6cc9296151b4a6979f4c8a4abcd480aef)), closes [#50](https://github.com/hyperi-io/scalo-rs/issues/50) [#49](https://github.com/hyperi-io/scalo-rs/issues/49)
* **deployment:** give KEDA the Kafka auth parameters it recognises ([4b893b9](https://github.com/hyperi-io/scalo-rs/commit/4b893b991c375d49b95a305185723256b2ca477f))
* **deps:** hold aws-smithy-types below 1.7 so a fresh resolve builds ([8949aee](https://github.com/hyperi-io/scalo-rs/commit/8949aee3b81a3bc1b2b5fdc3419045312ab35570))
* **secrets:** resolve file:, bao: and aws: specs and read the first vault segment as the mount ([a1fd909](https://github.com/hyperi-io/scalo-rs/commit/a1fd9097e76590810d55670683ab54698734bf59)), closes [#82](https://github.com/hyperi-io/scalo-rs/issues/82)

## [2.12.2](https://github.com/hyperi-io/scalo-rs/compare/v2.12.1...v2.12.2) (2026-09-12)

### Bug Fixes

* **memory:** read what the kernel charges, not the reservation counter ([f5164a5](https://github.com/hyperi-io/scalo-rs/commit/f5164a506514c6be7423cbabe00325d69c8eba12))

## [2.12.1](https://github.com/hyperi-io/scalo-rs/compare/v2.12.0...v2.12.1) (2026-09-09)

### Bug Fixes

* a routed batch is grouped by destination and sent once per sink ([7997f80](https://github.com/hyperi-io/scalo-rs/commit/7997f80c7c7169521eacb59d72ef929b87aff35f))

## [2.12.0](https://github.com/hyperi-io/scalo-rs/compare/v2.11.1...v2.12.0) (2026-09-09)

### Features

* named destinations with fan-out, and an idle gate every app can adopt ([66f1478](https://github.com/hyperi-io/scalo-rs/commit/66f1478fa28ef547515275f348f330f6eb88c13b))

## [2.11.1](https://github.com/hyperi-io/scalo-rs/compare/v2.11.0...v2.11.1) (2026-09-01)

### Bug Fixes

* **geoip-download:** derive PartialEq, and stop the distro env tests racing ([2c66ad5](https://github.com/hyperi-io/scalo-rs/commit/2c66ad5014ce3452f7199cfc973a8ed122ac44bc))
* **metrics:** honour a readiness callback set after the server started ([010f9d2](https://github.com/hyperi-io/scalo-rs/commit/010f9d24a16893f4f5278f56e7441f8beac6c8ad))

## [2.11.0](https://github.com/hyperi-io/scalo-rs/compare/v2.10.15...v2.11.0) (2026-08-31)

### Features

* **geoip-download:** MMDB provisioning shared instead of buried in dfe-loader ([080ae5f](https://github.com/hyperi-io/scalo-rs/commit/080ae5f5d5e159814a22f7e5a42ebbb6231fdece))

### Bug Fixes

* name the send() parameter what it is -- a destination, not a key ([07444ad](https://github.com/hyperi-io/scalo-rs/commit/07444ad3d2ad03f96af7fc26c1cc3026249a117a))

## [2.10.15](https://github.com/hyperi-io/scalo-rs/compare/v2.10.14...v2.10.15) (2026-08-27)

### Bug Fixes

* version check on by default with app-supplied endpoint defaults ([92fdd61](https://github.com/hyperi-io/scalo-rs/commit/92fdd610f399e4cad23d59d6b1ac8dd69e1a7544))

## [2.10.14](https://github.com/hyperi-io/scalo-rs/compare/v2.10.13...v2.10.14) (2026-08-27)

### Bug Fixes

* platform-derived version-check instance id, cascade-gated, shared contract with scalo-py ([6288191](https://github.com/hyperi-io/scalo-rs/commit/6288191292067787401ae6519b5b1017d44c313d))

## [2.10.13](https://github.com/hyperi-io/scalo-rs/compare/v2.10.12...v2.10.13) (2026-08-23)

### Bug Fixes

* **cli:** metrics-addr falls through to config, log format derives from otel ([#38](https://github.com/hyperi-io/scalo-rs/issues/38)) ([b47b191](https://github.com/hyperi-io/scalo-rs/commit/b47b191d935029a06461b791be416fcce03316af)), closes [#36](https://github.com/hyperi-io/scalo-rs/issues/36) [#37](https://github.com/hyperi-io/scalo-rs/issues/37)
* **logger:** quiet rdkafka INFO spam by default, RUST_LOG still overrides ([#35](https://github.com/hyperi-io/scalo-rs/issues/35)) ([f6dcb4d](https://github.com/hyperi-io/scalo-rs/commit/f6dcb4d90002592f4c2f885a207c4c64d862856d))

## [2.10.12](https://github.com/hyperi-io/scalo-rs/compare/v2.10.11...v2.10.12) (2026-08-18)

## [2.10.11](https://github.com/hyperi-io/scalo-rs/compare/v2.10.10...v2.10.11) (2026-08-18)

## [2.10.10](https://github.com/hyperi-io/scalo-rs/compare/v2.10.9...v2.10.10) (2026-08-18)

## [2.10.9](https://github.com/hyperi-io/scalo-rs/compare/v2.10.8...v2.10.9) (2026-08-17)

## [2.10.8](https://github.com/hyperi-io/scalo-rs/compare/v2.10.7...v2.10.8) (2026-08-03)

# Changelog

All notable changes to scalo are recorded here, following
[Semantic Versioning](https://semver.org/). History prior to the
open-source release is intentionally not included.

## 2.9.2 (2026-06-27)

- Kafka images source librdkafka1 from the Confluent clients repo on ALL
  bases (debian trixie via the bookworm suite, since Confluent has no trixie
  suite), so the image ships the LATEST librdkafka rather than the distro's
  older package. The binary still dynamic-links, so a manual host run uses
  whatever librdkafka is on that host.

## 2.9.1 (2026-06-26)

- Credential specs (`vault:path:key`, `env:VAR`, literal) now resolve
  through `scalo::secrets::{resolve, resolve_optional}`, folded in from
  the former `credential` module so every service shares one syntax.
- Generated Dockerfile licence/copyright labels come from the deployment
  contract's OCI labels, not a hardcoded value.
- Bumped git2 to 0.21 (clears RUSTSEC-2026-0183 / -0184) and dropped the
  libssh2-sys / openssl-sys chain it pulled in - fewer native deps.

## 2.9.0 (2026-06-24)

Initial open-source release. scalo is the Apache-2.0 continuation of a
Rust runtime for self-regulating data-plane services, originally developed
by HyperI. The codebase has been de-branded, relicensed under Apache-2.0,
and reseeded with clean history; the version line continues from the
predecessor's 2.8.x series.
