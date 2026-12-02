## [0.7.3](https://github.com/mkutlak/xk6-output-clickhouse/compare/v0.7.2...v0.7.3) (2026-12-02)

### Bug Fixes

* keep password fragments out of DSN option errors ([ce70a65](https://github.com/mkutlak/xk6-output-clickhouse/commit/ce70a65266e6f2796cbdc92cb7d7c2b94bc77280))
* say in the malformed DSN error which '@' must be encoded ([8ce0ba4](https://github.com/mkutlak/xk6-output-clickhouse/commit/8ce0ba4042e1e7395656ff0f069596e4c4648d30))

## [0.7.2](https://github.com/mkutlak/xk6-output-clickhouse/compare/v0.7.1...v0.7.2) (2026-12-02)

### Bug Fixes

* bound each insert attempt to 30 seconds ([1f38fee](https://github.com/mkutlak/xk6-output-clickhouse/commit/1f38fee9fe10ed00109dc1cd075771f3d569c2a9))
* bound start-up to 30 seconds ([2643b63](https://github.com/mkutlak/xk6-output-clickhouse/commit/2643b63a5e63a1c6d16779a8bf208376e37a948d))
* do not drop a row when the attempt ran out of time ([fde826b](https://github.com/mkutlak/xk6-output-clickhouse/commit/fde826b7fcebd8825e9176f435febe4d5a50d0d3))
* drop only the row the driver rejects ([e6de5fe](https://github.com/mkutlak/xk6-output-clickhouse/commit/e6de5febb39657a4e65597102e2a6214d1c325ad))
* keep a batch the server rejects for too many parts ([52cb2a6](https://github.com/mkutlak/xk6-output-clickhouse/commit/52cb2a6ecbe26800fb5dd84b9e7bb1cf52e65327))
* partition the simple schema by month ([7671775](https://github.com/mkutlak/xk6-output-clickhouse/commit/767177566b4c8bb9f8abe38a1b7c77cfd0baa837))
* reject an address without a port at startup ([f4eb5bd](https://github.com/mkutlak/xk6-output-clickhouse/commit/f4eb5bdccf04445b318c2858884b6c06cd4e25a9))
* replay only the parts-limit rejection, not the partitions limit ([54d1c76](https://github.com/mkutlak/xk6-output-clickhouse/commit/54d1c76f3e23a52e04eb3aeb30f3fba85c1ea929))
* report a batch as processed only after its commit succeeds ([4fcd957](https://github.com/mkutlak/xk6-output-clickhouse/commit/4fcd9577fc56c84935cbdcd66fb6c3c5a8f03ff1))
* warn about the plaintext port only when it is the port ([92f8226](https://github.com/mkutlak/xk6-output-clickhouse/commit/92f82266402c9f1c5a3e80d17f92225c26b84c42))

### Documentation

* fix a broken anchor and document identifier rules and optional tooling ([d4d9518](https://github.com/mkutlak/xk6-output-clickhouse/commit/d4d95185a0fd4a9ad47392a5020f415ccb53dafd))
* note which error 252 rejection is replayed ([867fddd](https://github.com/mkutlak/xk6-output-clickhouse/commit/867fddd791cd1556674195fc2a86c4f38d99f8a1))

## [0.7.1](https://github.com/mkutlak/xk6-output-clickhouse/compare/v0.7.0...v0.7.1) (2026-12-02)

### Bug Fixes

* **deps:** bump go.k6.io/k6/v2 from 2.3.0 to 2.4.0 ([#57](https://github.com/mkutlak/xk6-output-clickhouse/issues/57)) ([e59dce1](https://github.com/mkutlak/xk6-output-clickhouse/commit/e59dce1cff7be0493de90c4ce9a7d07739e07532))

### Documentation

* add security policy ([a9fc7e6](https://github.com/mkutlak/xk6-output-clickhouse/commit/a9fc7e6d989a01fd924161a18a8ace00d813b8eb))
* **claude:** drop unverified Dependabot claim from toolchain gotcha ([d4f8485](https://github.com/mkutlak/xk6-output-clickhouse/commit/d4f8485c7e07506ce9e333cbe9abcc14bc4a9870))

## [0.7.0](https://github.com/mkutlak/xk6-output-clickhouse/compare/v0.6.2...v0.7.0) (2026-09-25)

### ⚠ BREAKING CHANGES

* the --out argument only accepts the clickhouse:// scheme
(or no scheme); other schemes such as http:// are rejected.
* unknown --out query parameters and JSON config keys are
now errors instead of being ignored.
* ErrorMetrics and Output.GetErrorMetrics are removed; the
counters are reported in the log line emitted when the output stops.
* bufferMaxSamples counts individual samples, not sample
containers; its default rises from 10000 to 100000. SampleBuffer,
NewSampleBuffer and DropPolicy are removed.
* SchemaCreator, SampleConverter and SchemaImplementation
are replaced by Schema; RegisterSchema takes (name, schema).
GetSchema and AvailableSchemas are no longer exported.
* SampleConverter no longer has a Release method.

### Features

* accept a full ClickHouse DSN in the --out argument ([7ad5b07](https://github.com/mkutlak/xk6-output-clickhouse/commit/7ad5b07bd49e55c327a78ec1b042b2b7abab904d))
* parse every config source through one option table ([3df186e](https://github.com/mkutlak/xk6-output-clickhouse/commit/3df186ec504eea16ab051b998dd7c7ba866c520a))
* replace schema interfaces with a single Schema ([855ca5f](https://github.com/mkutlak/xk6-output-clickhouse/commit/855ca5f3984b753dc355a3a05aed278db672813b))

### Bug Fixes

* keep DSN passwords out of errors and restore case-insensitive JSON keys ([0e8afd8](https://github.com/mkutlak/xk6-output-clickhouse/commit/0e8afd824dd17deca3f292b9102a02b93749d072))
* retry flushes that hit a stale pooled connection ([2f8c6c9](https://github.com/mkutlak/xk6-output-clickhouse/commit/2f8c6c99a16c23f6e2569bb8b2259ff0115ef282))

### Code Refactoring

* convert samples once and keep one retry path ([44fc4cc](https://github.com/mkutlak/xk6-output-clickhouse/commit/44fc4cc8acdc0efcf363e3fd810fca7ac7b80c5a))
* drop flush locks, WaitGroup and shutdown context ([c068537](https://github.com/mkutlak/xk6-output-clickhouse/commit/c0685373966aa0a9af920c0566a3117ea6b25617))
* drop sync.Pool reuse and SampleConverter.Release ([0055eac](https://github.com/mkutlak/xk6-output-clickhouse/commit/0055eac6bf4f624716024dab34fe6fc9b9e807fd))
* export only New, Schema and RegisterSchema ([4fba4a4](https://github.com/mkutlak/xk6-output-clickhouse/commit/4fba4a4628fbaed23869344ef2eb58316ed89c9b))
* replace the failover ring buffer with a bounded slice ([403a2e7](https://github.com/mkutlak/xk6-output-clickhouse/commit/403a2e7d09ef29bd34744fb04ca1490ec9c33644))
* resolve schema, table and TLS once when the output is created ([e466674](https://github.com/mkutlak/xk6-output-clickhouse/commit/e466674035d818c1eca9a618d699fbd193a4ab41))

### Documentation

* **claude:** correct delivery, test and tooling facts; add gotchas ([d308cf1](https://github.com/mkutlak/xk6-output-clickhouse/commit/d308cf15d35f20dd8bc82c817f7b1b05ad676236))
* **claude:** describe the current architecture; drop the duplicated rules file ([5b584af](https://github.com/mkutlak/xk6-output-clickhouse/commit/5b584affda10a55dcc55112b4a71ef1fc7e3f1f6))
* **claude:** list driver.ErrBadConn as retryable; note main.yaml reads .xk6-version ([38d2169](https://github.com/mkutlak/xk6-output-clickhouse/commit/38d21694e83d838ffcfc8d262e9cf927838e8b6a))
* **configuration:** one options table, DSN syntax and startup errors ([493ac1d](https://github.com/mkutlak/xk6-output-clickhouse/commit/493ac1df39d1018a55979bae47486ca3abb34d21))
* describe delivery as at-most-once, not at-least-once ([c4721dc](https://github.com/mkutlak/xk6-output-clickhouse/commit/c4721dcca4983bb65403ee27590aed3c6648d5c7))
* **examples:** target quickpizza.grafana.com and trim TLS example header ([c086650](https://github.com/mkutlak/xk6-output-clickhouse/commit/c08665007b4322e1453c3b4546030c6b78f1c06f))
* merge docs/development.md into CONTRIBUTING.md ([e6241b4](https://github.com/mkutlak/xk6-output-clickhouse/commit/e6241b4c3361e4b0e975ad5f128a69951d329399))
* **README:** add prebuilt image, configuration, resilience and troubleshooting sections ([33d57b6](https://github.com/mkutlak/xk6-output-clickhouse/commit/33d57b6f7738411b15d9d6339107996628be9f0d))
* **schemas:** document the Schema API and a 0.6 migration path ([ceaf5a1](https://github.com/mkutlak/xk6-output-clickhouse/commit/ceaf5a1906860cbebd5f238b304abf6a1fc6ea00))
* three-step quick start with a DSN and a query to see the data ([b8d190b](https://github.com/mkutlak/xk6-output-clickhouse/commit/b8d190bab010656188699f184a7f213e2aa33b5c))

## [0.6.2](https://github.com/mkutlak/xk6-output-clickhouse/compare/v0.6.1...v0.6.2) (2026-07-03)

## [0.6.1](https://github.com/mkutlak/xk6-output-clickhouse/compare/v0.6.0...v0.6.1) (2026-06-10)

### Bug Fixes

* repair local stack, harden config/shutdown, document semantics ([8a2ab54](https://github.com/mkutlak/xk6-output-clickhouse/commit/8a2ab543611e7f7ae1746ed4a13040f758610c36))

## [0.6.0](https://github.com/mkutlak/xk6-output-clickhouse/compare/v0.5.9...v0.6.0) (2026-05-17)

> **⚠️ BREAKING CHANGE:** This release migrates to k6 **v2.x** (`go.k6.io/k6/v2`).
> The extension now requires k6 v2.x; building with k6 v1.x is no longer supported.
> No configuration, schema, env-var, or output-name changes are required — only the
> k6 module path changed. See the Compatibility section in the README.
> _(Note: per SemVer this warranted a major bump; it shipped as a minor under the
> pre-1.0 policy. Pin a released tag rather than `@latest`.)_

### Features

* migrate to k6 v2.0.0 ([9f85e13](https://github.com/mkutlak/xk6-output-clickhouse/commit/9f85e13f095adcfbef769b9a1e9aaaa97f728b68))

### Documentation

* restructure CLAUDE.md and fix doc/config inconsistencies ([91abf2c](https://github.com/mkutlak/xk6-output-clickhouse/commit/91abf2cc824d5a0cb4d8814b105d8752db3ae498))

## [0.5.9](https://github.com/mkutlak/xk6-output-clickhouse/compare/v0.5.8...v0.5.9) (2026-05-17)

### Bug Fixes

* honor bare host:port in the output config argument ([7d3968a](https://github.com/mkutlak/xk6-output-clickhouse/commit/7d3968af82b83dba495ef20fcf70600604a50cd0))

## [0.5.8](https://github.com/mkutlak/xk6-output-clickhouse/compare/v0.5.7...v0.5.8) (2026-03-25)

### Code Refactoring

* improve CI/CD, stabilize tests, and optimize schema handling ([5859677](https://github.com/mkutlak/xk6-output-clickhouse/commit/5859677bcd4c39e6f68bc0fc5123f99f108beef4))

## [0.5.7](https://github.com/mkutlak/xk6-output-clickhouse/compare/v0.5.6...v0.5.7) (2026-02-24)

### Bug Fixes

* **ci:** correct test validator query and k6 results dir permissions ([cd27bac](https://github.com/mkutlak/xk6-output-clickhouse/commit/cd27bac23a2334e7f9d750a853cfcc53e4de7c9f))

## [0.5.6](https://github.com/mkutlak/xk6-output-clickhouse/compare/v0.5.5...v0.5.6) (2026-02-24)

### Bug Fixes

* **clickhouse:** guard integer conversion and update lint rules ([25ac7ce](https://github.com/mkutlak/xk6-output-clickhouse/commit/25ac7ce4fad17c63e5ead89e357159a60b91c901))

## [0.5.5](https://github.com/mkutlak/xk6-output-clickhouse/compare/v0.5.4...v0.5.5) (2026-02-20)

### Bug Fixes

* **clickhouse:** fix check_name tag ([8eafc1c](https://github.com/mkutlak/xk6-output-clickhouse/commit/8eafc1cdf0d014c30f17419347c6992d10bdf93c))

## [0.5.4](https://github.com/mkutlak/xk6-output-clickhouse/compare/v0.5.3...v0.5.4) (2026-02-19)

### Bug Fixes

* **clickhouse:** fix ui_feature tag ([7138a25](https://github.com/mkutlak/xk6-output-clickhouse/commit/7138a25d1ff0f34a3724337c9c81e1f9fa6b8188))

## [0.5.3](https://github.com/mkutlak/xk6-output-clickhouse/compare/v0.5.2...v0.5.3) (2026-02-12)

### Code Refactoring

* simplify schema interface and improve tag isolation ([87de26e](https://github.com/mkutlak/xk6-output-clickhouse/commit/87de26e4096e405dcbf5c64aff3e615469d9348a))

### Documentation

* Move noise from README to docs/ ([4278d00](https://github.com/mkutlak/xk6-output-clickhouse/commit/4278d002ab7d68cd72d2886e0fb8b5d8135513e2))
* Update contributing guide ([025e3b8](https://github.com/mkutlak/xk6-output-clickhouse/commit/025e3b8216e60d1c5d66ff84da49cbeec55400f8))

## [0.5.2](https://github.com/mkutlak/xk6-output-clickhouse/compare/v0.5.1...v0.5.2) (2026-02-06)

### Bug Fixes

* **clickhouse:** improve configuration, error handling, and reliability ([5f2f4ff](https://github.com/mkutlak/xk6-output-clickhouse/commit/5f2f4ff7f31b5855f4b268cb55b164ea5fcd4d43))

## [0.5.1](https://github.com/mkutlak/xk6-output-clickhouse/compare/v0.5.0...v0.5.1) (2026-02-06)

### Bug Fixes

* **clickhouse:** robust shutdown and safe resource release ([fe4d9ec](https://github.com/mkutlak/xk6-output-clickhouse/commit/fe4d9ec9ba8c7dd708fe6e5677eca7193e380658))

## [0.4.0](https://github.com/mkutlak/xk6-output-clickhouse/compare/v0.3.0...v0.4.0) (2025-12-23)

### Features

* enhance documentation and improve config validation ([1beed9a](https://github.com/mkutlak/xk6-output-clickhouse/commit/1beed9a7708aa07f25972188fb3691beb241f1fa))

## [0.3.0](https://github.com/mkutlak/xk6-output-clickhouse/compare/v0.2.0...v0.3.0) (2025-12-23)

### Features

* Add connection resilience with retry and buffering ([83e949b](https://github.com/mkutlak/xk6-output-clickhouse/commit/83e949b056ff6ad96df3eaf3724fc54cadf0ef2d))
* Add error metrics and atomic counters to output ([6538b5e](https://github.com/mkutlak/xk6-output-clickhouse/commit/6538b5e2fa39f42a9179829f644772d71c0004e8))

## [0.2.0](https://github.com/mkutlak/xk6-output-clickhouse/compare/v0.1.0...v0.2.0) (2025-12-11)

### Features

* Go module updates and modernization ([066f523](https://github.com/mkutlak/xk6-output-clickhouse/commit/066f523534f881dfbe18b0da0fbda7d567c25755))
* Update xk6 version and refactor release workflow ([3736c2e](https://github.com/mkutlak/xk6-output-clickhouse/commit/3736c2e3b2fe969e44ed931fce931414ec0cd828))

### Code Refactoring

* **clickhouse:** Restructure schema, conversions, and tests ([2d7c6ec](https://github.com/mkutlak/xk6-output-clickhouse/commit/2d7c6ecffe26674a7aed19dad93362916fee3782))

### Documentation

* add CONTRIBUTING.md guide ([9819714](https://github.com/mkutlak/xk6-output-clickhouse/commit/9819714e280b3efe06a40ddc97653a79f74c0625))

## [0.1.0](https://github.com/mkutlak/xk6-output-clickhouse/compare/v0.0.1...v0.1.0) (2025-12-10)

### Features

* Introduce pluggable schema system and rename extension ([798dadd](https://github.com/mkutlak/xk6-output-clickhouse/commit/798dadddbadb03ea7310481586a44b99fdfdfb79))

### Bug Fixes

* gosec SQL string formatting justification ([f06b51e](https://github.com/mkutlak/xk6-output-clickhouse/commit/f06b51eb73f0a2276f22b1a90dddd72dc9d85a5a))

## 1.0.0 (2025-12-06)

### Features

* Add integration tests with Testcontainers for ClickHouse output ([6e41b98](https://github.com/mkutlak/xk6-output-clickhouse/commit/6e41b98e6b57ca50963a98afdd8fc7a14b1ee41d))
* **clickhouse:** Add comprehensive TLS/SSL support with mTLS ([8f31bd3](https://github.com/mkutlak/xk6-output-clickhouse/commit/8f31bd3f7efe44ed948f75eefed185ccffb94d09))
* **clickhouse:** Add flexible schema handling and conversion ([5a257ec](https://github.com/mkutlak/xk6-output-clickhouse/commit/5a257ecb5bf9d56b05c6751ec1b9ee021aa60ff9))
* **clickhouse:** Enhance schema handling and concurrency ([6d81cc1](https://github.com/mkutlak/xk6-output-clickhouse/commit/6d81cc127dabbebe3a24523587944104e92d107d))
* **clickhouse:** Improve schema conversion and error handling ([46109b1](https://github.com/mkutlak/xk6-output-clickhouse/commit/46109b16b371dc061483be6d0f345e7548174326))
* **clickhouse:** Use context for graceful shutdown in flush operations ([6d4c536](https://github.com/mkutlak/xk6-output-clickhouse/commit/6d4c536fd747db42d9800dd4b49f9837581c3937))
* **docker:** Enable ClickHouse and Grafana services in docker-compose ([cb8b558](https://github.com/mkutlak/xk6-output-clickhouse/commit/cb8b5589a0e1e5194ccd503b323a86a4da1f18ff))
* setup CI/CD workflows and improve development tooling ([cff8ea1](https://github.com/mkutlak/xk6-output-clickhouse/commit/cff8ea165394da4999c2a8aa3496844ad4523d53))

### Bug Fixes

* **clickhouse:** Escape database and table identifiers in schema creation ([51d8a9a](https://github.com/mkutlak/xk6-output-clickhouse/commit/51d8a9ada06f9a0dbc7b90db27398b723d22bca4))
* **clickhouse:** Implement robust concurrency safety for flush mechanism ([7f6773b](https://github.com/mkutlak/xk6-output-clickhouse/commit/7f6773b33d1bc5a7e272f492891d99dc62fb3e29))

### Performance Improvements

* **clickhouse:** Add context cancellation and memory pooling ([dfebb45](https://github.com/mkutlak/xk6-output-clickhouse/commit/dfebb45f1abd55dc761399072d4073c244bf12b0))

### Code Refactoring

* **clickhouse:** Rename metric_name to metric and metric_value to value ([6a820fb](https://github.com/mkutlak/xk6-output-clickhouse/commit/6a820fbc22f0b98e88632469aeeb68d06a506c24))

### Documentation

* Document configuration defaults in config.go and README.md ([f176d64](https://github.com/mkutlak/xk6-output-clickhouse/commit/f176d64d93c07c8b792e054146c0398ce2386b09))
