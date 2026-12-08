# PostgreSQL-Trino Gateway

A PostgreSQL wire-protocol shim in front of Trino. Power BI, Npgsql, JDBC,
and `psql` connect to the gateway as if it were a PostgreSQL server; the
gateway translates the queries and forwards them to Trino's REST API.

## Status

Pre-1.0. The protocol surface is what Power BI Report Server exercises in
DirectQuery mode against TPC-H. Other PG clients (Npgsql, pgjdbc, `psql`)
work for read queries; INSERT/UPDATE/CREATE TABLE work via simple-query
and via prepared statements. Multi-statement batches are split and run one
at a time. Both the text and binary wire formats are served, for the
scalar types — see "Wire format" below.

What is intentionally not implemented for now:

- SCRAM-SHA-256 (the gateway holds the cleartext password to forward as
  HTTP Basic auth to Trino, which doesn't compose with SCRAM).
- Binary wire format for composite types (arrays, and `map` / `row`
  mapped to `jsonb`). Scalars are supported; anything else asked for in
  binary is refused rather than mis-encoded. See "Wire format".
- Per-IP rate limiting (only a global concurrent-connection cap).
- Cancel of statements in a multi-statement batch other than the
  most-recently-submitted one.
- Multi-replica / high-availability deployment. The cancel registry
  and per-connection state are in-memory; running more than one
  replica behind a load balancer needs sticky-by-connection routing
  AND requires the PG `CancelRequest` to land on the same replica as
  the original connection. The Helm chart defaults to `replicaCount:
  1` and the Service is the single coordination point.

## Build

```bash
./scripts/build.sh                   # release, dynamically linked
./scripts/build-static.sh            # static, via musl (needs musl-tools)
```

`rust-toolchain.toml` pins Rust 1.93; `rustup` will install it on first
build.

## Run

The gateway needs a Trino host. The simplest invocation, against a
loopback Trino on plain HTTP:

```bash
./target/release/postgresql-trino-gateway \
    --listen-addr 127.0.0.1:15432 \
    --trino-host localhost \
    --trino-port 8080 \
    --trino-catalog tpch \
    --trino-schema sf1
```

Connect with `psql`:

```bash
psql -h 127.0.0.1 -p 15432 -U trino -d tpch
```

`scripts/start.sh` reads `TRINO_HOST`, `TRINO_PORT`, `TRINO_CATALOG`,
`TRINO_SCHEMA`, `LISTEN_ADDR`, and `RUST_LOG` from the environment and
runs the binary. `scripts/connect.sh` is a thin wrapper around `psql`.

## Authentication and transport security

The gateway has two security planes:

- **Listener side (gateway accepts PG connections).** With `--auth=false`
  (the default) any client connection runs queries as the configured
  `--trino-user`. With `--auth=true` the gateway issues a CleartextPassword
  challenge and forwards the credentials to Trino as HTTP Basic auth.
  SCRAM-SHA-256 is not implemented; see [Status](#status).
- **Trino side (gateway connects to Trino).** Plain HTTP or HTTPS, with
  optional certificate-verification skip for self-signed setups.

The startup-time policy refuses configurations where credentials would
cross the network in cleartext:

| Listener | `--auth` | TLS configured | Bind | Outcome |
|---|---|---|---|---|
| any | off | n/a | loopback | OK (silent) |
| any | off | n/a | non-loopback | refused unless `--allow-insecure-listener` |
| any | on | yes | any | OK; plaintext clients refused at handshake |
| any | on | no | loopback | OK with a startup warning |
| any | on | no | non-loopback | refused |

For `--auth=true` over Trino HTTP (no `--trino-ssl`), the operator must
also pass `--trino-allow-plaintext-auth` to acknowledge that the password
will be forwarded over plain HTTP. Without it, startup fails.

## Configuration

| Flag | Default | Description |
|------|---------|-------------|
| `--listen-addr` | `127.0.0.1:5432` | PG listener address |
| `--trino-host` | `localhost` | Trino server hostname |
| `--trino-port` | `8080` | Trino server port |
| `--trino-catalog` | `memory` | Default Trino catalog |
| `--trino-schema` | `default` | Default Trino schema |
| `--trino-user` | `trino` | Trino user when `--auth=false` |
| `--trino-ssl` | off | Use HTTPS for Trino requests |
| `--trino-tls-no-verify` | off | Skip Trino TLS cert verification |
| `--trino-allow-plaintext-auth` | off | Forward credentials over HTTP to Trino |
| `--auth` | off | Require password from PG clients |
| `--allow-insecure-listener` | off | Permit `--auth=false` on a non-loopback bind |
| `--max-connections` | `256` | Concurrent connection cap |
| `--catalog-from-database` | off | Use the client's database name (e.g. Power BI's "Database" field) as the Trino catalog for that connection; falls back to `--trino-catalog` |
| `--tls-cert` | none | PEM cert chain for the PG listener (requires `--tls-key`) |
| `--tls-key` | none | PEM private key for the PG listener (requires `--tls-cert`) |

The `GATEWAY_SHUTDOWN_DRAIN_TIMEOUT_SECS` environment variable overrides
the default 25-second connection drain on SIGTERM/SIGINT.

`RUST_LOG=postgresql_trino_gateway=debug` logs every query and rewrite;
`...=trace` adds the protocol-level decisions (intercept hits, response
shapes). Row contents are never logged.

## Logging and information disclosure

The gateway distinguishes two output paths:

- **What the client sees on error.** Trino error messages are sanitised
  before being returned over the PG protocol: Java stack traces are
  dropped, exception class FQNs (`io.trino.spi.TrinoException: ...`)
  are stripped, hostnames inside `http://` / `https://` URLs are
  replaced with `<trino>`, and the result is capped at 512 bytes. This
  is to avoid leaking Trino-internal topology to PG clients that may
  be on a less-trusted network.
- **What goes into the gateway's own log stream.** Errors are logged
  with the *original* (unsanitised) Trino message at `warn`/`error`
  level so operators can debug. At `debug` and `trace` levels, the
  gateway also logs every incoming SQL statement, every rewrite
  decision, and the SQL it forwarded to Trino.

What this means in practice: **the gateway log stream can contain
sensitive information**. Trino error messages embed literal values from
the failing query (`Cannot cast '2024-foo' as DATE`). Trace-level logs
contain the query text itself, which may include identifiers or
literals. Treat the gateway's stdout/stderr with the same operational
sensitivity as Trino's own server log: restrict access, avoid
forwarding it to general-purpose log aggregators without scrubbing,
and review your log retention policy if your queries reference PII.

The gateway never logs row contents (returned data values), only query
text and Trino-side error messages. This is a deliberate boundary
documented in `AGENTS.md`.

## What the gateway does to your SQL

Most queries pass through unchanged. The rewriter handles the cases that
break Trino's strict-PostgreSQL parsing:

- `x::int4` becomes `CAST(x AS INTEGER)`.
- `ILIKE` becomes `lower(x) LIKE lower(pattern)`.
- A small set of functions are renamed: `string_agg` → `listagg`,
  `log` → `log10`, `trunc` → `truncate`.
- PostgreSQL type names map to Trino: `text` → `VARCHAR`, `int4` →
  `INTEGER`, and so on.
- `LIMIT n OFFSET m` is reordered into the order Trino's grammar
  requires: `OFFSET m FETCH FIRST n ROWS ONLY`. `LIMIT 0 OFFSET m`
  becomes a bare `LIMIT 0` — Trino rejects `FETCH FIRST 0 ROWS ONLY`,
  and the offset makes no difference to an empty result.

A handful of queries are intercepted and answered locally rather than
forwarded:

- `SET`, `SHOW`, `BEGIN`, `COMMIT`, `ROLLBACK`, `DISCARD`, `DEALLOCATE`.
  Trino has no client-managed transactions, so `BEGIN`/`COMMIT`/`ROLLBACK`
  are silently acknowledged as no-ops. Each statement runs in its own
  Trino-side transaction; you cannot group multiple statements atomically.
- `version()`, `current_database()`, `current_schema`,
  `pg_is_in_recovery()`, `current_setting('server_version[_num]')`.
- `pg_catalog` queries used by Npgsql/pgjdbc for type loading
  (`pg_type`, `pg_enum`, `pg_class`, `pg_attribute`, `pg_namespace`,
  `pg_range`).
- `INFORMATION_SCHEMA` tables Trino doesn't expose
  (`referential_constraints`, `table_constraints`, `key_column_usage`,
  ...) return zero rows with the right column shape.

## Wire format

The PostgreSQL frontend/backend protocol supports two wire encodings for
column values: **text** and **binary**. Both are negotiated per column
on each query: the client tells the server which format it wants for
each result column, and the server obliges. Text format renders every
value as its canonical PostgreSQL string representation (e.g. `42`,
`true`, `2026-04-30`); binary format uses a compact, type-specific byte
layout (e.g. a big-endian 4-byte integer for `int4`).

The gateway honours the format the client requests for each column
(`trino_stream.rs::build_pg_schema`), for the scalar types that
binary-requesting drivers actually bind:

- `bool`
- `int2`, `int4`, `int8`, `float4`, `float8`, `numeric`
- `date`, `time`, `timetz`, `timestamp`, `timestamptz`
- the string family (`varchar`, `text`, `bpchar`, `name`), whose text
  and binary layouts are identical

Any other type requested in binary is refused with SQLSTATE 0A000
(`feature_not_supported`), and a value that cannot be converted to its
target type's binary form fails with SQLSTATE 22P03
(`invalid_binary_representation`). Neither case falls back to text: the
client decodes strictly per the format code it bound, so text bytes
delivered for a binary column are read as a byte layout and silently
mis-parsed. Failing the query is the only honest option.

Composite types — arrays, and `map` / `row` mapped to `jsonb` — are the
notable gap. Power BI Report Server ships Npgsql 4.0.17, whose binary
decoder for these expects the exact byte layout PostgreSQL 9.x produces,
and Trino's REST API hands us values as JSON; reconstructing that layout
faithfully is a large amount of error-prone code for types the
DirectQuery path does not bind in binary anyway.

Catalog-emulation responses (`pg_catalog`, `INFORMATION_SCHEMA`) are
always encoded as text (`catalog/mod.rs`).

The per-type binary encoders live in `types.rs::encode_binary_cell`.

## Test

The repo has three kinds of tests, in increasing fidelity:

1. **Unit tests (`cargo test --lib`).** Inline in each module. No
   Trino, no network, no subprocess. Run by default in CI on every
   commit.
2. **Integration tests via `tokio-postgres`
   (`tests/integration_test.rs`).** Drive the gateway over the real
   PG wire protocol using the Rust `tokio-postgres` client. Each test
   spawns the gateway in-process on a random port and connects to
   it. Tests that need a real Trino automatically skip when
   `TRINO_HOST` is unset.
3. **Integration tests via real `psql`
   (`tests/psql_integration_test.rs`).** Drive the gateway by
   spawning the real `psql` command-line client (libpq) as a
   subprocess. Catches client-specific issues that an embedded driver
   wouldn't surface: startup negotiation, notice handling, the
   simple-query-with-CommandComplete flow. Slower per case
   (subprocess overhead) so kept to a focused subset, not a full
   mirror of (2). Skipped automatically if `psql` isn't on `PATH` or
   `TRINO_HOST` is unset.

```bash
# Unit tests only, no Trino required.
cargo test --lib

# All gates a PR must pass.
cargo clippy --all-targets -- -D warnings           # lint
cargo fmt --check                                   # format
reuse lint                                          # license metadata

# Read-only Trino integration (covers both client suites; tokio-postgres
# tests in (2) auto-skip without TRINO_HOST; psql tests in (3) auto-skip
# without TRINO_HOST and without `psql` on PATH).
TRINO_HOST=... TRINO_PORT=... TRINO_SSL=true TRINO_TLS_NO_VERIFY=true \
    TRINO_CATALOG=tpch TRINO_SCHEMA=sf1 \
    cargo test

# Run only the tokio-postgres suite.
cargo test --test integration_test

# Run only the psql suite (needs postgresql-client installed).
cargo test --test psql_integration_test

# DDL tests in the tokio-postgres suite need a writable catalog
# (e.g. 'memory'). Set TRINO_WRITE_CATALOG / TRINO_WRITE_SCHEMA in
# addition to the read-only env vars above.
TRINO_HOST=... TRINO_PORT=... TRINO_SSL=true TRINO_TLS_NO_VERIFY=true \
    TRINO_CATALOG=tpch TRINO_SCHEMA=sf1 \
    TRINO_WRITE_CATALOG=memory TRINO_WRITE_SCHEMA=default \
    cargo test --test integration_test
```

`pre-commit run --all-files` runs the full battery (fmt, clippy, tests,
cargo-deny, shellcheck, markdownlint) and is the gating check.
