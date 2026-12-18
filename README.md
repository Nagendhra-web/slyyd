# slyyd

The DART's server: one Rust binary per user microVM, **≤ 1000 kB**. It is the
only public entry point a device reaches, and it drives upstream `pi` as the
agent loop.

Architecture, decisions and the functional spec live in the hub,
[mySlyy/.github](https://github.com/mySlyy/.github). Git is canonical there
(hub ADR 0001); this README does not restate it.

| | |
| --- | --- |
| Functional spec | [`docs/slyyd/spec.md`](https://github.com/mySlyy/.github/blob/main/docs/slyyd/spec.md) — requirement IDs (E, D, C, M, P, A, W, T, U, Q, K, R), size budget, build order |
| What the DART runs | [ADR 0012](https://github.com/mySlyy/.github/blob/main/docs/adr/0012_dart_is_slyyd_and_upstream_pi.md) — `slyyd` + upstream `pi`, unmodified |
| Size budget | [ADR 0013](https://github.com/mySlyy/.github/blob/main/docs/adr/0013_slyyd_size_budget.md) — no async runtime, OS TLS, codecs shared with `haven-core` |
| Why this repo exists | [ADR 0004](https://github.com/mySlyy/.github/blob/main/docs/adr/0004_slyyd_own_repo.md) — extracted from slyy-desktop `crates/host-core` |
| Lineage and licence | [ADR 0010](https://github.com/mySlyy/.github/blob/main/docs/adr/0010_lineage_and_licences.md) |
| Repo brief | [`docs/handoffs/slyyd.md`](https://github.com/mySlyy/.github/blob/main/docs/handoffs/slyyd.md) |

## State: the perimeter works, TLS does not

Seeded on 2026-12-06 from slyy-desktop `crates/host-core` with `git
filter-repo`, so blame survives: 807 commits, back to the first commit that
touched the gateway.

`crates/slyyd` is the built crate. It is the perimeter, rewritten off the async
runtime per [ADR 0013](https://github.com/mySlyy/.github/blob/main/docs/adr/0013_slyyd_size_budget.md)
§7 — the pure modules came across unchanged because their tests *are* the
perimeter's specification, and only the I/O was rewritten for threads:

| Module | Origin |
| --- | --- |
| `handshake.rs`, `config.rs`, `throttle.rs` | host-core gateway mode, unchanged but for the binary name and one test |
| `crypto.rs`, `ws.rs` | new: SHA-1, base64 and the slice of RFC 6455 a text-only relay needs, replacing tungstenite |
| `relay.rs`, `main.rs` | rewritten: threads and blocking sockets instead of tokio and `select!` |
| `jsonl.rs`, `pi_rpc.rs` | new: the transport the `pi` supervisor will use (spec P3), with a contract test against real pi (spec P5); the binary does not use them yet |

**Measured, not estimated:** 384,704 B — 37% of the 1000 kB gate. ADR 0013
projected 2.5–4 MB had the async stack been kept, which is why it was not.

Install it with [`docs/install.md`](docs/install.md); `curl | sh` is the
bootstrap path, not how a production DART gets its server.

### What is missing

1. **Server-side TLS** (spec E1). `--tls-cert`/`--tls-key` are parsed and then
   refused, so only a loopback `--listen` works. The DART's edge router passes
   TLS through, so this is required before a real device connects.
2. **The RACP server**, ported from the TypeScript reference in slyy-desktop
   `packages/racp`, whose tests are the conformance list (ADR 0012).
3. **Devices and pairing**, the model gateway, the `pi` supervisor — the rest of
   `docs/slyyd/spec.md`'s build order.

`crates/host-core` is still in the tree, excluded from the workspace: it is the
seed the port reads from, and it pulls every crate `deny.toml` bans. Taking a
module across means rewriting it to the budget, not re-exporting it.

## Contracts

`contracts/racp.v1.schema.json` is vendored from the hub and
`contracts/hub_ref` pins the hub commit it came from. CI re-hashes the vendored
copy against that pin. Generated types are produced by the hub's
`gen_contracts.py`; never hand-edit them, and never edit the vendored schema —
change it in the hub first (hub ADR 0002).

## Build

```sh
cargo build --release          # target/release/slyyd
scripts/size-check.sh target/release/slyyd    # the 1000 kB gate
cargo test --workspace

# pi RPC contract test (spec P5). Without SLYYD_PI_BIN it skips itself.
# Point it at a pi on PATH, or at a local install's dist/bundle/cli.js.
SLYYD_PI_BIN=pi cargo test -p slyyd --test pi_contract
```

Licensed under the [GNU LGPL-3.0-or-later](LICENSE), inherited from PI-Desktop
through slyy-desktop (hub ADR 0010).
