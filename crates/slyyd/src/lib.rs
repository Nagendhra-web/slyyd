//! slyyd, the DART's server (hub ADR 0012).
//!
//! This 0.1.0 is the perimeter only: it terminates the device connection,
//! applies the upgrade checks, throttles credential failures and relays frames
//! to the agent side on loopback. It stores nothing - no tokens, no SQLite, no
//! session state - exactly as the gateway mode it was seeded from.
//!
//! What is not here yet, in the order `docs/slyyd/spec.md` builds it:
//! server-side TLS (E1 needs libssl via dlopen), the RACP server itself
//! (ported from the TypeScript reference), devices and pairing, the model
//! gateway and the `pi` supervisor. `pi_rpc` is the supervisor's transport
//! (slyyd P3), with a contract test against a real pi in `tests/pi_contract.rs`
//! (slyyd P5); nothing in the binary uses it yet.

pub mod config;
pub mod crypto;
pub mod handshake;
pub mod jsonl;
pub mod pi_rpc;
pub mod relay;
pub mod throttle;
pub mod ws;

pub const VERSION: &str = env!("CARGO_PKG_VERSION");
