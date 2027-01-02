<p align="center">
  <img src="docs/assets/dispatch-readme-banner-1280x420.png" alt="Dispatch — Private-first AI agent orchestration" width="100%" />
</p>

# Dispatch

Private-first AI agent orchestration and dispatch platform backed by Linear and GitHub.

## Domain Hierarchy

Dispatch organizes work across four canonical levels:

`Organization -> Product -> Project -> Ticket`

- **Organization** — Top-level tenant owning teams, persistent agents, and integrations.
- **Product** — Policy boundary defining allowed repositories, environments, actions, and default guardrails (`/api/v1/products`).
- **Project** — Scoped initiative under a product with narrowed policy scope, cumulative guardrails, and stop controls (`/api/v1/projects`).
- **Ticket** — Individual work item (and optional nested subtasks) flowing through the 6-stage workflow (`backlog`, `ready`, `in_progress`, `blocked`, `in_review`, `done`).

## Workspace Layout

- `crates/dispatch-kernels` — Zero-dependency, `#![no_std]`-compatible domain decision kernels and Kani formal-verification proof harnesses.
- `crates/dispatch-core` — Core domain models, canonical 6-stage workflow state machine, execution guardrails, and configuration.
- `crates/dispatch-server` — Rust Axum HTTP API server and orchestration coordinator.
- `crates/dispatch-mcp` — Standalone stdio MCP bridge binary for agent execution runtimes.
- `apps/web` — React + Vite + TypeScript web workspace.
- `apps/desktop` — Tauri v2 desktop shell wrapping `apps/web`.

## Prerequisites

- **Rust:** Stable toolchain supporting Edition 2024, with `rustfmt` and `clippy` components.
- **Node.js & pnpm:** Node.js 22+ and pnpm 10 (`corepack enable` or `npm install -g pnpm@10`).
- **Linux desktop (Tauri v2):** WebKitGTK 4.1 and GTK system libraries (`libwebkit2gtk-4.1-dev`, `build-essential`, `curl`, `wget`, `file`, `libxdo-dev`, `libssl-dev`, `libayatana-appindicator3-dev`, `librsvg2-dev`).

## Getting Started

Copy `.env.example` to `.env` for local development (defaults use the in-memory artifact store and keep OIDC unconfigured):

```bash
cp .env.example .env
```

### Running Locally

Start the Axum API server (listens on `127.0.0.1:8080` by default):

```bash
cargo run -p dispatch-server
```

In a second terminal, install frontend dependencies and launch the web or desktop app:

```bash
pnpm install
pnpm dev:web      # React + Vite dev server on http://localhost:5173 (proxies /api to :8080)
pnpm dev:desktop  # Tauri v2 desktop shell backed by the Vite dev server
```

### Checks & Tests

#### Rust Workspace

```bash
cargo fmt --all -- --check
cargo clippy --workspace --all-targets --locked -- -D warnings
cargo test --workspace --locked
```

#### Web & Desktop Apps

```bash
pnpm --filter @dispatch/web typecheck
pnpm --filter @dispatch/web build

cargo fmt --manifest-path apps/desktop/src-tauri/Cargo.toml -- --check
cargo clippy --manifest-path apps/desktop/src-tauri/Cargo.toml --all-targets --features tauri/custom-protocol --locked -- -D warnings
cargo test --manifest-path apps/desktop/src-tauri/Cargo.toml --features tauri/custom-protocol --locked
```

#### Running E2E Tests

The Playwright suite drives the built web app against `dispatch-e2e-server`, a real Dispatch server with in-memory storage, a local identity provider, and scripted agents. It needs no accounts, agent CLIs, or database. Install its browser once:

```bash
pnpm --filter @dispatch/e2e exec playwright install chromium
```

Then run everything, or only the specs you name:

```bash
pnpm test:e2e
pnpm test:e2e specs/03-board.spec.ts
```

`pnpm test:e2e` first rebuilds the web app (with an empty `VITE_API_BASE_URL`, so it calls its own origin) and the server, so it never tests stale builds. To rerun specs without rebuilding, as CI does after its own build steps, use `pnpm test:e2e:ci`.

## License

This project is licensed under the [MIT License](LICENSE).
