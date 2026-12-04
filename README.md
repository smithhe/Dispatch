# Dispatch

Private-first AI agent orchestration and dispatch platform backed by Linear and GitHub.

## Workspace Layout

- `crates/dispatch-core` — Core domain models, canonical 6-stage workflow state machine, execution guardrails, and configuration.
- `crates/dispatch-server` — Rust Axum HTTP API server and orchestration coordinator.
- `crates/dispatch-mcp` — Standalone stdio MCP bridge binary for agent execution runtimes.
- `apps/web` — React + Vite + TypeScript web workspace.
- `apps/desktop` — Tauri v2 desktop shell wrapping `apps/web`.

## Getting Started

Copy `.env.example` to `.env` and fill in your environment values:

```bash
cp .env.example .env
```

### Rust Workspace

```bash
cargo fmt --all -- --check
cargo clippy --workspace --all-targets -- -D warnings
cargo test --workspace
```

### Web & Desktop Apps

```bash
pnpm install
pnpm --filter @dispatch/web typecheck
pnpm --filter @dispatch/web build
```

## License

This project is licensed under the [MIT License](LICENSE).
