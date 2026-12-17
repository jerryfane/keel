# Contributing to Keel

I appreciate bug reports, security reports, and focused pull requests.

## Principles

- **Device-agnostic and model-agnostic**: Keep machine names, paths, serving engines, and model names in config (`keel.toml`), never hardcoded in Rust source.
- **Zero prompt or response logging**: `keel gateway` streams HTTP/1.1 and SSE bodies untouched. Never buffer or log request or response payloads.
- **Decimal size units**: Report RAM, VRAM, and disk sizes in decimal **GB / MB / TB** in CLI output, docs, and web views.
- **Fail closed on safety checks**: Lock acquisition, RAM headroom checks, cross-user VRAM detection, and guest isolation must fail closed when telemetry or cleanup cannot be verified.

## Local development

Requires Rust 1.88+ on macOS or Linux.

```sh
cargo fmt --check
cargo clippy --all-targets -- -D warnings
cargo test
```

## Pull requests

1. Open an issue first for large features or breaking config/CLI changes.
2. Keep pull requests focused on one change with unit or integration tests covering the behavior.
3. Never commit personal `keel.toml` files, private hostnames, IP rules, or API keys.

By submitting a contribution, you agree that it will be licensed under the project's [LICENSE](LICENSE).
