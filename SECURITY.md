# Security Policy

## Reporting a vulnerability

If you find a security issue in Keel, please do **not** open a public GitHub issue. Report it privately through [GitHub Security Advisories](https://github.com/plotarmordev/keel/security/advisories/new) with reproduction steps, affected versions, and impact. I will acknowledge reports promptly and coordinate a fix before disclosure.

## Security model and boundaries

- **Local-only by default**: Keel runs on your own machines and private network. It never phones home, requires no account, and logs no prompts or model responses.
- **Strictly read-only web console (`keel web`)**: Binds to loopback (`127.0.0.1:18910`) by default, allows only `GET` and `HEAD`, sets a strict Content-Security-Policy with zero external assets, and strips internal paths and secrets from rendered state. Pass `--allow-non-loopback` only on a trusted private network.
- **Priority gateway (`keel gateway`)**: Hashes Bearer API keys in memory with SHA-256, never writes secrets to `Debug` logs, and restricts `/keel/stats` to `stats_allowed_ips` (`127.0.0.1` and `::1` by default).
- **Command execution (`notify_command`, SSH probes, `--remote`)**: `notify_command` runs via direct `exec` with no shell, allowlisted targets (`notify_targets`), and sanitized tokens. Remote SSH host names and GPU selectors are strictly validated before execution.
- **Optional guest adapter (`keel guest`)**: Designed as a single-tenant, fail-closed Docker/CDI bridge over forced-command SSH. Live Linux GPU isolation, watchdog deadman behavior, and crash-recovery checks should be tested on your own host before exposing the guest socket to untrusted users.
- **Keep local configs private**: Store real `keel.toml`, `gateway.toml`, API key hashes, and private IP rules outside Git (`*.local.toml` is ignored by `.gitignore`).
