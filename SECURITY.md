# Security Policy

## Project Security Overview & Current Status

**Lighthouse** is an early-stage (`0.1.0.dev0`), independently maintained, local-first Data Engineering & Reliability Platform built around a single-user loopback architecture (`127.0.0.1`).

- **Supported development branch:** `main` receives security fixes and reliability hardening updates. No tagged binary releases are published yet.
- **No formal audit or enterprise guarantees:** Lighthouse has **not** undergone a third-party security audit, holds no security certifications, and offers no commercial SLA.
- **Single-user local trust model:** HTTP mutation controls protect browser boundaries on loopback (`127.0.0.1`) against cross-origin web pages and DNS rebinding. They are **not** designed to authenticate multiple users or block malicious software already running under the same OS user account.

---

## Reporting a Vulnerability (Private Disclosure)

**Please do NOT report security vulnerabilities, exploit payloads, or data-destruction bugs in public GitHub issues, discussions, or pull requests.**

### Intended Reporting Channel

- **GitHub Private Vulnerability Reporting:** Use the repository's **Security** -> **Advisories** -> **Report a vulnerability** form (`https://github.com/Rajendra-Patil-0017/Lighthouse/security/advisories/new`) to submit details privately.

> **Maintainer Verification Note:** Whether GitHub Private Vulnerability Reporting is enabled in the live repository settings has **not been verified from local repository state**. Maintainer confirmation is required to verify or enable **Private Vulnerability Reporting** in GitHub repository settings (or publish a dedicated security contact) before accepting external advisories. If the **Report a vulnerability** button is unavailable on GitHub, **do not post vulnerability details publicly**—open a minimal non-sensitive issue asking the maintainer to enable Private Vulnerability Reporting first.

### What to Include in a Report

To help reproduce and fix the issue quickly, please include:

- Affected component, endpoint, module path, or commit SHA.
- Clear step-by-step reproduction instructions using **synthetic non-sensitive test files only** (never attach real personal, donor, or financial records).
- Observed vs. expected security or data-integrity impact (for example, path escape, silent data alteration, lock bypass, or unintended deletion).
- Environment details (OS, Python `3.12` / Node version).

### Response & Disclosure Expectations

Lighthouse is maintained independently with part-time maintainer bandwidth. Accordingly:

- There is no guaranteed response SLA or bug bounty program.
- Reports are triaged on a best-effort basis, prioritizing silent data loss, arbitrary file access/deletion, parser DoS/XXE, and cross-origin mutation bypasses.
- We ask reporters to allow reasonable time for investigation and remediation before public disclosure so users and contributors can update safely.

---

## Security & Reliability Threat Areas in Lighthouse

The following categories reflect potential threat surfaces relevant to Lighthouse's architecture and implemented defenses (without implying immunity to undiscovered bugs):

| Threat Area | Relevant Attack / Failure Surface | Current Defensive Controls & Known Boundaries |
|---|---|---|
| **Malformed CSV & XLSX Inputs** | ZIP/OOXML expansion bombs, Zip64 manipulation, XML DTD/`ENTITY` (XXE) injection, nested archives, symlinks in ZIPs, uncached/error formulas, ambiguous delimiters | Pre-`ZipFile` EOCD/Zip64 bounds checks, expansion & entry limits (`IngestionPolicy`), hardened zero-DOM `xml.parsers.expat` disallowing DTDs/entities, `.rels` external target rejection, strict RFC-4180 CSV scanner (`envelopes.py`, `csv_connector.py`, `xlsx_connector.py`). |
| **Path Traversal & Unsafe File Handling** | `..` traversal, UNC/drive paths, NTFS alternate data streams (`:`), Windows reserved device names, symlinks, directory junctions, case collisions, TOCTOU swaps | Strict path normalization and `is_relative_to()` containment (`paths.py`), symlink/junction exclusion, open-descriptor Level 2 `O_RDONLY` + `O_NOFOLLOW` verification (`integrity.py`). Note: path checks alone cannot eliminate all same-user OS-level races. |
| **Unintended Deletion & Authorization** | Stale deletion plans, replayed tokens, partial rollback leaving orphaned artifacts or broken FKs, cross-dataset artifact removal | Ownership/link checks (`st_nlink == 1`), deterministic `plan_fingerprint`, expiring process-scoped HMAC confirmation tokens with single-use nonce consumption, durable deletion journal (`deletion_store.py`). Real-POSIX abrupt hard-link interruption remains pending Linux/macOS runtime verification. |
| **Database & Artifact Integrity** | SQLite/disk split-brain, FK bypasses, truncated or modified Parquet/profile/assessment artifacts, tampered persisted JSON | SQLite `WAL`, `synchronous=FULL`, `PRAGMA foreign_keys = ON`, `ON DELETE RESTRICT` + composite ownership FKs, SHA-256 verification before reading canonical outputs, startup crash reconciliation. Hardware write-cache power-loss recovery is not guaranteed. |
| **Resource Exhaustion (DoS)** | Oversized uploads, Slowloris streams, excessive rows/columns/cells, bloated shared strings, multi-MB JSON responses | Streaming size caps, idle/wall timeouts, `min_free_disk_headroom_bytes`, single-writer workspace locks, `ConnectorResourcePolicy` / `PreviewResourcePolicy` / `QualityAssessmentPolicy` caps, `1 MiB` response-size trimming, supervised worker subprocess deadlines and Windows Job Object `KILL_ON_CLOSE`. Telemetry `PeakWorkingSetSize` / `ru_maxrss` is observational rather than a hard OS cgroup memory cap. |
| **Local HTTP & Cross-Origin Exposure** | Cross-site mutations, DNS rebinding, Vite proxy errors, stale browser caches | Loopback binding (`127.0.0.1`), `TrustedHostMiddleware`, empty CORS default, exact `Origin`/`Sec-Fetch-Site` validation, required `X-Lighthouse-Request: 1`, process-scoped `X-Lighthouse-Mutation-Token`, `Cache-Control: no-store` headers. |
| **Sensitive Information Exposure** | Leaked file paths, tracebacks, tokens, or raw cell contents in HTTP errors or logs | Public errors stripped via `LighthouseError.to_public_dict()`, server-generated `X-Request-ID`, allowlisted JSON logging (`ALLOWED_LOG_METADATA_KEYS`). Note: SQLite WAL/freelist pages and SSD wear-leveling do not guarantee forensic file erasure after deletion. |
| **Dependency Behavior** | Unpinned or unsafe transitive packages | Locked dependency graphs via `backend/uv.lock`, `lighthouse-lab/uv.lock`, and `frontend/pnpm-lock.yaml`; minimal runtime dependency footprint (`polars` isolated to `infrastructure/`). |
