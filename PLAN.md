# Rust quality pass across all seven crates

Completed in commits `ec88943` through `46edebd`. The scope and initial diagnostics below record the starting point for that work.

## Scope

Remove all comments from tracked Rust files, enable `clippy::pedantic`, and simplify ownership and control flow while preserving public Rust signatures, HTTP behavior, storage formats, and worker ordering.

Rustfmt already passes. The current strict Clippy check fails on two unused storage-test imports. A pedantic audit with PostgreSQL and webhooks enabled reported 114 distinct diagnostics, including 35 missing `# Errors` sections and 32 candidates for `#[must_use]`.

## Comments and lint policy

- Remove ordinary comments, block comments, and Rustdoc from production code, tests, and benchmarks. Generated Rust API docs will lose their explanatory prose.
- Preserve CLI help through explicit Clap `help` attributes and OpenAPI field descriptions through Utoipa `description` attributes. Capture both outputs before editing so they can be compared afterward.
- Enable `clippy::pedantic` in the workspace manifest alongside the existing lints. Apply the two agreed documentation exemptions, `missing_errors_doc` and `missing_panics_doc`. Fix remaining findings, using a narrowly scoped `#[expect(..., reason = "...")]` when a suggestion conflicts with an existing public contract or intentional behavior. [Clippy lint configuration](https://doc.rust-lang.org/stable/clippy/usage.html#lint-configuration)
- Record the contributor-facing policy in `AGENTS.md` and the unreleased changelog.

## Code changes

- **Core.** Replace repeated supervisor map lookups and three `expect` calls with entry-based handling. Borrow the monitor index for the duration of each poll and consume block plans directly. Share signature parsing between monitor creation and filter preview. Preserve cancellation points and ascending atomic commits.
- **Storage.** Have PostgreSQL decode rows directly into the existing core `ResultRecord` and accept the existing `ResultQuery`. Remove duplicate adapter types and the second pass over results. Borrow PostgreSQL JSON values and move owned MongoDB filter expressions where possible, preserving transaction retries, result ordering, and pagination.
- **RPC and HTTP.** Generate receipt batches lazily and share receipt validation between single and batched requests. Centralize JSON rejection conversion in the server’s existing error type, preserving response status and text. Address pedantic findings across the remaining crates, existing tests, and benchmarks.

## Verification

- Run Rustfmt, strict all-target Clippy, the existing workspace tests, and a release server build for PostgreSQL and MongoDB, each with webhooks enabled and disabled.
- Compare CLI help and the generated OpenAPI document against their baselines. Verify that tracked `.rs` files contain zero comment tokens, accounting for `//` inside URL strings.
- Use the existing worker, supervisor, RPC, router, and storage coverage. Add no new tests.
