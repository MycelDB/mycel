# Releasing Mycel components: SDK gates

This section of the shared release runbook covers the Go and Rust SDKs. The
remaining cross-component procedure is tracked in [Mycel #442](https://github.com/MycelDB/mycel/issues/442).
See the [Go SDK procedure](https://github.com/MycelDB/mycel-go-sdk/blob/develop/docs/operations/release.md)
and the [Rust SDK release procedure](https://github.com/MycelDB/mycel-rust-sdk/blob/develop/docs/operations/release.md)
for component commands. This document does not authorize a release or deployment.

1. **Approve version, pin and scope.** The SDK and API share a major/minor
   contract line. SDK patches can ship independently. API patches are normally
   unnecessary; reserve them for editorial corrections that leave the public
   contract unchanged. Use a new minor line for compatible contract changes and
   coordinate breaking lines (new major on stable lines, or an explicitly
   reviewed new minor while pre-v1). Record the exact API commit in SDK source and the intended API
   tag. Development can test an exact API commit before publication; before
   promotion and tagging, verify the canonical published API tag resolves to
   the pinned commit. Do not infer the pin from the SDK version or use a moving
   API branch. Record the SDK source tree, toolchains, supported daemon lines
   and any required compatibility results. Equal lines do not prove RPC support.
2. **Qualify the source.** First build and test the committed bindings without
   regeneration. Separately regenerate from the pinned API in a disposable
   checkout and require zero drift, including missing, changed or extra files.
   Record exact source and dependency/toolchain inputs and results. Changes to
   product inputs require fresh affected checks. Tag/source checks do not
   establish live daemon compatibility; run affected daemon tests separately
   when warranted. A daemon patch alone does not release either SDK.
3. **Promote and publish.** With maintainer approval, promote the reviewed
   source through the SDK's protected `main` workflow. Read back the tree and
   stop for requalification if tested inputs change. Obtain separate approval
   for the immutable SDK tag and final source commit. Check tag absence,
   publish only that tag, read back its object and peeled commit, and verify
   the exact tag CI run. Green CI that tested a fallback API is not release
   evidence.
4. **Verify distribution.** Use fresh external consumers. For Go, resolve the
   exact module version via the public proxy and checksum database, with no
   local replacements; record identity, checksums and compile results. For
   Rust, resolve both Git crates to the same exact tag commit in a fresh Cargo
   project, record metadata and lockfile, and build with `--locked`. Both Rust
   crates remain `publish = false`; there is no crates.io publish. Optional
   GitHub Release notes and source archives are separate from the installable
   Git tag and require separate approval. Deployment requires its own approval.
5. **Recover without changing published identities.** On a timeout or ambiguous
   result, inspect Git refs, CI, consumer resolution and existing Releases
   before repeating any write. Never move or reuse a stable tag. If only
   publication is affected, reuse product evidence only if its exact tested
   inputs are unchanged and approved, then repeat the relevant publication
   checks. First-release or new-channel setup needs separate review of
   ownership, protection, permissions and consumer verification.
