# Release automation

The Release and Release dry run workflows use consistent dispatch inputs.
Set `release-version` to a stable tag such as `v1.1.0`, or leave it empty to
increment the highest stable root tag's patch version. Rust package versions
omit the leading `v` internally. Prerelease inputs are not supported: the Rust
pipeline allocates its own immutable RC tags before final publication.

Release and dry-run dispatches share repository-wide concurrency. Releases
select the version once, then run source CI, prepare the immutable candidate,
and verify its complete native-platform, static, security, packaging, and Scylla
matrix before requesting approval from the protected `release` environment.
The existing Rust pipeline retains its attestations, byte-for-byte crates.io
verification, signed tags and assets, and recovery checks. Rerunning an already
published workflow selects its verified signed RC checkpoint rather than the
next patch. See `scripts/release/SIGNING.md` for the repository's own trusted key
and protected environment credentials; other repositories' publisher keys are not used.

Release dry run uses read-only repository permissions and no protected
environment or secrets. It runs source CI, edits the local manifest, lockfile,
and changelog as an unsigned preview, then runs `cargo publish --dry-run`.
It never creates commits, tags, releases, attestations, or registry uploads.
Both workflows retain bounded, sanitized command logs as Actions artifacts.
Logs exceeding the memory limit are discarded and the command fails.

PR classification uses a verified changed-file snapshot and
rename guard. The `omit-from-release-notes` label applies only when every
reported path is a reviewed support path. Missing metadata, races, unsafe
renames, and classification failures remove that omission label. The workflow
checks out the default branch rather than PR code and installs dependencies
with lifecycle scripts disabled. Release workflow/tooling and Cargo manifest,
lockfile, source, and build changes always remain eligible for notes.

`.github/release.yml` defines generated-note categories and the omission rule.
Rust publication appends GitHub-generated notes to the reviewed version entry
from `CHANGELOG.md` when it first creates the release draft. The draft body and
signed `release-notes.md` asset checkpoint those notes. Reruns reuse the checkpoint
even when PR labels change, and reject edits that differ from its signed asset.
The native changelog prefix remains tied to the tested candidate. An empty
`Unreleased` section is allowed; generated PR notes provide the release details.

Repository administrators must keep the existing `release` environment's
reviewer restrictions, signing secrets, crates.io trusted publishing, and
bootstrap token configuration. This change does not modify repository settings
or publish any release.

The SemVer gate compares the current public API against the latest non-yanked
stable published version at or below the current manifest version. It verifies
the registry archive checksum, keeps that release's historical `Cargo.lock`,
and generates both rustdoc inputs with `--locked` before running the normal
`cargo-semver-checks` analysis. This avoids resolving an old release against
newer SDK traits that its original source cannot implement. Baseline source,
lockfiles, and published artifacts are never rewritten.
