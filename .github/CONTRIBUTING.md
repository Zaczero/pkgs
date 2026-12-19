# Release notes

Keep working notes under local `artifacts/`, not in the [changelog](../CHANGELOG.md).
While a change is fresh, record the affected use case, a before/after example and
any upgrade action. Keep evidence for performance claims alongside those notes.

Before a release, compare the candidate with the **previous published version of
that package**, not just the previous tag or version bump. Check shared code,
defaults and packaging as well as the package diff. Fold changes from cancelled
or skipped versions into the first release that actually ships them. Reconcile
the notes with what survived testing and any last-minute changes.

Put each release under its `## package` heading, newest version first. Use
`### package X.Y.Z` so readers can search for the full name and version or link
directly to that release. No dates, drafts, placeholders or unreleased section.
Keep packages alphabetical and add each new package to the navigation at the
top, e.g. `[blurhash-rs](#blurhash-rs) · [githead](#githead)`. In the package's
`[project.urls]`, point `Changelog` to its section on `main`, for example
`https://github.com/Zaczero/pkgs/blob/main/CHANGELOG.md#githead`.

Use short bullets. Lead with breaking changes and what to do. Describe the
affected behavior, not the implementation: “Fixed a `pip` error when unpacking
source distributions.” Leave internal details out of the public notes.
Combine related commits and name the workload and comparison for measured gains.
GitHub uses the package and version as the release title and adds `## Changelog`
above the entry. Start with the bullets; don't repeat the heading or add a footer.

Check the entry locally with `python3 .github/scripts/package_version.py check-changelog PACKAGE VERSION`.
CI checks the package links, version order and nonempty notes. The release
workflow requires the exact package and version before creating a tag; tag CI
checks the tagged copy before scheduling builds. Ordinary development needs no
release entry. Review the content yourself: the check cannot tell whether an
upgrade step is missing.

## Publish a Python package

Push the approved `package/X.Y.Z` tag, or use **Release** to prepare the tag
and dispatch **CI**. Both paths use the tagged workflow and changelog. Use
inline links such as `[Guide](package/docs/guide.md)` in release notes; CI
pins those paths to the released commit. Projects marked `Private ::` are
not release candidates.

1. **Publish** checks the full build matrix and sends only missing files to
   PyPI using Trusted Publishing. Existing files must match by size and SHA-256.
2. **GitHub Release** independently checks every distribution against PyPI,
   attests the tested files and `SHA256SUMS`, then fills a draft. It checks
   the complete asset list and digests before making the release public. No
   rebuild, site deployment or repository-wide “Latest” selection is involved.

**Retry the original tag CI run**, not the Release workflow or all jobs:
`gh run rerun RUN_ID --failed`. Tag distributions are retained for 30 days.
A PyPI failure blocks GitHub publication. A GitHub-only retry does not upload
to PyPI. Matching draft uploads are reused and an identical public release
is a no-op. A fresh build can have different bytes even at the same commit.

If the tag moved, an artifact expired, or names, notes or digests conflict,
stop and reconcile the original run with both destinations. An interrupted
upload can leave a zero-byte `starter` asset: inspect the reported ID in the
stopped bot draft and obtain approval before removing only that placeholder.
Do not edit tags or drafts during publication. Never recycle a version that
shipped, even if its files have since been removed from PyPI. Before any PyPI
cleanup, check the corresponding GitHub downloads; older tags aren't backfilled.

## Verify downloads

Use the named release assets, **not** GitHub's automatic
“Source code” archives of the entire repository. For a Python release, set
`TAG` to `package/X.Y.Z`, `FILE` to the downloaded filename and `COMMIT` to
the full commit ID from a trusted copy of the release tag. With the GitHub CLI:

```sh
gh attestation verify "$FILE" --repo Zaczero/pkgs \
  --signer-workflow Zaczero/pkgs/.github/workflows/ci.yaml \
  --source-ref "refs/tags/$TAG" --source-digest "$COMMIT"
```

For RJAI, use `TAG=rjai-X.Y.Z`, the `.tar.xz` or `.zip` filename and the
same verification command with `--signer-workflow Zaczero/pkgs/.github/workflows/rjai-candidates.yaml`.

To check a batch, verify `SHA256SUMS` with the same command, then run
`sha256sum --check SHA256SUMS` alongside all the named files. A checksum
from an editable release alone does not authenticate the publisher.

## Other release producers

After qualification, a tag job can reuse [the GitHub publisher](actions/github-release/action.yaml)
without a PyPI environment. Check out the tag's scripts, action and changelog,
validate the complete set of downloads in a flat `dist/` directory, then call
`./.github/actions/github-release` with `contents: write`, `id-token: write`
and `attestations: write`. Use `package-X.Y.Z` for standalone archive tags.
The caller owns its build, platform checks, tag trigger and per-tag serialization.
Use its signing workflow when verifying downloads.

For download selectors, paginate the public releases API, filter published
non-prereleases by the project's exact tag format and compare numeric versions.
Use `assets[].browser_download_url`, `size` and `digest` from the same release.
Don't parse the notes, construct URLs or use the monorepo's `/releases/latest`.

# Python dependencies

Consumers inherit version constraints through dependencies and extras. If a
library needs version 2 or later, write `>=2`, not `>=2,<3` or `~=2.0`.
An upper bound needs a known breaking release. Document the incompatibility
next to the requirement and cover it with a regression test. Exclude only the
affected versions. Keep reproducibility pins out of runtime requirements.
