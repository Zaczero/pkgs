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

Check the entry locally with `python3 .github/scripts/package_version.py check-changelog PACKAGE VERSION`.
CI checks the package links, version order and nonempty notes. The release
workflow requires the exact package and version before creating a tag; tag CI
checks the tagged copy before scheduling builds. Ordinary development needs no
release entry. Review the content yourself: the check cannot tell whether an
upgrade step is missing.

# Python dependencies

Consumers inherit version constraints through dependencies and extras. If a
library needs version 2 or later, write `>=2`, not `>=2,<3` or `~=2.0`.
An upper bound needs a known breaking release. Document the incompatibility
next to the requirement and cover it with a regression test. Exclude only the
affected versions. Keep reproducibility pins out of runtime requirements.
