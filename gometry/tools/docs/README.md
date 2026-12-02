# Preview or publish the documentation

Run `docs-serve` for a preview or `docs-build` for a strict build and site
audit, from `gometry/` in the project development shell. `docs-deploy` uses
the same strict build before publication.

The benchmark page requires two inputs that Git does not carry: the published
`benches/results/current/summary.md` and the evidence directory named by its
**Raw measurements** link. Use both from the same approved publication. A
compatible historical run can render the page; its measured revision stays in
the run environment and is not a measurement of the checkout being previewed.

For a clean worktree, link the two inputs by their absolute paths. Use a
stable read-only copy or immutable snapshot, not a live `current` summary
that another publish can replace. `DIGEST` is the 64-character directory name
in the approved summary's **Raw measurements** link:

```sh
summary=/absolute/path/to/approved/summary.md
bundle=/absolute/path/to/approved/benchmark-runs/DIGEST
mkdir -p benches/results/current docs/assets/benchmark-runs
ln -sT "$summary" benches/results/current/summary.md
ln -sT "$bundle" "docs/assets/benchmark-runs/${bundle##*/}"
docs-serve
```

The build checks the bundle's content address and evidence format. If either
input is missing, damaged, or not supported by this checkout, get the complete
compatible pair from the publication owner; do not mix runs or edit records
to make validation pass. If you already have a compatible completed release run
for this source tree, the existing producer can validate it and stage both files
without measuring again:

```sh
uv run python benches/drivers/bench.py --publish /absolute/path/to/run.json
```

The public site's raw files are provenance links, not an installation archive;
the docs commands neither fetch evidence nor start benchmarks.
