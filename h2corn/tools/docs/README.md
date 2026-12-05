# Preview or publish the documentation

From `h2corn/` in the project development shell, run `docs-serve` to preview,
`docs-build` for a strict build, or `docs-deploy --dry-run` to check the
publication without uploading it.

The build regenerates the charts and result tables from `bench/published.json`;
it does not read local benchmark runs. The benchmark harness updates the
committed comparison and the matching README figure with `--publish`.
