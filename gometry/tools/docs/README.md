# Preview or publish the documentation

From `gometry/` in the project development shell, run `docs-serve` to preview,
`docs-build` for a strict build and site audit, or `docs-deploy --dry-run` to
check the publication without uploading it.

The site regenerates benchmark figures and tables from the compact comparison
in `benches/results/docs.json`; it does not read local benchmark runs. After a
complete release benchmark, replace the comparison with:

```sh
uv run python benches/drivers/bench.py --publish /absolute/path/to/run.json
```

The publisher checks the completed run and its paired measurements before
replacing the comparison. Commit the new comparison and the matching README
figures. Trial measurements and executable receipts stay in the local run's
retained inputs, outside the documentation tree.
