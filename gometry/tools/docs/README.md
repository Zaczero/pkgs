# Preview or publish Gometry documentation

From `gometry/`, follow the [site build and publication runbook](../../../tools/docs/README.md).

## Runnable examples

Check that the code and expected output are readable before JavaScript runs.
Selecting text, scrolling and tabbing must not start Python or open the editor.
Edit loads the editor; Run starts a dedicated Python worker for the page.
Run the homepage example unchanged, edit it and run again with Shift+Enter.
Verify Stop, retry and Reset. Leaving the page stops an unfinished run. A new
page starts its own worker on demand; Back may restore a cached page with its
edits and results.

## Gometry reference and figures

The generated reference reads NumPy-style docstrings and the shipped stubs.
When reviewing a geometry example, state its Space, units, metric, dimension
and epoch where they affect the result. Distinguish assigning a CRS from
transforming coordinates, and say whether Z/M survive interchange. Check
empty, invalid and missing inputs, array shape, broadcasting, order and work
limits where relevant. A grid cover or an index candidate is not an exact
membership result: name the source geometry and refinement predicate.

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
