# Preview or publish the documentation

From `h2corn/` in the project development shell, run `docs-serve` to preview,
`docs-build` for a strict build, or `docs-deploy --dry-run` to check the
publication without uploading it.

The build reads one pinned HTTP and gRPC benchmark input archive. It does not
fetch it or use the benchmark runner’s working results. For an already
published run, fetch the archive from the documentation site into a new
scratch directory, then check it against the **checkout’s** manifest:

```sh
archive_dir=$(mktemp -d)
archive=h2corn-benchmark-site-inputs.tar.zst
manifest="$PWD/bench/site-inputs.sha256"
curl -fSLo "$archive_dir/$archive" \
  "https://h2corn.monicz.dev/assets/benchmarks/$archive"
(cd "$archive_dir" && sha256sum -c "$manifest")
export PKGS_H2CORN_SITE_INPUTS="$archive_dir/$archive"
docs-deploy --dry-run
```

For a run not yet on the site, use the same procedure with the archive from
the release owner instead of downloading it. The benchmark restore itself
works offline; the development environment must already have the normal
build dependencies, including GNU `tar` and `zstd`. The archive can also be
stored at `bench/results/h2corn-benchmark-site-inputs.tar.zst`. The generator
verifies the digest before extracting anything, restores into a private
temporary directory, and stages the unchanged archive alongside both raw
evidence ZIPs. `docs-deploy` sends the rendered site with those assets; it
never sends `bench/results` or modifies the measurements.

To update the publication, stage only `raw/`, `evidence/`, `plots/`, and the
same three directories under `grpc/` from the approved completed benchmark
publication. Compare the README figures to their archived counterparts.
Review the raw evidence for secrets and details unrelated to reproducing the
runs before changing `bench/site-inputs.sha256`. Keep the matching archive with
the release records: the live site serves the selected publication, not every
historical benchmark run.
