# Preview or publish the documentation

From `h2corn/`, follow the [site build and publication runbook](../../../tools/docs/README.md).
Use inline API links in Google-style docstrings; `See Also:` is not a section
of the configured parser. Check that the rendered link reaches the intended
entry. Exercise networked examples via the existing embedded-server example,
not just by importing `serve`.

For deployment changes, follow the request through the documented hops: which
peer is trusted to forward identity, where TLS terminates, and which HTTP or
WebSocket protocol reaches the app. Distinguish development cleartext from a
production exposure. Describe actual safe defaults on the relevant page. State
the worker/loop and platform assumptions, readiness and shutdown behavior,
effective limits, logging, secret and privilege requirements that affect the
recipe. Link to the generated configuration entry for the setting itself.

The build regenerates the charts and result tables from `bench/published.json`;
it does not read local benchmark runs. The benchmark harness updates the
committed comparison and the matching README figure with `--publish`.
