---
description: Where to file gometry bugs and security reports, and what commercial support covers.
---

# Support

Get help with gometry, report a security issue privately, or arrange commercial support.

## Issues, questions, and feature requests

Bug reports, questions, and feature requests go to the
[GitHub issue tracker](https://github.com/Zaczero/pkgs/issues). Include the
gometry, Python, and NumPy versions, your operating system, and the smallest
input that reproduces the issue. For geometry input, include the CRS along with
the WKT or GeoJSON.

## Security disclosures

Report security issues through
[GitHub's private vulnerability reporting](https://github.com/Zaczero/pkgs/security/advisories/new).

## Commercial support

Paid engineering support is available for teams building on gometry, covering
the surrounding spatial pipeline as well as the library.

Common scopes:

- **Correctness review** — CRS declarations, frame and unit choices, geodesic
  versus planar metrics, and antimeridian and validity handling, before the
  results reach production.
- **Migration** from [Shapely](https://shapely.readthedocs.io/),
  [pyproj](https://pyproj4.github.io/pyproj/),
  [h3-py](https://uber.github.io/h3-py/),
  [s2sphere](https://s2sphere.readthedocs.io/), or
  [rtree](https://rtree.readthedocs.io/), with an equivalence plan for the
  operations already in the pipeline.
- **Performance audit** — profiling a real workload, moving scalar loops onto
  array kernels, and tuning cover rules and index plans.
- **Prioritized fixes and features** on a defined timeline.

Reach out at [monicz.dev](https://monicz.dev/#get-in-touch).
