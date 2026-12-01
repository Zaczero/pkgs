---
description: gometry licensing, bundled CRS resources, and third-party notices.
---

# License & notices

gometry is dual-licensed under the Apache License 2.0 or the MIT License, at
your option. Both license texts are included in the distribution as
`LICENSE-APACHE.md` and `LICENSE-MIT.md`.

## Third-party notices

Bundled dependencies retain their own licenses. The gometry distribution
includes their notices in `LICENSE-THIRD-PARTY.md`.

## Bundled CRS resources

Release wheels bundle the [PROJ](https://proj.org/) CRS authority backend and the data resources that
ship with it, so a core installation does not require a system PROJ shared
library. PROJ and any transformation grid or other data resource retain their
upstream license terms. If you add or redistribute caller-supplied grid files,
check the terms from the provider of each file.

Optional integrations such as [PyArrow](https://arrow.apache.org/docs/python/),
[pandas](https://pandas.pydata.org/), [Polars](https://pola.rs/),
[GeoPandas](https://geopandas.org/), and
[lonboard](https://developmentseed.org/lonboard/) remain separately licensed by
their respective projects. Installing an extra does not change gometry's license.

## See also

- [Compatibility](compatibility.md) — supported runtimes and optional boundaries.
- [Installation](../installation.md) — core and optional installs.
- [GitHub repository](https://github.com/Zaczero/pkgs/tree/main/gometry) — source
  distribution and release files.
