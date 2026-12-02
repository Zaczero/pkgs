# S2 construction source

The source archive is upstream S2 v0.14.0, tag `v0.14.0` from
`google/s2geometry`, SHA-256
`8c1f0a4b98472ed9df9807f5ec10ee57928cca388e16c13f430b652790d3ad8b`.
Its Apache-2.0 licence and notices are retained inside the archive.

The private `native/spherical-sys` owner builds this source with bundled Abseil.
The construction adapter uses zero guaranteed separation and angular publication;
stock positive-separation snapping does not preserve the required contacts.
