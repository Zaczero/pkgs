"""Check and time the installed wheel independently of compilation."""

import hashlib
import platform
import sys
import timeit
from pathlib import Path
from statistics import median

import gometry._lib as native
import numpy as np

import gometry as gm

print(platform.machine(), sys.version, np.__version__, native.__build_info__)
assert platform.machine() == 'arm64' and sys._is_gil_enabled()
print('extension', hashlib.sha256(Path(native.__file__).read_bytes()).hexdigest())
x = np.linspace(1.5, 3.5, 65536)
y = np.full_like(x, 48.85)
points = gm.points(x, y)
box = gm.box(2, 48, 3, 49)
point = gm.Point(2.35, 48.85)
polys = gm.GeometryArray([box] * 512)
clip = gm.box(2.5, 48.5, 4, 50)
assert gm.contains(box, points).sum() == 32768
np.testing.assert_allclose(gm.distance(point, points), abs(x - 2.35))
np.testing.assert_equal(gm.intersection(box, clip).area, 0.25)
assert len(polys.triangulate(method='earcut').values) == 1024
for name, fn in {
    'point': lambda: gm.Point(2.35, 48.85),
    'contains': lambda: gm.contains(box, points),
    'distance': lambda: gm.distance(point, points),
    'transform': lambda: gm.crs_transform(4326, 3857, x, y),
    'intersection': lambda: gm.intersection(polys, clip),
    'triangulation': lambda: polys.triangulate(method='earcut'),
    'wkb': polys.to_wkb,
}.items():
    timer = timeit.Timer(fn)
    count, _ = timer.autorange()
    samples = [round(t * 1e9 / count, 1) for t in timer.repeat(7, count)]
    print('installed ns', name, median(samples), samples)
