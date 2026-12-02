"""Small native-reader fixtures with independently specified interpolation fields."""

import tempfile
from pathlib import Path

import numpy as np
import tifffile


def _page(
    writer,
    name,
    spacing,
    values,
    descriptions,
    kind,
    parent='',
    missing=False,
    tiled=False,
    origin=None,
):
    metadata = [
        f'<Item name="TYPE">{kind}</Item>',
        f'<Item name="grid_name">{name}</Item>',
        f'<Item name="parent_grid_name">{parent}</Item>',
    ]
    for sample, description in enumerate(descriptions):
        unit = (
            'arc-second'
            if description in {'latitude_offset', 'longitude_offset'}
            else 'metre'
        )
        metadata.extend([
            f'<Item name="DESCRIPTION" sample="{sample}">{description}</Item>',
            f'<Item name="UNITTYPE" sample="{sample}">{unit}</Item>',
        ])
    metadata = '<GDALMetadata>' + ''.join(metadata) + '</GDALMetadata>'
    west, north = origin if origin is not None else (-4 * spacing, 4 * spacing)
    tags = [
        (33550, 'd', 3, (spacing, spacing, 0.0), False),
        (33922, 'd', 6, (0.0, 0.0, 0.0, west, north, 0.0), False),
        (
            34735,
            'H',
            16,
            (1, 1, 0, 3, 1024, 0, 1, 2, 1025, 0, 1, 2, 2048, 0, 1, 4326),
            False,
        ),
        (42112, 's', 0, metadata, False),
    ]
    values = np.array(values, dtype=np.float32, copy=True)
    if missing:
        values[4, 4] = -9999
        tags.append((42113, 's', 0, '-9999', False))
    writer.write(
        values,
        photometric='minisblack',
        planarconfig='contig',
        metadata=None,
        tile=(256, 256) if tiled else None,
        extratags=tags,
    )


def horizontal(
    directory, missing=False, parent_missing=False, shift=1 / 4096, tiled=False
):
    """A continuous child bump; every horizontal derivative is in [7/8, 9/8]."""
    path = Path(directory) / 'horizontal.tif'
    x, y = np.meshgrid(np.arange(-4, 5), np.arange(4, -5, -1))
    parent = np.zeros((9, 9, 2), dtype=np.float32)
    parent[:, :, 1] = shift * 3600
    child = parent.copy()
    child[:, :, 1] += shift * 1800 * (1 - np.abs(x) / 4) * (1 - np.abs(y) / 4)
    descriptions = ['latitude_offset', 'longitude_offset']
    with tifffile.TiffWriter(path) as writer:
        _page(
            writer,
            'parent',
            1.0,
            parent,
            descriptions,
            'HORIZONTAL_OFFSET',
            missing=parent_missing,
            tiled=tiled,
        )
        _page(
            writer,
            'child',
            shift,
            child,
            descriptions,
            'HORIZONTAL_OFFSET',
            parent='parent',
            missing=missing,
            tiled=tiled,
        )
    return str(path)


def vertical(directory):
    """Constant six-metre correction, with one central missing node."""
    path = Path(directory) / 'vertical.tif'
    with tifffile.TiffWriter(path) as writer:
        _page(
            writer,
            'vertical',
            1.0,
            np.full((9, 9), 6, dtype=np.float32),
            ['geoid_undulation'],
            'VERTICAL_OFFSET_GEOGRAPHIC_TO_VERTICAL',
            missing=True,
        )
    return str(path)


def global_vertical(directory, duplicated_endpoint=False):
    """A column-quadratic global field with a nonperiodic five-column child."""
    path = Path(directory) / 'global-vertical.tif'
    width = 361 if duplicated_endpoint else 360
    columns = np.arange(width, dtype=np.float32)
    values = np.broadcast_to(columns * columns, (3, width))
    child = np.broadcast_to(1000 + np.arange(5, dtype=np.float32) ** 2, (3, 5))
    with tifffile.TiffWriter(path) as writer:
        _page(
            writer,
            'global',
            1.0,
            values,
            ['geoid_undulation'],
            'VERTICAL_OFFSET_GEOGRAPHIC_TO_VERTICAL',
            origin=(-180.0, 1.0),
        )
        _page(
            writer,
            'child',
            1.0,
            child,
            ['geoid_undulation'],
            'VERTICAL_OFFSET_GEOGRAPHIC_TO_VERTICAL',
            parent='global',
            origin=(0.0, 1.0),
        )
    return str(path)


def mixed(directory, shift):
    """A narrow 3D main grid inside a horizontal-plus-height fallback."""
    path = Path(directory) / 'mixed.tif'
    horizontal_values = np.zeros((9, 9, 2), dtype=np.float32)
    horizontal_values[:, :, 1] = shift * 3600
    geographic_values = np.zeros((9, 9, 3), dtype=np.float32)
    geographic_values[:, :, 1] = shift * 3600
    geographic_values[:, :, 2] = 7
    with tifffile.TiffWriter(path) as writer:
        _page(
            writer,
            'horizontal',
            1.0,
            horizontal_values,
            ['latitude_offset', 'longitude_offset'],
            'HORIZONTAL_OFFSET',
        )
        _page(
            writer,
            'geographic',
            shift,
            geographic_values,
            ['latitude_offset', 'longitude_offset', 'ellipsoidal_height_offset'],
            'GEOGRAPHIC_3D_OFFSET',
        )
        _page(
            writer,
            'height',
            1.0,
            np.full((9, 9), 10, dtype=np.float32),
            ['ellipsoidal_height_offset'],
            'ELLIPSOIDAL_HEIGHT_OFFSET',
        )
    return str(path)


def build(kind, missing=False, parent_missing=False, shift=1 / 4096):
    """Return the temporary-directory owner with its generated reader resource."""
    owner = tempfile.TemporaryDirectory(prefix='gometry-grid-request-')
    if kind == 'vertical':
        path = vertical(owner.name)
    elif kind in {'global-vertical', 'global-vertical-duplicate'}:
        path = global_vertical(owner.name, kind == 'global-vertical-duplicate')
    elif kind == 'mixed':
        path = mixed(owner.name, shift)
    else:
        path = horizontal(
            owner.name, missing, parent_missing, shift, tiled=kind == 'tiled'
        )
    return owner, path
