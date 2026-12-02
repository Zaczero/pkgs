"""Actual parent/child grid data shared by native-phase and source-bank controls."""

import tempfile
from pathlib import Path

import numpy as np
import tifffile


def child_grid(write_page, field):
    """Write two real native readers, returning their uniquely owned directory."""
    owner = tempfile.TemporaryDirectory(prefix='gometry-grid-child-')
    path = Path(owner.name) / 'child.tif'
    parent = np.zeros((5, 5, 2), dtype=np.float32)
    child = np.zeros((3, 3, 2), dtype=np.float32)
    if field == 'continuous_child':
        child[1, 1, 0] = 3600 / 1024
    elif field == 'jump':
        child[:, :, 0] = 3600
    elif field == 'mixed_child':
        child[:, :, 0] = np.array([0, 450, 900], dtype=np.float32)
    elif field != 'equal':
        raise ValueError(f'unknown child field: {field}')
    descriptions = ['latitude_offset', 'longitude_offset']
    with tifffile.TiffWriter(path) as writer:
        write_page(
            writer,
            'parent',
            1.0,
            parent,
            descriptions,
            'HORIZONTAL_OFFSET',
            origin=(-2.0, 2.0),
        )
        write_page(
            writer,
            'child',
            0.5,
            child,
            descriptions,
            'HORIZONTAL_OFFSET',
            parent='parent',
            origin=(0.0, 1.0),
        )
    return owner, str(path)


def island_grid(write_page, fold):
    """Two defined children separated by nodata, with equal or folding translations."""
    owner = tempfile.TemporaryDirectory(prefix='gometry-grid-islands-')
    path = Path(owner.name) / 'islands.tif'
    parent = np.full((5, 5, 2), -9999, dtype=np.float32)
    left = np.zeros((3, 3, 2), dtype=np.float32)
    right = left.copy()
    if fold:
        right[:, :, 1] = -2.5 * 3600
    descriptions = ['latitude_offset', 'longitude_offset']
    with tifffile.TiffWriter(path) as writer:
        write_page(
            writer,
            'parent',
            1.0,
            parent,
            descriptions,
            'HORIZONTAL_OFFSET',
            missing=True,
            origin=(-2.0, 2.0),
        )
        for name, west, values in [('left', -1.5, left), ('right', 1.0, right)]:
            write_page(
                writer,
                name,
                0.25,
                values,
                descriptions,
                'HORIZONTAL_OFFSET',
                parent='parent',
                origin=(west, 0.25),
            )
    return owner, str(path)


def adaptive_alabama(write_page, zero, missing):
    """Real catalog-named NADCON data for the CRS factory's Alabama alternative."""
    owner = tempfile.TemporaryDirectory(prefix='gometry-adaptive-alabama-')
    path = Path(owner.name) / 'us_noaa_alhpgn.tif'
    values = np.zeros((9, 9, 2), dtype=np.float32)
    if not zero:
        values[:, :, 0] = 3600 / 4096
    with tifffile.TiffWriter(path) as writer:
        write_page(
            writer,
            'alabama',
            1.0,
            values,
            ['latitude_offset', 'longitude_offset'],
            'HORIZONTAL_OFFSET',
            missing=missing,
            origin=(-91.0, 36.0),
        )
    return owner, str(path)


def adaptive_no_fallback(write_page):
    """Two actual catalog alternatives whose readers exceed their nomination areas."""
    owner = tempfile.TemporaryDirectory(prefix='gometry-adaptive-choice-gap-')
    values = np.zeros((9, 9, 2), dtype=np.float32)
    for name in ['us_noaa_alhpgn.tif', 'us_noaa_azhpgn.tif']:
        path = Path(owner.name) / name
        with tifffile.TiffWriter(path) as writer:
            write_page(
                writer,
                name,
                10.0,
                values,
                ['latitude_offset', 'longitude_offset'],
                'HORIZONTAL_OFFSET',
                origin=(-135.0, 60.0),
            )
    return owner, str(Path(owner.name) / 'us_noaa_alhpgn.tif')
