"""One ownership transfer across two separately linked Arrow consumers."""

from concurrent.futures import ThreadPoolExecutor
from threading import Barrier

import pytest
from gres._lib import parent_selection


def test_shared_arrow_capsules_are_borrowed_then_consumed_once() -> None:
    gm = pytest.importorskip('gometry')
    point = gm.Point(1.0, 2.0)
    source = gm.GeometryArray([point])
    schema, array = source.__arrow_c_array__()
    # Gometry can inspect this exact requested schema without taking its owner.
    source.__arrow_c_array__(schema)
    start = Barrier(2, timeout=10)

    class Provider:
        def __arrow_c_array__(self, requested_schema: object = None):
            return schema, array

    def take_in_gometry() -> bool:
        start.wait()
        try:
            imported = gm.from_arrow(Provider())
        except TypeError as error:
            if 'already released' not in str(error):
                raise
            return False
        assert imported[0] == point
        return True

    with ThreadPoolExecutor(max_workers=1) as pool:
        other = pool.submit(take_in_gometry)
        start.wait()
        try:
            assert parent_selection(schema, array) is None  # No null parent rows.
        except ValueError as error:
            if 'schema already consumed' not in str(error):
                raise
            gres_won = False
        else:
            gres_won = True
        assert gres_won != other.result(timeout=10)

    # The borrowed read must now reject the released schema, whoever moved it.
    with pytest.raises(TypeError, match='requested_schema does not match'):
        source.__arrow_c_array__(schema)
