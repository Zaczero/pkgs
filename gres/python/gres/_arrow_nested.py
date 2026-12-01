"""Rewrite selected packed Arrow columns without exposing values masked by their parent."""

from __future__ import annotations

from dataclasses import dataclass
from typing import TYPE_CHECKING, TypeAlias

from gres._lib import parent_selection

if TYPE_CHECKING:
    from collections.abc import Callable, Iterator

    from arro3.core import Array, Field

    from gres.errors import Error

# None is a list element, distinct from every possible struct field name.
FieldPath: TypeAlias = tuple[str | None, ...]


def leaves(field: Field, path: FieldPath) -> Iterator[tuple[FieldPath, Field]]:
    """Treat extension data as an atomic value, even when its physical storage is nested."""
    from arro3.core import DataType

    if b'ARROW:extension:name' not in field.metadata:
        if DataType.is_struct(field.type):
            for child in field.type.fields or ():
                yield from leaves(child, (*path, child.name))
            return
        if DataType.is_large_list(field.type) or DataType.is_list(field.type):
            item = field.type.value_field
            assert item is not None
            yield from leaves(item, (*path, None))
            return
    yield path, field


@dataclass(frozen=True, slots=True)
class ColumnConversion:
    field: Field
    apply: Callable[[Array], Array]


def _selection(a: Array) -> tuple[Array | None, Array | None]:
    if not a.null_count:
        return None, None
    from arro3.core import Array

    pair = parent_selection(*a.__arrow_c_array__())
    assert pair is not None
    return (Array.from_arrow_pycapsule(*pair[0]), Array.from_arrow_pycapsule(*pair[1]))  # pyright: ignore[reportUnknownMemberType] - arro3 capsule arguments are unannotated.


def _visible(a: Array, indices: Array | None) -> Array:
    return a if indices is None else a.take(indices)  # pyright: ignore[reportUnknownMemberType] - arro3 also accepts untyped buffers.


def rewrite(
    field: Field,
    path: FieldPath,
    replacements: dict[FieldPath, ColumnConversion],
    *,
    failure: type[Error] | None = None,
) -> ColumnConversion | None:
    """Compile a replacement tree once per schema. Unaffected children reuse their buffers."""
    from arro3.core import (
        DataType,
        list_array,  # pyright: ignore[reportUnknownVariableType] - arro3 also accepts untyped Python buffers.
        list_flatten,
        list_offsets,
        struct_array,  # pyright: ignore[reportUnknownVariableType] - same buffer overload.
        struct_field,
    )

    if path in replacements:
        return replacements[path]
    if not any(p[: len(path)] == path for p in replacements):
        return None
    if DataType.is_struct(field.type):
        children = field.type.fields or []
        plans = [
            rewrite(child, (*path, child.name), replacements, failure=failure)
            for child in children
        ]
        fields = [
            plan.field if plan else f for f, plan in zip(children, plans, strict=True)
        ]
        target = field.with_type(DataType.struct(fields))

        def convert_struct(a: Array) -> Array:
            mask, indices = _selection(a)
            parts = [struct_field(a, i) for i in range(len(fields))]
            for i, plan in enumerate(plans):
                if plan:
                    child = _visible(parts[i], indices)
                    if (
                        failure is not None
                        and not plan.field.nullable
                        and child.null_count > a.null_count
                    ):
                        raise failure(
                            f'NULL in nonnullable Arrow field {plan.field.name!r}'
                        )
                    parts[i] = plan.apply(child)
            return struct_array(parts, fields=fields, type=target, mask=mask)

        return ColumnConversion(target, convert_struct)
    item = field.type.value_field
    assert item is not None
    plan = rewrite(item, (*path, None), replacements, failure=failure)
    assert plan is not None
    target = field.with_type(
        (DataType.large_list if DataType.is_large_list(field.type) else DataType.list)(
            plan.field
        )
    )

    def convert_list(a: Array) -> Array:
        mask, indices = _selection(a)
        # NULL lists may own nonempty offset ranges. Drop those ranges before
        # flattening so a hidden WKB payload never reaches a geometry parser.
        visible = _visible(a, indices)
        items = list_flatten(visible)
        if failure is not None and not plan.field.nullable and items.null_count:
            raise failure(f'NULL in nonnullable Arrow element {plan.field.name!r}')
        return list_array(
            list_offsets(visible),
            plan.apply(items),
            type=target,
            mask=mask,
        )

    return ColumnConversion(target, convert_list)
