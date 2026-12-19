#scope_export;

#import "Basic";
Basic :: #import "Basic";
Math :: #import "Math";
Sort :: #import "Sort";

Border_Direction :: enum u8 {
    WEST  :: 0;
    SOUTH :: 1;
    EAST  :: 2;
    NORTH :: 3;
}

// Leaves use their positive finite size as weight; internal weights
// are the sum of descendants. Children and the display array retain insertion
// order while the layout algorithm may rank weights for better aspect ratios.
Treemap_Node :: struct {
    name: string;
    parent: *Treemap_Node;
    children: [..] *Treemap_Node;
    size: float64;
    user_data_pointer: *void;
    user_data_s64: s64;

    // Keep aggregate scale and normalized sum separate so finite leaf weights
    // never have to be multiplied into an overflowing absolute total.
    layout_weight: float64;
    layout_weight_scale: float64;
    weight_is_cached: bool;
}

Treemap :: struct {
    root: *Treemap_Node;
    nodes: [..] *Treemap_Node;
    dirty := true;
    revision: u64;
}

Treemap_Border_Proc :: #type (
    corner: Math.Vector2,
    outer_dimensions: Math.Vector2,
    node: *Treemap_Node,
    parent: *Display_Node,
    border: *[4] float
);

Display_Node :: struct {
    node: *Treemap_Node;
    parent: *Display_Node;
    children: [..] *Display_Node;
    corner: Math.Vector2;
    size: Math.Vector2;
    border: [4] float;
    layout_area: float64;
}

Treemap_Display :: struct {
    source: *Treemap;
    nodes: [..] Display_Node;
    dimensions: Math.Vector2;
    border_proc: Treemap_Border_Proc;
    source_revision: u64;
    dirty := true;
}

add_node :: (treemap: *Treemap, name: string, parent: *Treemap_Node = null) -> *Treemap_Node {
    if !parent && treemap.root {
        Basic.assert(false, "A Treemap can have only one root node.");
        return null;
    }

    if !treemap.nodes.allocator.proc treemap.nodes.allocator = context.allocator;
    node := New(Treemap_Node, allocator = treemap.nodes.allocator);
    node.name = name;
    node.parent = parent;
    array_add(*treemap.nodes, node);

    if parent {
        array_add(*parent.children, node);
    } else {
        treemap.root = node;
    }

    treemap.dirty = true;
    return node;
}

init_treemap_display :: (treemap: *Treemap) -> Treemap_Display {
    recompute_if_dirty(treemap);

    display: Treemap_Display;
    display.source = treemap;
    display.source_revision = treemap.revision;
    array_reserve(*display.nodes, treemap.nodes.count);
    if treemap.root {
        append_display_node(*display, treemap.root, null);
    }
    return display;
}

recompute_if_dirty :: (treemap: *Treemap) {
    changed := treemap.dirty;
    if treemap.root {
        recompute_node_weight(treemap.root, *changed);
    }
    if changed treemap.revision += 1;
    treemap.dirty = false;
}

recompute_if_dirty :: (
    display: *Treemap_Display,
    dimensions: Math.Vector2,
    border_proc: Treemap_Border_Proc = null
) {
    if !display.source return;
    recompute_if_dirty(display.source);

    source_changed := display.source_revision != display.source.revision;
    changed := display.dirty ||
        source_changed ||
        display.dimensions.x != dimensions.x ||
        display.dimensions.y != dimensions.y ||
        display.border_proc != border_proc;
    if !changed return;

    if display.dirty || display.nodes.count != display.source.nodes.count {
        for *node: display.nodes array_reset(*node.children);
        array_reset_keeping_memory(*display.nodes);
        array_reserve(*display.nodes, display.source.nodes.count);
        if display.source.root {
            append_display_node(display, display.source.root, null);
        }
    }
    display.dimensions = dimensions;
    display.border_proc = border_proc;
    display.source_revision = display.source.revision;
    display.dirty = false;

    if !display.source.root return;
    root := find_display_node(display, display.source.root);
    if !root return;
    root.corner = .{0, 0};
    root.size = dimensions;
    layout_display_node(display, root);
}

// The caller owns node names; these routines release only module allocations.
deinit_treemap :: (treemap: *Treemap) {
    for node: treemap.nodes {
        array_reset(*node.children);
        free(node, treemap.nodes.allocator);
    }
    array_reset(*treemap.nodes);
    treemap.root = null;
    treemap.dirty = true;
    treemap.revision += 1;
}

deinit_treemap_display :: (display: *Treemap_Display) {
    for *node: display.nodes array_reset(*node.children);
    array_reset(*display.nodes);
    display.source = null;
    display.dirty = true;
}

#scope_module;

append_display_node :: (
    display: *Treemap_Display,
    source: *Treemap_Node,
    parent: *Display_Node
) -> *Display_Node {
    node := array_add(*display.nodes);
    node.node = source;
    node.parent = parent;
    if parent array_add(*parent.children, node);
    for source.children append_display_node(display, it, node);
    return node;
}

find_display_node :: (display: *Treemap_Display, source: *Treemap_Node) -> *Display_Node {
    for *display.nodes if it.node == source return it;
    return null;
}

recompute_node_weight :: (node: *Treemap_Node, changed: *bool) {
    scale: float64;
    weight: float64;
    if node.children.count > 0 {
        for node.children {
            recompute_node_weight(it, changed);
            if it.layout_weight_scale > scale scale = it.layout_weight_scale;
        }
        if scale > 0 {
            // Each term is relative to the largest descendant leaf; the sum
            // is bounded by the leaf count rather than by their magnitudes.
            for node.children {
                weight += it.layout_weight * (it.layout_weight_scale / scale);
            }
        }
    } else if Math.is_finite(node.size) && node.size > 0 {
        scale = node.size;
        weight = 1;
    }

    if !node.weight_is_cached ||
        node.layout_weight != weight ||
        node.layout_weight_scale != scale {
        changed.* = true;
        node.layout_weight = weight;
        node.layout_weight_scale = scale;
        node.weight_is_cached = true;
    }
}

layout_display_node :: (display: *Treemap_Display, node: *Display_Node) {
    node.border = .[0, 0, 0, 0];
    if display.border_proc {
        display.border_proc(node.corner, node.size, node.node, node.parent, *node.border);
    }

    clamp_node_border(node);
    west := node.border[cast(int)Border_Direction.WEST];
    south := node.border[cast(int)Border_Direction.SOUTH];
    east := node.border[cast(int)Border_Direction.EAST];
    north := node.border[cast(int)Border_Direction.NORTH];

    x := node.corner.x + west;
    y := node.corner.y + south;
    width := node.size.x - west - east;
    height := node.size.y - south - north;
    if width < 0 width = 0;
    if height < 0 height = 0;

    layout_children(node.children, x, y, width, height);
    for node.children layout_display_node(display, it);
}

clamp_node_border :: (node: *Display_Node) {
    for *node.border if it.* < 0 it.* = 0;
    width := node.size.x;
    height := node.size.y;

    if node.border[cast(int)Border_Direction.WEST] > width node.border[cast(int)Border_Direction.WEST] = width;
    width -= node.border[cast(int)Border_Direction.WEST];
    if node.border[cast(int)Border_Direction.EAST] > width node.border[cast(int)Border_Direction.EAST] = width;

    if node.border[cast(int)Border_Direction.SOUTH] > height node.border[cast(int)Border_Direction.SOUTH] = height;
    height -= node.border[cast(int)Border_Direction.SOUTH];
    if node.border[cast(int)Border_Direction.NORTH] > height node.border[cast(int)Border_Direction.NORTH] = height;
}

layout_children :: (
    children: []*Display_Node,
    x: float,
    y: float,
    width: float,
    height: float
) {
    if children.count == 0 return;

    sorted: [..] *Display_Node;
    defer array_free(sorted);
    array_reserve(*sorted, children.count);
    maximum_scale: float64 = 0;
    for children {
        it.corner = .{x, y};
        it.size = .{0, 0};
        it.layout_area = 0;
        if it.node.layout_weight_scale > maximum_scale {
            maximum_scale = it.node.layout_weight_scale;
        }
    }

    if maximum_scale <= 0 || width <= 0 || height <= 0 return;

    total_weight: float64 = 0;
    // Normalize every sibling against the largest descendant scale before
    // summing; raw finite weights can overflow when added directly.
    for children {
        if it.node.layout_weight_scale > 0 {
            it.layout_area = it.node.layout_weight *
                (it.node.layout_weight_scale / maximum_scale);
            if it.layout_area > 0 {
                total_weight += it.layout_area;
                array_add(*sorted, it);
            }
        }
    }
    if total_weight <= 0 return;

    Sort.quick_sort(sorted, display_node_weight_descending);

    total_area := cast(float64) width * cast(float64) height;
    assigned_area: float64 = 0;
    for index: 0..sorted.count-1 {
        if index == sorted.count - 1 {
            sorted[index].layout_area = total_area - assigned_area;
        } else {
            sorted[index].layout_area =
                total_area * sorted[index].layout_area / total_weight;
            assigned_area += sorted[index].layout_area;
        }
    }

    squarify_children(sorted, x, y, width, height);
}

display_node_weight_descending :: (left: *Display_Node, right: *Display_Node) -> s64 {
    if left.layout_area > right.layout_area return -1;
    if left.layout_area < right.layout_area return 1;
    return 0;
}

squarify_children :: (
    children: []*Display_Node,
    x: float,
    y: float,
    width: float,
    height: float
) {
    row: [..] *Display_Node;
    defer array_free(row);
    remaining_x := x;
    remaining_y := y;
    remaining_width := width;
    remaining_height := height;
    index := 0;

    while index < children.count {
        item := children[index];
        row_area := display_row_area(row);
        if row.count == 0 || worst_row_aspect(row, item.layout_area,
                                               min(remaining_width, remaining_height))
            <= worst_row_aspect(row, -1, min(remaining_width, remaining_height)) {
            array_add(*row, item);
            index += 1;
        } else {
            layout_display_row(row, *remaining_x, *remaining_y,
                               *remaining_width, *remaining_height, row_area, false);
            array_reset_keeping_memory(*row);
        }
    }

    if row.count > 0 {
        layout_display_row(row, *remaining_x, *remaining_y,
                           *remaining_width, *remaining_height,
                           display_row_area(row), true);
    }
}

display_row_area :: (row: []*Display_Node) -> float64 {
    result: float64 = 0;
    for row result += it.layout_area;
    return result;
}

worst_row_aspect :: (row: []*Display_Node, extra_area: float64, short_side: float) -> float64 {
    total := display_row_area(row);
    if extra_area >= 0 total += extra_area;
    if total <= 0 || short_side <= 0 return 0;

    minimum := total;
    maximum: float64 = 0;
    for row {
        if it.layout_area < minimum minimum = it.layout_area;
        if it.layout_area > maximum maximum = it.layout_area;
    }
    if extra_area > 0 {
        if extra_area < minimum minimum = extra_area;
        if extra_area > maximum maximum = extra_area;
    }

    short_squared := cast(float64) short_side * short_side;
    total_squared := total * total;
    return max(short_squared * maximum / total_squared,
               total_squared / (short_squared * minimum));
}

layout_display_row :: (
    row: []*Display_Node,
    x: *float,
    y: *float,
    width: *float,
    height: *float,
    area: float64,
    final_row: bool
) {
    if row.count == 0 || area <= 0 || width.* <= 0 || height.* <= 0 return;

    if width.* >= height.* {
        strip_width := cast(float) (area / cast(float64) height.*);
        if final_row strip_width = width.*;
        if strip_width > width.* strip_width = width.*;
        remaining_height := height.*;
        strip_y := y.*;
        for index: 0..row.count-1 {
            item_height := cast(float) (row[index].layout_area / cast(float64) strip_width);
            if index == row.count - 1 || item_height > remaining_height {
                item_height = remaining_height;
            }
            row[index].corner = .{x.*, strip_y};
            row[index].size = .{strip_width, item_height};
            strip_y += item_height;
            remaining_height -= item_height;
        }
        x.* += strip_width;
        width.* -= strip_width;
        if width.* < 0 width.* = 0;
    } else {
        strip_height := cast(float) (area / cast(float64) width.*);
        if final_row strip_height = height.*;
        if strip_height > height.* strip_height = height.*;
        remaining_width := width.*;
        strip_x := x.*;
        for index: 0..row.count-1 {
            item_width := cast(float) (row[index].layout_area / cast(float64) strip_height);
            if index == row.count - 1 || item_width > remaining_width {
                item_width = remaining_width;
            }
            row[index].corner = .{strip_x, y.*};
            row[index].size = .{item_width, strip_height};
            strip_x += item_width;
            remaining_width -= item_width;
        }
        y.* += strip_height;
        height.* -= strip_height;
        if height.* < 0 height.* = 0;
    }
}
