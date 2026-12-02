#ifndef GOMETRY_PROJ_GRID_SUPPORT_HPP
#define GOMETRY_PROJ_GRID_SUPPORT_HPP

// Shared stencil admission and bounded domain traversal for the actual readers.
// Selection remains gridAt(): the traversal subdivides at every native
// ownership boundary before querying it, including zero-dimensional boundary
// strata.
#include "gometry_proj_grid.h"
#include "grids.hpp"
#include "proj_internal.h"
#include <algorithm>
#include <cmath>
#include <limits>
#include <type_traits>
#include <vector>

constexpr double gometry_grid_relative_tolerance = 1e-5;
constexpr int gometry_xyz_grid_iterations = 10;
constexpr double gometry_xyz_grid_squared_tolerance = 1e-10;
constexpr int gometry_deformation_iterations = 10;
constexpr double gometry_deformation_tolerance = 1e-8;

struct GometryGridStencil {
    int x = 0, y = 0, x2 = 0, y2 = 0, size = 2;
    double fx = 0, fy = 0;

    void biquadratic(int width, int height) {
        if ((fx <= 0.5 && x > 0) || x + 2 == width) {
            --x;
            fx += 1;
        }
        if ((fy <= 0.5 && y > 0) || y + 2 == height) {
            --y;
            fy += 1;
        }
        size = 3;
    }
};

// Fractional pixel positions, before any biquadratic half-pixel shift.
// The edge tolerance is PROJ's original horizontal/generic interpolation rule.
inline bool gometry_grid_stencil(double x, double y, int width, int height,
                                 GometryGridStencil &s) {
    const auto axis = [](double value, int length, int &index,
                         double &fraction) {
        index =
            std::isnan(value) ? 0 : static_cast<int32_t>(lround(floor(value)));
        fraction = value - index;
        if (index < 0) {
            if (index != -1 ||
                !(fraction > 1 - 10 * gometry_grid_relative_tolerance))
                return false;
            ++index;
            fraction = 0;
        } else if (index + 1 >= length) {
            if (index + 1 != length ||
                !(fraction < 10 * gometry_grid_relative_tolerance))
                return false;
            --index;
            fraction = 1;
        }
        return true;
    };
    if (!axis(x, width, s.x, s.fx) || !axis(y, height, s.y, s.fy))
        return false;
    s.x2 = s.x + 1;
    s.y2 = s.y + 1;
    return true;
}

inline bool gometry_vertical_stencil(double x, double y, int width, int height,
                                     bool wrap, GometryGridStencil &s) {
    s.x = static_cast<int>(lround(floor(x)));
    s.y = static_cast<int>(lround(floor(y)));
    if (s.x < 0 || s.x >= width || s.y < 0 || s.y >= height)
        return false;
    s.fx = x - s.x;
    s.fy = y - s.y;
    s.x2 = s.x + 1 < width ? s.x + 1 : (wrap ? 0 : width - 1);
    s.y2 = std::min(s.y + 1, height - 1);
    return true;
}

// The three-sample owner uses truncation and edge replication, rather than the
// horizontal/generic shift owner's interpolation-edge tolerance.
inline void gometry_three_sample_stencil(double x, double y, int width,
                                         int height, GometryGridStencil &s) {
    s.x = static_cast<int>(x);
    s.y = static_cast<int>(y);
    s.x2 = std::min(s.x + 1, width - 1);
    s.y2 = std::min(s.y + 1, height - 1);
    s.fx = x - s.x;
    s.fy = y - s.y;
}

// Vertical execution and activation traversal share the actual pixel-space
// wrap. Its longitude period is width * resX, including duplicated endpoints.
inline double gometry_vertical_x(double longitude,
                                 const NS_PROJ::ExtentAndRes &extent,
                                 int width) {
    double x = (longitude - extent.west) * extent.invResX;
    if (longitude < extent.west) {
        if (extent.fullWorldLongitude())
            x = fmod(fmod(x + width, width) + width, width);
        else
            x = (longitude + 2 * M_PI - extent.west) * extent.invResX;
    } else if (longitude > extent.east) {
        if (extent.fullWorldLongitude())
            x = fmod(fmod(x + width, width) + width, width);
        else
            x = (longitude - 2 * M_PI - extent.west) * extent.invResX;
    }
    return x;
}

inline void gometry_vertical_coordinates(double longitude, double latitude,
                                         const NS_PROJ::ExtentAndRes &extent,
                                         int width, double &x, double &y) {
    x = gometry_vertical_x(longitude, extent, width);
    y = (latitude - extent.south) * extent.invResY;
}

inline void
gometry_three_sample_coordinates(double longitude, double latitude,
                                 const NS_PROJ::ExtentAndRes &extent, double &x,
                                 double &y) {
    x = (longitude - extent.west) * extent.invResX;
    if (longitude < extent.west)
        x = (longitude + 2 * M_PI - extent.west) * extent.invResX;
    else if (longitude > extent.east)
        x = (longitude - 2 * M_PI - extent.west) * extent.invResX;
    y = (latitude - extent.south) * extent.invResY;
}

struct GometryGridPolicy {
    int family;
    int interpolation;
    const char *type = "";
    int bands[3] = {-1, -1, -1};
    double scale[3] = {1, 1, 1};
    double offset[3] = {0, 0, 0};
    bool compensate_nt = true;
    double vertical_multiplier = 1;
    int inverse_mode = 0;
    int inverse_iterations = 0;
    double inverse_tolerance = 0;
};

namespace gometry_grid {
using namespace NS_PROJ;

inline int kind(const HorizontalShiftGrid *) { return 1; }
inline int kind(const VerticalShiftGrid *) { return 2; }
inline int kind(const GenericShiftGrid *) { return 3; }

inline double longitude_period(const VerticalShiftGrid *grid) {
    const auto &extent = grid->extentAndRes();
    return extent.fullWorldLongitude() ? grid->width() * extent.resX : 0;
}
inline double longitude_period(const HorizontalShiftGrid *) { return 0; }
inline double longitude_period(const GenericShiftGrid *) { return 0; }

inline bool read(const HorizontalShiftGrid &grid, int x, int y,
                 const GometryGridPolicy &policy, float *out, unsigned &valid) {
    return grid.gometry_support_value(x, y, policy.compensate_nt, out[0],
                                      out[1], valid);
}
inline bool read(const VerticalShiftGrid &grid, int x, int y,
                 const GometryGridPolicy &policy, float *out, unsigned &valid) {
    if (!grid.valueAt(x, y, out[2]))
        return false;
    valid = grid.isNodata(out[2], policy.vertical_multiplier) ? 0 : 4;
    return true;
}
inline bool read(const GenericShiftGrid &grid, int x, int y,
                 const GometryGridPolicy &policy, float *out, unsigned &valid) {
    valid = 0;
    for (int sample = 0; sample < 3; ++sample) {
        if (policy.bands[sample] < 0)
            continue;
        bool nodata = false;
        if (!grid.valuesAt(x, y, 1, 1, 1, &policy.bands[sample], &out[sample],
                           nodata))
            return false;
        if (!nodata && std::isfinite(out[sample]))
            valid |= 1U << sample;
    }
    return true;
}

template <class Grid> struct Node {
    const Grid *grid;
    int parent;
    int depth;
};

template <class Grid>
void collect(const Grid *grid, int parent, int depth,
             std::vector<Node<Grid>> &out) {
    const int ordinal = static_cast<int>(out.size());
    out.push_back({grid, parent, depth});
    for (const auto &child : grid->gometry_children())
        collect(child.get(), ordinal, depth + 1, out);
}

inline void cut(std::vector<double> &cuts, double value, double low,
                double high) {
    if (value >= low && value <= high)
        cuts.push_back(value);
}

inline void unique(std::vector<double> &cuts) {
    std::sort(cuts.begin(), cuts.end());
    cuts.erase(std::unique(cuts.begin(), cuts.end()), cuts.end());
}

struct Interval {
    double low, high;
    bool open;
    double probe() const {
        // Opposite signs make the sum safe and the difference potentially
        // overflowing; like signs make the difference safe.
        return std::signbit(low) != std::signbit(high)
                   ? (low + high) * 0.5
                   : low + (high - low) * 0.5;
    }
};

// Isolated cut coordinates carry exact native tie/epsilon ownership. Open
// rectangles alone would miss a child selected only on its closed boundary.
inline std::vector<Interval> strata(const std::vector<double> &cuts) {
    std::vector<Interval> result;
    for (size_t i = 0; i < cuts.size(); ++i) {
        result.push_back({cuts[i], cuts[i], false});
        if (i + 1 < cuts.size() && cuts[i] < cuts[i + 1])
            result.push_back({cuts[i], cuts[i + 1], true});
    }
    return result;
}

inline int identity(const double *window, int family,
                    GometryProjGridCellVisitor on_cell, void *data) {
    std::vector<double> xs{window[0], window[2]}, ys{window[1], window[3]};
    unique(xs);
    unique(ys);
    GometryProjGridCell cell{};
    cell.name = "";
    cell.type_ = "";
    cell.reader = -1;
    cell.family = family;
    cell.interpolation = 1; // an empty optional H/V list executes as identity
    for (const auto &y : strata(ys)) {
        for (const auto &x : strata(xs)) {
            cell.region[0] = x.low;
            cell.region[1] = y.low;
            cell.region[2] = x.high;
            cell.region[3] = y.high;
            cell.open_axes = (x.open ? 1 : 0) | (y.open ? 2 : 0);
            if (on_cell && !on_cell(&cell, data))
                return 0;
        }
    }
    return 1;
}

template <class Grid>
void ownership_cuts(const std::vector<Node<Grid>> &nodes, const double *window,
                    double epsilon_factor, std::vector<double> &xs,
                    std::vector<double> &ys) {
    for (const auto &node : nodes) {
        const auto &extent = node.grid->extentAndRes();
        const double epsilon = (extent.resX + extent.resY) * epsilon_factor;
        if (extent.north + epsilon < window[1] ||
            extent.south - epsilon > window[3])
            continue;
        bool overlaps_x = extent.fullWorldLongitude();
        for (int turn = extent.isGeographic ? -1 : 0;
             !overlaps_x && turn <= (extent.isGeographic ? 1 : 0); ++turn) {
            const double shift = turn * 2 * M_PI;
            overlaps_x = extent.east + epsilon + shift >= window[0] &&
                         extent.west - epsilon + shift <= window[2];
        }
        if (!overlaps_x)
            continue;
        cut(ys, extent.south - epsilon, window[1], window[3]);
        cut(ys, extent.north + epsilon, window[1], window[3]);
        if (!extent.fullWorldLongitude()) {
            for (int turn = extent.isGeographic ? -1 : 0;
                 turn <= (extent.isGeographic ? 1 : 0); ++turn) {
                cut(xs, extent.west - epsilon + turn * 2 * M_PI, window[0],
                    window[2]);
                cut(xs, extent.east + epsilon + turn * 2 * M_PI, window[0],
                    window[2]);
            }
        }
    }
}

inline void pixel_cuts(std::vector<double> &cuts, double low, double high,
                       double origin, double resolution, int count,
                       bool quadratic, bool vertical) {
    // Only the requested source window is traversed, never the whole raster.
    const double first = std::max(0.0, floor((low - origin) / resolution) - 1);
    const double last = std::min(static_cast<double>(count - 1),
                                 ceil((high - origin) / resolution) + 1);
    if (first <= last) {
        for (int i = static_cast<int>(first); i <= static_cast<int>(last);
             ++i) {
            cut(cuts, origin + i * resolution, low, high);
            if (quadratic)
                cut(cuts, origin + (i + 0.5) * resolution, low, high);
        }
    }
    if (!vertical) {
        cut(cuts, origin - 10 * gometry_grid_relative_tolerance * resolution,
            low, high);
        cut(cuts,
            origin +
                (count - 1 + 10 * gometry_grid_relative_tolerance) * resolution,
            low, high);
    }
}

inline void vertical_pixel_cuts(std::vector<double> &cuts, double low,
                                double high, const VerticalShiftGrid &grid) {
    const auto &extent = grid.extentAndRes();
    cut(cuts, extent.west, low, high);
    cut(cuts, extent.east, low, high);
    // Start in the requested copy, not at a fixed number of world turns.
    // Query the same pixel coordinate as execution at each activation. Fence
    // its neighboring binary64 positions as well, preserving native ties when
    // the source-coordinate addition rounds to either side of the transition.
    for (double cursor = low; cursor < high;) {
        const double x = gometry_vertical_x(cursor, extent, grid.width());
        double next = cursor + (floor(x) + 1 - x) * extent.resX;
        if (!(next > cursor))
            next = std::nextafter(cursor, high);
        if (next > high)
            break;
        cut(cuts, std::nextafter(next, -HUGE_VAL), low, high);
        cut(cuts, next, low, high);
        const double after = std::nextafter(next, HUGE_VAL);
        cut(cuts, after, low, high);
        cursor = after;
    }
}

template <class Grid>
bool full_world_vertical_cuts(std::vector<double> &, double, double,
                              const Grid &) {
    return false;
}
inline bool full_world_vertical_cuts(std::vector<double> &cuts, double low,
                                     double high,
                                     const VerticalShiftGrid &grid) {
    if (!grid.extentAndRes().fullWorldLongitude())
        return false;
    vertical_pixel_cuts(cuts, low, high, grid);
    return true;
}

template <class Grid>
bool stencil(const Grid &grid, const GometryGridPolicy &policy, double x,
             double y, GometryGridStencil &s) {
    const auto &e = grid.extentAndRes();
    if (policy.family == 2) {
        double gx, gy;
        gometry_vertical_coordinates(x, y, e, grid.width(), gx, gy);
        return gometry_vertical_stencil(gx, gy, grid.width(), grid.height(),
                                        e.fullWorldLongitude(), s);
    }
    if (policy.interpolation == 5) {
        double gx, gy;
        gometry_three_sample_coordinates(x, y, e, gx, gy);
        gometry_three_sample_stencil(gx, gy, grid.width(), grid.height(), s);
        return true;
    }
    if (e.isGeographic) {
        const double epsilon =
            (e.resX + e.resY) * gometry_grid_relative_tolerance;
        if (x < e.west - epsilon)
            x += 2 * M_PI;
        else if (x > e.east + epsilon)
            x -= 2 * M_PI;
    }
    double gx = (x - e.west) / e.resX;
    const double gy = (y - e.south) / e.resY;
    if (!gometry_grid_stencil(gx, gy, grid.width(), grid.height(), s))
        return false;
    if (policy.interpolation == 3)
        s.biquadratic(grid.width(), grid.height());
    return true;
}

template <class List, class Policy, class Select>
int visit(PJ_CONTEXT *ctx, const List &list, const double *window,
          double epsilon_factor, GometryProjGridNodeVisitor on_node,
          GometryProjGridCellVisitor on_cell, void *data, Policy policy_for,
          Select select) {
    using Grid = typename std::remove_reference<
        decltype(*list.front()->grids().front())>::type;
    std::vector<Node<Grid>> nodes;
    for (const auto &set : list)
        for (const auto &root : set->grids())
            collect(root.get(), -1, 0, nodes);
    for (size_t i = 0; i < nodes.size(); ++i) {
        const auto &node = nodes[i];
        const auto &e = node.grid->extentAndRes();
        const auto &type = node.grid->metadataItem("TYPE");
        GometryProjGridNode view{
            node.grid->name().c_str(),
            type.c_str(),
            node.depth,
            static_cast<int>(i),
            node.parent,
            node.grid->width(),
            node.grid->height(),
            e.isGeographic,
            node.grid->isNullGrid(),
            {e.west, e.south, e.east, e.north, e.resX, e.resY},
            longitude_period(node.grid)};
        if (on_node && !on_node(&view, data))
            return 0;
    }
    std::vector<double> xs{window[0], window[2]}, ys{window[1], window[3]};
    ownership_cuts(nodes, window, epsilon_factor, xs, ys);
    unique(xs);
    unique(ys);
    for (const auto &yr : strata(ys)) {
        for (const auto &xr : strata(xs)) {
            auto grid = select(xr.probe(), yr.probe());
            GometryProjGridCell cell{};
            cell.type_ = "";
            cell.family = kind(grid);
            cell.reader = -1;
            cell.region[0] = xr.low;
            cell.region[1] = yr.low;
            cell.region[2] = xr.high;
            cell.region[3] = yr.high;
            cell.open_axes = (xr.open ? 1 : 0) | (yr.open ? 2 : 0);
            if (!grid || grid->isNullGrid()) {
                cell.name = grid ? grid->name().c_str() : "";
                cell.interpolation = grid ? 1 : 0;
                cell.status = grid ? 0 : 1;
                if (on_cell && !on_cell(&cell, data))
                    return 0;
                continue;
            }
            GometryGridPolicy policy{};
            if (!policy_for(grid, policy))
                return -1;
            const auto &e = grid->extentAndRes();
            const auto selected = std::find_if(
                nodes.begin(), nodes.end(),
                [&](const Node<Grid> &entry) { return entry.grid == grid; });
            cell.reader = static_cast<int>(selected - nodes.begin());
            cell.longitude_period = longitude_period(grid);
            const double selected_extent[]{e.west,  e.south, e.east,
                                           e.north, e.resX,  e.resY};
            std::copy(selected_extent, selected_extent + 6, cell.extent);
            cell.raster_size[0] = grid->width();
            cell.raster_size[1] = grid->height();
            std::vector<double> px{xr.low, xr.high}, py{yr.low, yr.high};
            if (!full_world_vertical_cuts(px, xr.low, xr.high, *grid)) {
                for (int turn = e.isGeographic ? -1 : 0;
                     turn <= (e.isGeographic ? 1 : 0); ++turn)
                    pixel_cuts(px, xr.low, xr.high, e.west + turn * 2 * M_PI,
                               e.resX, grid->width(), policy.interpolation == 3,
                               policy.family == 2);
            }
            pixel_cuts(py, yr.low, yr.high, e.south, e.resY, grid->height(),
                       policy.interpolation == 3, policy.family == 2);
            unique(px);
            unique(py);
            for (const auto &by : strata(py)) {
                if (yr.open && !by.open &&
                    (by.low == yr.low || by.low == yr.high))
                    continue;
                for (const auto &bx : strata(px)) {
                    if (xr.open && !bx.open &&
                        (bx.low == xr.low || bx.low == xr.high))
                        continue;
                    cell.name = grid->name().c_str();
                    cell.type_ = policy.type;
                    cell.region[0] = bx.low;
                    cell.region[1] = by.low;
                    cell.region[2] = bx.high;
                    cell.region[3] = by.high;
                    cell.open_axes = (bx.open ? 1 : 0) | (by.open ? 2 : 0);
                    cell.family = policy.family;
                    cell.interpolation = policy.interpolation;
                    cell.geographic = e.isGeographic;
                    cell.inverse_mode = policy.inverse_mode;
                    cell.inverse_iterations = policy.inverse_iterations;
                    cell.inverse_tolerance = policy.inverse_tolerance;
                    std::copy(policy.bands, policy.bands + 3, cell.bands);
                    std::copy(policy.scale, policy.scale + 3, cell.scale);
                    std::copy(policy.offset, policy.offset + 3, cell.offset);
                    GometryGridStencil support;
                    cell.valid = 0;
                    cell.status = 0;
                    if (!stencil(*grid, policy, bx.probe(), by.probe(),
                                 support)) {
                        cell.status = 1;
                    } else {
                        cell.indices[0] = support.x;
                        cell.indices[1] = support.y;
                        cell.indices[2] = cell.indices[3] = support.size;
                        unsigned required = 0;
                        for (int sample = 0; sample < 3; ++sample)
                            if (policy.bands[sample] >= 0)
                                required |= 1U << sample;
                        for (int row = 0; row < support.size; ++row) {
                            for (int col = 0; col < support.size; ++col) {
                                const int index = row * support.size + col;
                                const int ix = (policy.family == 2 ||
                                                policy.interpolation == 5) &&
                                                       col == 1
                                                   ? support.x2
                                                   : support.x + col;
                                const int iy = (policy.family == 2 ||
                                                policy.interpolation == 5) &&
                                                       row == 1
                                                   ? support.y2
                                                   : support.y + row;
                                cell.node_indices[2 * index] = ix;
                                cell.node_indices[2 * index + 1] = iy;
                                unsigned valid = 0;
                                if (!read(*grid, ix, iy, policy,
                                          cell.values + 3 * index, valid)) {
                                    cell.status = 3;
                                } else if ((valid & required) != required) {
                                    cell.status = std::max(cell.status, 2);
                                }
                                cell.valid |= valid << (3 * index);
                            }
                        }
                    }
                    if (grid->hasChanged())
                        return -4; // no borrowed pointer is used after return
                    if (on_cell && !on_cell(&cell, data))
                        return 0;
                    if (cell.status == 3)
                        return -1;
                }
            }
        }
    }
    (void)ctx;
    return 1;
}

template <class Grid> bool changed(const Grid *grid) {
    if (grid->hasChanged())
        return true;
    for (const auto &child : grid->gometry_children())
        if (changed(child.get()))
            return true;
    return false;
}

// Called only after the bounded visit has returned and destroyed its views.
template <class List> bool reopen_changed(PJ_CONTEXT *ctx, const List &list) {
    bool success = true;
    for (const auto &set : list) {
        bool replacement = false;
        for (const auto &root : set->grids())
            replacement = replacement || changed(root.get());
        if (replacement)
            success = set->reopen(ctx) && success;
    }
    return success;
}
} // namespace gometry_grid
#endif
