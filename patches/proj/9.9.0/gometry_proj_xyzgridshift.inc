int gometry_proj_xyzgridshift_phase(PJ *p, int phase,
                                    GometryProjGridPhase &out) {
    auto q = static_cast<xyzgridshiftData *>(p->opaque);
    if (phase != 0)
        return -5;
    if (q->error_code_in_defer_grid_opening)
        return -1;
    out.lookup_frame = 2; // actual internal Cartesian-to-geodetic lookup
    out.reference_input = q->grid_ref_is_input;
    return q->defer_grid_opening ? -2 : 1;
}

int gometry_proj_xyzgridshift_visit(PJ *p, int phase, const double *window,
                                    GometryProjGridNodeVisitor node,
                                    GometryProjGridCellVisitor cell,
                                    void *data) {
    auto q = static_cast<xyzgridshiftData *>(p->opaque);
    if (phase != 0)
        return -5;
    if (q->defer_grid_opening)
        return -2;
    if (q->error_code_in_defer_grid_opening)
        return -1;
    const auto policy = [&](const GenericShiftGrid *grid,
                            GometryGridPolicy &out) {
        out.family = 3;
        out.interpolation = 5;
        if (!gometry_xyz_samples(p, grid, out.bands[0], out.bands[1],
                                 out.bands[2]))
            return false;
        for (auto &scale : out.scale)
            scale = q->multiplier;
        out.inverse_mode = q->grid_ref_is_input ? 4 : 1;
        out.inverse_iterations =
            q->grid_ref_is_input ? gometry_xyz_grid_iterations : 1;
        out.inverse_tolerance = gometry_xyz_grid_squared_tolerance;
        return true;
    };
    const auto select = [&](double x, double y) {
        GenericShiftGridSet *set = nullptr;
        return pj_find_generic_grid(q->grids, PJ_LP{x, y}, set);
    };
    const int status = gometry_grid::visit(p->ctx, q->grids, window, 0, node,
                                           cell, data, policy, select);
    if (status == -4)
        gometry_grid::reopen_changed(p->ctx, q->grids);
    return status;
}

PJ *gometry_proj_xyzgridshift_lookup(PJ *p) noexcept {
    return static_cast<xyzgridshiftData *>(p->opaque)->cart;
}
