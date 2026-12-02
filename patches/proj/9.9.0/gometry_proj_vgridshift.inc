int gometry_proj_vgridshift_phase(PJ *p, int phase, GometryProjGridPhase &out) {
    auto q = static_cast<vgridshiftData *>(p->opaque);
    if (phase != 0)
        return -5;
    out.reference_input = 1;
    out.time_known = 1;
    if (q->t_final != 0 && q->t_epoch != 0) {
        out.time_model = 1;
        out.time_parameters[0] = q->t_epoch;
        out.time_parameters[1] = q->t_final;
    }
    if (q->error_code_in_defer_grid_opening)
        return -1;
    return q->defer_grid_opening ? -2 : 1;
}

int gometry_proj_vgridshift_visit(PJ *p, int phase, const double *window,
                                  GometryProjGridNodeVisitor node,
                                  GometryProjGridCellVisitor cell, void *data) {
    auto q = static_cast<vgridshiftData *>(p->opaque);
    if (phase != 0)
        return -5;
    if (q->defer_grid_opening)
        return -2;
    if (q->error_code_in_defer_grid_opening)
        return -1;
    if (q->grids.empty())
        return gometry_grid::identity(window, 2, cell, data);
    const auto policy = [&](const VerticalShiftGrid *grid,
                            GometryGridPolicy &out) {
        out.family = 2;
        out.interpolation = 4;
        out.bands[2] = grid->gometry_support_band();
        out.scale[2] = q->forward_multiplier;
        out.vertical_multiplier = q->forward_multiplier;
        out.inverse_mode = 3;
        return true;
    };
    const auto select = [&](double x, double y) -> const VerticalShiftGrid * {
        for (const auto &set : q->grids)
            if (const auto grid = set->gridAt(x, y))
                return grid;
        return nullptr;
    };
    const int status = gometry_grid::visit(p->ctx, q->grids, window, 0, node,
                                           cell, data, policy, select);
    if (status == -4)
        gometry_grid::reopen_changed(p->ctx, q->grids);
    return status;
}
