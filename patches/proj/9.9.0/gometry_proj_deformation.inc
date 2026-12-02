int gometry_proj_deformation_phase(PJ *p, int phase,
                                   GometryProjGridPhase &out) {
    auto q = static_cast<deformationData *>(p->opaque);
    if (!((phase == 0 && !q->grids.empty()) ||
          (phase == 2 && !q->hgrids.empty()) ||
          (phase == 3 && !q->vgrids.empty())))
        return -5;
    out.lookup_frame = 2;
    out.reference_input = 1;
    out.time_model = 2;
    out.time_known = 1;
    out.time_parameters[0] = q->dt;
    out.time_parameters[1] = q->t_epoch;
    return 1;
}

int gometry_proj_deformation_visit(PJ *p, int phase, const double *window,
                                   GometryProjGridNodeVisitor node,
                                   GometryProjGridCellVisitor cell,
                                   void *data) {
    auto q = static_cast<deformationData *>(p->opaque);
    if (phase == 2 && !q->hgrids.empty()) {
        const auto policy = [](const HorizontalShiftGrid *grid,
                               GometryGridPolicy &out) {
            out.family = 1;
            out.interpolation = 2;
            grid->gometry_support_bands(out.bands);
            out.compensate_nt = false;
            out.scale[0] = out.scale[1] = 0.001;
            out.inverse_mode = 5;
            out.inverse_iterations = gometry_deformation_iterations;
            out.inverse_tolerance = gometry_deformation_tolerance;
            return true;
        };
        const auto select = [&](double x,
                                double y) -> const HorizontalShiftGrid * {
            for (const auto &set : q->hgrids)
                if (const auto grid = set->gridAt(x, y))
                    return grid;
            return nullptr;
        };
        const int status = gometry_grid::visit(
            p->ctx, q->hgrids, window, gometry_grid_relative_tolerance, node,
            cell, data, policy, select);
        if (status == -4)
            gometry_grid::reopen_changed(p->ctx, q->hgrids);
        return status;
    }
    if (phase == 3 && !q->vgrids.empty()) {
        const auto policy = [](const VerticalShiftGrid *grid,
                               GometryGridPolicy &out) {
            out.family = 2;
            out.interpolation = 4;
            out.bands[2] = grid->gometry_support_band();
            out.scale[2] = 0.001;
            out.inverse_mode = 5;
            out.inverse_iterations = gometry_deformation_iterations;
            out.inverse_tolerance = gometry_deformation_tolerance;
            return true;
        };
        const auto select = [&](double x,
                                double y) -> const VerticalShiftGrid * {
            for (const auto &set : q->vgrids)
                if (const auto grid = set->gridAt(x, y))
                    return grid;
            return nullptr;
        };
        const int status = gometry_grid::visit(
            p->ctx, q->vgrids, window, 0, node, cell, data, policy, select);
        if (status == -4)
            gometry_grid::reopen_changed(p->ctx, q->vgrids);
        return status;
    }
    if (phase != 0 || q->grids.empty())
        return -5;
    const auto policy = [&](const GenericShiftGrid *grid,
                            GometryGridPolicy &out) {
        out.family = 3;
        out.interpolation = 5;
        if (!gometry_velocity_samples(p, grid, out.bands[0], out.bands[1],
                                      out.bands[2]))
            return false;
        for (auto &scale : out.scale)
            scale = 0.001;
        out.inverse_mode = 5;
        out.inverse_iterations = gometry_deformation_iterations;
        out.inverse_tolerance = gometry_deformation_tolerance;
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

PJ *gometry_proj_deformation_lookup(PJ *p) noexcept {
    return static_cast<deformationData *>(p->opaque)->cart;
}
