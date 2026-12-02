int gometry_proj_gridshift_phase(PJ *p, int phase, GometryProjGridPhase &out) {
    auto q = static_cast<gridshiftData *>(p->opaque);
    out.time_known = 1; // this owner has no conditional time bracket
    if (q->m_defer_grid_opening)
        return -2;
    if (q->m_error_code_in_defer_grid_opening)
        return -1;
    if (phase < 0 || phase > 1 || (phase == 1 && q->m_auxGridType.empty()))
        return -5;
    out.activation = phase == 1 ? 1 : 0; // only after a non-GEOGRAPHIC_3D main
    out.lookup_frame = phase == 1 ? 1 : 0; // main output, otherwise stage input
    out.offset[0] = q->m_offsetX;
    out.offset[1] = q->m_offsetY;
    out.reference_input = 1;
    return 1;
}

int gometry_proj_gridshift_visit(PJ *p, int phase, const double *window,
                                 GometryProjGridNodeVisitor node,
                                 GometryProjGridCellVisitor cell, void *data) {
    auto q = static_cast<gridshiftData *>(p->opaque);
    if (q->m_defer_grid_opening)
        return -2;
    if (q->m_error_code_in_defer_grid_opening)
        return -1;
    const auto &type = phase == 0 ? q->m_mainGridType : q->m_auxGridType;
    if (phase < 0 || phase > 1 || type.empty())
        return -5;
    std::string selectedType = type;
    const auto policy = [&](const GenericShiftGrid *grid,
                            GometryGridPolicy &out) {
        const auto info = q->prepareGridInfo(p->ctx, selectedType, grid);
        if (!info)
            return false;
        out.family = 3;
        out.type = selectedType.c_str();
        out.interpolation = info->bilinearInterpolation ? 2 : 3;
        out.bands[0] = info->idxSampleX;
        out.bands[1] = info->idxSampleY;
        out.bands[2] = info->idxSampleZ;
        if (!info->eastingNorthingOffset)
            out.scale[0] = out.scale[1] = M_PI / (180.0 * 3600.0);
        out.offset[0] = q->m_offsetX;
        out.offset[1] = q->m_offsetY;
        out.inverse_mode = phase == 1 || info->idxSampleX < 0
                               ? 3
                               : (info->bilinearInterpolation ? 2 : 1);
        out.inverse_iterations =
            info->bilinearInterpolation ? MAX_ITERATIONS : 1;
        out.inverse_tolerance = TOL;
        return true;
    };
    const auto select = [&](double x, double y) {
        GenericShiftGridSet *set = nullptr;
        if (phase == 0)
            return q->selectMainGrid(PJ_XYZ{x, y, 0}, set, selectedType);
        selectedType = type;
        return q->findGrid(type, PJ_XYZ{x, y, 0}, set);
    };
    const int status = gometry_grid::visit(p->ctx, q->m_grids, window, 0, node,
                                           cell, data, policy, select);
    if (status == -4) {
        q->m_cacheGridInfo.clear();
        bool projected;
        if (!gometry_grid::reopen_changed(p->ctx, q->m_grids) ||
            !q->checkGridTypes(p, projected))
            q->m_error_code_in_defer_grid_opening =
                PROJ_ERR_INVALID_OP_FILE_NOT_FOUND_OR_INVALID;
    }
    return status;
}
