// The private Pipeline/Step owners lend their actual execution sequence.
bool gometry_proj_walk_pipeline(PJ *p, PJ_DIRECTION direction, int candidate,
                                int depth, const double *bounds,
                                GometryProjStageVisitor visitor, void *data) {
    const auto pipeline = static_cast<Pipeline *>(p->opaque);
    const auto visit = [&](const Step &step) {
        const auto dir =
            step.pj->inverted ? pj_opposite_direction(direction) : direction;
        if (direction == PJ_FWD ? step.omit_fwd : step.omit_inv)
            return gometry_proj_walk_omitted(step.pj, dir, candidate, depth,
                                             bounds, visitor, data);
        return gometry_proj_walk_stage(step.pj, dir, candidate, depth, bounds,
                                       visitor, data);
    };
    if (direction == PJ_FWD) {
        for (const auto &step : pipeline->steps)
            if (!visit(step))
                return false;
    } else {
        for (auto step = pipeline->steps.rbegin();
             step != pipeline->steps.rend(); ++step)
            if (!visit(*step))
                return false;
    }
    return true;
}
