/**
 * @name Raw PROJ handle unadopted or destroyed with mismatched destructor
 * @description Allocating `proj_sys` C APIs return raw caller-owned pointers
 *              that must flow into their matching RAII owner or `proj_*_destroy`
 *              function.
 * @kind problem
 * @problem.severity error
 * @precision high
 * @id pkgs/rust/unadopted-proj-handle
 * @tags correctness
 *       external/cwe/cwe-401
 */

import CPythonContracts

/** A `proj_sys` C API function or test double declaring an allocating PROJ call. */
private predicate projAllocatingCall(Call call, string family) {
  exists(Function target, string name |
    target = resolvedFunction(call) and
    target.getCanonicalPath().matches("%proj_sys::%") and
    name = target.getName().getText() and
    (
      name =
        [
          "proj_create", "proj_create_crs_to_crs_from_pj", "proj_coordinate_metadata_create",
          "proj_normalize_for_visualization", "proj_crs_promote_to_3D", "proj_crs_demote_to_2D",
          "proj_crs_get_coordinate_system", "proj_crs_get_coordoperation", "proj_crs_get_datum",
          "proj_crs_get_datum_ensemble", "proj_crs_get_geodetic_crs",
          "proj_crs_get_horizontal_datum", "proj_crs_get_sub_crs",
          "proj_concatoperation_get_step", "proj_datum_ensemble_get_member",
          "proj_get_ellipsoid", "proj_get_prime_meridian", "proj_get_source_crs",
          "proj_get_target_crs", "proj_list_get", "proj_trans_get_last_used_operation"
        ] and
      family = "PJ"
      or
      name =
        [
          "proj_create_from_name", "proj_create_operations", "proj_get_non_deprecated",
          "proj_identify"
        ] and
      family = "PJ_OBJ_LIST"
      or
      name =
        [
          "proj_get_authorities_from_database", "proj_get_codes_from_database",
          "proj_get_geoid_models_from_database"
        ] and
      family = "PROJ_STRING_LIST"
      or
      name = "proj_get_crs_info_list_from_database" and family = "PROJ_CRS_INFO_LIST"
      or
      name = "proj_get_celestial_body_list_from_database" and family = "PROJ_CELESTIAL_BODY_LIST"
      or
      name = "proj_get_units_from_database" and family = "PROJ_UNIT_LIST"
      or
      name = "proj_area_create" and family = "PJ_AREA"
      or
      name = "proj_create_operation_factory_context" and family = "PJ_OPERATION_FACTORY_CONTEXT"
      or
      name = "proj_get_crs_list_parameters_create" and family = "PROJ_CRS_LIST_PARAMETERS"
      or
      name = ["proj_context_create", "gometry_proj_context_create"] and family = "PJ_CONTEXT"
    )
  )
}

/** A call that adopts ownership of or destroys a raw PROJ handle of `family`. */
private predicate projAdoptingCall(Call call, Expr handleArg, string family) {
  exists(Function target, string path |
    target = resolvedFunction(call) and
    path = target.getCanonicalPath() and
    handleArg = call.getSyntacticPositionalArgument(0) and
    (
      (
        path.matches("%OwnedPj>::from_owned") or
        path.matches("%OwnedPj>::try_from_owned") or
        path.matches("%proj_sys::proj_destroy")
      ) and
      family = "PJ"
      or
      (
        path.matches("%ProjObjList>::from_owned") or
        path.matches("%ProjObjList>::try_from_owned") or
        path.matches("%proj_sys::proj_list_destroy")
      ) and
      family = "PJ_OBJ_LIST"
      or
      (
        path.matches("%OwnedProjStringList>::from_owned") or
        path.matches("%OwnedProjStringList>::try_from_owned") or
        path.matches("%proj_sys::proj_string_list_destroy")
      ) and
      family = "PROJ_STRING_LIST"
      or
      (
        path.matches("%OwnedCrsInfoList>::from_owned") or
        path.matches("%proj_sys::proj_crs_info_list_destroy")
      ) and
      family = "PROJ_CRS_INFO_LIST"
      or
      (
        path.matches("%OwnedCelestialBodyList>::from_owned") or
        path.matches("%proj_sys::proj_celestial_body_list_destroy")
      ) and
      family = "PROJ_CELESTIAL_BODY_LIST"
      or
      (
        path.matches("%OwnedUnitList>::from_owned") or
        path.matches("%proj_sys::proj_unit_list_destroy")
      ) and
      family = "PROJ_UNIT_LIST"
      or
      path.matches("%proj_sys::proj_area_destroy") and family = "PJ_AREA"
      or
      path.matches("%proj_sys::proj_operation_factory_context_destroy") and
      family = "PJ_OPERATION_FACTORY_CONTEXT"
      or
      path.matches("%proj_sys::proj_get_crs_list_parameters_destroy") and
      family = "PROJ_CRS_LIST_PARAMETERS"
      or
      path.matches("%proj_sys::proj_context_destroy") and family = "PJ_CONTEXT"
    )
  )
}

/** Constructors that adopt a raw handle directly into an RAII struct field. */
private predicate directRaiiOwnerConstructor(Callable callable, string family) {
  exists(string path | path = callable.(Function).getCanonicalPath() |
    path.matches("%ProjArea>::new") and family = "PJ_AREA"
    or
    path.matches("%ProjOperationFactoryContext>::new") and family = "PJ_OPERATION_FACTORY_CONTEXT"
    or
    path.matches("%ProjCrsListParameters>::new") and family = "PROJ_CRS_LIST_PARAMETERS"
    or
    (path.matches("%ProjContext>::new%") or path.matches("%proj_env::context_create")) and
    family = "PJ_CONTEXT"
  )
}

private module ProjHandleConfig implements DataFlow::ConfigSig {
  predicate isSource(DataFlow::Node source) { projAllocatingCall(source.asExpr(), _) }

  predicate isSink(DataFlow::Node sink) { projAdoptingCall(_, sink.asExpr(), _) }

  predicate isAdditionalFlowStep(DataFlow::Node node1, DataFlow::Node node2) {
    // Follow `NonNull::new(raw)` and `?` / `Some(...)` unwrapping into `from_owned(non_null, ...)`.
    exists(Call call |
      resolvedFunction(call).getCanonicalPath() = "<core::ptr::non_null::NonNull>::new" and
      node1.asExpr() = call.getSyntacticPositionalArgument(0) and
      node2.asExpr() = call
    )
    or
    exists(MethodCall call |
      call.(MethodCallExpr).getIdentifier().getText() in [
          "cast", "cast_const", "cast_mut", "ok_or", "ok_or_else", "unwrap", "expect"
        ] and
      node1.asExpr() = call.getReceiver() and
      node2.asExpr() = call
    )
    or
    exists(TryExpr attempt |
      node1.asExpr() = attempt.getExpr() and
      node2.asExpr() = attempt
    )
    or
    // Handle `let Some(ptr) = NonNull::new(raw) else { ... };`
    exists(LetStmt letStmt, TupleStructPat pat, IdentPat ident |
      node1.asExpr() = letStmt.getInitializer() and
      pat = letStmt.getPat() and
      ident = pat.getField(0) and
      node2.asPat() = ident
    )
    or
    // Handle `if let Some(ptr) = NonNull::new(raw) { ... }`
    exists(LetExpr letExpr, TupleStructPat pat, IdentPat ident |
      node1.asExpr() = letExpr.getScrutinee() and
      pat = letExpr.getPat() and
      ident = pat.getField(0) and
      node2.asPat() = ident
    )
  }
}

private module ProjHandleFlow = DataFlow::Global<ProjHandleConfig>;

from Call alloc, string allocFamily, AstNode reportNode, string message
where
  projAllocatingCall(alloc, allocFamily) and
  not directRaiiOwnerConstructor(alloc.getEnclosingCallable(), allocFamily) and
  (
    // Mismatched destructor or RAII owner family.
    exists(Call adopt, Expr handleArg, string adoptFamily, DataFlow::Node s, DataFlow::Node t |
      projAdoptingCall(adopt, handleArg, adoptFamily) and
      adoptFamily != allocFamily and
      s.asExpr() = alloc and
      t.asExpr() = handleArg and
      ProjHandleFlow::flow(s, t) and
      reportNode = adopt and
      message =
        "This " + adoptFamily + " adoption/destroyer consumes a " + allocFamily +
          " handle returned by $@."
    )
    or
    // Unadopted raw handle (leaked or never passed to a matching owner/destructor).
    not exists(Call adopt, Expr handleArg, string adoptFamily, DataFlow::Node s, DataFlow::Node t |
      projAdoptingCall(adopt, handleArg, adoptFamily) and
      adoptFamily != allocFamily and
      s.asExpr() = alloc and
      t.asExpr() = handleArg and
      ProjHandleFlow::flow(s, t)
    ) and
    not exists(Call adopt, Expr handleArg, DataFlow::Node s, DataFlow::Node t |
      projAdoptingCall(adopt, handleArg, allocFamily) and
      s.asExpr() = alloc and
      t.asExpr() = handleArg and
      ProjHandleFlow::flow(s, t)
    ) and
    reportNode = alloc and
    message =
      "This $@ returns a raw " + allocFamily +
        " handle that never flows to a matching RAII owner or destructor."
  )
select reportNode, message, alloc, "PROJ allocation"
