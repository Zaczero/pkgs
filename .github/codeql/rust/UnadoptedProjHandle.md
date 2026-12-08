# Raw PROJ handle unadopted or destroyed with mismatched destructor

Allocating `proj_sys` C functions return caller-owned raw pointers (`PJ*`,
`PJ_OBJ_LIST*`, `PROJ_STRING_LIST`, `PROJ_CRS_INFO**`, `PROJ_UNIT_INFO**`,
`PJ_AREA*`, etc.) whose cleanup belongs to a specific `proj_*_destroy` family.
Because raw pointers are `Copy`, forgetting to adopt a return into its RAII
wrapper or passing it to a mismatched destructor compiles silently and leaks or
corrupts PROJ memory.

## Recommendation

Immediately adopt every allocating `proj_sys` return into its matching RAII
owner (`OwnedPj::try_from_owned`, `ProjObjList::try_from_owned`,
`OwnedProjStringList::try_from_owned`, `OwnedCrsInfoList::from_owned`,
`OwnedCelestialBodyList::from_owned`, `OwnedUnitList::from_owned`, etc.) before
any fallible operation or early return.
