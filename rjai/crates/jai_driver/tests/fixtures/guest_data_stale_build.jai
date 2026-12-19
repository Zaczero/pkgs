#import "Compiler";
#run {
    child := compiler_create_workspace();
    compiler_begin_intercept(child, .SKIP_EXPRESSIONS_WITHOUT_NOTES);
    add_build_file("child.jai", child);
    selected, donor: *Code_Procedure_Body;
    edited := false;
    while true {
        m := compiler_wait_for_message();
        if !m compiler_report("intercept closed before completion");
        if m.kind == .TYPECHECKED {
            for (cast(*Message_Typechecked) m).procedure_bodies {
                if it.expression.header.name == "selected" selected = it.expression;
                if it.expression.header.name == "donor" donor = it.expression;
            }
        }
        if m.kind == .PHASE && (cast(*Message_Phase) m).phase == .TYPECHECKED_ALL_WE_CAN && !edited {
            if !selected || !donor compiler_report("missing original/donor issuance");
            selected.block = donor.block;
            compiler_modify_procedure(child, selected);
            edited = true;
        }
        if m.kind == .COMPLETE break;
    }
    if !edited compiler_report("never issued edit");
    compiler_end_intercept(child);
}
