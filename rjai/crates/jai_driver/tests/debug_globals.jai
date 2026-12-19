#load "debug_global_state.jai";

#program_export "main" main :: () -> s32 #c_call {
    return UpdateGame() - 64;
}
