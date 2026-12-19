#module_parameters (N: s32);
score :: (bonus: s32) -> s32 #expand { return N + bonus; }

#scope_file
hidden_score :: () -> s32 { return 73; }
