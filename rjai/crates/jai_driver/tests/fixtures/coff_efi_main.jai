#no_reset #program_export "efi_marker"
efi_marker: u64 = 0x1234_5678;

#program_export
EfiMain :: (loaded_image: *void, system_table: *void) -> u64 #c_call {
    if efi_marker == 0x1234_5678 return 0;
    return 1;
}
