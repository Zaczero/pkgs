PHDRS { rw PT_LOAD FLAGS(6); dyn PT_DYNAMIC FLAGS(6); }
SECTIONS {
 . = 0x10000;
 .dynamic : { *(.dynamic) } :rw :dyn
 .init_array : { *(.init_array) } :rw
 .data.rel.ro : { *(.data.rel.ro) } :rw
 .data.rel.ro.custom : { *(.data.rel.ro.custom) } :rw
}
