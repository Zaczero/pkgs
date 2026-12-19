PHDRS { rw PT_LOAD FLAGS(6); seal PT_GNU_RELRO FLAGS(4); }
SECTIONS {
 . = 0x10000;
 .data.rel.ro : { *(.data.rel.ro) } :rw :seal
 .read_only : { *(.read_only) } :rw :seal
 .data.rel.ro.custom : { *(.data.rel.ro.custom) } :rw
}
