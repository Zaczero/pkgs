module asm ".pushsection \22.init_array\22,\22awR\22,%progbits,unique,1\0A.quad 0\0A.popsection"
module asm ".pushsection \22.read_only\22,\22aR\22,%progbits\0A.byte 19\0A.popsection"
@canonical = hidden global i8 17, section ".data.rel.ro"
@custom = hidden global i8 23, section ".data.rel.ro.custom"
@llvm.used = appending global [2 x ptr] [ptr @canonical, ptr @custom], section "llvm.metadata"
define void @_start() { ret void }
