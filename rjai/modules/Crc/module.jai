#scope_export;

CRC64_ECMA_POLY :: cast(u64) 4823603603198064275;

// CRC-64-ECMA-182 (non-reflected). Check value for "123456789" is 0x6c40df5f0b497347.
crc64 :: (value: string) -> u64 {
    crc: u64 = 0;
    for i: 0..value.count-1 {
        crc = crc ^ (cast(u64) value[i] << 56);
        for bit: 0..7 {
            if (crc & (cast(u64) 1 << 63)) != 0 crc = ((crc & ((cast(u64) 1 << 63) - 1)) << 1) ^ CRC64_ECMA_POLY;
            else crc = crc << 1;
        }
    }
    return crc;
}

// CRC-32/ISO-HDLC (aka CRC-32, PKZip, Ethernet, zlib). Reflected poly 0xEDB88320,
// init/xorout 0xFFFFFFFF. Check value for "123456789" is 0xCBF43926.
crc32 :: (value: string) -> u32 { return crc32(value, 0); }

// Pass a previous finalized checksum to continue it (zero for a new stream).
crc32 :: (value: string, previous: u32) -> u32 #no_abc #no_aoc {
    crc := ~previous;
    for byte: value crc = (crc >> 8) ^ CRC32_TABLE[(crc ^ cast(u32) byte) & 255];
    return ~crc;
}

#scope_file
CRC32_TABLE :: #run crc32_table();
crc32_table :: () -> [256]u32 {
    table: [256]u32;
    for i: 0..255 {
        crc := cast(u32) i;
        for 0..7 crc = (crc >> 1) ^ (ifx (crc & 1) != 0 then cast(u32) 0xedb88320 else 0);
        table[i] = crc;
    }
    return table;
}
