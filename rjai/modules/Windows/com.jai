// Win64 COM ABI: guiddef.h, unknwn.h, winerror.h and winnt.h.
HRESULT :: s32;
S_OK : HRESULT : 0;
E_NOINTERFACE : HRESULT : -2147467262;
E_POINTER : HRESULT : -2147467261;
LUID :: struct { LowPart: u32; HighPart: s32; }
GUID :: struct {
    Data1: u32;
    Data2, Data3: u16;
    Data4: [8]u8;
}

// Parse canonical 8-4-4-4-12 UUIDs (either hex case). The first three fields
// are native integers, not a byte copy of the network-order UUID. Invalid
// text returns GUID_NULL. Use *uid(IFace_UUID) for an immediate REFIID;
// store the value in your own variable if retaining its address.
uid :: (text: string) -> GUID {
    if text.count != 36 return .{};
    result: GUID;
    digit := 0;
    for i: 0..35 {
        c := text[i];
        if i == 8 || i == 13 || i == 18 || i == 23 {
            if c != 45 return .{};
            continue;
        }
        n: u32;
        if c >= 48 && c <= 57 n = cast(u32)c - 48;
        else if c >= 65 && c <= 70 n = cast(u32)c - 55;
        else if c >= 97 && c <= 102 n = cast(u32)c - 87;
        else return .{};
        if digit < 8 result.Data1 = result.Data1 * 16 + n;
        else if digit < 12 result.Data2 = result.Data2 * 16 + cast(u16)n;
        else if digit < 16 result.Data3 = result.Data3 * 16 + cast(u16)n;
        else {
            index := (digit - 16) / 2;
            result.Data4[index] = result.Data4[index] * 16 + cast(u8)n;
        }
        digit += 1;
    }
    return result;
}

IUnknown_UUID :: "00000000-0000-0000-c000-000000000046";
IUnknown :: struct { lpVtbl: *IUnknown_VTable; }
IUnknown_VTable :: struct {
    QueryInterface: #type (self: *IUnknown, iid: *GUID, object: **void) -> HRESULT #c_call;
    AddRef: #type (self: *IUnknown) -> u32 #c_call;
    Release: #type (self: *IUnknown) -> u32 #c_call;
}

// Receivers must be live. QueryInterface success and each AddRef transfer
// one reference to the caller. Release consumes it; its count is diagnostic.
IUnknown_QueryInterface :: (self: *IUnknown, iid: *GUID, object: **void) -> HRESULT {
    if !object return E_POINTER;
    if !self || !iid { object.* = null; return E_POINTER; }
    return self.lpVtbl.QueryInterface(self, iid, object);
}
IUnknown_AddRef :: (self: *IUnknown) -> u32 { return self.lpVtbl.AddRef(self); }
IUnknown_Release :: (self: *IUnknown) -> u32 { return self.lpVtbl.Release(self); }
