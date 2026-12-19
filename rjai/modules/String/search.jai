// Search normalized, counted bytes. Reversing the logical view lets both
// directions use the same critical factorization without copying either input.
#scope_module;

search_byte :: (s: string, index: int, $reverse: bool) -> u8 {
    #if reverse return s[s.count-1-index];
    else return s[index];
}

// Crochemore–Perrin maximal suffix in either alphabet order. Return the
// starting index of the suffix and its period, not the preceding index.
maximal_suffix :: (s: string, $reverse: bool, descending: bool) -> int, int {
    best := 0; next := 1; offset := 0; period := 1;
    while offset < s.count-next {
        a := search_byte(s, best+offset, reverse);
        b := search_byte(s, next+offset, reverse);
        if a == b {
            offset += 1;
            if offset == period { next += period; offset = 0; }
        } else if (a > b) != descending {
            next += offset+1;
            period = next-best;
            offset = 0;
        } else {
            best = next; next += 1; period = 1; offset = 0;
        }
    }
    return best, period;
}

SHORT_NEEDLE_LIMIT :: 16;
Search_Factor :: struct { cut, period, overlap: int; }

prepare_search :: (pat: string, $reverse: bool) -> Search_Factor {
    if pat.count <= SHORT_NEEDLE_LIMIT return .{};
    cut, period := maximal_suffix(pat, reverse, false);
    other, other_period := maximal_suffix(pat, reverse, true);
    if other > cut { cut = other; period = other_period; }
    // If the suffix period also covers the prefix, its overlap survives a
    // period shift. Otherwise any full right match permits a long shift.
    overlap := pat.count-period;
    for i: 0..cut-1 {
        if search_byte(pat,i,reverse) != search_byte(pat,period+i,reverse) {
            overlap = 0;
            period = max(cut, pat.count-cut+1);
            break;
        }
    }
    return .{cut, period, overlap};
}

// start and result are offsets in the logical view. The short verification
// has bounded cost; the two-way loop is linear even on periodic inputs.
search_bytes :: (text: string, pat: string, start: int, $reverse: bool) -> int {
    if start > text.count-pat.count return -1;
    return search_prepared(text, pat, start, reverse, prepare_search(pat, reverse));
}

search_prepared :: (text: string, pat: string, start: int, $reverse: bool, factor: Search_Factor) -> int {
    pos := start;
    last := text.count-pat.count;
    if pos > last return -1;
    if pat.count <= SHORT_NEEDLE_LIMIT {
        tip := pat.count-1;
        tail := search_byte(pat, tip, reverse);
        while pos <= last {
            if search_byte(text, pos+tip, reverse) == tail {
                i := 0;
                while i < tip && search_byte(text,pos+i,reverse) == search_byte(pat,i,reverse) i += 1;
                if i == tip return pos;
            }
            pos += 1;
        }
        return -1;
    }
    known := 0;
    while pos <= last {
        i := max(factor.cut,known);
        while i < pat.count && search_byte(text,pos+i,reverse) == search_byte(pat,i,reverse) i += 1;
        if i < pat.count { pos += i-factor.cut+1; known = 0; continue; }
        i = factor.cut;
        while i > known && search_byte(text,pos+i-1,reverse) == search_byte(pat,i-1,reverse) i -= 1;
        if i <= known return pos;
        pos += factor.period; known = factor.overlap;
    }
    return -1;
}
