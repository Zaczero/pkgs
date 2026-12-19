// Win32 clocks, local time conversion and process working directory.
#scope_file

kernel32 :: #system_library "kernel32";
QueryPerformanceCounter :: (ticks: *s64) -> s32 #foreign kernel32;
QueryPerformanceFrequency :: (hz: *s64) -> s32 #foreign kernel32;
Sleep :: (milliseconds: u32) #foreign kernel32;
SYSTEMTIME :: struct {
    year, month, day_of_week, day, hour, minute, second, millisecond: u16;
}
SystemTimeToTzSpecificLocalTimeEx :: (zone: *void, utc: *SYSTEMTIME, local: *SYSTEMTIME) -> s32 #foreign kernel32;
TzSpecificLocalTimeToSystemTimeEx :: (zone: *void, local: *SYSTEMTIME, utc: *SYSTEMTIME) -> s32 #foreign kernel32;

#scope_module

windows_monotonic_nanoseconds :: inline () -> s64 #no_context {
    ticks, hz: s64;
    QueryPerformanceFrequency(*hz);
    QueryPerformanceCounter(*ticks);
    // Scale only the remainder to avoid overflowing on a long-running host.
    return (ticks / hz) * 1_000_000_000 + cast(s64)(cast(float64)(ticks % hz) * 1.0e9 / cast(float64) hz);
}

// Dynamic time zones use the rules for the given year. Unlike the Windows
// CRT's time_t conversion this also handles instants before January 1970.
windows_convert_zone :: (source: Calendar, destination: Time_Zone) -> Calendar {
    result: Calendar;
    result.time_zone = destination;
    if source.year < 1601 || source.year > 30827 return result;
    if source.month_starting_at_0 < 0 || source.month_starting_at_0 > 11 return result;
    if source.day_of_month_starting_at_0 < 0 || source.day_of_month_starting_at_0 > 30 return result;
    if source.hour < 0 || source.hour > 23 || source.minute < 0 || source.minute > 59 return result;
    if source.second < 0 || source.second > 59 || source.millisecond < 0 || source.millisecond > 999 return result;
    input, output: SYSTEMTIME;
    input.year = xx source.year;
    input.month = xx (source.month_starting_at_0 + 1);
    input.day = xx (source.day_of_month_starting_at_0 + 1);
    input.hour = xx source.hour;
    input.minute = xx source.minute;
    input.second = xx source.second;
    input.millisecond = xx source.millisecond;
    if destination == .LOCAL {
        if !SystemTimeToTzSpecificLocalTimeEx(null, *input, *output) return result;
    } else {
        if !TzSpecificLocalTimeToSystemTimeEx(null, *input, *output) return result;
    }
    result.year = output.year;
    result.month_starting_at_0 = output.month - 1;
    result.day_of_month_starting_at_0 = output.day - 1;
    result.day_of_week_starting_at_0 = output.day_of_week;
    result.hour = output.hour;
    result.minute = output.minute;
    result.second = output.second;
    result.millisecond = output.millisecond;
    return result;
}

windows_current_time_consensus :: inline () -> Apollo_Time #no_context {
    Win :: #import "Windows";
    now: Win.FILETIME;
    Win.GetSystemTimePreciseAsFileTime(*now);
    ticks := (cast(s64) now.dwHighDateTime << 32) | cast(s64) now.dwLowDateTime;
    // FILETIME counts 100 ns units since 1601-01-01 UTC.
    UNIX_EPOCH_TICKS :: 116_444_736_000_000_000;
    return apollo_from_scaled(ticks - UNIX_EPOCH_TICKS + APOLLO_EPOCH_UNIX_SECONDS * 10_000_000, 100_000_000);
}

windows_sleep_milliseconds :: inline (milliseconds: s64) #no_context {
    MAX_FINITE :: 0xffff_fffe; // 0xffffffff is INFINITE.
    remaining := milliseconds;
    while remaining > MAX_FINITE {
        Sleep(MAX_FINITE);
        remaining -= MAX_FINITE;
    }
    if remaining > 0 Sleep(xx remaining);
}

windows_set_working_directory :: inline (path: string) -> bool {
    Win :: #import "Windows";
    Utf :: #import "Windows_Utf8";
    wide, ok, _ := Utf.utf8_to_wide(path);
    if !ok return false;
    changed := Win.SetCurrentDirectoryW(wide) != .FALSE;
    error := Win.GetLastError();
    free(wide);
    if !changed Win.SetLastError(error);
    return changed;
}

#load "windows_path.jai";

windows_get_working_directory :: inline () -> string {
    return windows_path(false);
}
