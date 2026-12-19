// Run from a non-ASCII working directory, both natively and with --target.
// This ordinary procedure is shared by the compiler VM and the emitted program.
#import "Basic";

check_hosted :: () -> s32 {
    directory := get_working_directory();
    if !directory return 1;
    defer free(directory);
    if !set_working_directory(directory) return 2;
    if set_working_directory(".\0ignored") return 3;
    again := get_working_directory();
    defer free(again);
    if again != directory return 4;

    instant := milliseconds_to_apollo(-500);
    if calendar_to_apollo(to_calendar(instant, .LOCAL)) != instant return 5;
    if to_calendar(current_time_consensus(), .UTC).year < 2020 return 6;
    start := current_time_monotonic();
    before := get_time();
    elapsed := seconds_since_init();
    sleep_milliseconds(10);
    if get_time() <= before || seconds_since_init() <= elapsed return 7;
    if current_time_monotonic() == start return 8;
    return 0;
}

#assert #run check_hosted() == 0;
main :: () -> s32 { return check_hosted(); }
