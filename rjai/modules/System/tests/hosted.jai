// Run from a non-ASCII directory, with a non-ASCII executable name.
#import "Basic";
System :: #import "System";
PCG :: #import "PCG";
H :: #import "Hash_Table";

#run {
    state, expected: PCG.PCG_State;
    PCG.random_seed(*expected, 42, 54);
    assert(PCG.random_seed(*state));
    assert(state.state == expected.state && state.stream == expected.stream);
    table: H.Table(string, int);
    assert(!H.init_keyed(*table));
}

main :: () -> s32 {
    directory := get_working_directory();
    defer free(directory);
    if !directory || !set_working_directory(directory) return 1;
    if set_working_directory("") return 2;
    code, message := System.get_error_value_and_string();
    defer free(message);
    if !code || !message return 3;
    if set_working_directory(".\0ignored") return 4;
    again := get_working_directory();
    defer free(again);
    if again != directory return 5;
    path := System.get_path_of_running_executable();
    defer free(path);
    if !path || path == directory return 6;
    if System.get_number_of_processors() < 1 return 7;
    user, ok := System.get_username();
    defer free(user);
    if ok != (user.count > 0) return 8;

    before := current_time_monotonic();
    elapsed := seconds_since_init();
    start := get_time();
    counter := System.read_cpu_counter();
    sleep_milliseconds(10);
    if get_time() <= start || seconds_since_init() <= elapsed return 9;
    if current_time_monotonic() == before || System.read_cpu_counter() == counter return 10;
    if to_calendar(current_time_consensus(), .UTC).year < 2020 return 11;
    // The Apollo epoch precedes 1970, outside the Microsoft CRT localtime range.
    instant := milliseconds_to_apollo(-500);
    if calendar_to_apollo(to_calendar(instant, .LOCAL)) != instant return 12;

    state: PCG.PCG_State;
    if !PCG.random_seed(*state) return 13;
    table: H.Table(string, int);
    if !H.init_keyed(*table) return 14;
    defer H.deinit(*table);
    H.table_set(*table, "abc", 42);
    found, value := H.table_find(*table, "abc");
    if !found || value != 42 return 15;
    return 0;
}
