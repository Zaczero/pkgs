// Exercise the hosted default, not an injected test clock.
#import "Basic";
I :: #import "Iprof";

main :: () -> s32 {
    p: I.Profiler;
    defer I.reset(*p);
    I.begin_zone("outer", *p);
    I.begin_zone("inner", *p);
    sleep_milliseconds(10);
    I.end_zone(*p);
    I.end_zone(*p);
    I.update(*p);
    zones := I.get_report(*p);
    if zones.count != 2 || zones[1].parent != 0 return 1;
    if zones[1].inclusive_ns <= 0 || zones[1].calls != 1 return 2;
    if zones[0].self_ns < 0 || zones[0].self_ns + zones[1].inclusive_ns != zones[0].inclusive_ns return 3;
    plugin := I.get_plugin();
    if !plugin return 4;
    defer plugin.shutdown(plugin);
    if !plugin.init(plugin, .[]) return 5;
    plugin.finish(plugin);
    return 0;
}
