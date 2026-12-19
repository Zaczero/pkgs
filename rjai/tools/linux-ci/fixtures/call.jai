#import "Basic";
#load "generated.jai";
main :: () {
    answer := probe_increment(41);
    assert(answer == 42);
    print("generated binding: %\n", answer);
}
