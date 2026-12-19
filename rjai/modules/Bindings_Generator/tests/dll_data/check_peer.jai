#import "Basic";

check_peer :: (initial: s32) {
    print("initial % %\n", counter, read_counter());
    if counter != initial || read_counter() != initial exit(1);
    set_counter(37);
    if counter != 37 exit(2);
    counter = 41;
    print("updated % %\n", counter, read_counter());
    if counter != 41 || read_counter() != 41 exit(3);
}
