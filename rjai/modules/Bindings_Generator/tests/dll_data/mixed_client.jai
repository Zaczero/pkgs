#load "combined.jai";
#load "check_peer.jai";
main :: () {
    if direct_counter != 29 || read_direct() != 29 exit(4);
    direct_counter = 47;
    check_peer(13);
    print("direct % %\n", direct_counter, read_direct());
    if direct_counter != 47 || read_direct() != 47 exit(5);
    if __bindings_generator_direct_0() != 61 exit(6);
}
