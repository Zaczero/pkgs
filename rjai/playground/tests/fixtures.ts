/** What each example leaves on screen: all of its output, or the last frame of an animation without colors. */
export const expectedStdout: Record<string, string> = {
  hello: "Hello, Sailor!\n",
  donut: "                                        \n             #%@@@@@@@@@@%              \n         #@@@@@@@@@@@@@@@@@@@%%         \n      #%@@@@@@@@%%%%%%@@@@@@@@@@%       \n     %@@@@@@@@%%%%%#%#%%%%@@@@@@@%%     \n   *%%@@@@@@%%####***#####%%@@@@@@%%*   \n  =#%%@@@@@%%#**++====++**#%%@@@@@@%#   \n  *#%%@@@@@%##++=-;;;;-=++*%%@@@@@@%#*  \n  *#%%@@@@@@%%+;        -=%%@@@@@@%%#*  \n  **#%%@@@@@@@@%        %@@@@@@@@%%#**  \n  +**##%%@@@@@@@@@@@@@@@@@@@@@@@%%#*+=  \n   =+*###%%%@@@@@@@@@@@@@@@@@%%%###++-  \n   -=+**###%%%%%%%%%%%%%%%%%%%###++=;   \n     ;=++*####%#%%%%%%%%%%*###**+=-     \n       ;-=+++**##***********+===;:      \n         .;;-==============--;;         \n              :;;;;;;;;;;:.             \n                                        \n",
  cats: "\n    /\\_/\\    /\\_/\\    /\\_/\\    /\\_/\\  \n   ( ^.^ )  ( o.o )  ( ^.^ )  ( o.o ) \n   \\(___)/  \\(___)-  -(___)-  -(___)/ \n    /   \\    /  |      | |      |  \\  \n\n    /\\_/\\    /\\_/\\    /\\_/\\    /\\_/\\  \n   ( o.o )  ( ^.^ )  ( o.o )  ( ^.^ ) \n   \\(___)-  -(___)-  -(___)/  \\(___)/ \n    /  |      | |      |  \\    /   \\  \n\n    /\\_/\\    /\\_/\\    /\\_/\\    /\\_/\\  \n   ( ^.^ )  ( o.o )  ( ^.^ )  ( o.o ) \n   -(___)-  -(___)/  \\(___)/  \\(___)- \n     | |      |  \\    /   \\    /  |   \n\n",
  lava: "                                       \n         *      *        *             \n         + **   * **    *              \n                * **      **    *+     \n+          *   *       **              \n+  ++          *@@    @@ **           +\n  :      *  * *  @**@ *     *       +  \n      + *         @@@        * *       \n       *          @@@          :* +++  \n      +           @@@           :      \n    + +         ###@@@#   +            \n             :####@@@####   +          \n            #####@@@#######  +         \n          #########@@@#######     :    \n        ##########@@@##########        \n:     ###########@@@#############  *   \n    ###############@@@#############    \n",
  sokoban: "\n       # # # # #     \n   # # #       # # # \n   #       #       # \n   #   *     @ *   # \n   #   *   #   *   # \n   # # #       # # # \n       # # # # #     \n\n   Solved in 43 moves.\n",
  stack: "f(x) = ((x*x)+x)\nf(1) = 2\nf(2) = 6\nf(3) = 12\nf(4) = 20\nf(5) = 30\n",
};

// Read argv after memory growth, and split a multibyte write across another stream.
export const ioProgram = `#import "Basic";
wasm_write_string :: (count: int, data: *u8, error: bool) #foreign;
main :: () {
    values: [..] int;
    defer array_free(values);
    for 0..65535 array_add(*values, it);
    args := get_command_line_arguments();
    defer array_free(args);
    text := "é";
    wasm_write_string(1, text.data, true);
    for args print("arg=[%]\\n", it);
    wasm_write_string(1, text.data + 1, true);
    exit(17);
}
`;
