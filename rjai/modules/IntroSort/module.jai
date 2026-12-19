#scope_file;
Missing_Callback :: struct {}

#scope_export;

// The engine is loaded from Sort's canonical Jai implementation. It is
// in-place and unstable; callbacks use strict key/comparison ordering.
#load "../Sort/introsort.jai";

// Returns a view of the same array. The comparator supplies a key (one
// argument) or a signed comparison (two arguments).
// One declaration keeps the two named forms usable when both modules are imported.
intro_sort :: (
    array: [] $T,
    comparator: $Comparator = Missing_Callback.{},
    callback: $Callback = Missing_Callback.{}
) -> [] T {
    #assert (Comparator == Missing_Callback) != (Callback == Missing_Callback), "supply either comparator or callback";
    if array.count < 2 return array;
    #if Comparator == Missing_Callback {
        _intro_sort(array, array.count, callback);
    } else {
        _intro_sort(array, array.count, comparator);
    }
    return array;
}

// insertion_sort shares IntroSort's key/signed-comparison callback
// family. Strict comparisons preserve the order of equal elements.
insertion_sort :: (array: [] $T, comparator: $Comparator) {
    n := array.count;
    if n < 2 return;
    _insertion_sort(array, comparator, 0, n - 1);
}
