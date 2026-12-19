#scope_file;
String :: #import "String";
IntroSort :: #import "IntroSort";

#scope_export;

using,only(compare_strings) String;
// Both import paths must expose the same declaration.
using,only(intro_sort) IntroSort;

compare_floats :: (a: float, b: float) -> s64 {
    // NaNs compare equal to one another and after every non-NaN value.
    if a != a {
        if b != b return 0;
        return 1;
    }
    if b != b return -1;
    if a < b return -1;
    if a > b return 1;
    return 0;
}

// In-place and unstable. A one-argument callback supplies a key; a
// two-argument callback returns a signed comparison. Only a strict result
// (< 0) places the left value before the right value.
quick_sort :: (array: [] $T, callback: (T) -> $R) -> [] T {
    return IntroSort.intro_sort(array, callback);
}
quick_sort :: (array: [] $T, callback: (T, T) -> $R) -> [] T {
    return IntroSort.intro_sort(array, callback);
}

// Bubble sort remains stable: equal neighbors are never swapped.
bubble_sort :: (array: [] $T, comparator: (T, T) -> $R) -> [] T {
    n := array.count;
    if n < 2 return array;
    i := 0;
    while i < n {
        j := 0;
        while j < n - i - 1 {
            if comparator(array[j], array[j + 1]) > 0 {
                temporary := array[j];
                array[j] = array[j + 1];
                array[j + 1] = temporary;
            }
            j += 1;
        }
        i += 1;
    }
    return array;
}
