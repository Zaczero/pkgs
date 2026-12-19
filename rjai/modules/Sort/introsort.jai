_insertion_sort :: (array: [] $T, callback: $Callback, low: s64, high: s64) {
    #if type_info(Callback).argument_types.count != 1 && type_info(Callback).argument_types.count != 2 {
        #assert false, "sort callback must accept exactly one or two arguments";
    }
    i := low + 1;
    while i <= high {
        value := array[i];
        position := i;
        while position > low {
            before_previous := false;
            #if type_info(Callback).argument_types.count == 1 {
                before_previous = callback(value) < callback(array[position - 1]);
            }
            #if type_info(Callback).argument_types.count == 2 {
                before_previous = callback(value, array[position - 1]) < 0;
            }
            if !before_previous break;
            array[position] = array[position - 1];
            position -= 1;
        }
        array[position] = value;
        i += 1;
    }
}

// Recurse into only the smaller partition and iterate over the larger one.
// The depth budget makes a consistently poor pivot O(n log n), while the
// insertion cutoff keeps small partitions cheap. The sort is in-place and
// unstable; equal values may move.
_intro_sort :: (array: [] $T, count: s64, callback: $Callback, low: s64 = -1, high: s64 = -1, depth: s64 = -1, top_level: bool = true) {
    #if type_info(Callback).argument_types.count != 1 && type_info(Callback).argument_types.count != 2 {
        #assert false, "sort callback must accept exactly one or two arguments";
    }

    if top_level {
        low = 0;
        high = count - 1;
        depth = 0;
        size := count;
        while size > 1 {
            size /= 2;
            depth += 1;
        }
        depth *= 2;
    }

    while low < high {
        if high - low + 1 <= INSERTION_SORT_CUTOFF {
            _insertion_sort(array, callback, low, high);
            break;
        }

        if depth <= 0 {
            heap_count := high - low + 1;
            start := heap_count / 2 - 1;
            while start >= 0 {
                _sift_down(array, callback, low, start, heap_count);
                start -= 1;
            }

            end := heap_count - 1;
            while end > 0 {
                temporary := array[low];
                array[low] = array[low + end];
                array[low + end] = temporary;
                _sift_down(array, callback, low, 0, end);
                end -= 1;
            }
            break;
        }

        pivot := array[low + (high - low) / 2];
        #if type_info(Callback).argument_types.count == 1 pivot_key := callback(pivot);
        less_end := low;
        scan := low;
        greater_begin := high;
        while scan <= greater_begin {
            before_pivot := false;
            after_pivot := false;
            #if type_info(Callback).argument_types.count == 1 {
                key := callback(array[scan]);
                before_pivot = key < pivot_key;
                after_pivot = pivot_key < key;
            }
            #if type_info(Callback).argument_types.count == 2 {
                order := callback(array[scan], pivot);
                before_pivot = order < 0;
                after_pivot = order > 0;
            }
            if before_pivot {
                temporary := array[less_end];
                array[less_end] = array[scan];
                array[scan] = temporary;
                less_end += 1;
                scan += 1;
            } else if after_pivot {
                temporary := array[scan];
                array[scan] = array[greater_begin];
                array[greater_begin] = temporary;
                greater_begin -= 1;
            } else {
                scan += 1;
            }
        }

        depth -= 1;
        if less_end - low < high - greater_begin {
            if low < less_end - 1 {
                _intro_sort(array, count, callback, low, less_end - 1, depth, false);
            }
            low = greater_begin + 1;
        } else {
            if greater_begin + 1 < high {
                _intro_sort(array, count, callback, greater_begin + 1, high, depth, false);
            }
            high = less_end - 1;
        }
    }
}

#scope_file
INSERTION_SORT_CUTOFF :: 16;

_sift_down :: (array: [] $T, callback: $Callback, low: s64, root: s64, heap_count: s64) {
    while root < heap_count / 2 {
        child := root * 2 + 1;
        #if type_info(Callback).argument_types.count == 1 {
            if child + 1 < heap_count && callback(array[low + child]) < callback(array[low + child + 1]) {
                child += 1;
            }
            if callback(array[low + root]) >= callback(array[low + child]) break;
        }
        #if type_info(Callback).argument_types.count == 2 {
            if child + 1 < heap_count && callback(array[low + child], array[low + child + 1]) < 0 {
                child += 1;
            }
            if callback(array[low + root], array[low + child]) >= 0 break;
        }
        temporary := array[low + root];
        array[low + root] = array[low + child];
        array[low + child] = temporary;
        root = child;
    }
}
