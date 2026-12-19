#import "Basic";
#import "Input";

classify :: (code: s64, begins: []s64, ends: []s64) -> s64 {
    for begin, index: begins {
        if code >= begin && code < ends[index] return index;
    }
    return -1;
}

verify :: () {
    assert(Key_Code.META == Key_Code.CMD);
    assert(cast(s64) Key_Code.F1 == cast(s64) Key_Code.CMD + 1);
    begins := s64.[xx Key_Code.GAMEPAD_0_BEGIN, xx Key_Code.GAMEPAD_1_BEGIN,
                   xx Key_Code.GAMEPAD_2_BEGIN, xx Key_Code.GAMEPAD_3_BEGIN];
    ends := s64.[xx Key_Code.GAMEPAD_0_END, xx Key_Code.GAMEPAD_1_END,
                 xx Key_Code.GAMEPAD_2_END, xx Key_Code.GAMEPAD_3_END];
    assert(begins[0] > 127);
    assert(begins[0] == cast(s64) Key_Code.MOUSE_BUTTON_X2 + 1);
    assert(classify(127, begins, ends) == -1);
    for begin, index: begins {
        assert(ends[index] - begin == 32);
        assert(classify(begin - 1, begins, ends) == -1);
        assert(classify(begin, begins, ends) == index);
        assert(classify(begin + 31, begins, ends) == index);
        assert(classify(ends[index], begins, ends) == -1);
        if index > 0 assert(begin == ends[index - 1] + 1);
        input_button_states[begin] = .DOWN;
        input_button_states[begin + 31] = .START;
        assert(input_button_states[begin] == .DOWN);
        assert(input_button_states[begin + 31] == .START);
    }
    assert(ends[3] == input_button_states.count - 1);
    input_button_states[ends[3]] = .END;
    assert(input_button_states[ends[3]] == .END);
}

#run { verify(); }
main :: () { verify(); }
