#ifndef BINDINGS_CXX_ENUM_RANGE_FAILURE_HPP
#define BINDINGS_CXX_ENUM_RANGE_FAILURE_HPP

namespace Range_Failure {
enum Unfixed_Count {
    Unfixed_Count_Zero = 0,
    Unfixed_Count_One = 1
};
}

#define CXX_UNFIXED_ENUM_OUT_OF_RANGE Range_Failure::Unfixed_Count(4)
int range_rejects_default(Range_Failure::Unfixed_Count value = CXX_UNFIXED_ENUM_OUT_OF_RANGE);

#endif
