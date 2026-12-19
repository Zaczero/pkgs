namespace Range_Valid {
enum Unfixed_Count {
    Unfixed_Count_Zero = 0,
    Unfixed_Count_One = 1,
    Unfixed_Count_Negative = -4
};
}

int range_valid_default(Range_Valid::Unfixed_Count value = Range_Valid::Unfixed_Count(3));
