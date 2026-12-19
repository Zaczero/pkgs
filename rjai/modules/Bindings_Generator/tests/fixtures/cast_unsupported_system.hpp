#ifndef CAST_UNSUPPORTED_SYSTEM_HPP
#define CAST_UNSUPPORTED_SYSTEM_HPP

class Cast_Unsupported_Non_POD {
public:
    Cast_Unsupported_Non_POD();
    int value;
};

typedef int (^Cast_Unsupported_Block)(int);

#endif
