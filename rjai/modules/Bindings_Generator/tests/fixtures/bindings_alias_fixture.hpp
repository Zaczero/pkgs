#ifndef BINDINGS_ALIAS_FIXTURE_HPP
#define BINDINGS_ALIAS_FIXTURE_HPP

namespace Visible_Alias_Scope {
using Visible_Count = unsigned int;
enum Fixed_Count : unsigned char {
    Fixed_Count_Zero = 0,
    Fixed_Count_Max = 255
};
enum class Scoped_Count : unsigned int {
    Scoped_Count_One = 1
};
enum Unfixed_Count {
    Unfixed_Count_Zero = 0,
    Unfixed_Count_One = 1
};

enum Visible_Status {
    VISIBLE_STATUS_VALUE = 7
};

typedef int (*Visible_Callback)(int);
int Visible_Function(int value);
}

namespace Omitted_Alias_Scope {
enum Omitted_Status {
    OMITTED_STATUS_VALUE = 11
};
}

typedef unsigned int s8;

#define ALIAS_NAMESPACE_ENUM VISIBLE_STATUS_VALUE
#define ALIAS_NAMESPACE_ENUM_CHAIN ((ALIAS_NAMESPACE_ENUM))
#define ALIAS_NAMESPACE_CALLBACK Visible_Callback
#define ALIAS_NAMESPACE_CALLBACK_CHAIN ((ALIAS_NAMESPACE_CALLBACK))
#define ALIAS_OMITTED_NAMESPACE_ENUM OMITTED_STATUS_VALUE
#define ALIAS_NAMESPACE_NAME Visible_Alias_Scope
#define ALIAS_NAMESPACE_FUNCTION Visible_Function
#define ALIAS_NAMESPACE_WRAP (Visible_Alias_Scope::Visible_Count(0xffffffffU) + 1U)
#define ALIAS_NAMESPACE_TYPE_MACRO_INNER Visible_Alias_Scope::Visible_Count
#define ALIAS_NAMESPACE_TYPE_MACRO ALIAS_NAMESPACE_TYPE_MACRO_INNER
#define ALIAS_NAMESPACE_TYPE_MACRO_WRAP (ALIAS_NAMESPACE_TYPE_MACRO(0xffffffffU) + 1U)
#define ALIAS_NAMESPACE_FIXED_LIST Visible_Alias_Scope::Fixed_Count{255}
#define ALIAS_NAMESPACE_SCOPED_CAST Visible_Alias_Scope::Scoped_Count(1)
#define ALIAS_NAMESPACE_UNFIXED_CAST Visible_Alias_Scope::Unfixed_Count(1)
#define ALIAS_C_TYPEDEF_S8_COMPARE (((s8)0xffffffffU) < 0)

#endif
