#pragma once

struct Cpp_Virtual_Dispatch_Base {
    virtual ~Cpp_Virtual_Dispatch_Base() noexcept;
    virtual int dynamic_value() const noexcept;
};

struct Cpp_Virtual_Dispatch_211 : Cpp_Virtual_Dispatch_Base {
    int dynamic_value() const noexcept override;
};

struct Cpp_Virtual_Dispatch_307 : Cpp_Virtual_Dispatch_Base {
    int dynamic_value() const noexcept override;
};
