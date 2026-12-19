#import "Basic";
#load "module.jai";

main :: () {
    owner: Enum;
    owner.kind = .ENUM;
    owner.enumerates.allocator = context.allocator;
    defer array_free(owner.enumerates);
    member: Declaration;
    member.kind = .DECLARATION;
    member.parent = cast(*Declaration) *owner;
    outsider: Declaration;
    outsider.kind = .DECLARATION;
    outsider.parent = cast(*Declaration) *owner;
    array_add(*owner.enumerates, *member);
    assert(enum_member_owner(*member) == *owner);
    assert(enum_member_owner(*outsider) == null);
    assert(enum_member_owner(null) == null);
    print("enum membership preserved\n");
}
