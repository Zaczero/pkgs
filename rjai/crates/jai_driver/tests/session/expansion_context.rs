//! Context demand follows physical registrations, transfers and restores.

use super::{qualify, reject};

#[test]
fn expansion_context_demand_excludes_check_time_operands_but_not_runtime_equality() {
    qualify(
        "case-operand",
        r#"
#add_context sample: int = 42;
escape :: () #expand { `break; }
read_sample :: () -> int #expand { return context.sample; }
choose :: () -> int #no_context {
    #if (ifx true then 0 else read_sample()) == {
        case (ifx true then 0 else { while true { escape(); break; } cast(int) 0; }); return 7;
    }
    return 3;
}
calls: int;
tick :: () -> int { calls += 1; return 5; }
pick :: (x: int) -> int #expand {
    flag :: ifx true then true else x == 0;
    #if (ifx flag then 0 else x) == {case (ifx true then 0 else x); return 7;}
    return 3;
}
runtime :: (x: int) -> int #expand { return ifx true then 7 else x; }
probe :: () -> s32 {
    calls = 0;
    if pick(tick()) != 7 || calls != 0 return 1;
    if choose() != 7 return 2;
    if runtime(tick()) != 7 || calls != 1 return 3;
    return 0;
}
#assert #run probe() == 0;
main :: () -> s32 { return probe(); }
"#,
        &[],
    );
    reject(
        "case-comparison",
        r#"
Key :: struct { n: int; }
operator == :: (a: Key, b: Key) -> bool { return a.n == b.n; }
compare :: () #no_context { k: Key; if k == { case Key.{42}; return; } }
main :: () { compare(); }
"#,
        &[],
        "this operator requires an active Context",
    );
    reject(
        "case-export",
        r#"
expose :: () -> int #expand { `v := 42; return 5; }
probe :: () -> int {
    #if (ifx true then 0 else expose()) == { case 0; return v; }
    return 3;
}
main :: () { probe(); }
"#,
        &[],
        "initialized by an expansion that may be skipped",
    );
}

#[test]
fn a_caller_context_selects_the_push_but_not_its_unused_peers() {
    qualify(
        "caller-push-demand",
        r#"
#add_context sample: int;
hits: int;
start :: () -> bool #expand {
    `push_context,defer_pop;
    context.sample = 42;
    hits += 1;
    return true;
}
ignore :: (x: bool) -> int #expand { return 7; }
get :: (x: bool, n: int = context.sample) -> int #expand { return n; }
get :: (x: string) -> int #expand { return 0; }
selected :: () -> int #no_context { return get(start()); }
unused :: () -> int #no_context { return ignore(start()); }
fallback :: (flag: bool) -> int {
    n := ignore(flag && start());
    return n + context.sample;
}
probe :: () -> s32 {
    hits = 0;
    context.sample = 5;
    if unused() != 7 || hits != 0 return 1;
    if selected() != 42 || hits != 1 return 2;
    if fallback(false) != 12 || hits != 1 return 3;
    if fallback(true) != 49 || hits != 2 || context.sample != 5 return 4;
    return 0;
}
#assert #run probe() == 0;
main :: () -> s32 { return probe(); }
"#,
        &[],
    );
    reject(
        "caller-push-bypass",
        r#"
#add_context sample: int;
start :: () -> bool #expand { `push_context,defer_pop; return true; }
probe :: (flag: bool) -> int #no_context { n := flag && start(); return context.sample; }
main :: () -> s32 { return xx probe(false); }
"#,
        &[],
        "accessing context requires an active Context",
    );
}

#[test]
fn a_caller_context_survives_inner_scopes_but_not_its_pop_owner() {
    qualify(
        "context-pop-owner",
        r#"
#add_context sample: int=39;
#add_context inherited: int=2;
trace: int;
seed :: (flag:bool) -> int #expand { if flag { `push_context,defer_pop; context.sample=7; } return 1; }
ignore :: (x:int) -> int #expand {return 2;}
queue :: () #expand {
    fresh:Context;
    push_context,defer_pop fresh;
    context.sample=5;
    `defer trace=context.sample;
}
always :: () -> int #expand { { `push_context,defer_pop; context.sample=7; } return 1; }
survive :: () #no_context { n:=ignore(always()); queue(); }
value :: () -> int #expand { { `push_context,defer_pop; context.inherited=5; } return 6; }
read :: (x:int=context.inherited) -> int #expand { return 10*context.sample+x; }
caller :: () -> int #no_context {return read(,, sample=value());}
branch :: (flag:bool) -> int { n:=ignore(seed(flag));return n+context.sample; }
probe :: () -> s32 {
    context.sample=11;
    trace=0;
    survive();
    if trace!=7 || context.sample!=11 return 1;
    if caller()!=65 || context.sample!=11 return 2;
    if branch(true)!=9 || branch(false)!=13 return 3;
    return 0;
}
#assert #run probe()==0;
main :: () -> s32 { return probe(); }
"#,
        &[],
    );
    reject(
        "expired-context",
        r#"
#add_context sample: int;
trace: int;
queue :: () #expand { push_context,defer_pop; `defer trace=context.sample; }
caller :: () #no_context { queue(); }
main :: () { caller(); }
"#,
        &[],
        "accessing context requires an active Context",
    );
}

#[test]
fn deferred_pushes_inherit_the_context_at_execution() {
    qualify(
        "deferred-context",
        r#"
#add_context sample: int=39;

// On an early return only the older action is registered. On ordinary
// exit it copies the binding installed by its younger sibling.
start :: (p:*int, early:bool) #expand {
    defer { `push_context,defer_pop; p.*=context.sample; }
    if early return;
    defer { `push_context,defer_pop; context.sample=42; }
}
inherit :: (early:bool) -> int #no_context {
    v:int; start(*v,early); return v;
}
repeat :: (count:int) #expand {
    for i:1..count { `push_context,defer_pop; context.sample+=i; }
}
copy :: (count:int) -> int #no_context {
    repeat(count);
    push_context,defer_pop;
    return context.sample;
}
post :: (hits:*int) -> int #expand {
    hits.*+=1;
    `defer { ``push_context,defer_pop; context.sample=42; }
    return 3;
}
ignore :: (x:int) -> int #expand { return 7; }
before :: (hits:*int) -> int #expand {
    n:=ignore(post(hits));
    return context.sample;
}
after :: (hits:*int) -> int #expand {
    { n:=ignore(post(hits)); }
    return context.sample;
}
probe :: () -> s32 {
    if inherit(true)!=39 || inherit(false)!=42 return 1;
    if copy(0)!=39 || copy(1)!=40 || copy(3)!=45 return 2;
    hits:int;
    context.sample=5;
    { if before(*hits)!=5 || hits!=0 return 3; }
    { if after(*hits)!=42 || hits!=1 || context.sample!=42 return 4; }
    if context.sample!=5 return 5;
    return 0;
}
#assert #run probe()==0;
main :: () -> s32 {return probe();}
"#,
        &[],
    );
    reject(
        "unregistered-context",
        r#"
#add_context sample: int=39;
queue :: (p:*int, flag:bool) #expand {
    for i:1..2 {
        defer { p.*=context.sample; }
        if flag break;
        defer { `push_context,defer_pop; context.sample=42; }
    }
}
probe :: (flag:bool) -> int #no_context { out:int; queue(*out,flag); return out; }
main :: () -> s32 {return xx probe(false);}
"#,
        &[],
        "accessing context requires an active Context",
    );
}

#[test]
fn expansion_context_demand_distinguishes_exclusive_paths_from_later_iterations() {
    qualify(
        "exclusive-context",
        r#"
#add_context sample: int=39;
hits:int;
provide :: () -> int #expand { hits+=1; ``push_context,defer_pop; context.sample=42; return 3; }
ignore :: (x:int) -> int #expand { return 7; }
choose :: (flag:bool) -> int #expand { return ifx flag then ignore(provide()) else context.sample; }
leave :: (flag:bool) -> int #expand {
    if flag { n:=ignore(provide()); return n; }
    return context.sample;
}
loop :: () -> int #expand {
    sum:int;
    for i:1..2 {
        if i==1 sum+=ignore(provide());
        else sum+=context.sample;
    }
    return sum;
}
probe :: () -> s32 {
    context.sample=5;
    hits=0;
    { if choose(true)!=7 || hits!=0 return 1; }
    { if choose(false)!=5 || hits!=0 return 1; }
    { if leave(true)!=7 || hits!=0 return 2; }
    { if leave(false)!=5 || hits!=0 return 2; }
    if loop()!=49 || hits!=1 return 3;
    return 0;
}
#assert #run probe()==0;
main :: () -> s32 {return probe();}
"#,
        &[],
    );
}

#[test]
fn expansion_context_demand_follows_each_direct_dispatch_and_interrupted_fallthrough() {
    qualify(
        "dispatch-context",
        r#"
#add_context sample: int = 39;
hits: int;
seen: int;
provide :: () -> int #expand {
    hits += 1;
    ``push_context,defer_pop;
    context.sample = 42;
    return 3;
}
ignore :: (x: int) -> int #expand { return 7; }
choose :: (x: int) #expand {
    defer seen = context.sample;
    fresh: #Context;
    fresh.sample = 6;
    if x == {
        case 0; `push_context,defer_pop; return;
        case 1; n := ignore(provide()); #through;
        case;   `push_context,defer_pop fresh;
    }
}
read :: (x: int) -> int #no_context { choose(x); return seen; }
probe :: () -> s32 {
    hits = 0;
    if read(0) != 39 || read(1) != 6 || read(2) != 6 return 1;
    if hits != 0 return 2;
    return 0;
}
#assert #run probe() == 0;
main :: () -> s32 { return probe(); }
"#,
        &[],
    );
    reject(
        "interrupted-fallthrough",
        r#"
#add_context sample: int;
stop :: () #expand { defer { `break; } }
choose :: (x: int, b: bool) #expand {
    if x == {
        case 0; if b stop(); #through;
        case; `push_context,defer_pop;
    }
}
read :: (x: int, b: bool) -> int #no_context { choose(x, b); return context.sample; }
main :: () -> s32 { return xx read(1, false); }
"#,
        &[],
        "accessing context requires an active Context",
    );
}

#[test]
fn expansion_context_demand_distinguishes_forward_and_reverse_loop_visits() {
    qualify(
        "context-loop-visits",
        r#"
#add_context sample: int = 39;
hits: int;
seen: int;
ignore :: (x: int) -> int #expand { return 7; }
provide :: () -> int #expand {
    hits += 1;
    ``push_context,defer_pop;
    context.sample = 42;
    return 3;
}
forward :: () -> int #expand {
    sum: int;
    fresh: #Context;
    for i: 1..2 {
        push_context { sum += context.sample; }
        sum += ignore(provide());
        if i == 1 continue;
        `push_context,defer_pop fresh;
    }
    return sum;
}
copy :: () -> int #no_context { return forward(); }
post :: () -> int #expand {
    hits += 1;
    ``defer { ```push_context,defer_pop; context.sample = 42; }
    return 3;
}
reverse :: () #expand {
    for i: 1..2 {
        if i == 1 { `defer seen = context.sample; }
        else { n := ignore(post()); break; }
    }
}
outer :: () #expand { reverse(); }
probe :: () -> s32 {
    hits = 0;
    if copy() != 95 || hits != 2 return 1;
    context.sample = 5;
    { outer(); }
    if hits != 3 || seen != 42 || context.sample != 5 return 2;
    return 0;
}
#assert #run probe() == 0;
main :: () -> s32 { return probe(); }
"#,
        &[],
    );
}

#[test]
fn case_context_follows_fallthrough_but_not_sibling_returns() {
    qualify(
        "case-context",
        r#"
#add_context sample: int = 39;
hits: int;
produce :: () -> int #expand {
    hits += 1;
    ``push_context,defer_pop;
    context.sample = 42;
    return 3;
}
ignore :: (x: int) -> int #expand { return 7; }
choose :: (x: int, flag: bool) -> int #expand {
    if x == {
        case 0; return 6;
        case 1: n := ignore(produce());
            if flag break;
            return n;
        case 2; n := ignore(produce());
            if flag return n; else return 8;
        case 3; n := ignore(produce()); #through;
        case; return context.sample;
    }
    return context.sample;
}
check :: (x: int, flag: bool) -> int {
    context.sample = 5;
    hits = 0;
    n := choose(x, flag);
    return 100 * hits + n;
}
probe :: () -> s32 {
    if check(0, true) != 6 || check(4, false) != 5 return 1;
    if check(1, true) != 142 || check(1, false) != 107 return 2;
    if check(2, true) != 7 || check(2, false) != 8 return 3;
    if check(3, false) != 142 return 4;
    return 0;
}
#assert #run probe() == 0;
main :: () -> s32 { return probe(); }
"#,
        &[],
    );
    reject(
        "case-context-restore",
        r#"
#add_context sample: int = 39;
probe :: (x: int) -> int #no_context {
    if x == {
        case 0; push_context,defer_pop; context.sample = 40; #through;
        case 1; return context.sample;
        case; return 1;
    }
    return 7;
}
main :: () -> s32 { return xx probe(0); }
"#,
        &[],
        "accessing context requires an active Context",
    );
}

#[test]
fn a_terminal_switch_closes_the_tail_unless_an_operand_can_break() {
    qualify(
        "switch-termination",
        r#"
#add_context sample: int;
trace: int;
finish :: (x: int) #no_context {
    if x == {
        case 0; trace += 2; return;
        case;   trace += 3; return;
    }
    defer trace = context.sample;
}
value :: (skip: bool) -> int #expand {
    if skip `break;
    return 17;
}
choose :: (x: int, skip: bool) -> (v: int = x + 5) {
    if x == {
        case 1; return value(skip);
        case; return 30;
    }
}
probe :: () -> s32 {
    trace = 0;
    finish(0);
    finish(1);
    if trace != 5 return 1;
    if choose(1, true) != 6 || choose(1, false) != 17 return 2;
    return 0;
}
#assert #run probe() == 0;
main :: () -> s32 { return probe(); }
"#,
        &[],
    );
}
