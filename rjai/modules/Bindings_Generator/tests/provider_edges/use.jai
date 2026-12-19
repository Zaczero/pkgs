#import "Basic";

peer :: #library "libprovider_edges.a";
Provider_Result :: s32;
Provider_Callback :: #type (q: *Provider_Queue, c: *Provider_Command, k: Provider_Kind) -> s32 #c_call;
#load "generated.jai";

handle :: (q: *Provider_Queue, c: *Provider_Command, k: Provider_Kind) -> s32 #c_call {
    if k != .End return 0;
    return 3 * q.base + c.value;
}

main :: () {
    assert(PROVIDER_VALUE == 23);
    assert(PROVIDER_MACRO_FLOAT == 2.5);
    assert(size_of(Provider_Kind) == 1 && cast(u8) Provider_Kind.End == 255);
    packet: Provider_Packet;
    packet.payload.total = 42;
    assert(packet.payload.offset == 42);
    result: float32;
    provider_store(*result);
    assert(result == 1.25);
    queue: Provider_Queue;
    queue.base = 11;
    assert(Provider_Queue.invoke(*queue, handle, 8) == 42);
    print("provider binding edges passed\n");
}
