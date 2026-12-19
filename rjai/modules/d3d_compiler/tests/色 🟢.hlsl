#ifdef REJECT
#error rejected_by_fixture
#endif
float4 paint() : SV_Target { return float4(0, 1, 0, 1); }
