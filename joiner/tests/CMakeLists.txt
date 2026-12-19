function(sc_add_test name)
  add_executable(${name} ${ARGN})
  target_link_libraries(${name} PRIVATE sc_warnings GTest::gtest_main)
  gtest_discover_tests(${name} DISCOVERY_TIMEOUT 60)
endfunction()

sc_add_test(proto_roundtrip_test proto_roundtrip_test.cc)
target_link_libraries(proto_roundtrip_test PRIVATE sc_proto)

# Core unit tests (HANDOFF.md 10.1).
sc_add_test(core_unit_test
  time_bins_test.cc
)
target_link_libraries(core_unit_test PRIVATE sc_core)
