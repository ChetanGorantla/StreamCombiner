function(sc_add_test name)
  add_executable(${name} ${ARGN})
  target_link_libraries(${name} PRIVATE sc_warnings GTest::gtest_main)
  gtest_discover_tests(${name} DISCOVERY_TIMEOUT 60)
endfunction()

sc_add_test(proto_roundtrip_test proto_roundtrip_test.cc)
target_link_libraries(proto_roundtrip_test PRIVATE sc_proto)

# Core unit tests (HANDOFF.md 10.1).
sc_add_test(core_unit_test
  batcher_test.cc
  checkpoint_codec_test.cc
  join_rules_test.cc
  merger_test.cc
  output_codec_test.cc
  shard_test.cc
  time_bins_test.cc
)
target_link_libraries(core_unit_test PRIVATE sc_core)
target_compile_definitions(core_unit_test PRIVATE
  SC_GOLDEN_DIR="${CMAKE_CURRENT_SOURCE_DIR}/golden")

# Property and simulation tests (HANDOFF.md 10.2).
sc_add_test(core_sim_test sim_test.cc sim_streams.cc)
target_link_libraries(core_sim_test PRIVATE sc_core)

# I/O layer tests: no infrastructure, fakes for S3 and DynamoDB.
if(SC_WITH_IO)
  sc_add_test(io_unit_test
    aws_test_env.cc
    io_admin_server_test.cc
    io_basics_test.cc
    io_pipeline_test.cc
    io_spend_test.cc
    sim_streams.cc
  )
  target_link_libraries(io_unit_test PRIVATE sc_io)
endif()
