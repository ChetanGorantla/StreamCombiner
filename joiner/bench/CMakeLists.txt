# Google Benchmark suite (HANDOFF.md 10.4). Build with the release preset:
#   make bench
find_package(benchmark CONFIG REQUIRED)
add_executable(core_bench core_bench.cc)
target_link_libraries(core_bench PRIVATE sc_core sc_warnings benchmark::benchmark)
