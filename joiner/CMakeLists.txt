cmake_minimum_required(VERSION 3.25)

# The pure core and its tests need only abseil, protobuf, gtest and benchmark.
# The I/O layer (Kafka, AWS, Redis, gRPC, metrics) is behind a vcpkg manifest
# feature so the core can be built and tested without those heavy deps.
# See docs/DECISIONS.md (D-002).
option(SC_WITH_IO "Build the I/O layer and worker binary" OFF)
if(SC_WITH_IO)
  list(APPEND VCPKG_MANIFEST_FEATURES "io")
endif()

project(streamcombiner_joiner LANGUAGES CXX)

set(CMAKE_CXX_STANDARD 20)
set(CMAKE_CXX_STANDARD_REQUIRED ON)
set(CMAKE_CXX_EXTENSIONS OFF)
set(CMAKE_EXPORT_COMPILE_COMMANDS ON)

find_package(absl CONFIG REQUIRED)
find_package(protobuf CONFIG REQUIRED)
find_package(GTest CONFIG REQUIRED)

enable_testing()
include(GoogleTest)

# Warnings for our own targets only (not generated protobuf code).
add_library(sc_warnings INTERFACE)
target_compile_options(sc_warnings INTERFACE -Wall -Wextra -Wpedantic -Werror)

# ---- Protobuf messages (shared with Go via proto/) --------------------------
set(SC_PROTO_DIR ${CMAKE_CURRENT_SOURCE_DIR}/../proto)
set(SC_PROTO_OUT ${CMAKE_CURRENT_BINARY_DIR}/gen)
file(MAKE_DIRECTORY ${SC_PROTO_OUT})

add_library(sc_proto STATIC
  ${SC_PROTO_DIR}/events.proto
  ${SC_PROTO_DIR}/checkpoint.proto
  ${SC_PROTO_DIR}/admin.proto
)
protobuf_generate(
  TARGET sc_proto
  LANGUAGE cpp
  IMPORT_DIRS ${SC_PROTO_DIR}
  PROTOC_OUT_DIR ${SC_PROTO_OUT}
)
target_include_directories(sc_proto PUBLIC ${SC_PROTO_OUT})
target_link_libraries(sc_proto PUBLIC protobuf::libprotobuf)

# ---- Pure core (HANDOFF.md section 4; invariants 1-2) ---------------------------
# No I/O, clocks, threads or randomness: enforced by scripts/check_core_purity.sh.
add_library(sc_core STATIC
  core/batcher.cc
  core/checkpoint_codec.cc
  core/merger.cc
  core/output_codec.cc
  core/partition.cc
  core/shard.cc
  core/time_bins.cc
)
target_include_directories(sc_core PUBLIC ${CMAKE_CURRENT_SOURCE_DIR})
target_link_libraries(sc_core
  PUBLIC
    sc_proto
    absl::btree
    absl::flat_hash_map
    absl::inlined_vector
    absl::status
    absl::statusor
    absl::strings
  PRIVATE
    sc_warnings
)

# ---- I/O layer and worker (HANDOFF.md section 5) -------------------------------
if(SC_WITH_IO)
  find_package(RdKafka CONFIG REQUIRED)
  find_package(AWSSDK CONFIG REQUIRED COMPONENTS core s3 dynamodb)
  find_package(spdlog CONFIG REQUIRED)
  find_package(nlohmann_json CONFIG REQUIRED)
  find_package(redis++ CONFIG REQUIRED)
  find_package(gRPC CONFIG REQUIRED)
  find_package(prometheus-cpp CONFIG REQUIRED)

  # gRPC stubs for the Admin service (the messages are in sc_proto).
  add_library(sc_admin_grpc STATIC ${SC_PROTO_DIR}/admin.proto)
  protobuf_generate(
    TARGET sc_admin_grpc
    LANGUAGE grpc
    GENERATE_EXTENSIONS .grpc.pb.h .grpc.pb.cc
    PLUGIN "protoc-gen-grpc=$<TARGET_FILE:gRPC::grpc_cpp_plugin>"
    IMPORT_DIRS ${SC_PROTO_DIR}
    PROTOC_OUT_DIR ${SC_PROTO_OUT}
  )
  target_link_libraries(sc_admin_grpc PUBLIC sc_proto gRPC::grpc++)

  add_library(sc_io STATIC
    io/admin_server.cc
    io/ckpt_store.cc
    io/config.cc
    io/envelope.cc
    io/failpoints.cc
    io/fencing.cc
    io/kafka_source.cc
    io/metrics.cc
    io/redis_spend.cc
    io/router.cc
    io/s3_store.cc
    io/writer.cc
  )
  target_include_directories(sc_io PUBLIC ${CMAKE_CURRENT_SOURCE_DIR})
  target_link_libraries(sc_io
    PUBLIC
      sc_core
      RdKafka::rdkafka++
      aws-cpp-sdk-core
      aws-cpp-sdk-s3
      aws-cpp-sdk-dynamodb
      spdlog::spdlog
      redis++::redis++_static
      sc_admin_grpc
      prometheus-cpp::pull
      absl::synchronization
    PRIVATE
      nlohmann_json::nlohmann_json
      sc_warnings
  )

  add_executable(streamcombiner-worker app/main.cc)
  target_link_libraries(streamcombiner-worker PRIVATE sc_io sc_warnings)
endif()

add_subdirectory(tests)
add_subdirectory(bench)
