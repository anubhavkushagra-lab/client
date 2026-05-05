cmake_minimum_required(VERSION 3.16)
project(clientsdk16aprl CXX)

if(NOT CMAKE_BUILD_TYPE)
  set(CMAKE_BUILD_TYPE "Release" CACHE STRING "Choose the type of build" FORCE)
endif()
set(CMAKE_CXX_FLAGS_RELEASE "-O3 -DNDEBUG")

set(CMAKE_CXX_STANDARD 17)
set(CMAKE_CXX_STANDARD_REQUIRED ON)

# Find Dependencies
find_package(Threads REQUIRED)
set(CMAKE_PREFIX_PATH "/usr/local" "/usr/lib/x86_64-linux-gnu" ${CMAKE_PREFIX_PATH})
find_package(Protobuf REQUIRED)
find_package(gRPC CONFIG REQUIRED)
find_package(OpenSSL REQUIRED)

# Proto Codegen
set(PROTO_DIR ${CMAKE_SOURCE_DIR}/proto)
set(PROTO_OUT ${CMAKE_BINARY_DIR}/proto_gen)
file(MAKE_DIRECTORY ${PROTO_OUT})

get_target_property(GRPC_CPP_PLUGIN gRPC::grpc_cpp_plugin IMPORTED_LOCATION_NOCONFIG)
if(NOT GRPC_CPP_PLUGIN)
  get_target_property(GRPC_CPP_PLUGIN gRPC::grpc_cpp_plugin IMPORTED_LOCATION)
endif()
if(NOT GRPC_CPP_PLUGIN)
  find_program(GRPC_CPP_PLUGIN NAMES grpc_cpp_plugin HINTS /usr/bin /usr/local/bin REQUIRED)
endif()

find_program(PROTOC_EXE protoc REQUIRED)

add_custom_command(
  OUTPUT  ${PROTO_OUT}/kv.pb.cc ${PROTO_OUT}/kv.pb.h
          ${PROTO_OUT}/kv.grpc.pb.cc ${PROTO_OUT}/kv.grpc.pb.h
          ${PROTO_OUT}/discovery.pb.cc ${PROTO_OUT}/discovery.pb.h
          ${PROTO_OUT}/discovery.grpc.pb.cc ${PROTO_OUT}/discovery.grpc.pb.h
  COMMAND ${PROTOC_EXE}
    --proto_path=${PROTO_DIR}
    --cpp_out=${PROTO_OUT}
    --grpc_out=${PROTO_OUT}
    --plugin=protoc-gen-grpc=${GRPC_CPP_PLUGIN}
    ${PROTO_DIR}/kv.proto ${PROTO_DIR}/discovery.proto
  DEPENDS ${PROTO_DIR}/kv.proto ${PROTO_DIR}/discovery.proto
)

add_library(kv_proto STATIC
  ${PROTO_OUT}/kv.pb.cc
  ${PROTO_OUT}/kv.grpc.pb.cc
  ${PROTO_OUT}/discovery.pb.cc
  ${PROTO_OUT}/discovery.grpc.pb.cc
)
target_include_directories(kv_proto PUBLIC ${PROTO_OUT})
target_link_libraries(kv_proto PUBLIC gRPC::grpc++ protobuf::libprotobuf)

# Core SDK Library
add_library(kv_client STATIC src/kv_client.cpp)
target_include_directories(kv_client PUBLIC include PRIVATE jwt-cpp/include)
target_link_libraries(kv_client PUBLIC 
    kv_proto 
    gRPC::grpc++ 
    protobuf::libprotobuf 
    Threads::Threads 
    OpenSSL::SSL 
    OpenSSL::Crypto
)

# Example: Single Request Benchmark
add_executable(benchmark_single examples/benchmark_single.cpp)
target_link_libraries(benchmark_single PRIVATE kv_client)

# Example: Batch Request Benchmark
add_executable(benchmark_batch examples/benchmark_batch.cpp)
target_link_libraries(benchmark_batch PRIVATE kv_client)

# Example: V8 Load Client (Standalone)
add_executable(load_client_v8 examples/load_client_v8.cpp)
target_link_libraries(load_client_v8 PRIVATE kv_proto gRPC::grpc++ protobuf::libprotobuf Threads::Threads OpenSSL::SSL OpenSSL::Crypto)
