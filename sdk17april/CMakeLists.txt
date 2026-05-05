cmake_minimum_required(VERSION 3.16)
project(KV_SDK_Examples CXX)

set(CMAKE_CXX_STANDARD 17)
set(CMAKE_CXX_STANDARD_REQUIRED ON)

set(CMAKE_EXE_LINKER_FLAGS "${CMAKE_EXE_LINKER_FLAGS} -static-libstdc++ -static-libgcc")

# ── Dependencies ───────────────────────────────────────────────────────────────
find_package(Threads REQUIRED)

set(CMAKE_PREFIX_PATH "/usr/local" "/usr/lib/x86_64-linux-gnu" ${CMAKE_PREFIX_PATH})
find_package(absl CONFIG QUIET)
find_package(Protobuf REQUIRED)
find_package(gRPC CONFIG REQUIRED)
find_package(OpenSSL REQUIRED)

find_program(PROTOC_EXE protoc HINTS /usr/local/bin REQUIRED)
if(NOT GRPC_CPP_PLUGIN)
  get_target_property(GRPC_CPP_PLUGIN gRPC::grpc_cpp_plugin IMPORTED_LOCATION)
endif()
if(NOT GRPC_CPP_PLUGIN)
  find_program(GRPC_CPP_PLUGIN NAMES grpc_cpp_plugin HINTS /usr/bin /usr/local/bin REQUIRED)
endif()

# Protobuf / gRPC Generation
set(PROTO_DIR ${CMAKE_CURRENT_SOURCE_DIR}/proto)
set(PROTO_OUT ${CMAKE_CURRENT_BINARY_DIR}/generated)
file(MAKE_DIRECTORY ${PROTO_OUT})

set(PROTOS "${PROTO_DIR}/kv.proto" "${PROTO_DIR}/discovery.proto")
set(PROTO_SRCS "${PROTO_OUT}/kv.pb.cc" "${PROTO_OUT}/discovery.pb.cc")
set(PROTO_HDRS "${PROTO_OUT}/kv.pb.h" "${PROTO_OUT}/discovery.pb.h")
set(GRPC_SRCS "${PROTO_OUT}/kv.grpc.pb.cc" "${PROTO_OUT}/discovery.grpc.pb.cc")
set(GRPC_HDRS "${PROTO_OUT}/kv.grpc.pb.h" "${PROTO_OUT}/discovery.grpc.pb.h")

add_custom_command(
    OUTPUT ${PROTO_SRCS} ${PROTO_HDRS} ${GRPC_SRCS} ${GRPC_HDRS}
    COMMAND ${PROTOC_EXE}
    ARGS --cpp_out ${PROTO_OUT}
         --grpc_out ${PROTO_OUT}
         --plugin=protoc-gen-grpc=${GRPC_CPP_PLUGIN}
         -I ${PROTO_DIR}
         ${PROTOS}
    DEPENDS ${PROTOS}
)

add_library(kv_proto_gen STATIC ${PROTO_SRCS} ${GRPC_SRCS})
target_include_directories(kv_proto_gen PUBLIC ${PROTO_OUT})
target_link_libraries(kv_proto_gen PUBLIC gRPC::grpc++ protobuf::libprotobuf OpenSSL::SSL OpenSSL::Crypto)

# ── Examples ──────────────────────────────────────────────────────────────────
macro(kv_example name src)
    add_executable(${name} ${src})
    target_link_libraries(${name} PRIVATE kv_proto_gen Threads::Threads OpenSSL::SSL OpenSSL::Crypto)
    target_include_directories(${name} PRIVATE ${PROTO_OUT})
endmacro()

kv_example(unary_client examples/unary_client.cpp)
kv_example(batch_client examples/batch_client.cpp)
kv_example(load_client_v8 examples/load_client_v8.cpp)
kv_example(batch_client_v8 examples/batch_client_v8.cpp)
kv_example(load_client_single examples/load_client_single.cpp)

install(TARGETS unary_client batch_client DESTINATION bin)
