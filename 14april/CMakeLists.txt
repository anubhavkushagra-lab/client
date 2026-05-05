cmake_minimum_required(VERSION 3.16)
project(kv_store_production7 CXX)

set(CMAKE_CXX_STANDARD 17)
set(CMAKE_CXX_STANDARD_REQUIRED ON)

if(NOT CMAKE_BUILD_TYPE)
  set(CMAKE_BUILD_TYPE Release)
endif()
add_compile_options(-O3 -march=native -mtune=native -funroll-loops -fomit-frame-pointer -Wall -Wextra -Wno-unused-parameter)
set(CMAKE_EXE_LINKER_FLAGS "${CMAKE_EXE_LINKER_FLAGS} -static-libstdc++ -static-libgcc")

find_package(Threads REQUIRED)

set(CMAKE_PREFIX_PATH "/usr/local" "/usr/lib/x86_64-linux-gnu" ${CMAKE_PREFIX_PATH})
find_package(absl CONFIG QUIET)
find_package(Protobuf REQUIRED)
find_package(gRPC CONFIG REQUIRED)
find_package(OpenSSL REQUIRED)

find_package(RocksDB CONFIG QUIET)
if(NOT RocksDB_FOUND)
  find_library(ROCKSDB_LIB NAMES rocksdb PATHS /usr/lib /usr/lib/x86_64-linux-gnu)
  find_path(ROCKSDB_INCLUDE_DIR rocksdb/db.h PATHS /usr/include)
  if(ROCKSDB_LIB AND ROCKSDB_INCLUDE_DIR)
    set(ROCKSDB_LIBRARIES ${ROCKSDB_LIB})
    set(ROCKSDB_INCLUDE_DIRS ${ROCKSDB_INCLUDE_DIR})
    set(RocksDB_FOUND TRUE)
  else()
    message(WARNING "RocksDB not found — storage_node will not be built.")
  endif()
endif()

set(JWT_INCLUDE_DIR ${CMAKE_SOURCE_DIR}/jwt-cpp/include)

set(PROTO_DIR   ${CMAKE_SOURCE_DIR}/proto)
set(PROTO_OUT   ${CMAKE_BINARY_DIR}/proto_gen)
file(MAKE_DIRECTORY ${PROTO_OUT})

get_target_property(GRPC_CPP_PLUGIN gRPC::grpc_cpp_plugin IMPORTED_LOCATION_NOCONFIG)
if(NOT GRPC_CPP_PLUGIN)
  get_target_property(GRPC_CPP_PLUGIN gRPC::grpc_cpp_plugin IMPORTED_LOCATION)
endif()
if(NOT GRPC_CPP_PLUGIN)
  find_program(GRPC_CPP_PLUGIN NAMES grpc_cpp_plugin HINTS /usr/local/bin REQUIRED)
endif()
find_program(PROTOC_EXE protoc HINTS /usr/local/bin NO_DEFAULT_PATH)
if(NOT PROTOC_EXE)
  find_program(PROTOC_EXE protoc)
endif()

add_custom_command(
  OUTPUT  ${PROTO_OUT}/kv.pb.cc ${PROTO_OUT}/kv.pb.h
          ${PROTO_OUT}/kv.grpc.pb.cc ${PROTO_OUT}/kv.grpc.pb.h
  COMMAND ${PROTOC_EXE}
    --proto_path=${PROTO_DIR}
    --cpp_out=${PROTO_OUT}
    --grpc_out=${PROTO_OUT}
    --plugin=protoc-gen-grpc=${GRPC_CPP_PLUGIN}
    ${PROTO_DIR}/kv.proto
  DEPENDS ${PROTO_DIR}/kv.proto
)

add_library(kv_proto STATIC ${PROTO_OUT}/kv.pb.cc ${PROTO_OUT}/kv.grpc.pb.cc)
target_include_directories(kv_proto PUBLIC ${PROTO_OUT})
target_link_libraries(kv_proto PUBLIC gRPC::grpc++ protobuf::libprotobuf)

function(kv_binary TARGET SRC)
  add_executable(${TARGET} ${SRC})
  target_include_directories(${TARGET} PRIVATE ${JWT_INCLUDE_DIR} ${PROTO_OUT})
  target_link_libraries(${TARGET} PRIVATE kv_proto Threads::Threads gRPC::grpc++ protobuf::libprotobuf OpenSSL::SSL OpenSSL::Crypto)
endfunction()

if(RocksDB_FOUND)
  kv_binary(storage_node src/storage_node.cpp)
  if(TARGET RocksDB::rocksdb)
    target_link_libraries(storage_node PRIVATE RocksDB::rocksdb)
  else()
    target_link_libraries(storage_node PRIVATE ${ROCKSDB_LIBRARIES})
    target_include_directories(storage_node PRIVATE ${ROCKSDB_INCLUDE_DIRS})
  endif()
endif()

kv_binary(api_node src/api_node.cpp)
kv_binary(client client_package/client.cpp)
kv_binary(load_client client_package/load_client.cpp)
kv_binary(batchclient client_package/batchclient.cpp)
