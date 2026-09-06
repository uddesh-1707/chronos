cmake_minimum_required(VERSION 3.15)
project(chronos VERSION 1.0 LANGUAGES CXX)

set(CMAKE_CXX_STANDARD 17)
set(CMAKE_CXX_STANDARD_REQUIRED ON)

find_package(Threads REQUIRED)
find_package(Boost REQUIRED COMPONENTS system filesystem)

# Use pkg-config to find libpqxx (Ubuntu doesn't ship PQXXConfig.cmake)
find_package(PkgConfig REQUIRED)
pkg_check_modules(PQXX REQUIRED libpqxx)

find_package(Protobuf REQUIRED)
find_package(gRPC CONFIG REQUIRED)
find_package(spdlog REQUIRED)

include_directories(${CMAKE_SOURCE_DIR}/include)
include_directories(${PQXX_INCLUDE_DIRS})

set(PROTO_FILE ${CMAKE_SOURCE_DIR}/proto/scheduler.proto)
set(GENERATED_DIR ${CMAKE_BINARY_DIR}/generated)
file(MAKE_DIRECTORY ${GENERATED_DIR})

add_custom_command(
    OUTPUT ${GENERATED_DIR}/scheduler.pb.cc ${GENERATED_DIR}/scheduler.grpc.pb.cc
    COMMAND protoc
        --proto_path=${CMAKE_SOURCE_DIR}/proto
        --cpp_out=${GENERATED_DIR}
        --grpc_out=${GENERATED_DIR}
        --plugin=protoc-gen-grpc=/usr/bin/grpc_cpp_plugin
        ${PROTO_FILE}
    DEPENDS ${PROTO_FILE}
)

file(GLOB COMMON_SRC src/*.cpp)
set(COORDINATOR_SRC ${COMMON_SRC} ${GENERATED_DIR}/scheduler.pb.cc ${GENERATED_DIR}/scheduler.grpc.pb.cc)

add_executable(chronos_coordinator ${COORDINATOR_SRC})
target_compile_definitions(chronos_coordinator PRIVATE BUILD_COORDINATOR)
target_link_libraries(chronos_coordinator 
    ${PQXX_LIBRARIES}
    gRPC::grpc++ 
    protobuf::libprotobuf 
    Boost::system 
    Boost::filesystem 
    spdlog::spdlog 
    ${CMAKE_THREAD_LIBS_INIT}
)

add_executable(chronos_worker ${COORDINATOR_SRC})
target_compile_definitions(chronos_worker PRIVATE BUILD_WORKER)
target_link_libraries(chronos_worker 
    ${PQXX_LIBRARIES}
    gRPC::grpc++ 
    protobuf::libprotobuf 
    Boost::system 
    Boost::filesystem 
    spdlog::spdlog 
    ${CMAKE_THREAD_LIBS_INIT}
)

add_executable(chronos_scheduler ${COORDINATOR_SRC})
target_compile_definitions(chronos_scheduler PRIVATE BUILD_SCHEDULER)
target_link_libraries(chronos_scheduler 
    ${PQXX_LIBRARIES}
    gRPC::grpc++ 
    protobuf::libprotobuf 
    Boost::system 
    Boost::filesystem 
    spdlog::spdlog 
    ${CMAKE_THREAD_LIBS_INIT}
)
