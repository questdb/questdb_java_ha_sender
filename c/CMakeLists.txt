cmake_minimum_required(VERSION 3.15)
project(questdb_ha_sender_cpp CXX)

set(CMAKE_CXX_STANDARD 17)
set(CMAKE_CXX_STANDARD_REQUIRED ON)

if(NOT CMAKE_BUILD_TYPE)
    set(CMAKE_BUILD_TYPE Release)
endif()

# The C/C++ client. By default the release tag below is fetched from GitHub. To build
# against a local checkout instead, pass -DQUESTDB_CLIENT_DIR=/path/to/c-questdb-client.
set(QUESTDB_CLIENT_VERSION "7.3.0" CACHE STRING "c-questdb-client release tag to fetch")
set(QUESTDB_CLIENT_DIR "" CACHE PATH "Optional local c-questdb-client checkout")

# The probe uses tls_verify=unsafe_off, so keep that escape hatch compiled in. (The egress
# reader that the probe queries through is always part of the C ABI.)
set(QUESTDB_ENABLE_INSECURE_SKIP_VERIFY ON CACHE BOOL "" FORCE)

if(QUESTDB_CLIENT_DIR)
    add_subdirectory(${QUESTDB_CLIENT_DIR} ${CMAKE_BINARY_DIR}/questdb_client_build)
else()
    include(FetchContent)
    FetchContent_Declare(
        questdb_client
        GIT_REPOSITORY https://github.com/questdb/c-questdb-client.git
        GIT_TAG ${QUESTDB_CLIENT_VERSION}
        GIT_SHALLOW TRUE)
    FetchContent_MakeAvailable(questdb_client)
    set(QUESTDB_CLIENT_DIR ${questdb_client_SOURCE_DIR})
endif()

find_package(ZLIB REQUIRED)

add_executable(csv_parallel_sender csv_parallel_sender.cpp)
target_include_directories(csv_parallel_sender PRIVATE ${QUESTDB_CLIENT_DIR}/include)
target_link_libraries(csv_parallel_sender PRIVATE questdb_client ZLIB::ZLIB)

find_package(Threads REQUIRED)
target_link_libraries(csv_parallel_sender PRIVATE Threads::Threads)
