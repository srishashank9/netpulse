cmake_minimum_required(VERSION 3.16)
project(netpulse VERSION 0.1.0 LANGUAGES CXX)

set(CMAKE_CXX_STANDARD 20)
set(CMAKE_CXX_STANDARD_REQUIRED ON)
set(CMAKE_CXX_FLAGS "${CMAKE_CXX_FLAGS} -Wall -Wextra -O2")

find_package(Threads REQUIRED)
find_package(PostgreSQL REQUIRED)
find_path(HIREDIS_INCLUDE_DIR hiredis/hiredis.h REQUIRED)
find_library(HIREDIS_LIBRARY hiredis REQUIRED)

add_executable(netpulse
    src/main.cpp
    src/tcp_prober.cpp
    src/state_manager.cpp
    src/postgres_logger.cpp
    src/api_server.cpp
)

target_include_directories(netpulse PRIVATE include ${HIREDIS_INCLUDE_DIR})
target_link_libraries(netpulse PRIVATE
    Threads::Threads
    ${HIREDIS_LIBRARY}
    PostgreSQL::PostgreSQL
)
