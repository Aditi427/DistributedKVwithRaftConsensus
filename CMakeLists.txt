cmake_minimum_required(VERSION 3.10)
project(raft_kv CXX)

set(CMAKE_CXX_STANDARD 17)
set(CMAKE_CXX_STANDARD_REQUIRED ON)

find_package(Threads REQUIRED)
include_directories(include)

add_executable(raft_demo src/main.cpp src/RaftNode.cpp src/Network.cpp)
target_link_libraries(raft_demo PRIVATE Threads::Threads)
