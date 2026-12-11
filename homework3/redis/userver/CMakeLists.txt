cmake_minimum_required(VERSION 3.20)
project(leaderboard LANGUAGES CXX)

set(USERVER_FEATURE_UTEST OFF)
set(USERVER_FEATURE_CHAOTIC_OPENAPI OFF)
set(USERVER_FEATURE_REDIS ON)
add_subdirectory(/opt/userver userver)
userver_setup_environment()

add_executable(leaderboard main.cpp)
target_link_libraries(leaderboard PRIVATE userver::redis)
