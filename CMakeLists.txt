cmake_minimum_required(VERSION 3.20)
project(highload_hw3 LANGUAGES CXX)

set(CMAKE_CXX_STANDARD 20)
set(CMAKE_CXX_STANDARD_REQUIRED ON)
set(CMAKE_CXX_EXTENSIONS OFF)

add_executable(gen_csv src/gen_csv.cpp)
if(UNIX AND NOT APPLE)
    target_link_options(gen_csv PRIVATE -static)
endif()

add_executable(mapper src/mapper.cpp)
if(UNIX AND NOT APPLE)
    target_link_options(mapper PRIVATE -static)
endif()

add_executable(reducer src/reducer.cpp)
if(UNIX AND NOT APPLE)
    target_link_options(reducer PRIVATE -static)
endif()