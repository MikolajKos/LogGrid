# Single-threaded run of a chunk processor (BufferedChunkProcessor) over a whole file, for profiling (see profile_chunk.cpp)
add_executable(profile_chunk profile_chunk.cpp)

target_include_directories(profile_chunk PRIVATE ${CMAKE_SOURCE_DIR}/NetClient/src)
target_link_libraries(profile_chunk PRIVATE NetCommon)
