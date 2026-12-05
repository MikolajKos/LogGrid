# Everything of the Worker except main(), so the tests and bench link the same code as the program
add_library(LogGridWorker STATIC
    src/worker/WorkerClient.cpp
)

# PUBLIC: targets linking LogGridWorker get these include paths and libraries too
target_include_directories(LogGridWorker
    PUBLIC
    ${CMAKE_CURRENT_SOURCE_DIR}/src     # "worker/...", "processing/...", "concurrency/...", "WorkerConfig.hpp"
)

target_link_libraries(LogGridWorker
    PUBLIC
    NetCommon
)

add_executable(NetClientApp src/main.cpp)
target_link_libraries(NetClientApp PRIVATE LogGridWorker)
