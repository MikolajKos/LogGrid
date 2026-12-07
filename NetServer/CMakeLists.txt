find_package(Threads REQUIRED)

# Everything of the Master except main(), so the tests link the same code as the program
add_library(LogGridMaster STATIC
    src/engine/MasterServer.cpp
    src/engine/SessionObserverList.cpp
    src/metrics/SessionMetricsObserver.cpp
    src/api/HttpApi.cpp
    src/api/SearchController.cpp
)

# PUBLIC: targets linking LogGridMaster get these include paths and libraries too
target_include_directories(LogGridMaster
    PUBLIC
    ${CMAKE_CURRENT_SOURCE_DIR}/src     # "engine/...", "api/...", "MasterConfig.hpp"
    ${CMAKE_SOURCE_DIR}/external        # httplib.h and json.hpp, used in public headers
)

target_link_libraries(LogGridMaster
    PUBLIC
    NetCommon
    Threads::Threads
)

add_executable(NetServerApp src/main.cpp)
target_link_libraries(NetServerApp PRIVATE LogGridMaster)
