# Unit tests executable
add_executable(LogGridTests
    test_thread_pool.cpp
    test_file_processor.cpp
    test_worker_client.cpp
    test_telemetry_parser.cpp
    test_telemetry_stats.cpp
    test_env_config.cpp
    test_process_config.cpp
    test_session_observers.cpp
)

# The libraries bring their include paths and NetCommon with them
target_link_libraries(LogGridTests
    PRIVATE
    gtest
    gtest_main
    LogGridWorker
    LogGridMaster
)

include(GoogleTest)
gtest_discover_tests(LogGridTests)

# Integration tests executable
add_executable(LogGridIntegrationTests
    test_worker_integration.cpp
    test_master_integration.cpp
)

target_link_libraries(LogGridIntegrationTests
    PRIVATE
    gtest
    gtest_main
    LogGridWorker
    LogGridMaster
)

target_include_directories(LogGridIntegrationTests
    PRIVATE
    ${CMAKE_SOURCE_DIR}/tests   # FakeWorker.hpp, TestServer.hpp
)

include(GoogleTest)
gtest_discover_tests(LogGridIntegrationTests)