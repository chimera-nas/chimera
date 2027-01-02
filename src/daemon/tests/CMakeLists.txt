# SPDX-FileCopyrightText: 2025-2027 Chimera-NAS Project Contributors
#
# SPDX-License-Identifier: LGPL-2.1-only

# Daemon configuration validation test: export settings that must fail
# startup, two-pass export_id assignment, and sec config round-trip.
chimera_add_netns_test(chimera/daemon/config_test ${Python3_EXECUTABLE}
            ${CMAKE_CURRENT_SOURCE_DIR}/daemon_config_test.py
            $<TARGET_FILE:chimera>)
set_tests_properties(chimera/daemon/config_test PROPERTIES
    TIMEOUT 600
    ENVIRONMENT "LSAN_OPTIONS=suppressions=${CMAKE_SOURCE_DIR}/src/server/smb/tests/suppressions.txt")

# With server.protocols.nfs.versions.3.enabled false the daemon serves NFSv4
# alone: no MOUNT/NLM/NSM listener, no portmap traffic, NFSv3 answered
# PROG_MISMATCH.  Needs its own netns: it binds the portmap port and probes
# the default MOUNT/NLM/NSM ports.
if(CHIMERA_NETNS_TESTING)
    chimera_add_netns_test(chimera/daemon/nfs3_disabled ${Python3_EXECUTABLE}
                ${CMAKE_CURRENT_SOURCE_DIR}/daemon_nfs3_disabled_test.py
                $<TARGET_FILE:chimera>)
    set_tests_properties(chimera/daemon/nfs3_disabled PROPERTIES TIMEOUT 120)
endif()

# The configs the project ships must start: the installed default config
# everywhere, and the Docker image's config on Linux, where its linux
# passthrough mount exists.
chimera_add_netns_test(chimera/daemon/shipped_config/default ${Python3_EXECUTABLE}
            ${CMAKE_CURRENT_SOURCE_DIR}/shipped_config_test.py
            $<TARGET_FILE:chimera> ${CMAKE_SOURCE_DIR}/src/daemon/chimera.json
            ${CMAKE_CURRENT_BINARY_DIR})
set_tests_properties(chimera/daemon/shipped_config/default PROPERTIES TIMEOUT 120)
if(CHIMERA_LINUX)
    chimera_add_netns_test(chimera/daemon/shipped_config/docker ${Python3_EXECUTABLE}
                ${CMAKE_CURRENT_SOURCE_DIR}/shipped_config_test.py
                $<TARGET_FILE:chimera> ${CMAKE_SOURCE_DIR}/chimera-docker.json
                ${CMAKE_CURRENT_BINARY_DIR})
    set_tests_properties(chimera/daemon/shipped_config/docker PROPERTIES TIMEOUT 120)
endif()

add_test(NAME chimera/daemon/native_lifecycle
    COMMAND ${Python3_EXECUTABLE} ${CMAKE_CURRENT_SOURCE_DIR}/daemon_native_test.py
            $<TARGET_FILE:chimera>)
set_tests_properties(chimera/daemon/native_lifecycle PROPERTIES TIMEOUT 120)

# Supervisors that stop with SIGQUIT must get an orderly shutdown, not a core.
if(NOT WIN32)
    add_test(NAME chimera/daemon/sigquit_shutdown
        COMMAND ${Python3_EXECUTABLE} ${CMAKE_CURRENT_SOURCE_DIR}/daemon_signal_test.py
                $<TARGET_FILE:chimera>)
    set_tests_properties(chimera/daemon/sigquit_shutdown PROPERTIES TIMEOUT 120)

    # -l sends logs to a file opened for append, so stdout stays free and
    # logrotate's copytruncate leaves no hole.
    add_test(NAME chimera/daemon/log_file
        COMMAND ${Python3_EXECUTABLE} ${CMAKE_CURRENT_SOURCE_DIR}/daemon_log_file_test.py
                $<TARGET_FILE:chimera>)
    set_tests_properties(chimera/daemon/log_file PROPERTIES TIMEOUT 120)
endif()

# metrics_hostname restricts the scrape endpoint to one address.  The test
# binds 127.0.0.2, which only Linux routes to loopback without setup, and
# then ::1 when the host has IPv6.
if(CMAKE_SYSTEM_NAME STREQUAL "Linux")
    add_test(NAME chimera/daemon/metrics_hostname
        COMMAND ${Python3_EXECUTABLE} ${CMAKE_CURRENT_SOURCE_DIR}/daemon_metrics_hostname_test.py
                $<TARGET_FILE:chimera>)
    set_tests_properties(chimera/daemon/metrics_hostname PROPERTIES TIMEOUT 120)
endif()

# rest_hostname restricts the REST listener to one address, as
# metrics_hostname does for the scrape endpoint.
if(CMAKE_SYSTEM_NAME STREQUAL "Linux")
    add_test(NAME chimera/daemon/rest_hostname
        COMMAND ${Python3_EXECUTABLE} ${CMAKE_CURRENT_SOURCE_DIR}/daemon_rest_hostname_test.py
                $<TARGET_FILE:chimera>)
    set_tests_properties(chimera/daemon/rest_hostname PROPERTIES TIMEOUT 120)
endif()

# Worker thread CPU time is read from /proc at scrape time, so Linux only.
if(CMAKE_SYSTEM_NAME STREQUAL "Linux")
    add_test(NAME chimera/daemon/thread_cpu
        COMMAND ${Python3_EXECUTABLE} ${CMAKE_CURRENT_SOURCE_DIR}/daemon_thread_cpu_test.py
                $<TARGET_FILE:chimera>)
    set_tests_properties(chimera/daemon/thread_cpu PROPERTIES TIMEOUT 120)
endif()

# GET /api/v1/connections lists the NFS connections the server holds: their
# addresses and counters, the filters, a closed connection leaving the list,
# and the endpoint surviving abandoned and concurrent requests.
if(CMAKE_SYSTEM_NAME STREQUAL "Linux")
    add_test(NAME chimera/daemon/connections
        COMMAND ${Python3_EXECUTABLE} ${CMAKE_CURRENT_SOURCE_DIR}/daemon_connections_test.py
                $<TARGET_FILE:chimera>)
    set_tests_properties(chimera/daemon/connections PROPERTIES TIMEOUT 180)

    # connection_placement decides which worker each accepted connection gets.
    add_test(NAME chimera/daemon/connection_placement
        COMMAND ${Python3_EXECUTABLE} ${CMAKE_CURRENT_SOURCE_DIR}/daemon_connection_placement_test.py
                $<TARGET_FILE:chimera>)
    set_tests_properties(chimera/daemon/connection_placement PROPERTIES TIMEOUT 180)
endif()

# The generic configuration parameter walker: type, range and unknown-key
# reporting, nested paths, and continuing past a problem.
add_executable(daemon_params_test daemon_params_test.c)
target_link_libraries(daemon_params_test chimera_daemon_params)
if(MSVC)
    target_compile_options(daemon_params_test PRIVATE /UNDEBUG)
else()
    target_compile_options(daemon_params_test PRIVATE -UNDEBUG)
endif()
add_test(NAME chimera/daemon/params COMMAND daemon_params_test)
set_tests_properties(chimera/daemon/params PROPERTIES TIMEOUT 60)

# The daemon's parameter tables: the new protocols layout applies, the old
# flat names and removed sections are reported as unknown.
add_executable(daemon_server_params_test daemon_server_params_test.c)
target_link_libraries(daemon_server_params_test chimera_daemon_params)
if(MSVC)
    target_compile_options(daemon_server_params_test PRIVATE /UNDEBUG)
else()
    target_compile_options(daemon_server_params_test PRIVATE -UNDEBUG)
endif()
add_test(NAME chimera/daemon/server_params COMMAND daemon_server_params_test)
set_tests_properties(chimera/daemon/server_params PROPERTIES TIMEOUT 60)
