# SPDX-FileCopyrightText: 2025-2026 Chimera-NAS Project Contributors
#
# SPDX-License-Identifier: LGPL-2.1-only

add_library(chimera_daemon_params STATIC daemon_params.c daemon_server_params.c)

target_link_libraries(chimera_daemon_params PUBLIC chimera_server jansson PRIVATE chimera_common chimera_metrics ${CHIMERA_OTEL_LIBS})

add_executable(chimera daemon.c)

target_link_libraries(chimera PRIVATE chimera_daemon_params chimera_server chimera_common chimera_metrics ${CHIMERA_OTEL_LIBS})

install(TARGETS chimera DESTINATION sbin)
install(FILES chimera.json DESTINATION etc)

configure_file(
  ${CMAKE_CURRENT_SOURCE_DIR}/daemon.h.in
  ${CMAKE_CURRENT_BINARY_DIR}/daemon.h
)
include_directories(${CMAKE_CURRENT_BINARY_DIR})

if (NOT DISABLE_TESTS)
    add_subdirectory(tests)
endif()
