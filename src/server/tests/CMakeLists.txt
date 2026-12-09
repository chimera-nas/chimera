# SPDX-FileCopyrightText: 2026 Chimera-NAS Project Contributors
#
# SPDX-License-Identifier: LGPL-2.1-only

# Daemon-level mount tests run a real chimera daemon in a network namespace.
chimera_add_netns_test(chimera/server/mount_create ${Python3_EXECUTABLE} ${CMAKE_CURRENT_SOURCE_DIR}/mount_create_test.py
            $<TARGET_FILE:chimera>
)
set_tests_properties(chimera/server/mount_create PROPERTIES TIMEOUT 60)

# Defaults and round trip of the Kerberos context bounds.
add_executable(config_kerberos_context_test config_kerberos_context_test.c)
target_link_libraries(config_kerberos_context_test chimera_server)
target_include_directories(config_kerberos_context_test PRIVATE ${CMAKE_SOURCE_DIR}/src)

set(CHIMERA_TEST_TIER quick)
chimera_add_netns_test(chimera/server/config_kerberos_context ${CMAKE_CURRENT_BINARY_DIR}/config_kerberos_context_test)
set(CHIMERA_TEST_TIER extended)
