# SPDX-FileCopyrightText: 2025-2026 Chimera-NAS Project Contributors
#
# SPDX-License-Identifier: LGPL-2.1-only

add_library(chimera_smb ${CHIMERA_LIBRARY_TYPE}
    smb.c smb_proc_negotiate.c smb_proc_session_setup.c smb_dump.c smb_trace.c
    smb_proc_tree_connect.c smb_proc_create.c smb_proc_close.c
    smb_proc_set_info.c smb_proc_tree_disconnect.c smb_proc_logoff.c
    smb_proc_write.c smb_proc_read.c smb_proc_query_info.c
    smb_proc_query_directory.c smb_proc_ioctl.c smb_proc_flush.c smb_proc_echo.c
    smb_lsarpc.c smb_dssetup.c smb_srvsvc.c smb_samr.c smb_wkssvc.c smb_sign_request.c smb_secure_send.c smb_proc_set_info_rename.c smb_proc_security.c
    smb_proc_reparse.c smb_proc_object_id.c smb_proc_change_notify.c smb_proc_cancel.c
    smb_proc_sparse.c smb_proc_copychunk.c smb_proc_copyoffload.c
    smb_proc_lock.c smb_proc_oplock_break.c
    smb_notify.c smb_async_interim.c smb_pipe.c smb_sharemode.c smb_ntlm.c smb_durable.c
    smb_wbclient.c smb_account_cache.c smb_lsarpc_names.c smb_auth.c ${CHIMERA_SMB_GSS_SOURCE} smb_kerberos_identity.c
)

# Generate NDR marshalling for the named-pipe RPC interfaces from their .idl
# definitions via ndrzcc (exported as ${NDRZCC} by ext/ndrzcc).
set(NDR_IDL_DIR ${CMAKE_CURRENT_SOURCE_DIR}/idl)
set(NDR_GEN_DIR ${CMAKE_CURRENT_BINARY_DIR}/idl)
file(MAKE_DIRECTORY ${NDR_GEN_DIR})

foreach(iface lsarpc dssetup srvsvc samr wkssvc)
    add_custom_command(
        OUTPUT  ${NDR_GEN_DIR}/${iface}_ndr.c ${NDR_GEN_DIR}/${iface}_ndr.h
        COMMAND ${NDRZCC} ${NDR_IDL_DIR}/${iface}.idl
                ${NDR_GEN_DIR}/${iface}_ndr.c ${NDR_GEN_DIR}/${iface}_ndr.h
        DEPENDS ${NDR_IDL_DIR}/${iface}.idl ${NDRZCC}
        COMMENT "Compiling ${iface}.idl")
    list(APPEND NDR_GEN_SRCS ${NDR_GEN_DIR}/${iface}_ndr.c)
endforeach()

target_sources(chimera_smb PRIVATE ${NDR_GEN_SRCS})
target_include_directories(chimera_smb PRIVATE ${NDR_GEN_DIR})
set_source_files_properties(${NDR_GEN_SRCS}
    PROPERTIES COMPILE_OPTIONS "${CHIMERA_GENERATED_C_OPTIONS}")
add_dependencies(chimera_smb ndrzcc)

target_link_libraries(chimera_smb chimera_server_config chimera_smb_common chimera_vfs evpl ${CHIMERA_GSS_LIB})

# SMB string conversion needs iconv even when Kerberos is disabled.
if(NOT WIN32)
    find_package(Iconv REQUIRED)
    target_link_libraries(chimera_smb Iconv::Iconv)
endif()

# Conditionally link libwbclient for Winbind integration
if(WBCLIENT_FOUND)
    target_include_directories(chimera_smb PRIVATE ${WBCLIENT_INCLUDE_DIRS})
    target_link_libraries(chimera_smb ${WBCLIENT_LIBRARIES})
endif()

install(TARGETS chimera_smb DESTINATION lib)

if (NOT DISABLE_TESTS)
    # Unit test for the generated LSARPC marshalling.  Defined here (not in
    # tests/) so the generated lsarpc_ndr.c custom command is in scope; links
    # the generated marshaller directly, with no server dependency.
    add_executable(smb_lsarpc_test tests/smb_lsarpc_test.c ${NDR_GEN_DIR}/lsarpc_ndr.c)
    target_include_directories(smb_lsarpc_test PRIVATE ${NDR_GEN_DIR})
    set_source_files_properties(${NDR_GEN_DIR}/lsarpc_ndr.c
        PROPERTIES COMPILE_OPTIONS "${CHIMERA_GENERATED_C_OPTIONS}")
    add_dependencies(smb_lsarpc_test ndrzcc)
    add_test(NAME chimera/server/smb/lsarpc COMMAND smb_lsarpc_test)
    set_tests_properties(chimera/server/smb/lsarpc PROPERTIES LABELS "smb")

    # Unit test for the SMB account cache; compiles the cache directly.
    add_executable(smb_account_cache_test tests/smb_account_cache_test.c smb_account_cache.c)
    target_include_directories(smb_account_cache_test PRIVATE ${CMAKE_CURRENT_SOURCE_DIR} ${CMAKE_SOURCE_DIR}/src)
    target_link_libraries(smb_account_cache_test chimera_vfs evpl)
    add_test(NAME chimera/server/smb/account_cache COMMAND smb_account_cache_test)
    set_tests_properties(chimera/server/smb/account_cache PROPERTIES LABELS "smb")

    # Unit test for the RPC handle set a session holds; header-only.
    add_executable(smb_rpc_handles_test tests/smb_rpc_handles_test.c)
    target_include_directories(smb_rpc_handles_test PRIVATE ${CMAKE_CURRENT_SOURCE_DIR} ${CMAKE_SOURCE_DIR}/src)
    target_link_libraries(smb_rpc_handles_test chimera_vfs evpl)
    add_test(NAME chimera/server/smb/rpc_handles COMMAND smb_rpc_handles_test)
    set_tests_properties(chimera/server/smb/rpc_handles PROPERTIES LABELS "smb")

    # Unit test for the LSARPC naming rules; compiles the module directly.
    add_executable(smb_lsarpc_names_test tests/smb_lsarpc_names_test.c smb_lsarpc_names.c smb_account_cache.c)
    target_include_directories(smb_lsarpc_names_test PRIVATE ${CMAKE_CURRENT_SOURCE_DIR} ${CMAKE_SOURCE_DIR}/src)
    target_link_libraries(smb_lsarpc_names_test chimera_vfs evpl)
    add_test(NAME chimera/server/smb/lsarpc_names COMMAND smb_lsarpc_names_test)
    set_tests_properties(chimera/server/smb/lsarpc_names PROPERTIES LABELS "smb")

    add_subdirectory(tests)
endif()

# Exports its data rather than importing it (common/export.h).
target_compile_definitions(chimera_smb PRIVATE CHIMERA_SMB_BUILD)
