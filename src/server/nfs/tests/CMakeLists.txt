# SPDX-FileCopyrightText: 2025-2026 Chimera-NAS Project Contributors
#
# SPDX-License-Identifier: LGPL-2.1-only

# The association registry's test seams (nfs4_assoc_test_gate.h): chimera_nfs
# has them in a test build, and the unit tests here that compile its sources
# directly must agree with it.
add_compile_definitions(CHIMERA_NFS4_ASSOC_TEST_SEAMS)

# NFS3 model-based (Quint) wire-protocol tests.
add_subdirectory(quint)

# Unit test for the unified NFSv4 state model (Phases 1-4).
add_executable(test_state_table test_state_table.c)
target_link_libraries(test_state_table chimera_nfs chimera_server chimera_vfs chimera_nfs_common chimera_common evpl evpl_rpc2 ${CHIMERA_UUID_LIB})
target_include_directories(test_state_table PRIVATE
    ${CMAKE_SOURCE_DIR}/src
    ${CMAKE_SOURCE_DIR}/src/server/nfs
    ${NFS_COMMON_INCLUDE_DIR})

# Quick tier: no I/O, sub-second (it includes the layout stateid epoch and
# refcount test, which the merge-queue gate should cover).
set(CHIMERA_TEST_TIER quick)
add_test(NAME chimera/server/nfs/state_table
    COMMAND ${CMAKE_CURRENT_BINARY_DIR}/test_state_table)

# NFSv4 client ID allocator: layouts, config schema, status set, completion
# contract (quick tier: no I/O, sub-second).  It drives the threaded "test"
# backend, which is not built for native Windows.
if (NOT WIN32)
add_executable(test_clientid_allocator test_clientid_allocator.c)
target_link_libraries(test_clientid_allocator chimera_nfs chimera_server chimera_vfs chimera_nfs_common chimera_common evpl evpl_rpc2 ${CHIMERA_UUID_LIB})
target_include_directories(test_clientid_allocator PRIVATE
    ${CMAKE_SOURCE_DIR}/src
    ${CMAKE_SOURCE_DIR}/src/server/nfs
    ${NFS_COMMON_INCLUDE_DIR})
add_test(NAME chimera/server/nfs/clientid_allocator COMMAND test_clientid_allocator)
set_tests_properties(chimera/server/nfs/clientid_allocator PROPERTIES TIMEOUT 30)
endif()
add_test(NAME chimera/server/nfs/clientid_decode_cli
    COMMAND $<TARGET_FILE:chimera-clientid> decode 0x102a300069000064 0x102a000000000005 0x2000000000000001 0x2001000000000101)
set_tests_properties(chimera/server/nfs/clientid_decode_cli PROPERTIES
    PASS_REGULAR_EXPRESSION "node 42 instance 3 generation 105 sequence 100.*invalid fields.*Type 2, invalid fields.*Type 2: node 1 epoch 1 sequence 1")
add_test(NAME chimera/server/nfs/clientid_decode_cli_json
    COMMAND $<TARGET_FILE:chimera-clientid> decode --json 0x102a300069000064 0x2001000001bd1de8 0x2000000000000001 0x3000000000000001)
set_tests_properties(chimera/server/nfs/clientid_decode_cli_json PROPERTIES
    PASS_REGULAR_EXPRESSION "\"type\":1,\"version\":0,\"status\":\"ok\",\"node_id\":42,\"instance\":3,\"generation\":105,\"sequence\":100.*\"type\":2,\"status\":\"ok\",\"node_id\":1,\"epoch\":113949,\"sequence\":232.*\"type\":2,\"status\":\"invalid\".*\"type\":3,\"status\":\"unsupported\"")
set(CHIMERA_TEST_TIER extended)

# Deterministic OPEN/CLOSE lifetime regression: cheap enough to gate merges,
# and below the atomic wire operations modeled by the Quint tests.
add_executable(test_open_state_lookup test_open_state_lookup.c)
target_link_libraries(test_open_state_lookup chimera_nfs chimera_server chimera_vfs chimera_nfs_common chimera_common evpl evpl_rpc2 ${CHIMERA_UUID_LIB})
target_include_directories(test_open_state_lookup PRIVATE
    ${CMAKE_SOURCE_DIR}/src
    ${CMAKE_SOURCE_DIR}/src/server/nfs
    ${NFS_COMMON_INCLUDE_DIR})
set(CHIMERA_TEST_TIER quick)
add_test(NAME chimera/server/nfs/open_state_lookup COMMAND test_open_state_lookup)
set(CHIMERA_TEST_TIER extended)

# The state teardown's handling of byte-range claims against a real VFS: a shim
# module over memfs records the claim releases that reach the backend.  The
# test binary embeds memfs and exports the shim; ENABLE_EXPORTS lets the VFS
# find it, as in vfs_claim_session_test.
add_executable(test_keep_claims test_keep_claims.c)
target_link_libraries(test_keep_claims chimera_nfs chimera_server chimera_vfs chimera_vfs_memfs_objs chimera_nfs_common chimera_common evpl evpl_rpc2 ${CHIMERA_UUID_LIB})
target_include_directories(test_keep_claims PRIVATE
    ${CMAKE_SOURCE_DIR}/src
    ${CMAKE_SOURCE_DIR}/src/server/nfs
    ${NFS_COMMON_INCLUDE_DIR})
set_target_properties(test_keep_claims PROPERTIES ENABLE_EXPORTS ON)
add_test(NAME chimera/server/nfs/keep_claims COMMAND test_keep_claims)
set_tests_properties(chimera/server/nfs/keep_claims PROPERTIES TIMEOUT 60)

# chimera_nfs exports only its public symbols, so a test of the state, session
# and handler internals compiles those sources in.
set(NFS_STATE_TEST_SOURCES
    ${CMAKE_CURRENT_SOURCE_DIR}/../nfs4_proc_close.c
    ${CMAKE_CURRENT_SOURCE_DIR}/../nfs4_proc_open_downgrade.c
    ${CMAKE_CURRENT_SOURCE_DIR}/../nfs4_proc_free_stateid.c
    ${CMAKE_CURRENT_SOURCE_DIR}/../nfs4_proc_lock.c
    ${CMAKE_CURRENT_SOURCE_DIR}/../nfs4_proc_locku.c
    ${CMAKE_CURRENT_SOURCE_DIR}/../nfs4_proc_delegreturn.c
    ${CMAKE_CURRENT_SOURCE_DIR}/../nfs4_proc_open_confirm.c
    ${CMAKE_CURRENT_SOURCE_DIR}/../nfs4_session.c
    ${CMAKE_CURRENT_SOURCE_DIR}/../nfs4_state.c
    ${CMAKE_CURRENT_SOURCE_DIR}/../nfs4_layout_table.c
    ${CMAKE_CURRENT_SOURCE_DIR}/../nfs4_lease.c
    ${CMAKE_CURRENT_SOURCE_DIR}/nsm_renew_stub.c
    ${CMAKE_CURRENT_SOURCE_DIR}/../nfs4_recovery.c
    ${CMAKE_CURRENT_SOURCE_DIR}/../nfs4_drc.c
    ${CMAKE_CURRENT_SOURCE_DIR}/../nfs3_drc.c
    ${CMAKE_CURRENT_SOURCE_DIR}/../nfs4_v40_drc.c
    ${CMAKE_CURRENT_SOURCE_DIR}/../nfs_drc_reply.c
    ${CMAKE_CURRENT_SOURCE_DIR}/../nfs4_callback.c
    ${CMAKE_CURRENT_SOURCE_DIR}/../nfs_peer_probe.c
    ${CMAKE_CURRENT_SOURCE_DIR}/../nfs4_cb.c)

# Partial LOCKU and re-LOCK against a real VFS: a shim module over memfs logs the
# acquires and claim releases that reach the backend, in order, so the test can
# check that every remainder has a record of its own before the old one is
# released, and that the live records match what LOCK and LOCKU leave held.
# The lease sweep is internal to chimera_nfs, so this is built from the sources,
# like test_stateid_scope.
add_executable(test_locku_split
    test_locku_split.c
    ${NFS_STATE_TEST_SOURCES})
target_link_libraries(test_locku_split chimera_vfs chimera_vfs_memfs_objs chimera_common evpl evpl_rpc2 ${CHIMERA_UUID_LIB} ${CHIMERA_RCU_LIBS})
add_dependencies(test_locku_split chimera_nfs_common)
target_compile_definitions(test_locku_split PRIVATE CHIMERA_NFS_BUILD)
target_include_directories(test_locku_split PRIVATE
    ${CMAKE_SOURCE_DIR}/src
    ${CMAKE_SOURCE_DIR}/src/server/nfs
    ${NFS_COMMON_INCLUDE_DIR})
set_target_properties(test_locku_split PROPERTIES ENABLE_EXPORTS ON)
add_test(NAME chimera/server/nfs/locku_split COMMAND test_locku_split)
set_tests_properties(chimera/server/nfs/locku_split PROPERTIES TIMEOUT 120)

# A stateid is usable only from requests under the acceptor its client record was
# created under: real op handlers against fixture client records of two acceptors.
add_executable(test_stateid_scope
    test_stateid_scope.c
    ${NFS_STATE_TEST_SOURCES})
target_include_directories(test_stateid_scope PRIVATE
    ${CMAKE_CURRENT_SOURCE_DIR}/..
    ${CMAKE_SOURCE_DIR}/src
    ${NFS_COMMON_INCLUDE_DIR})
target_link_libraries(test_stateid_scope chimera_vfs chimera_vfs_memfs_objs chimera_common evpl evpl_rpc2 ${CHIMERA_UUID_LIB} ${CHIMERA_RCU_LIBS})
add_dependencies(test_stateid_scope chimera_nfs_common)
target_compile_definitions(test_stateid_scope PRIVATE CHIMERA_NFS_BUILD)
set(CHIMERA_TEST_TIER quick)
add_test(NAME chimera/server/nfs/stateid_scope COMMAND test_stateid_scope)
set_tests_properties(chimera/server/nfs/stateid_scope PROPERTIES TIMEOUT 60)
set(CHIMERA_TEST_TIER extended)

# The layout table's recall barrier: batched holder snapshots, overlapping
# recalls, waiter withdrawal.  The table's symbols are internal to chimera_nfs,
# so it is compiled in directly and the test supplies the two layout-state
# refcount helpers it calls.
add_executable(test_layout_table test_layout_table.c
    ${CMAKE_CURRENT_SOURCE_DIR}/../nfs4_layout_table.c)
target_include_directories(test_layout_table PRIVATE
    ${CMAKE_SOURCE_DIR}/src
    ${CMAKE_CURRENT_SOURCE_DIR}/..
    ${NFS_COMMON_INCLUDE_DIR})
target_compile_definitions(test_layout_table PRIVATE XXH_INLINE_ALL)
target_link_libraries(test_layout_table chimera_common evpl ${CHIMERA_UUID_LIB})
add_dependencies(test_layout_table chimera_nfs_common)
set(CHIMERA_TEST_TIER quick)
add_test(NAME chimera/server/nfs/layout_table COMMAND test_layout_table)
set_tests_properties(chimera/server/nfs/layout_table PROPERTIES TIMEOUT 30)
set(CHIMERA_TEST_TIER extended)

# Exercise the asynchronous RPC2 disconnect / NLM grant-job lifetime directly.
add_executable(test_nlm_grant_disconnect test_nlm_grant_disconnect.c
    ${CMAKE_CURRENT_SOURCE_DIR}/../nfs_peer_probe.c)
target_include_directories(test_nlm_grant_disconnect PRIVATE
    ${CMAKE_SOURCE_DIR}/src
    ${CMAKE_CURRENT_SOURCE_DIR}/..
    ${NFS_COMMON_INCLUDE_DIR})
target_link_libraries(test_nlm_grant_disconnect
    chimera_nfs_common chimera_common evpl evpl_rpc2)
add_dependencies(test_nlm_grant_disconnect chimera_nfs_common)
set(CHIMERA_TEST_TIER quick)
add_test(NAME chimera/server/nfs/nlm_grant_disconnect COMMAND test_nlm_grant_disconnect)
set_tests_properties(chimera/server/nfs/nlm_grant_disconnect PROPERTIES TIMEOUT 30)
set(CHIMERA_TEST_TIER extended)

# A GRANTED callback to an unreachable client is dropped, not aborted on.
add_executable(test_nlm_grant_unreachable test_nlm_grant_unreachable.c
    ${CMAKE_CURRENT_SOURCE_DIR}/../nfs_peer_probe.c)
target_include_directories(test_nlm_grant_unreachable PRIVATE
    ${CMAKE_SOURCE_DIR}/src
    ${CMAKE_CURRENT_SOURCE_DIR}/..
    ${NFS_COMMON_INCLUDE_DIR})
target_link_libraries(test_nlm_grant_unreachable
    chimera_nfs_common chimera_common evpl evpl_rpc2)
add_dependencies(test_nlm_grant_unreachable chimera_nfs_common)
set(CHIMERA_TEST_TIER quick)
add_test(NAME chimera/server/nfs/nlm_grant_unreachable COMMAND test_nlm_grant_unreachable)
set_tests_properties(chimera/server/nfs/nlm_grant_unreachable PROPERTIES TIMEOUT 30)
set(CHIMERA_TEST_TIER extended)

# The reboot notify skips unreachable monitored hosts and spawns without
# parking the spawning thread.
add_executable(test_nsm_notify_unreachable test_nsm_notify_unreachable.c
    ${CMAKE_CURRENT_SOURCE_DIR}/../nfs_peer_probe.c)
target_include_directories(test_nsm_notify_unreachable PRIVATE
    ${CMAKE_SOURCE_DIR}/src
    ${CMAKE_CURRENT_SOURCE_DIR}/..
    ${NFS_COMMON_INCLUDE_DIR})
target_link_libraries(test_nsm_notify_unreachable
    chimera_nfs_common chimera_common evpl evpl_rpc2)
add_dependencies(test_nsm_notify_unreachable chimera_nfs_common)
set(CHIMERA_TEST_TIER quick)
add_test(NAME chimera/server/nfs/nsm_notify_unreachable COMMAND test_nsm_notify_unreachable)
set_tests_properties(chimera/server/nfs/nsm_notify_unreachable PROPERTIES TIMEOUT 30)
set(CHIMERA_TEST_TIER extended)

# A host without rpcbind runs unregistered instead of aborting at startup or
# shutdown.
add_executable(test_external_portmap_unreachable
    test_external_portmap_unreachable.c
    ${CMAKE_CURRENT_SOURCE_DIR}/../nfs_peer_probe.c)
target_include_directories(test_external_portmap_unreachable PRIVATE
    ${CMAKE_SOURCE_DIR}/src
    ${CMAKE_CURRENT_SOURCE_DIR}/..
    ${NFS_COMMON_INCLUDE_DIR})
target_link_libraries(test_external_portmap_unreachable
    chimera_nfs_common chimera_common evpl evpl_rpc2)
add_dependencies(test_external_portmap_unreachable chimera_nfs_common)
set(CHIMERA_TEST_TIER quick)
add_test(NAME chimera/server/nfs/external_portmap_unreachable
    COMMAND test_external_portmap_unreachable)
set_tests_properties(chimera/server/nfs/external_portmap_unreachable PROPERTIES TIMEOUT 30)
set(CHIMERA_TEST_TIER extended)

# Reachability probe used before connecting to client-supplied addresses.
add_executable(test_peer_probe test_peer_probe.c
    ${CMAKE_CURRENT_SOURCE_DIR}/../nfs_peer_probe.c)
target_include_directories(test_peer_probe PRIVATE
    ${CMAKE_SOURCE_DIR}/src
    ${CMAKE_CURRENT_SOURCE_DIR}/..
    ${NFS_COMMON_INCLUDE_DIR})
target_link_libraries(test_peer_probe
    chimera_nfs_common chimera_common evpl evpl_rpc2)
add_dependencies(test_peer_probe chimera_nfs_common)
set(CHIMERA_TEST_TIER quick)
add_test(NAME chimera/server/nfs/peer_probe COMMAND test_peer_probe)
set_tests_properties(chimera/server/nfs/peer_probe PROPERTIES TIMEOUT 30)
set(CHIMERA_TEST_TIER extended)

# Unit test for the NFS4.1 SEQUENCE replay slot state machine.  Drives
# nfs4_replay_slot_acquire / _finalize directly.  We compile the
# session source file straight into the test executable (rather than
# linking libchimera_nfs.so) because the replay-slot functions are not
# SYMBOL_EXPORT'd -- they are only called from inside the chimera_nfs
# library at runtime.
add_executable(test_replay_slot
    test_replay_slot.c
    ${CMAKE_CURRENT_SOURCE_DIR}/../nfs4_session.c
    ${CMAKE_CURRENT_SOURCE_DIR}/../nfs4_state.c
    ${CMAKE_CURRENT_SOURCE_DIR}/../nfs4_layout_table.c
    ${CMAKE_CURRENT_SOURCE_DIR}/../nfs4_lease.c
    ${CMAKE_CURRENT_SOURCE_DIR}/nsm_renew_stub.c
    ${CMAKE_CURRENT_SOURCE_DIR}/../nfs4_recovery.c
    ${CMAKE_CURRENT_SOURCE_DIR}/../nfs4_drc.c
    ${CMAKE_CURRENT_SOURCE_DIR}/../nfs4_callback.c
    ${CMAKE_CURRENT_SOURCE_DIR}/../nfs_peer_probe.c
    ${CMAKE_CURRENT_SOURCE_DIR}/../nfs4_cb.c
    # nfs4_session.c's reply capture strips transport framing through this.
    ${CMAKE_CURRENT_SOURCE_DIR}/../nfs_drc_reply.c)
target_include_directories(test_replay_slot PRIVATE
    ${CMAKE_CURRENT_SOURCE_DIR}/..
    ${CMAKE_SOURCE_DIR}/src
    ${NFS_COMMON_INCLUDE_DIR})
target_link_libraries(test_replay_slot chimera_vfs chimera_common evpl evpl_rpc2 ${CHIMERA_UUID_LIB} ${CHIMERA_RCU_LIBS})
add_dependencies(test_replay_slot chimera_nfs_common)
# Built from the NFS server's own sources rather than linked against it, so
# the server's exported data (the persistent reply cache's test hooks) is
# defined here, and must be declared as the library declares it: dllexport, not
# dllimport.
target_compile_definitions(test_replay_slot PRIVATE CHIMERA_NFS_BUILD)
# Quick tier: it holds the only direct checks for the may_cache gate and the
# admission back-out, so the merge gate must run it.
set(CHIMERA_TEST_TIER quick)
add_test(NAME chimera/server/nfs/replay_slot COMMAND test_replay_slot)
set(CHIMERA_TEST_TIER extended)

# Replays the traces of the session lifetime model (the nfssession family in
# ext/specs, generated by the cell in quint/CMakeLists.txt) against the real
# session code, one ctest per trace: lifecycle state, admitted count,
# reference count and table membership after every step.  The tests are
# registered there, next to the cell, so they exist only when the corpus can
# be generated.  Same build as test_replay_slot.
add_executable(test_session_lifetime_trace
    test_session_lifetime_trace.c
    ${CMAKE_CURRENT_SOURCE_DIR}/../nfs4_session.c
    ${CMAKE_CURRENT_SOURCE_DIR}/../nfs4_state.c
    ${CMAKE_CURRENT_SOURCE_DIR}/../nfs4_layout_table.c
    ${CMAKE_CURRENT_SOURCE_DIR}/../nfs4_lease.c
    ${CMAKE_CURRENT_SOURCE_DIR}/nsm_renew_stub.c
    ${CMAKE_CURRENT_SOURCE_DIR}/../nfs4_recovery.c
    ${CMAKE_CURRENT_SOURCE_DIR}/../nfs4_drc.c
    ${CMAKE_CURRENT_SOURCE_DIR}/../nfs4_callback.c
    ${CMAKE_CURRENT_SOURCE_DIR}/../nfs_peer_probe.c
    ${CMAKE_CURRENT_SOURCE_DIR}/../nfs4_cb.c
    ${CMAKE_CURRENT_SOURCE_DIR}/../nfs_drc_reply.c)
target_include_directories(test_session_lifetime_trace PRIVATE
    ${CMAKE_CURRENT_SOURCE_DIR}/..
    ${CMAKE_SOURCE_DIR}/src
    ${NFS_COMMON_INCLUDE_DIR})
target_link_libraries(test_session_lifetime_trace
    chimera_vfs chimera_common evpl evpl_rpc2 jansson
    ${CHIMERA_UUID_LIB} ${CHIMERA_RCU_LIBS})
add_dependencies(test_session_lifetime_trace chimera_nfs_common)
# Same as test_replay_slot: it defines the server's exported test hooks.
target_compile_definitions(test_session_lifetime_trace PRIVATE CHIMERA_NFS_BUILD)

# Cross-reboot persistence: record (de)serialization + cold-start session/slot
# reconstruction.  Compiles the production source straight in (the persist /
# reconstruct helpers are not SYMBOL_EXPORT'd), simulating a reboot in-process.
add_executable(test_nfs_persist
    test_nfs_persist.c
    ${CMAKE_CURRENT_SOURCE_DIR}/../nfs4_session.c
    ${CMAKE_CURRENT_SOURCE_DIR}/../nfs4_state.c
    ${CMAKE_CURRENT_SOURCE_DIR}/../nfs4_layout_table.c
    ${CMAKE_CURRENT_SOURCE_DIR}/../nfs4_lease.c
    ${CMAKE_CURRENT_SOURCE_DIR}/nsm_renew_stub.c
    ${CMAKE_CURRENT_SOURCE_DIR}/../nfs4_recovery.c
    ${CMAKE_CURRENT_SOURCE_DIR}/../nfs4_drc.c
    ${CMAKE_CURRENT_SOURCE_DIR}/../nfs3_drc.c
    ${CMAKE_CURRENT_SOURCE_DIR}/../nfs4_v40_drc.c
    ${CMAKE_CURRENT_SOURCE_DIR}/../nfs_drc_reply.c
    ${CMAKE_CURRENT_SOURCE_DIR}/../nfs4_callback.c
    ${CMAKE_CURRENT_SOURCE_DIR}/../nfs_peer_probe.c
    ${CMAKE_CURRENT_SOURCE_DIR}/../nfs4_cb.c)
target_include_directories(test_nfs_persist PRIVATE
    ${CMAKE_CURRENT_SOURCE_DIR}/..
    ${CMAKE_SOURCE_DIR}/src
    ${NFS_COMMON_INCLUDE_DIR})
target_link_libraries(test_nfs_persist chimera_vfs chimera_common evpl evpl_rpc2 ${CHIMERA_UUID_LIB} ${CHIMERA_RCU_LIBS})
add_dependencies(test_nfs_persist chimera_nfs_common)
# Built from the NFS server's own sources rather than linked against it, so
# the server's exported data (the NFSv3 cache's test gate) is defined here, and
# must be declared as the library declares it: dllexport, not dllimport.
target_compile_definitions(test_nfs_persist PRIVATE CHIMERA_NFS_BUILD)
set(CHIMERA_TEST_TIER quick)
add_test(NAME chimera/server/nfs/nfs_persist COMMAND test_nfs_persist)
set(CHIMERA_TEST_TIER extended)

# Fleet-wide client recovery records over a shared (memkv) KV store: per-node
# reload, legacy migration, owner-checked deletes, dead-peer import.
add_executable(test_nfs_failover
    test_nfs_failover.c
    ${CMAKE_CURRENT_SOURCE_DIR}/../nfs4_session.c
    ${CMAKE_CURRENT_SOURCE_DIR}/../nfs4_state.c
    ${CMAKE_CURRENT_SOURCE_DIR}/../nfs4_layout_table.c
    ${CMAKE_CURRENT_SOURCE_DIR}/../nfs4_lease.c
    ${CMAKE_CURRENT_SOURCE_DIR}/nsm_renew_stub.c
    ${CMAKE_CURRENT_SOURCE_DIR}/../nfs4_recovery.c
    ${CMAKE_CURRENT_SOURCE_DIR}/../nfs4_drc.c
    ${CMAKE_CURRENT_SOURCE_DIR}/../nfs3_drc.c
    ${CMAKE_CURRENT_SOURCE_DIR}/../nfs4_v40_drc.c
    ${CMAKE_CURRENT_SOURCE_DIR}/../nfs_drc_reply.c
    ${CMAKE_CURRENT_SOURCE_DIR}/../nfs4_callback.c
    ${CMAKE_CURRENT_SOURCE_DIR}/../nfs_peer_probe.c
    ${CMAKE_CURRENT_SOURCE_DIR}/../nfs4_cb.c)
target_include_directories(test_nfs_failover PRIVATE
    ${CMAKE_CURRENT_SOURCE_DIR}/..
    ${CMAKE_SOURCE_DIR}/src
    ${NFS_COMMON_INCLUDE_DIR})
target_link_libraries(test_nfs_failover chimera_vfs chimera_common evpl evpl_rpc2 ${CHIMERA_UUID_LIB} ${CHIMERA_RCU_LIBS})
add_dependencies(test_nfs_failover chimera_nfs_common)
# The DESTROY_SESSION handler is exercised by tests that define a libevpl
# function, which a DLL build cannot do (see test_nfs_failover.c).
if(NOT WIN32)
    target_sources(test_nfs_failover PRIVATE
        ${CMAKE_CURRENT_SOURCE_DIR}/../nfs4_proc_destroy_session.c)
endif()
# Built from the NFS server's own sources rather than linked against it, so
# the server's exported data (the NFSv3 cache's test gate) is defined here, and
# must be declared as the library declares it: dllexport, not dllimport.
target_compile_definitions(test_nfs_failover PRIVATE CHIMERA_NFS_BUILD)
# The recovery code's KV GETs and SEARCHes go through the test's counting
# wrappers (test_nfs_failover.c), which then make the real call.
target_compile_definitions(test_nfs_failover PRIVATE
    chimera_vfs_get_key=test_counted_get_key
    chimera_vfs_search_keys=test_counted_search_keys)
set(CHIMERA_TEST_TIER quick)
add_test(NAME chimera/server/nfs/nfs_failover COMMAND test_nfs_failover)
set(CHIMERA_TEST_TIER extended)

# The grace rule per operation (nfs_recovery_op_check): what a session backend
# (CHIMERA_VFS_CAP_CLAIM_SESSION) serves during grace, what every backend
# refuses, and when a conflict is answered NFS4ERR_GRACE.
add_executable(test_nfs_grace_rule
    test_nfs_grace_rule.c
    ${CMAKE_CURRENT_SOURCE_DIR}/../nfs4_session.c
    ${CMAKE_CURRENT_SOURCE_DIR}/../nfs4_state.c
    ${CMAKE_CURRENT_SOURCE_DIR}/../nfs4_layout_table.c
    ${CMAKE_CURRENT_SOURCE_DIR}/../nfs4_lease.c
    ${CMAKE_CURRENT_SOURCE_DIR}/nsm_renew_stub.c
    ${CMAKE_CURRENT_SOURCE_DIR}/../nfs4_recovery.c
    ${CMAKE_CURRENT_SOURCE_DIR}/../nfs4_drc.c
    ${CMAKE_CURRENT_SOURCE_DIR}/../nfs3_drc.c
    ${CMAKE_CURRENT_SOURCE_DIR}/../nfs4_v40_drc.c
    ${CMAKE_CURRENT_SOURCE_DIR}/../nfs_drc_reply.c
    ${CMAKE_CURRENT_SOURCE_DIR}/../nfs4_callback.c
    ${CMAKE_CURRENT_SOURCE_DIR}/../nfs_peer_probe.c
    ${CMAKE_CURRENT_SOURCE_DIR}/../nfs4_cb.c)
target_include_directories(test_nfs_grace_rule PRIVATE
    ${CMAKE_CURRENT_SOURCE_DIR}/..
    ${CMAKE_SOURCE_DIR}/src
    ${NFS_COMMON_INCLUDE_DIR})
target_link_libraries(test_nfs_grace_rule chimera_vfs chimera_common evpl evpl_rpc2 ${CHIMERA_UUID_LIB} ${CHIMERA_RCU_LIBS})
add_dependencies(test_nfs_grace_rule chimera_nfs_common)
target_compile_definitions(test_nfs_grace_rule PRIVATE CHIMERA_NFS_BUILD)
set(CHIMERA_TEST_TIER quick)
add_test(NAME chimera/server/nfs/nfs_grace_rule COMMAND test_nfs_grace_rule)
set(CHIMERA_TEST_TIER extended)

# Rebuilding a 4.1+ client's delegation callback channel on
# BIND_CONN_TO_SESSION/BACKCHANNEL_CTL (same session, new transport) must
# carry the backchannel's CB_SEQUENCE slot-0 sequence id forward rather than
# resetting it to 1, which only a genuinely new session (CREATE_SESSION) may
# do.  Drives nfs4_cb_resend_recalls_on_rebind() directly; no network.
add_executable(test_nfs4_cb_rebind_seq
    test_nfs4_cb_rebind_seq.c
    ${CMAKE_CURRENT_SOURCE_DIR}/../nfs4_session.c
    ${CMAKE_CURRENT_SOURCE_DIR}/../nfs4_state.c
    ${CMAKE_CURRENT_SOURCE_DIR}/../nfs4_layout_table.c
    ${CMAKE_CURRENT_SOURCE_DIR}/../nfs4_lease.c
    ${CMAKE_CURRENT_SOURCE_DIR}/nsm_renew_stub.c
    ${CMAKE_CURRENT_SOURCE_DIR}/../nfs4_recovery.c
    ${CMAKE_CURRENT_SOURCE_DIR}/../nfs4_drc.c
    ${CMAKE_CURRENT_SOURCE_DIR}/../nfs3_drc.c
    ${CMAKE_CURRENT_SOURCE_DIR}/../nfs4_v40_drc.c
    ${CMAKE_CURRENT_SOURCE_DIR}/../nfs_drc_reply.c
    ${CMAKE_CURRENT_SOURCE_DIR}/../nfs4_callback.c
    ${CMAKE_CURRENT_SOURCE_DIR}/../nfs_peer_probe.c
    ${CMAKE_CURRENT_SOURCE_DIR}/../nfs4_cb.c)
target_include_directories(test_nfs4_cb_rebind_seq PRIVATE
    ${CMAKE_CURRENT_SOURCE_DIR}/..
    ${CMAKE_SOURCE_DIR}/src
    ${NFS_COMMON_INCLUDE_DIR})
target_link_libraries(test_nfs4_cb_rebind_seq chimera_vfs chimera_common evpl evpl_rpc2 ${CHIMERA_UUID_LIB} ${CHIMERA_RCU_LIBS})
add_dependencies(test_nfs4_cb_rebind_seq chimera_nfs_common)
# Built from the NFS server's own sources rather than linked against it, so
# the server's exported data (the NFSv3 cache's test gate) is defined here, and
# must be declared as the library declares it: dllexport, not dllimport.
target_compile_definitions(test_nfs4_cb_rebind_seq PRIVATE CHIMERA_NFS_BUILD)
set(CHIMERA_TEST_TIER quick)
add_test(NAME chimera/server/nfs/nfs4_cb_rebind_seq COMMAND test_nfs4_cb_rebind_seq)
set(CHIMERA_TEST_TIER extended)

# Connection-session association registry core: bind, widen, guards,
# retirement detach, selection, refs.
add_executable(test_nfs4_assoc_registry
    test_nfs4_assoc_registry.c
    ${CMAKE_CURRENT_SOURCE_DIR}/../nfs4_session.c
    ${CMAKE_CURRENT_SOURCE_DIR}/../nfs4_state.c
    ${CMAKE_CURRENT_SOURCE_DIR}/../nfs4_layout_table.c
    ${CMAKE_CURRENT_SOURCE_DIR}/../nfs4_lease.c
    ${CMAKE_CURRENT_SOURCE_DIR}/nsm_renew_stub.c
    ${CMAKE_CURRENT_SOURCE_DIR}/../nfs4_recovery.c
    ${CMAKE_CURRENT_SOURCE_DIR}/../nfs4_drc.c
    ${CMAKE_CURRENT_SOURCE_DIR}/../nfs3_drc.c
    ${CMAKE_CURRENT_SOURCE_DIR}/../nfs4_v40_drc.c
    ${CMAKE_CURRENT_SOURCE_DIR}/../nfs_drc_reply.c
    ${CMAKE_CURRENT_SOURCE_DIR}/../nfs4_callback.c
    ${CMAKE_CURRENT_SOURCE_DIR}/../nfs_peer_probe.c
    ${CMAKE_CURRENT_SOURCE_DIR}/../nfs4_cb.c)
target_include_directories(test_nfs4_assoc_registry PRIVATE
    ${CMAKE_CURRENT_SOURCE_DIR}/..
    ${CMAKE_SOURCE_DIR}/src
    ${NFS_COMMON_INCLUDE_DIR})
target_link_libraries(test_nfs4_assoc_registry chimera_vfs chimera_common evpl evpl_rpc2 ${CHIMERA_UUID_LIB} ${CHIMERA_RCU_LIBS})
add_dependencies(test_nfs4_assoc_registry chimera_nfs_common)
# Built from the NFS server's own sources rather than linked against it, so
# the server's exported data (the NFSv3 cache's test gate) is defined here, and
# must be declared as the library declares it: dllexport, not dllimport.
target_compile_definitions(test_nfs4_assoc_registry PRIVATE CHIMERA_NFS_BUILD)
set(CHIMERA_TEST_TIER quick)
add_test(NAME chimera/server/nfs/nfs4_assoc_registry COMMAND test_nfs4_assoc_registry)
set(CHIMERA_TEST_TIER extended)

# NSM/statd persistence: KV key/value formats, odd-state bump, monitor table.
# Compiles nfs_nsm_state.c straight in (its helpers are not SYMBOL_EXPORT'd).
add_executable(test_nsm_persist
    test_nsm_persist.c
    ${CMAKE_CURRENT_SOURCE_DIR}/../nfs_nsm_state.c)
target_include_directories(test_nsm_persist PRIVATE
    ${CMAKE_CURRENT_SOURCE_DIR}/..
    ${CMAKE_SOURCE_DIR}/src
    ${NFS_COMMON_INCLUDE_DIR})
target_link_libraries(test_nsm_persist chimera_vfs chimera_common evpl evpl_rpc2 ${CHIMERA_UUID_LIB} ${CHIMERA_RCU_LIBS})
add_dependencies(test_nsm_persist chimera_nfs_common)
add_test(NAME chimera/server/nfs/nsm_persist COMMAND test_nsm_persist)

add_executable(test_protocol_advertise test_protocol_advertise.c)
target_include_directories(test_protocol_advertise PRIVATE
    ${CMAKE_CURRENT_SOURCE_DIR}/..
    ${CMAKE_SOURCE_DIR}/src
    ${NFS_COMMON_INCLUDE_DIR})
target_link_libraries(test_protocol_advertise chimera_vfs chimera_common evpl evpl_rpc2 ${CHIMERA_UUID_LIB} ${CHIMERA_RCU_LIBS})
# nfs4_xdr.h is generated by a custom command owned by chimera_nfs_common; order
# the test after it so the generated header exists before this compiles.
add_dependencies(test_protocol_advertise chimera_nfs_common)
set(CHIMERA_TEST_TIER quick)
add_test(NAME chimera/server/nfs/protocol_advertise COMMAND test_protocol_advertise)
set(CHIMERA_TEST_TIER extended)

# Unit test for the NFSv4 owner / owner_group decoder (nfs4_attr.h): a who
# string that names no uid or gid is NFS4ERR_BADOWNER, never uid 0.  Cheap
# enough to gate merges.
add_executable(test_attr_owner test_attr_owner.c)
target_include_directories(test_attr_owner PRIVATE
    ${CMAKE_CURRENT_SOURCE_DIR}/..
    ${CMAKE_SOURCE_DIR}/src
    ${NFS_COMMON_INCLUDE_DIR})
target_link_libraries(test_attr_owner chimera_vfs chimera_common evpl evpl_rpc2 ${CHIMERA_UUID_LIB} ${CHIMERA_RCU_LIBS})
add_dependencies(test_attr_owner chimera_nfs_common)
set(CHIMERA_TEST_TIER quick)
add_test(NAME chimera/server/nfs/attr_owner COMMAND test_attr_owner)
set(CHIMERA_TEST_TIER extended)

# Unit test for the per-export read-only gate decision logic (nfs4_rofs.h) and
# the NFS4_OP_FLAG_MUTATES set it keys on.  Header logic only, but nfs4_rofs.h
# pulls in the generated nfs4_xdr.h, hence the chimera_nfs_common dependency.
add_executable(test_rofs_gate test_rofs_gate.c)
target_include_directories(test_rofs_gate PRIVATE
    ${CMAKE_CURRENT_SOURCE_DIR}/..
    ${CMAKE_SOURCE_DIR}/src
    ${NFS_COMMON_INCLUDE_DIR})
target_link_libraries(test_rofs_gate chimera_vfs chimera_common evpl evpl_rpc2 ${CHIMERA_UUID_LIB} ${CHIMERA_RCU_LIBS})
add_dependencies(test_rofs_gate chimera_nfs_common)
add_test(NAME chimera/server/nfs/rofs_gate COMMAND test_rofs_gate)

# Unit test for the NFSv3 per-export read-only gate (nfs3_procs.h): the single-
# and two-handle (RENAME/LINK) checks against a fixture export table, including
# the cross-export directions a POSIX client cannot reach (cross-mount
# RENAME/LINK fails client-side with EXDEV).  Links chimera_nfs for the export
# id lookup (chimera_nfs_get_export_by_id).
add_executable(test_nfs3_rofs test_nfs3_rofs.c)
target_link_libraries(test_nfs3_rofs chimera_nfs chimera_server chimera_vfs chimera_nfs_common chimera_common evpl evpl_rpc2 ${CHIMERA_UUID_LIB})
target_include_directories(test_nfs3_rofs PRIVATE
    ${CMAKE_SOURCE_DIR}/src
    ${CMAKE_SOURCE_DIR}/src/server/nfs
    ${NFS_COMMON_INCLUDE_DIR})
add_test(NAME chimera/server/nfs/nfs3_rofs
    COMMAND ${CMAKE_CURRENT_BINARY_DIR}/test_nfs3_rofs)

# Unit test for the shared xattr name translation helpers (vfs/sdk/vfs_xattr_name.h).
add_executable(test_xattr_name test_xattr_name.c)
target_include_directories(test_xattr_name PRIVATE
    ${CMAKE_CURRENT_SOURCE_DIR}/..
    ${CMAKE_SOURCE_DIR}/src
    ${NFS_COMMON_INCLUDE_DIR})
add_test(NAME chimera/server/nfs/xattr_name COMMAND test_xattr_name)

# Unit test for the NLM byte-range length conventions (nfs_nlm_range.h): the
# two wire spellings of to-EOF, the stored POSIX form, the VFS sentinel, and
# the wire form the server itself must emit (l_len 0).
add_executable(test_nlm_range test_nlm_range.c)
target_include_directories(test_nlm_range PRIVATE
    ${CMAKE_CURRENT_SOURCE_DIR}/..
    ${CMAKE_SOURCE_DIR}/src
    ${NFS_COMMON_INCLUDE_DIR})
add_test(NAME chimera/server/nfs/nlm_range COMMAND test_nlm_range)

# Unit test for the ACCESS xattr-bit decision logic (nfs4_access.h), incl. the
# RFC 8276 named-attribute bits.  nfs4_access.h pulls in the generated
# nfs4_xdr.h, so depend on chimera_nfs_common to guarantee it is generated
# before this target compiles.
add_executable(test_access_xattr test_access_xattr.c)
target_include_directories(test_access_xattr PRIVATE
    ${CMAKE_CURRENT_SOURCE_DIR}/..
    ${CMAKE_SOURCE_DIR}/src
    ${NFS_COMMON_INCLUDE_DIR})
add_dependencies(test_access_xattr chimera_nfs_common)
add_test(NAME chimera/server/nfs/access_xattr COMMAND test_access_xattr)

# Unit test for the secure wire file-handle wrapping (nfs_fh_wrap.h) and the
# per-export credential squashing (nfs_common.h).  Header-logic only, but it
# pulls in nfs_common.h which needs the generated nfs4_xdr.h, so depend on
# chimera_nfs_common.
add_executable(test_fh_security test_fh_security.c)
target_include_directories(test_fh_security PRIVATE
    ${CMAKE_CURRENT_SOURCE_DIR}/..
    ${CMAKE_SOURCE_DIR}/src
    ${NFS_COMMON_INCLUDE_DIR})
add_dependencies(test_fh_security chimera_nfs_common)
set(CHIMERA_TEST_TIER quick)
add_test(NAME chimera/server/nfs/fh_security COMMAND test_fh_security)
set(CHIMERA_TEST_TIER extended)

# Fleet-wide FH signing keyring: record (de)serialization, key layout, and the
# ring derived from the node key when the KV store is not persistent.
add_executable(test_fh_keyring
    test_fh_keyring.c
    ${CMAKE_CURRENT_SOURCE_DIR}/../nfs_fh_keyring.c)
target_include_directories(test_fh_keyring PRIVATE
    ${CMAKE_CURRENT_SOURCE_DIR}/..
    ${CMAKE_SOURCE_DIR}/src
    ${NFS_COMMON_INCLUDE_DIR})
target_link_libraries(test_fh_keyring chimera_vfs chimera_common evpl evpl_rpc2 ${CHIMERA_UUID_LIB} ${CHIMERA_RCU_LIBS})
add_dependencies(test_fh_keyring chimera_nfs_common)
set(CHIMERA_TEST_TIER quick)
add_test(NAME chimera/server/nfs/fh_keyring COMMAND test_fh_keyring)
set(CHIMERA_TEST_TIER extended)

# Unit test for the pseudo-fs root READDIR cookie policy (nfs4_root_cookie.h):
# reserved and out-of-range client cookies must be rejected rather than
# truncated into the int resume position.  The header includes the generated
# nfs4_xdr.h (for nfsstat4), hence the chimera_nfs_common dependency.
add_executable(test_root_cookie test_root_cookie.c)
target_include_directories(test_root_cookie PRIVATE
    ${CMAKE_CURRENT_SOURCE_DIR}/..
    ${CMAKE_SOURCE_DIR}/src
    ${NFS_COMMON_INCLUDE_DIR})
add_dependencies(test_root_cookie chimera_nfs_common)
add_test(NAME chimera/server/nfs/root_cookie COMMAND test_root_cookie)

# Regression test: open_owner / lock_owner refcount lifetime under
# a lease sweep racing an in-flight OPEN/LOCK.  Links the exported nfs4_state
# API the same way as test_state_table (no production sources compiled in).
add_executable(test_open_owner_lifetime test_open_owner_lifetime.c)
target_link_libraries(test_open_owner_lifetime chimera_nfs chimera_server chimera_vfs chimera_nfs_common chimera_common evpl evpl_rpc2 ${CHIMERA_UUID_LIB})
target_include_directories(test_open_owner_lifetime PRIVATE
    ${CMAKE_SOURCE_DIR}/src
    ${CMAKE_SOURCE_DIR}/src/server/nfs
    ${NFS_COMMON_INCLUDE_DIR})
add_test(NAME chimera/server/nfs/open_owner_lifetime
    COMMAND ${CMAKE_CURRENT_BINARY_DIR}/test_open_owner_lifetime)

# End-to-end regression: two connections from one address presenting
# byte-identical NFSv4.0 COMPOUNDs at the same xid must not be served each
# other's replies -- neither a stale directory listing nor, worse, an
# acknowledged-but-never-executed CREATE.  Runs against a real daemon, and also
# asserts the cache still replays a genuine same-connection retransmit, so the
# fix cannot degenerate into disabling the cache.
#
# Needs pynfs for its NFSv4.0 client, and a network namespace to own port 2049;
# the wrapper exits 77 (skip) if pynfs is missing at run time.
if(CHIMERA_NETNS_TESTING AND EXISTS "/opt/pynfs/nfs4.0/nfs4lib.py")
    add_test(NAME chimera/server/nfs/v40_drc_replay
        COMMAND bash ${CMAKE_SOURCE_DIR}/scripts/nfs4_v40_drc_replay_test_wrapper.sh
                ${CMAKE_BINARY_DIR}/src/daemon/chimera
                /opt/pynfs
                ${CMAKE_CURRENT_SOURCE_DIR}/nfs4_v40_drc_replay.py)
    set_tests_properties(chimera/server/nfs/v40_drc_replay PROPERTIES
        SKIP_RETURN_CODE 77
        TIMEOUT 180
        ENVIRONMENT "PYTHONUNBUFFERED=1")
endif()

# Lease-cancel regression, NFSv4.0 and NFSv4.1: a client whose courtesy state
# another client's OPEN reclaimed must re-register under a new clientid,
# whatever its verifier, rather than be handed the dead clientid back and stuck
# (4.0: NFS4ERR_EXPIRED on every OPEN_CONFIRM; 4.1: CONFIRMED_R on the dead
# clientid).  Runs against a real daemon with a short lease; needs pynfs's 4.0
# and 4.1 clients, and a network namespace to own port 2049.  The wrapper exits
# 77 (skip) if pynfs is missing at run time.
if(CHIMERA_NETNS_TESTING AND EXISTS "/opt/pynfs/nfs4.0/nfs4lib.py" AND
   EXISTS "/opt/pynfs/nfs4.1/nfs4client.py")
    add_test(NAME chimera/server/nfs/v40_lease_cancel
        COMMAND bash ${CMAKE_SOURCE_DIR}/scripts/nfs4_lease_cancel_test_wrapper.sh
                ${CMAKE_BINARY_DIR}/src/daemon/chimera
                /opt/pynfs
                ${CMAKE_CURRENT_SOURCE_DIR}/nfs4_v40_lease_cancel.py)
    add_test(NAME chimera/server/nfs/nfs4_41_lease_cancel
        COMMAND bash ${CMAKE_SOURCE_DIR}/scripts/nfs4_lease_cancel_test_wrapper.sh
                ${CMAKE_BINARY_DIR}/src/daemon/chimera
                /opt/pynfs
                ${CMAKE_CURRENT_SOURCE_DIR}/nfs4_41_lease_cancel.py)
    set_tests_properties(chimera/server/nfs/v40_lease_cancel
                         chimera/server/nfs/nfs4_41_lease_cancel PROPERTIES
        SKIP_RETURN_CODE 77
        TIMEOUT 180
        ENVIRONMENT "PYTHONUNBUFFERED=1")
    add_test(NAME chimera/server/nfs/v40_cb_path_renew
        COMMAND bash ${CMAKE_SOURCE_DIR}/scripts/nfs4_lease_cancel_test_wrapper.sh
                ${CMAKE_BINARY_DIR}/src/daemon/chimera
                /opt/pynfs
                ${CMAKE_CURRENT_SOURCE_DIR}/nfs4_v40_cb_path_renew.py)
    set_tests_properties(chimera/server/nfs/v40_cb_path_renew PROPERTIES
        SKIP_RETURN_CODE 77
        TIMEOUT 120
        ENVIRONMENT "PYTHONUNBUFFERED=1;NFS4_TEST_DELEGATIONS=true")
endif()

# Stale-clientid-across-restart regression (issue #1377): an NFSv4.0 clientid
# (and setclientid_confirm verifier) minted before a server restart must never
# be handed to a client of the new boot, and presenting it afterwards must be
# NFS4ERR_STALE_CLIENTID -- the signal that sends a client into reboot
# recovery -- rather than resolving to whichever client now holds the number.
# Crashes and restarts a real daemon between the two phases; needs pynfs's
# NFSv4.0 client and a network namespace to own port 2049.  The wrapper exits
# 77 (skip) if pynfs is missing at run time.
if(CHIMERA_NETNS_TESTING AND EXISTS "/opt/pynfs/nfs4.0/nfs4lib.py")
    add_test(NAME chimera/server/nfs/v40_stale_clientid
        COMMAND bash ${CMAKE_SOURCE_DIR}/scripts/nfs4_v40_stale_clientid_test_wrapper.sh
                ${CMAKE_BINARY_DIR}/src/daemon/chimera
                /opt/pynfs
                ${CMAKE_CURRENT_SOURCE_DIR}/nfs4_v40_stale_clientid.py)
    set_tests_properties(chimera/server/nfs/v40_stale_clientid PROPERTIES
        SKIP_RETURN_CODE 77
        TIMEOUT 180
        ENVIRONMENT "PYTHONUNBUFFERED=1")
endif()

# NFSv4 client ID allocator end to end: NFSv4 not offered without a grant, a Type 1
# supervisor grant from the environment, NFSv4 not offered on an incomplete
# grant, and coalescing of an identical SETCLIENTID retransmitted on another
# connection while the (deliberately delayed) allocation is pending.  Needs
# pynfs's NFSv4.0 client and a network namespace to own port 2049; the
# wrapper exits 77 (skip) if pynfs is missing at run time.
if(CHIMERA_NETNS_TESTING AND EXISTS "/opt/pynfs/nfs4.0/nfs4lib.py")
    add_test(NAME chimera/server/nfs/clientid_allocator_e2e
        COMMAND bash ${CMAKE_SOURCE_DIR}/scripts/nfs4_clientid_allocator_test_wrapper.sh
                ${CMAKE_BINARY_DIR}/src/daemon/chimera
                /opt/pynfs
                ${CMAKE_CURRENT_SOURCE_DIR}/nfs4_clientid_allocator_e2e.py)
    set_tests_properties(chimera/server/nfs/clientid_allocator_e2e PROPERTIES
        SKIP_RETURN_CODE 77
        TIMEOUT 300
        ENVIRONMENT "PYTHONUNBUFFERED=1")
endif()

# End-to-end NFSv4.1 presented-stateid validation: a superseded stateid seqid
# must be NFS4ERR_OLD_STATEID (not silently honored -- a stale pipelined CLOSE
# must not destroy live state), and a wrong-epoch stateid must be
# NFS4ERR_BAD_STATEID, never the 4.0-only NFS4ERR_STALE_STATEID that pins a
# 4.1+ client in reboot-style lease recovery.  Runs against a real daemon over
# a minorversion=1 session; needs pynfs's nfs4.1 client and a network
# namespace to own port 2049.  The wrapper exits 77 (skip) if pynfs is missing
# at run time.
if(CHIMERA_NETNS_TESTING AND EXISTS "/opt/pynfs/nfs4.1/nfs4client.py")
    add_test(NAME chimera/server/nfs/nfs4_41_stateid_checks
        COMMAND bash ${CMAKE_SOURCE_DIR}/scripts/nfs4_41_stateid_checks_test_wrapper.sh
                ${CMAKE_BINARY_DIR}/src/daemon/chimera
                /opt/pynfs
                ${CMAKE_CURRENT_SOURCE_DIR}/nfs4_41_stateid_checks.py)
    set_tests_properties(chimera/server/nfs/nfs4_41_stateid_checks PROPERTIES
        SKIP_RETURN_CODE 77
        TIMEOUT 180
        ENVIRONMENT "PYTHONUNBUFFERED=1")
endif()

# pNFS: a layout stateid presented to READ, WRITE, READ_PLUS or WRITE_SAME on
# the metadata server must be NFS4ERR_BAD_STATEID.  Layout stateids carry the
# state table's epoch, so the generic stateid lookup resolves them, and a
# handler that read the layout object as a lock state would dereference a wild
# pointer.  Brings up a metadata server and a data server through the pNFS
# wrapper; needs pynfs's nfs4.1 client and a network namespace.
if(CHIMERA_NETNS_TESTING AND EXISTS "/opt/pynfs/nfs4.1/nfs4client.py")
    add_test(NAME chimera/server/nfs/nfs4_pnfs_layout_stateid_io
        COMMAND bash ${CMAKE_SOURCE_DIR}/scripts/pynfs_pnfs_test_wrapper.sh
                ${CMAKE_BINARY_DIR}/src/daemon/chimera
                /opt/pynfs)
    set_tests_properties(chimera/server/nfs/nfs4_pnfs_layout_stateid_io PROPERTIES
        TIMEOUT 180
        ENVIRONMENT "PYTHONUNBUFFERED=1;PNFS_TEST_SCRIPT=${CMAKE_CURRENT_SOURCE_DIR}/nfs4_pnfs_layout_stateid_io.py")
endif()

# LD_PRELOAD shim that arms the persistent reply cache test hooks in a real
# daemon from CHIMERA_TEST_DRC_PUT_DELAY_MS / CHIMERA_TEST_DRC_PUT_FAIL.
# Linux only.
if(CMAKE_SYSTEM_NAME STREQUAL "Linux")
    add_library(nfs4_drc_hooks_preload SHARED nfs4_drc_hooks_preload.c)
    target_include_directories(nfs4_drc_hooks_preload PRIVATE
        ${CMAKE_SOURCE_DIR}/src
        ${CMAKE_SOURCE_DIR}/src/server/nfs
        ${NFS_COMMON_INCLUDE_DIR})
    target_link_libraries(nfs4_drc_hooks_preload chimera_nfs)
endif()

# Tag every test registered above with the 'nfs' label so these NFS server unit
# tests can be run independently via `ctest -L nfs`.
get_property(_nfs_tests DIRECTORY PROPERTY TESTS)
if(_nfs_tests)
    set_property(TEST ${_nfs_tests} APPEND PROPERTY LABELS nfs)
endif()

# The Kerberos context table series, driven with synthetic snapshots.
add_executable(test_gss_metrics test_gss_metrics.c
    ${CMAKE_CURRENT_SOURCE_DIR}/../nfs_gss_metrics.c)
target_include_directories(test_gss_metrics PRIVATE
    ${CMAKE_SOURCE_DIR}/src
    ${CMAKE_CURRENT_SOURCE_DIR}/..)
target_link_libraries(test_gss_metrics chimera_common evpl evpl_rpc2)
set(CHIMERA_TEST_TIER quick)
add_test(NAME chimera/server/nfs/gss_metrics COMMAND test_gss_metrics)
set_tests_properties(chimera/server/nfs/gss_metrics PROPERTIES TIMEOUT 30)
set(CHIMERA_TEST_TIER extended)

# The OPEN path's delegation confirmation against a backend that confirms
# cache records: a test backend over memfs, two VFS instances on one arbiter.
add_executable(test_deleg_record test_deleg_record.c)
target_link_libraries(test_deleg_record chimera_nfs chimera_server chimera_vfs chimera_vfs_memfs_objs chimera_nfs_common chimera_common evpl evpl_rpc2 ${CHIMERA_UUID_LIB})
target_include_directories(test_deleg_record PRIVATE
    ${CMAKE_SOURCE_DIR}/src
    ${CMAKE_SOURCE_DIR}/src/server/nfs
    ${NFS_COMMON_INCLUDE_DIR})
set_target_properties(test_deleg_record PROPERTIES ENABLE_EXPORTS ON)
add_test(NAME chimera/server/nfs/deleg_record COMMAND test_deleg_record)
set_tests_properties(chimera/server/nfs/deleg_record PROPERTIES TIMEOUT 240)

# The NFSv4 OPEN share-record path and its special-stateid CLONE/COPY checks:
# a share-capable test backend over memfs, real OPEN, OPEN_DOWNGRADE, CLOSE,
# CLONE and COPY handlers.  The handlers are compiled in because chimera_nfs exports only
# its public symbols.
add_executable(test_share_record
    test_share_record.c
    ${CMAKE_CURRENT_SOURCE_DIR}/../nfs4_proc_clone.c
    ${CMAKE_CURRENT_SOURCE_DIR}/../nfs4_proc_copy.c
    ${CMAKE_CURRENT_SOURCE_DIR}/../nfs4_proc_close.c
    ${CMAKE_CURRENT_SOURCE_DIR}/../nfs4_proc_open_downgrade.c)
target_link_libraries(test_share_record chimera_nfs chimera_server chimera_vfs chimera_vfs_memfs_objs chimera_nfs_common chimera_common evpl evpl_rpc2 ${CHIMERA_UUID_LIB})
target_include_directories(test_share_record PRIVATE
    ${CMAKE_SOURCE_DIR}/src
    ${CMAKE_SOURCE_DIR}/src/server/nfs
    ${NFS_COMMON_INCLUDE_DIR})
set_target_properties(test_share_record PROPERTIES ENABLE_EXPORTS ON)
add_test(NAME chimera/server/nfs/share_record COMMAND test_share_record)
set_tests_properties(chimera/server/nfs/share_record PROPERTIES TIMEOUT 180)

# The cached-reply size table must be an upper bound for every state-changing
# result: fills each result's variable fields to their limit and measures it.
add_executable(test_nfs4_reply_bound
    test_nfs4_reply_bound.c
    ${CMAKE_CURRENT_SOURCE_DIR}/../nfs4_reply_bound.c)
target_include_directories(test_nfs4_reply_bound PRIVATE
    ${CMAKE_CURRENT_SOURCE_DIR}/..
    ${CMAKE_SOURCE_DIR}/src
    ${NFS_COMMON_INCLUDE_DIR})
target_link_libraries(test_nfs4_reply_bound chimera_nfs_common chimera_common evpl evpl_rpc2)
add_dependencies(test_nfs4_reply_bound chimera_nfs_common)
set(CHIMERA_TEST_TIER quick)
add_test(NAME chimera/server/nfs/nfs4_reply_bound COMMAND test_nfs4_reply_bound)
set(CHIMERA_TEST_TIER extended)

# The acceptor name the Kerberos provider reports: the principal of the key
# that decrypted the ticket.  Compiles nfs_gss.c in directly and mints tickets
# in-process (krb5_local), so it needs MIT krb5 and nothing else.
if(CHIMERA_GSSAPI)
    add_executable(test_gss_acceptor test_gss_acceptor.c
        ${CMAKE_CURRENT_SOURCE_DIR}/../nfs_principal_map.c
        ${CMAKE_CURRENT_SOURCE_DIR}/../nfs_gss.c)
    target_include_directories(test_gss_acceptor PRIVATE
        ${CMAKE_CURRENT_SOURCE_DIR}/..
        ${CMAKE_SOURCE_DIR}/src
        ${NFS_COMMON_INCLUDE_DIR})
    add_dependencies(test_gss_acceptor chimera_nfs_common)
    target_link_libraries(test_gss_acceptor chimera_server_config chimera_vfs
        chimera_common evpl evpl_rpc2 ${CHIMERA_GSS_LIB})
    mbt_add_krb5(test_gss_acceptor)
    set(CHIMERA_TEST_TIER quick)
    add_test(NAME chimera/server/nfs/gss_acceptor COMMAND test_gss_acceptor)
    set_tests_properties(chimera/server/nfs/gss_acceptor PROPERTIES
        SKIP_RETURN_CODE 77)
    # The runtime principal map: lookup by (acceptor, principal), no fixed
    # size, map-only rules, and lookups racing updates (ASan in Debug).
    add_executable(test_principal_map test_principal_map.c
        ${CMAKE_CURRENT_SOURCE_DIR}/../nfs_gss.c
        ${CMAKE_CURRENT_SOURCE_DIR}/../nfs_principal_map.c)
    target_include_directories(test_principal_map PRIVATE
        ${CMAKE_CURRENT_SOURCE_DIR}/..
        ${CMAKE_SOURCE_DIR}/src
        ${NFS_COMMON_INCLUDE_DIR})
    add_dependencies(test_principal_map chimera_nfs_common)
    target_link_libraries(test_principal_map chimera_server_config chimera_vfs
        chimera_common evpl ${CHIMERA_GSS_LIB} ${CHIMERA_RCU_LIBS})
    set(CHIMERA_TEST_TIER quick)
    add_test(NAME chimera/server/nfs/principal_map COMMAND test_principal_map)
endif()
