# SPDX-FileCopyrightText: 2025-2026 Chimera-NAS Project Contributors
#
# SPDX-License-Identifier: LGPL-2.1-only

include_directories(${NFS_COMMON_INCLUDE_DIR})

# Create libraries for NFSv3 and NFSv4
add_library(chimera_nfs ${CHIMERA_LIBRARY_TYPE} nfs.c clientid_allocator.c clientid_local.c clientid_local_type1.c clientid_local_type2.c nfs4_registration.c nfs4_session.c nfs4_state.c nfs4_lease.c nfs4_recovery.c nfs4_drc.c nfs3_drc.c nfs4_v40_drc.c nfs_drc_reply.c nfs4_callback.c nfs_mount.c nfs_portmap.c nfs3_dump.c nfs4_dump.c nfs3_trace.c nfs4_trace.c
            nfs_fh_keyring.c
            nfs_gss_metrics.c
            nfs_principal_map.c
            nfs_external_portmap.c nfs_peer_probe.c nfs_nlm.c nfs_nlm_state.c nfs_nlm_granted.c nfs_nsm.c nfs_nsm_notify.c nfs_nsm_state.c
            nfs3_proc_null.c nfs3_proc_getattr.c nfs3_proc_setattr.c nfs3_proc_lookup.c 
            nfs3_proc_access.c nfs3_proc_readlink.c nfs3_proc_read.c nfs3_proc_write.c
            nfs3_proc_create.c nfs3_proc_mkdir.c nfs3_proc_remove.c nfs3_proc_mknod.c nfs3_proc_symlink.c
            nfs3_proc_rmdir.c nfs3_proc_rename.c nfs3_proc_readdir.c nfs3_proc_readdirplus.c
            nfs3_proc_link.c nfs3_proc_commit.c nfs3_proc_fsinfo.c nfs3_proc_pathconf.c nfs3_proc_fsstat.c


            nfs4_proc_getfh.c nfs4_proc_access.c nfs4_proc_putrootfh.c nfs4_proc_putfh.c
            nfs4_proc_getattr.c nfs4_proc_lookup.c nfs4_proc_lookupp.c nfs4_proc_compound.c nfs4_reply_bound.c nfs4_proc_null.c
            nfs4_proc_openattr.c nfs4_named_attr.c
            nfs4_proc_readdir.c nfs4_proc_close.c nfs4_proc_create.c  nfs4_proc_open.c nfs4_proc_delegreturn.c nfs4_proc_free_stateid.c nfs4_proc_backchannel_ctl.c
            nfs4_proc_setclientid.c nfs4_proc_setclientid_confirm.c nfs4_proc_remove.c
            nfs4_proc_read.c nfs4_proc_write.c nfs4_proc_copy.c nfs4_proc_commit.c nfs4_proc_readlink.c
            nfs4_proc_setattr.c nfs4_proc_link.c nfs4_proc_rename.c nfs4_proc_savefh.c nfs4_proc_restorefh.c
            nfs4_proc_exchange_id.c nfs4_proc_create_session.c nfs4_proc_destroy_session.c
            nfs4_proc_bind_conn_to_session.c
            nfs4_proc_destroy_clientid.c nfs4_proc_sequence.c nfs4_proc_reclaim_complete.c
            nfs4_proc_secinfo.c nfs4_proc_secinfo_no_name.c nfs4_proc_test_stateid.c
            nfs4_proc_set_ssv.c
            nfs4_proc_free_stateid.c nfs4_root.c
            nfs4_proc_allocate.c nfs4_proc_deallocate.c nfs4_proc_seek.c
            nfs4_proc_read_plus.c nfs4_proc_io_advise.c nfs4_proc_write_same.c nfs4_proc_clone.c
            nfs4_proc_lock.c nfs4_proc_lockt.c nfs4_proc_locku.c
            nfs4_proc_verify.c
            nfs4_proc_putpubfh.c
            nfs4_proc_renew.c nfs4_proc_open_confirm.c
            nfs4_proc_open_downgrade.c nfs4_proc_release_lockowner.c
            nfs4_proc_getxattr.c nfs4_proc_setxattr.c
            nfs4_proc_listxattrs.c nfs4_proc_removexattr.c
            nfs4_pnfs.c nfs4_cb.c nfs4_layout_table.c
            ${CHIMERA_NFS_GSS_SOURCE})

target_compile_definitions(chimera_nfs PRIVATE XXH_INLINE_ALL)
target_link_libraries(chimera_nfs chimera_server_config chimera_vfs chimera_nfs_common chimera_common evpl evpl_rpc2 ${CHIMERA_UUID_LIB} ${CHIMERA_RCU_LIBS} ${CHIMERA_GSS_LIB})

install(TARGETS chimera_nfs DESTINATION lib)

# The "test" client ID allocator backend (delayed, cross-thread completion)
# exists only in builds that carry the tests.  It completes from a worker
# thread built on pthreads, which the native Windows build does not have.
if (NOT DISABLE_TESTS AND NOT WIN32)
    target_sources(chimera_nfs PRIVATE clientid_test_backend.c)
    target_compile_definitions(chimera_nfs PUBLIC CHIMERA_CLIENTID_TEST_BACKEND)
endif()

# The association registry's test seams (nfs4_assoc_test_gate.h) exist only in
# builds that carry the tests (NOT DISABLE_TESTS), so a build configured with
# DISABLE_TESTS exports no test symbol; a Release build with tests on does.
# The tests directory sets it too: its unit tests compile the sources directly.
if (NOT DISABLE_TESTS)
    target_compile_definitions(chimera_nfs PRIVATE CHIMERA_NFS4_ASSOC_TEST_SEAMS)
endif()

# Offline decoder for NFSv4 client IDs (no library dependencies).
add_executable(chimera-clientid clientid_decode_main.c)
install(TARGETS chimera-clientid DESTINATION bin)

if (NOT DISABLE_TESTS)
    add_subdirectory(tests)
endif()

# Exports its data rather than importing it (common/export.h).
target_compile_definitions(chimera_nfs PRIVATE CHIMERA_NFS_BUILD)
