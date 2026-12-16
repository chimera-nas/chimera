# SPDX-FileCopyrightText: 2025-2026 Chimera-NAS Project Contributors
#
# SPDX-License-Identifier: LGPL-2.1-only

# SMB2/3 model-based tests (Quint spec + build-time self-test).
add_subdirectory(quint)


# SMB authentication test program
add_executable(smb_auth_test smb_auth_test.c)
target_link_libraries(smb_auth_test chimera_server chimera_smb chimera_vfs ${CHIMERA_RCU_LIBS})
target_include_directories(smb_auth_test PRIVATE ${CMAKE_SOURCE_DIR}/src)

add_test(NAME chimera/server/smb/auth_test
    COMMAND ${CMAKE_CURRENT_BINARY_DIR}/smb_auth_test --mode=local)

# How each libwbclient error is classified for the identity resolver.
if(WBCLIENT_FOUND)
add_executable(smb_wbclient_status_test smb_wbclient_status_test.c)
target_link_libraries(smb_wbclient_status_test chimera_vfs ${WBCLIENT_LIBRARIES})
target_include_directories(smb_wbclient_status_test PRIVATE
    ${CMAKE_SOURCE_DIR}/src ${WBCLIENT_INCLUDE_DIRS})

add_test(NAME chimera/server/smb/wbclient_status
    COMMAND ${CMAKE_CURRENT_BINARY_DIR}/smb_wbclient_status_test)
endif()

if(NOT WIN32)
# SMB smbclient authentication test
add_executable(smbclient_auth_test smbclient_auth_test.c)
target_link_libraries(smbclient_auth_test chimera_server chimera_metrics)
target_include_directories(smbclient_auth_test PRIVATE ${CMAKE_SOURCE_DIR}/src)

chimera_add_netns_test(chimera/server/smb/smbclient_ntlm ${CMAKE_CURRENT_BINARY_DIR}/smbclient_auth_test --mode=ntlm)
set_tests_properties(chimera/server/smb/smbclient_ntlm PROPERTIES
    SKIP_RETURN_CODE 77)

endif()

# kerberos_test_wrapper.sh and ad_test_wrapper.sh both set up an isolated
# netns internally, so they need the same privilege as the netns wrapper.
if(CHIMERA_NETNS_TESTING)
    add_test(NAME chimera/server/smb/smbclient_kerberos
        COMMAND ${CMAKE_SOURCE_DIR}/scripts/kerberos_test_wrapper.sh
                ${CMAKE_CURRENT_BINARY_DIR}/smbclient_auth_test --mode=kerberos)
    set_tests_properties(chimera/server/smb/smbclient_kerberos PROPERTIES
        SKIP_RETURN_CODE 77)

    # Kerberos sessions encrypted with AES-128-GCM, AES-256-GCM and AES-256-CCM:
    # the AES-256 keys come from the full Kerberos session key.
    add_test(NAME chimera/server/smb/smbclient_kerberos_encrypt
        COMMAND ${CMAKE_SOURCE_DIR}/scripts/kerberos_test_wrapper.sh
                ${CMAKE_CURRENT_BINARY_DIR}/smbclient_auth_test --mode=kerberos-encrypt)
    set_tests_properties(chimera/server/smb/smbclient_kerberos_encrypt PROPERTIES
        SKIP_RETURN_CODE 77)

    # Kerberos with winbind_enabled and no winbindd: the accepted context must be
    # refused with STATUS_LOGON_FAILURE, never established as uid 65534.
    add_test(NAME chimera/server/smb/smbclient_kerberos_winbind_down
        COMMAND ${CMAKE_SOURCE_DIR}/scripts/kerberos_test_wrapper.sh
                ${CMAKE_CURRENT_BINARY_DIR}/smbclient_auth_test --mode=kerberos-winbind-down)
    set_tests_properties(chimera/server/smb/smbclient_kerberos_winbind_down PROPERTIES
        SKIP_RETURN_CODE 77)

    # Kerberos with winbind off and kerberos_anonymous_fallback off (the default):
    # no identity source, so the logon must be refused rather than served as nobody.
    add_test(NAME chimera/server/smb/smbclient_kerberos_no_fallback
        COMMAND ${CMAKE_SOURCE_DIR}/scripts/kerberos_test_wrapper.sh
                ${CMAKE_CURRENT_BINARY_DIR}/smbclient_auth_test --mode=kerberos-no-fallback)
    set_tests_properties(chimera/server/smb/smbclient_kerberos_no_fallback PROPERTIES
        SKIP_RETURN_CODE 77)

    # Kerberos-first client against a server with no Kerberos: the local user
    # must still log on over NTLM, and a client that insists on Kerberos must
    # be refused.  smbclient falls back to NTLM on its own, so the steering
    # itself is pinned by the raw wire probe in smbclient_ntlm.
    add_test(NAME chimera/server/smb/smbclient_kerberos_ntlm_fallback
        COMMAND ${CMAKE_SOURCE_DIR}/scripts/kerberos_test_wrapper.sh
                ${CMAKE_CURRENT_BINARY_DIR}/smbclient_auth_test --mode=kerberos-ntlm-fallback)
    set_tests_properties(chimera/server/smb/smbclient_kerberos_ntlm_fallback PROPERTIES
        SKIP_RETURN_CODE 77)

    # The domain logon goes through winbind, so without libwbclient the server
    # has no backend to take it and the test can only fail.  ad_test_wrapper.sh
    # fails rather than skips without samba-tool or kinit, so both gate it too.
    find_program(SAMBA_TOOL samba-tool)
    find_program(KINIT kinit)
    if(WBCLIENT_FOUND AND SAMBA_TOOL AND KINIT)
        add_test(NAME chimera/server/smb/smbclient_winbind
            COMMAND ${CMAKE_SOURCE_DIR}/scripts/ad_test_wrapper.sh
                    ${CMAKE_CURRENT_BINARY_DIR}/smbclient_auth_test --mode=winbind)
        # One ad_test_wrapper.sh run at a time (see mbt/wire_probe_winbind).
        set_tests_properties(chimera/server/smb/smbclient_winbind PROPERTIES
            RESOURCE_LOCK samba_ad)
    endif()
endif()

# SMB share mode test
add_executable(smb_sharemode_test smb_sharemode_test.c)
target_link_libraries(smb_sharemode_test chimera_server chimera_smb)
target_include_directories(smb_sharemode_test PRIVATE ${CMAKE_SOURCE_DIR}/src)

add_test(NAME chimera/server/smb/sharemode_test
    COMMAND ${CMAKE_CURRENT_BINARY_DIR}/smb_sharemode_test)

# Phase 0: negotiate-context and CREATE-context dispatch
add_executable(phase0_contexts_test phase0_contexts_test.c)
target_link_libraries(phase0_contexts_test chimera_server chimera_smb)
target_include_directories(phase0_contexts_test PRIVATE ${CMAKE_SOURCE_DIR}/src)

# Pure logic that runs in well under a second, so it gates merges: it pins
# the negotiate- and create-context rules and the same-owner comparisons.
set(_phase0_saved_tier "${CHIMERA_TEST_TIER}")
set(CHIMERA_TEST_TIER quick)
add_test(NAME chimera/server/smb/phase0_contexts_test
    COMMAND ${CMAKE_CURRENT_BINARY_DIR}/phase0_contexts_test)
set(CHIMERA_TEST_TIER "${_phase0_saved_tier}")

# Security-descriptor native-SID round trip: the SD decoder and
# emitter driven directly, with and without an identity authority.
add_executable(smb_sd_sid_test smb_sd_sid_test.c)
target_link_libraries(smb_sd_sid_test chimera_server chimera_smb chimera_vfs evpl)
target_include_directories(smb_sd_sid_test PRIVATE ${CMAKE_SOURCE_DIR}/src)

add_test(NAME chimera/server/smb/sd_sid_test
    COMMAND ${CMAKE_CURRENT_BINARY_DIR}/smb_sd_sid_test)

# The SMB access check on objects whose access comes from a POSIX mode, on a
# backend that stores no ACL: a caller other than the owner is judged against
# the mode in Windows terms.
add_executable(smb_access_view_test smb_access_view_test.c)
target_link_libraries(smb_access_view_test chimera_server chimera_smb chimera_vfs)
target_include_directories(smb_access_view_test PRIVATE ${CMAKE_SOURCE_DIR}/src)

# The only test of the no-ACL path for a caller other than the owner, and it
# runs in milliseconds, so it is in the quick tier.
set(_access_view_saved_tier "${CHIMERA_TEST_TIER}")
set(CHIMERA_TEST_TIER quick)
add_test(NAME chimera/server/smb/access_view_test
    COMMAND ${CMAKE_CURRENT_BINARY_DIR}/smb_access_view_test)
set(CHIMERA_TEST_TIER "${_access_view_saved_tier}")

# SMB2 request-parse hardening: checked cursor primitives, safe seek, and
# CREATE-context bounds arithmetic against malformed/adversarial input.
add_executable(smb_harden_test smb_harden_test.c)
target_link_libraries(smb_harden_test chimera_server chimera_smb)
target_include_directories(smb_harden_test PRIVATE ${CMAKE_SOURCE_DIR}/src)

add_test(NAME chimera/server/smb/harden_test
    COMMAND ${CMAKE_CURRENT_BINARY_DIR}/smb_harden_test)

# FSCTL_QUERY_NETWORK_INTERFACE_INFO (smb_proc_ioctl.c): the per-interface
# Capability word must follow the rss / rdma configuration bit for bit.
add_executable(smb_nic_info_test smb_nic_info_test.c)
target_link_libraries(smb_nic_info_test chimera_server chimera_smb)
target_include_directories(smb_nic_info_test PRIVATE ${CMAKE_SOURCE_DIR}/src)

add_test(NAME chimera/server/smb/nic_info_test
    COMMAND ${CMAKE_CURRENT_BINARY_DIR}/smb_nic_info_test)

# DCE/RPC bind handling (smb_dcerpc.h): the bind_ack fields a Windows RPC
# client validates.  Header-only logic driven with hand-built PDUs.
add_executable(smb_dcerpc_test smb_dcerpc_test.c)
target_link_libraries(smb_dcerpc_test chimera_server chimera_smb)
target_include_directories(smb_dcerpc_test PRIVATE ${CMAKE_SOURCE_DIR}/src)

add_test(NAME chimera/server/smb/dcerpc_test
    COMMAND ${CMAKE_CURRENT_BINARY_DIR}/smb_dcerpc_test)

# SMB2 Extended Attribute wire-format helpers (smb_ea.h): FILE_FULL_EA /
# FILE_GET_EA parse/emit round-trip and bounds, case-insensitive name compare,
# NTSTATUS mapping, and the shared OS/2 EaSize formula.  Header-only.
add_executable(smb_ea_test smb_ea_test.c)
target_include_directories(smb_ea_test PRIVATE ${CMAKE_SOURCE_DIR}/src)

add_test(NAME chimera/server/smb/ea_test
    COMMAND ${CMAKE_CURRENT_BINARY_DIR}/smb_ea_test)

# SMB access helpers (smb_access.h): which DesiredAccess bits make an open a
# data-write (read-write backend) open, which refused opens CREATE re-issues
# read-only, and the MAXIMUM_ALLOWED grant trim.  Header-only and fast, and the
# only coverage of most of the re-issue rule, so it runs in the quick tier.
add_executable(smb_access_test smb_access_test.c)
target_include_directories(smb_access_test PRIVATE ${CMAKE_SOURCE_DIR}/src)

set(CHIMERA_TEST_TIER quick)
add_test(NAME chimera/server/smb/access_test
    COMMAND ${CMAKE_CURRENT_BINARY_DIR}/smb_access_test)
set(CHIMERA_TEST_TIER extended)

# FileFsAttributeInformation flag derivation (smb_attr.h): the FileSystemAttributes
# word must follow the serving module's capabilities and the named-streams knob.
# The memfs probe sees only the everything-on shape; this covers the shapes
# (proxy, mode-only, knob off) no quick-tier backend has.
add_executable(smb_fs_attr_test smb_fs_attr_test.c)
target_link_libraries(smb_fs_attr_test chimera_server chimera_smb)
target_include_directories(smb_fs_attr_test PRIVATE ${CMAKE_SOURCE_DIR}/src)

add_test(NAME chimera/server/smb/fs_attr_test
    COMMAND ${CMAKE_CURRENT_BINARY_DIR}/smb_fs_attr_test)

# The SMB3 transport-compression codec unit test that used to live here is now
# quint/smb2_compress_probe.c: the same codec checks and reference vectors, plus
# the COMPRESSION_TRANSFORM path over a real connection, in the quick tier where
# the rest of the SMB ground-truth probes live.

if(NOT WIN32)
# REST API user/share manipulation test
add_executable(rest_user_manip_test rest_user_manip_test.c)
target_link_libraries(rest_user_manip_test chimera_server chimera_metrics)
target_include_directories(rest_user_manip_test PRIVATE ${CMAKE_SOURCE_DIR}/src)

chimera_add_netns_test(chimera/server/smb/rest_user_manip ${CMAKE_CURRENT_BINARY_DIR}/rest_user_manip_test)
set_tests_properties(chimera/server/smb/rest_user_manip PROPERTIES
    SKIP_RETURN_CODE 77)

endif()

# ---------------------------------------------------------------------------
# Microsoft Windows Protocol Test Suites (WPTS) -- MS-SMB2 server conformance
#
# WPTS speaks SMB2 from its own managed (.NET) stack, so it runs host-side in
# a network namespace against the chimera daemon -- no KVM/kernel CIFS client
# needed (unlike the cthon/xfstests KVM suites). The .NET runtime and the
# extracted FileServer "Bin" directory are external prerequisites, located via
# cache variables (or auto-detected on PATH / common install dirs).
#
#   cmake -DWPTS_FILESERVER_DIR=/opt/wpts/Bin -DWPTS_DOTNET=/opt/dotnet/dotnet ...
#
# The chimera daemon binary is required to launch the SUT.
find_program(WPTS_DOTNET dotnet HINTS /opt/dotnet /usr/lib/dotnet /usr/share/dotnet)
find_file(WPTS_SMB2_DLL MS-SMB2_ServerTestSuite.dll
          HINTS ${WPTS_FILESERVER_DIR} /opt/wpts/Bin
          NO_DEFAULT_PATH)

# The WPTS .NET test host only runs reliably on x86_64. The arm64 CI builds run
# under emulation, where the managed test host crashes ("Test host process
# crashed") even though the chimera daemon is healthy. Gate to x86_64 until a
# native arm64 runner is available.
set(WPTS_ARCH_SUPPORTED FALSE)
if(CMAKE_SYSTEM_PROCESSOR MATCHES "^(x86_64|amd64|AMD64)$")
    set(WPTS_ARCH_SUPPORTED TRUE)
endif()

if(CHIMERA_NETNS_TESTING AND WPTS_DOTNET AND WPTS_SMB2_DLL AND WPTS_ARCH_SUPPORTED)
    get_filename_component(WPTS_BIN_DIR "${WPTS_SMB2_DLL}" DIRECTORY)
    set(CHIMERA_DAEMON $<TARGET_FILE:chimera>)

    # ------------------------------------------------------------------
    # Feature-aware case map -- single source of truth.
    #
    # wpts/wpts_cases.csv maps every MS-SMB2 case to the config whose features
    # it needs (home_config) and a status: green (CI-gating), xfail (applicable
    # but currently failing -- a tracked defect, NOT gated here), or skip
    # (never-applicable today).  enc_path=1 (home=base only) marks a
    # feature-agnostic case that ALSO runs under encryption (the curated
    # transport-sensitive subset).  Edit the CSV, not these lists; the sweep
    # tool tools/wpts/sweep.py runs the full applicable (green+xfail) set and
    # surfaces the xfail defects + promotion candidates.
    #
    # CI gates ONLY on status=green.  Each config's green list runs in ONE
    # consolidated vstest invocation (per-case daemon + .NET-host bringup
    # dominated, so batching is ~10x faster).
    # ------------------------------------------------------------------
    set(WPTS_JUNIT_DIR ${CMAKE_BINARY_DIR}/wpts-junit
        CACHE PATH "Directory for per-case WPTS JUnit XML output.")

    set(_wpts_configs base persistent compression multichannel
        multichannel_persistent multichannel_persistent_encryption
        encryption compression_encryption multichannel_encryption
        dirlease dirlease_persistent dirlease_appinstance
        symlink)
    foreach(_c ${_wpts_configs})
        set(WPTS_GREEN_${_c} "")
    endforeach()

    file(STRINGS ${CMAKE_CURRENT_SOURCE_DIR}/wpts/wpts_cases.csv _wpts_rows)
    foreach(_row ${_wpts_rows})
        if(_row MATCHES "^case,")            # CSV header
            continue()
        endif()
        string(REPLACE "," ";" _f "${_row}")
        list(GET _f 0 _case)
        list(GET _f 1 _home)
        list(GET _f 2 _status)
        list(GET _f 3 _encpath)
        if(NOT _status STREQUAL "green")      # CI gates only on green
            continue()
        endif()
        list(APPEND WPTS_GREEN_${_home} "${_case}")
        if(_encpath STREQUAL "1" AND _home STREQUAL "base")
            list(APPEND WPTS_GREEN_encryption "${_case}")  # agnostic enc-path coverage
        endif()
    endforeach()

    # Per-config CHIMERA_SMB_* env fragment (drives daemon config + ptfconfig
    # capability flips), ctest label suffix, and ctest-name suffix.  base = none.
    set(_wpts_envfrag_base                    "")
    set(_wpts_envfrag_persistent              ";CHIMERA_SMB_PERSISTENT=1")
    set(_wpts_envfrag_compression             ";CHIMERA_SMB_COMPRESSION=1")
    set(_wpts_envfrag_multichannel            ";CHIMERA_SMB_MULTICHANNEL=1")
    set(_wpts_envfrag_multichannel_persistent ";CHIMERA_SMB_MULTICHANNEL=1;CHIMERA_SMB_PERSISTENT=1")
    set(_wpts_envfrag_multichannel_persistent_encryption ";CHIMERA_SMB_MULTICHANNEL=1;CHIMERA_SMB_PERSISTENT=1;CHIMERA_SMB_PERSHARE_ENCRYPTION=1")
    set(_wpts_envfrag_encryption              ";CHIMERA_SMB_ENCRYPTION=1")
    set(_wpts_envfrag_compression_encryption  ";CHIMERA_SMB_COMPRESSION=1;CHIMERA_SMB_ENCRYPTION=1")
    set(_wpts_envfrag_multichannel_encryption ";CHIMERA_SMB_MULTICHANNEL=1;CHIMERA_SMB_ENCRYPTION=1")
    # Directory-leasing configs.  CHIMERA_SMB_DIRLEASE=1 turns on
    # server.protocols.smb.directory_leases + advertises
    # IsDirectoryLeasingSupported.  Two cases need it combined with other
    # features: the Replay change-notify/query-dir pair needs persistent
    # handles, and the AppInstanceId failover case also needs multichannel (a
    # second client NIC).
    set(_wpts_envfrag_dirlease                ";CHIMERA_SMB_DIRLEASE=1")
    set(_wpts_envfrag_dirlease_persistent     ";CHIMERA_SMB_DIRLEASE=1;CHIMERA_SMB_PERSISTENT=1")
    set(_wpts_envfrag_dirlease_appinstance    ";CHIMERA_SMB_DIRLEASE=1;CHIMERA_SMB_PERSISTENT=1;CHIMERA_SMB_MULTICHANNEL=1")
    # Symlink config: seeds reparse-point fixtures + advertises their paths so
    # the CreateClose symbolic-link cases become applicable.
    set(_wpts_envfrag_symlink                 ";CHIMERA_SMB_SYMLINK=1")
    set(_wpts_lbl_base                    "")
    set(_wpts_lbl_persistent              ";persistent")
    set(_wpts_lbl_compression             ";compression")
    set(_wpts_lbl_multichannel            ";multichannel")
    set(_wpts_lbl_multichannel_persistent ";multichannel;persistent")
    set(_wpts_lbl_multichannel_persistent_encryption ";multichannel;persistent;encryption")
    set(_wpts_lbl_encryption              ";encryption")
    set(_wpts_lbl_compression_encryption  ";compression;encryption")
    set(_wpts_lbl_multichannel_encryption ";multichannel;encryption")
    set(_wpts_lbl_dirlease                ";dirlease")
    set(_wpts_lbl_dirlease_persistent     ";dirlease;persistent")
    set(_wpts_lbl_dirlease_appinstance    ";dirlease;persistent;multichannel")
    set(_wpts_lbl_symlink                 ";symlink")
    set(_wpts_suf_base                    "")
    set(_wpts_suf_persistent              "_persistent")
    set(_wpts_suf_compression             "_compression")
    set(_wpts_suf_multichannel            "_multichannel")
    set(_wpts_suf_multichannel_persistent "_multichannel_persistent")
    set(_wpts_suf_multichannel_persistent_encryption "_multichannel_persistent_encryption")
    set(_wpts_suf_encryption              "_encryption")
    set(_wpts_suf_compression_encryption  "_compression_encryption")
    set(_wpts_suf_multichannel_encryption "_multichannel_encryption")
    set(_wpts_suf_dirlease                "_dirlease")
    set(_wpts_suf_dirlease_persistent     "_dirlease_persistent")
    set(_wpts_suf_dirlease_appinstance    "_dirlease_appinstance")
    set(_wpts_suf_symlink                 "_symlink")

    foreach(_cfg ${_wpts_configs})
        if(NOT WPTS_GREEN_${_cfg})
            continue()                        # no green cases for this config
        endif()
        string(REPLACE ";" "," _tests "${WPTS_GREEN_${_cfg}}")
        set(_name chimera/server/smb/wpts/memfs${_wpts_suf_${_cfg}})
        add_test(NAME ${_name}
            COMMAND ${CMAKE_SOURCE_DIR}/scripts/wpts_smb_test_wrapper.sh
                    ${CHIMERA_DAEMON} memfs "${_tests}")
        set_tests_properties(${_name} PROPERTIES
            LABELS "smb;wpts;wpts-smb2${_wpts_lbl_${_cfg}}"
            TIMEOUT 900
            ENVIRONMENT "WPTS_BIN_DIR=${WPTS_BIN_DIR};DOTNET=${WPTS_DOTNET}${_wpts_envfrag_${_cfg}};WPTS_JUNIT_FILE=${WPTS_JUNIT_DIR}/memfs${_wpts_suf_${_cfg}}.xml;WPTS_JUNIT_CONVERTER=${CMAKE_SOURCE_DIR}/scripts/trx_to_junit.py")
    endforeach()

    message(STATUS "WPTS MS-SMB2 tests: enabled (${WPTS_BIN_DIR}, ${WPTS_DOTNET})")

    # ------------------------------------------------------------------
    # WPTS MS-FSAModel -- the model-based variant of MS-FSA, run through the
    # same generalized wrapper via WPTS_SUITE=MS-FSAModel.  fsamodel_cases.csv
    # classifies every case green (CI-gating) / xfail (applicable but failing --
    # tracked defect, NOT gated) / skip (inapplicable: an unimplemented feature
    # or an environment-only test).  CI gates ONLY on status=green; the green
    # set runs in one consolidated vstest invocation, labelled wpts-fsamodel so
    # it shards separately from MS-SMB2 (wpts-smb2) and MS-FSA (wpts-fsa).
    # ------------------------------------------------------------------
    find_file(WPTS_FSAMODEL_DLL MS-FSAModel_ServerTestSuite.dll
              HINTS ${WPTS_BIN_DIR} NO_DEFAULT_PATH)
    if(WPTS_FSAMODEL_DLL)
        set(_fsam_green "")
        file(STRINGS ${CMAKE_CURRENT_SOURCE_DIR}/wpts/fsamodel_cases.csv _fsam_rows)
        foreach(_row ${_fsam_rows})
            if(_row MATCHES "^case,")
                continue()
            endif()
            string(REPLACE "," ";" _f "${_row}")
            list(GET _f 0 _case)
            list(GET _f 1 _status)
            if(NOT _status STREQUAL "green")
                continue()
            endif()
            list(APPEND _fsam_green "${_case}")
        endforeach()

        if(_fsam_green)
            string(REPLACE ";" "," _fsam_tests "${_fsam_green}")
            set(_fsam_name chimera/server/smb/wpts-fsamodel/memfs)
            add_test(NAME ${_fsam_name}
                COMMAND ${CMAKE_SOURCE_DIR}/scripts/wpts_smb_test_wrapper.sh
                        ${CHIMERA_DAEMON} memfs "${_fsam_tests}")
            set_tests_properties(${_fsam_name} PROPERTIES
                LABELS "smb;wpts;wpts-fsamodel"
                TIMEOUT 1200
                ENVIRONMENT "WPTS_BIN_DIR=${WPTS_BIN_DIR};DOTNET=${WPTS_DOTNET};WPTS_SUITE=MS-FSAModel;WPTS_JUNIT_FILE=${WPTS_JUNIT_DIR}/fsamodel_memfs.xml;WPTS_JUNIT_CONVERTER=${CMAKE_SOURCE_DIR}/scripts/trx_to_junit.py")
        endif()
        message(STATUS "WPTS MS-FSAModel tests: enabled (${WPTS_FSAMODEL_DLL})")
    else()
        message(STATUS "WPTS MS-FSAModel tests: disabled (MS-FSAModel_ServerTestSuite.dll not found)")
    endif()

    # ------------------------------------------------------------------
    # WPTS MS-SMB2Model -- the Spec-Explorer model-based companion to MS-SMB2,
    # run through the same generalized wrapper via WPTS_SUITE=MS-SMB2Model.
    # Unlike MS-FSAModel (single config), it is feature-config-aware like
    # MS-SMB2: smb2model_cases.csv carries a home_config column, and each
    # config's green list reuses the same CHIMERA_SMB_* env fragments / labels /
    # suffixes defined for MS-SMB2 above.  CI gates ONLY on status=green; xfail
    # (tracked defects incl. the lease-break-handle timeouts) and skip
    # (never-applicable: SOFS/cluster, per-share ForceLevel2, 2-server) are not
    # registered.  The green set is large (~1.3k), so each config's list is
    # sharded into several consolidated vstest invocations that run in parallel
    # under ctest -j; all carry the wpts-smb2model label so they shard
    # separately from MS-SMB2 (wpts), MS-FSA (wpts-fsa) and MS-FSAModel
    # (wpts-fsamodel).
    # ------------------------------------------------------------------
    find_file(WPTS_SMB2MODEL_DLL MS-SMB2Model_ServerTestSuite.dll
              HINTS ${WPTS_BIN_DIR} NO_DEFAULT_PATH)
    if(WPTS_SMB2MODEL_DLL)
        set(_smb2model_configs base persistent multichannel encryption
            multichannel_persistent_encryption)
        foreach(_c ${_smb2model_configs})
            set(WPTS_SMB2MODEL_GREEN_${_c} "")
        endforeach()

        file(STRINGS ${CMAKE_CURRENT_SOURCE_DIR}/wpts/smb2model_cases.csv
             _smb2model_rows)
        foreach(_row ${_smb2model_rows})
            if(_row MATCHES "^case,")              # CSV header
                continue()
            endif()
            string(REPLACE "," ";" _f "${_row}")
            list(GET _f 0 _case)
            list(GET _f 1 _home)
            list(GET _f 2 _status)
            if(NOT _status STREQUAL "green")        # CI gates only on green
                continue()
            endif()
            list(APPEND WPTS_SMB2MODEL_GREEN_${_home} "${_case}")
        endforeach()

        # Cases per consolidated vstest invocation (parallelism vs. bringup
        # overhead trade-off).  Most model cases run in a few seconds, but the
        # OplockOnShare* and the now-green BreakRead*HandleLease break-wait cases
        # each take ~18s (they wait out the model's no-break window), so a shard
        # packed with them must stay small enough to finish under the 1800s ctest
        # timeout.  With the 223 BreakRead*HandleLease cases promoted to green a
        # 70-case shard peaked at ~1235s; 50 keeps the worst shard near ~880s.
        set(WPTS_SMB2MODEL_SHARD 50 CACHE STRING
            "MS-SMB2Model green cases per consolidated ctest shard.")

        foreach(_cfg ${_smb2model_configs})
            set(_g ${WPTS_SMB2MODEL_GREEN_${_cfg}})
            list(LENGTH _g _n)
            if(_n EQUAL 0)
                continue()                          # no green cases for this config
            endif()
            set(_idx 0)
            set(_shard 0)
            while(_idx LESS _n)
                math(EXPR _rem "${_n} - ${_idx}")
                if(_rem GREATER ${WPTS_SMB2MODEL_SHARD})
                    set(_take ${WPTS_SMB2MODEL_SHARD})
                else()
                    set(_take ${_rem})
                endif()
                list(SUBLIST _g ${_idx} ${_take} _sub)
                string(REPLACE ";" "," _tests "${_sub}")
                set(_name chimera/server/smb/wpts-smb2model/memfs${_wpts_suf_${_cfg}}_s${_shard})
                add_test(NAME ${_name}
                    COMMAND ${CMAKE_SOURCE_DIR}/scripts/wpts_smb_test_wrapper.sh
                            ${CHIMERA_DAEMON} memfs "${_tests}")
                set_tests_properties(${_name} PROPERTIES
                    LABELS "smb;wpts;wpts-smb2model${_wpts_lbl_${_cfg}}"
                    TIMEOUT 1800
                    ENVIRONMENT "WPTS_BIN_DIR=${WPTS_BIN_DIR};DOTNET=${WPTS_DOTNET};WPTS_SUITE=MS-SMB2Model${_wpts_envfrag_${_cfg}};WPTS_JUNIT_FILE=${WPTS_JUNIT_DIR}/smb2model_memfs${_wpts_suf_${_cfg}}_s${_shard}.xml;WPTS_JUNIT_CONVERTER=${CMAKE_SOURCE_DIR}/scripts/trx_to_junit.py")
                math(EXPR _idx "${_idx} + ${WPTS_SMB2MODEL_SHARD}")
                math(EXPR _shard "${_shard} + 1")
            endwhile()
        endforeach()
        message(STATUS "WPTS MS-SMB2Model tests: enabled (${WPTS_SMB2MODEL_DLL})")
    else()
        message(STATUS "WPTS MS-SMB2Model tests: disabled (MS-SMB2Model_ServerTestSuite.dll not found)")
    endif()
elseif(CHIMERA_NETNS_TESTING AND WPTS_DOTNET AND WPTS_SMB2_DLL AND NOT WPTS_ARCH_SUPPORTED)
    message(STATUS "WPTS MS-SMB2 tests: disabled "
            "(unsupported arch ${CMAKE_SYSTEM_PROCESSOR}; .NET test host needs x86_64)")
else()
    message(STATUS "WPTS MS-SMB2 tests: disabled "
            "(need CHIMERA_NETNS_TESTING + dotnet + -DWPTS_FILESERVER_DIR=<Bin>)")
endif()

# ------------------------------------------------------------------
# WPTS MS-FSA (File System Algorithms) suite -- runs parallel to MS-SMB2 against
# the same daemon via WPTS_SUITE=MS-FSA.  fsa_cases.csv classifies every case
# green (CI-gating) / xfail (applicable but failing -- tracked defect, NOT gated)
# / skip (inapplicable: an unimplemented feature or an environment-only test).
# CI gates ONLY on status=green; the green set runs in one consolidated vstest
# invocation, labelled wpts-fsa so it shards separately from MS-SMB2 (wpts-smb2).
# ------------------------------------------------------------------
find_file(WPTS_FSA_DLL MS-FSA_ServerTestSuite.dll
          HINTS ${WPTS_FILESERVER_DIR} /opt/wpts/Bin
          NO_DEFAULT_PATH)

if(CHIMERA_NETNS_TESTING AND WPTS_DOTNET AND WPTS_FSA_DLL AND WPTS_ARCH_SUPPORTED)
    get_filename_component(WPTS_BIN_DIR "${WPTS_FSA_DLL}" DIRECTORY)
    set(CHIMERA_DAEMON $<TARGET_FILE:chimera>)

    set(_fsa_green "")
    file(STRINGS ${CMAKE_CURRENT_SOURCE_DIR}/wpts/fsa_cases.csv _fsa_rows)
    foreach(_row ${_fsa_rows})
        if(_row MATCHES "^case,")
            continue()
        endif()
        string(REPLACE "," ";" _f "${_row}")
        list(GET _f 0 _case)
        list(GET _f 1 _status)
        if(NOT _status STREQUAL "green")
            continue()
        endif()
        list(APPEND _fsa_green "${_case}")
    endforeach()

    if(_fsa_green)
        string(REPLACE ";" "," _fsa_tests "${_fsa_green}")
        set(_fsa_name chimera/server/smb/wpts-fsa/memfs)
        add_test(NAME ${_fsa_name}
            COMMAND ${CMAKE_SOURCE_DIR}/scripts/wpts_smb_test_wrapper.sh
                    ${CHIMERA_DAEMON} memfs "${_fsa_tests}")
        set_tests_properties(${_fsa_name} PROPERTIES
            LABELS "smb;wpts;wpts-fsa"
            TIMEOUT 1200
            ENVIRONMENT "WPTS_BIN_DIR=${WPTS_BIN_DIR};DOTNET=${WPTS_DOTNET};WPTS_SUITE=MS-FSA;WPTS_JUNIT_FILE=${WPTS_JUNIT_DIR}/fsa_memfs.xml;WPTS_JUNIT_CONVERTER=${CMAKE_SOURCE_DIR}/scripts/trx_to_junit.py")
    endif()

    message(STATUS "WPTS MS-FSA tests: enabled (${WPTS_BIN_DIR}, ${WPTS_DOTNET})")
else()
    message(STATUS "WPTS MS-FSA tests: disabled "
            "(need CHIMERA_NETNS_TESTING + dotnet + x86_64 + MS-FSA DLL)")
endif()

# ---------------------------------------------------------------------------
# pike -- pure-Python SMB2/3 protocol correctness suite (the SMB analog of
# pynfs). Like WPTS it speaks SMB2 from its own (Python) client stack and runs
# host-side in a netns against the chimera daemon -- no VM / kernel CIFS client
# needed. pike is run straight from its source tree (PYTHONPATH); the install
# lives at /opt/pike (the devcontainer clones it there at a pinned SHA, like
# /opt/pynfs). Override with -DPIKE_DIR=<path>.
#
# pike/pike_cases.csv maps every pike case (a pytest node-id
# "module.py::Class::method") to the config whose features it needs (home_config)
# and a status: green (CI-gating), xfail (applicable but currently failing -- a
# tracked defect, NOT gated here), or skip (never-applicable today, e.g. needs a
# second client NIC). CI gates ONLY on status=green. Each config's green list
# runs in ONE pytest invocation against a single daemon.
# ---------------------------------------------------------------------------
set(PIKE_DIR /opt/pike CACHE PATH "pike SMB2/3 test framework source root")
if(CHIMERA_NETNS_TESTING AND EXISTS ${PIKE_DIR}/src/pike/test)
    set(CHIMERA_DAEMON $<TARGET_FILE:chimera>)
    set(PIKE_JUNIT_DIR ${CMAKE_BINARY_DIR}/pike-junit
        CACHE PATH "Directory for per-case pike JUnit XML output.")

    set(_pike_configs base persistent encryption)
    foreach(_c ${_pike_configs})
        set(PIKE_GREEN_${_c} "")
    endforeach()

    file(STRINGS ${CMAKE_CURRENT_SOURCE_DIR}/pike/pike_cases.csv _pike_rows)
    foreach(_row ${_pike_rows})
        if(_row MATCHES "^case,")             # CSV header
            continue()
        endif()
        string(REPLACE "," ";" _f "${_row}")
        list(GET _f 0 _case)
        list(GET _f 1 _home)
        list(GET _f 2 _status)
        if(NOT _status STREQUAL "green")      # CI gates only on green
            continue()
        endif()
        list(APPEND PIKE_GREEN_${_home} "${_case}")
    endforeach()

    # Per-config CHIMERA_SMB_* env fragment (drives the wrapper's daemon config),
    # ctest label suffix, and ctest-name suffix. base = none. The persistent
    # config also enables multichannel: the durable/persistent suites need a CA
    # share, and the appinstanceid / QueryNetworkInterfaceInfo cases need the
    # second NIC -- they share one daemon config.
    # The persistent config also raises the per-case pytest timeout: durable
    # test_durable_v2_timer deliberately waits out a real ~80s durable-handle
    # timer, which exceeds the wrapper's 90s default by too little margin under
    # CI load.  150s gives it room without risking the whole run (the ctest
    # entry's own 900s TIMEOUT still bounds it).
    set(_pike_envfrag_base         "")
    set(_pike_envfrag_persistent   ";CHIMERA_SMB_PERSISTENT=1;CHIMERA_SMB_MULTICHANNEL=1;PIKE_CASE_TIMEOUT=150")
    set(_pike_envfrag_encryption   ";CHIMERA_SMB_ENCRYPTION=1")
    set(_pike_lbl_base         "")
    set(_pike_lbl_persistent   ";persistent;multichannel")
    set(_pike_lbl_encryption   ";encryption")
    set(_pike_suf_base         "")
    set(_pike_suf_persistent   "_persistent")
    set(_pike_suf_encryption   "_encryption")

    foreach(_cfg ${_pike_configs})
        if(NOT PIKE_GREEN_${_cfg})
            continue()                        # no green cases for this config
        endif()
        string(REPLACE ";" "," _tests "${PIKE_GREEN_${_cfg}}")
        set(_name chimera/server/smb/pike/memfs${_pike_suf_${_cfg}})
        add_test(NAME ${_name}
            COMMAND ${CMAKE_SOURCE_DIR}/scripts/pike_smb_test_wrapper.sh
                    ${CHIMERA_DAEMON} memfs "${_tests}")
        set_tests_properties(${_name} PROPERTIES
            LABELS "smb;pike${_pike_lbl_${_cfg}}"
            TIMEOUT 900
            ENVIRONMENT "PIKE_DIR=${PIKE_DIR};PIKE_JUNIT_FILE=${PIKE_JUNIT_DIR}/memfs${_pike_suf_${_cfg}}.xml${_pike_envfrag_${_cfg}}")
    endforeach()

    message(STATUS "pike SMB tests: enabled (${PIKE_DIR})")
else()
    message(STATUS "pike SMB tests: disabled "
            "(need CHIMERA_NETNS_TESTING + pike at ${PIKE_DIR})")
endif()

if(NOT WIN32)
# SMB smbtorture integration tests
add_executable(smbtorture_test smbtorture_test.c)
target_link_libraries(smbtorture_test chimera_server chimera_metrics)
target_include_directories(smbtorture_test PRIVATE ${CMAKE_SOURCE_DIR}/src)


# Subtests needing named-stream (ADS) support.  Single source of truth, read by
# both the driver (at run time, to set the config knob) and this file (at
# configure time, to scope that knob under ctest -- see
# add_smbtorture_backend_tests).  Editing the list re-runs cmake.
#
# The driver opens this by absolute path at run time and treats a failure to
# read it as EXIT_FAILURE (not the suites' SKIP_RETURN_CODE 77), so the copy it
# points at must be the one guaranteed to exist wherever ctest runs: the build
# tree, not the source tree.  configure_file COPYONLY also registers the source
# as a configure dependency, so editing the list still re-runs cmake.
set(SMBTORTURE_ADS_LIST_SRC ${CMAKE_CURRENT_SOURCE_DIR}/smbtorture_ads_subtests.txt)
set(SMBTORTURE_ADS_LIST ${CMAKE_CURRENT_BINARY_DIR}/smbtorture_ads_subtests.txt)
configure_file(${SMBTORTURE_ADS_LIST_SRC} ${SMBTORTURE_ADS_LIST} COPYONLY)
if(TARGET smbtorture_test)
    target_compile_definitions(smbtorture_test
        PRIVATE SMBTORTURE_ADS_LIST="${SMBTORTURE_ADS_LIST}")
endif()

file(STRINGS ${SMBTORTURE_ADS_LIST_SRC} _ads_lines)
set(SMBTORTURE_ADS_PATTERNS "")
foreach(_line ${_ads_lines})
    string(REGEX REPLACE "#.*$" "" _line "${_line}")
    string(STRIP "${_line}" _line)
    if(NOT _line STREQUAL "")
        list(APPEND SMBTORTURE_ADS_PATTERNS "${_line}")
    endif()
endforeach()

# Mirrors ads_entry_matches() in smbtorture_test.c: exact, or parent-suite
# prefix ("smb2.streams" matches "smb2.streams.io", not
# "smb2.stream-inherit-perms").  Literal compares only -- entry text contains
# '.' and '-', so a regex match would be wrong.
function(_smbtorture_needs_ads subtest out)
    foreach(_pat ${SMBTORTURE_ADS_PATTERNS})
        if("${subtest}" STREQUAL "${_pat}")
            set(${out} TRUE PARENT_SCOPE)
            return()
        endif()
        string(FIND "${subtest}" "${_pat}." _idx)
        if(_idx EQUAL 0)
            set(${out} TRUE PARENT_SCOPE)
            return()
        endif()
    endforeach()
    set(${out} FALSE PARENT_SCOPE)
endfunction()

set(SMBTORTURE_LSAN "LSAN_OPTIONS=suppressions=${CMAKE_CURRENT_SOURCE_DIR}/suppressions.txt")
set(SMBTORTURE_CMD ${CMAKE_CURRENT_BINARY_DIR}/smbtorture_test)

# --- LSARPC named-pipe RPC validation -------------------------------------
#
# Independent-client smoke test: drive Samba's rpcclient against the chimera
# LSARPC pipe (in serve mode) and assert an implemented op decodes.  This is the
# green gate for the DCE/RPC bind + FSCTL transceive + NDR marshalling path.
chimera_add_netns_test(chimera/server/smb/rpcclient_lsa ${CMAKE_SOURCE_DIR}/scripts/smb_rpcclient_test.sh ${SMBTORTURE_CMD} memfs)
set_tests_properties(chimera/server/smb/rpcclient_lsa PROPERTIES
    ENVIRONMENT "${SMBTORTURE_LSAN}"
    SKIP_RETURN_CODE 77
    LABELS "smb"
    TIMEOUT 120)

# smbtorture DCE/RPC conformance suites that pass against the standalone
# file-server stack -- enabled as real gates (run against the in-process server
# over the named-pipe transport, no domain controller required).
#   rpc.lsa.lookupsids : LookupSids of a SID set; untranslated SIDs come back in
#                        string form (MS-LSAT), local unix-user SIDs resolve via
#                        the idmap.
#   rpc.srvsvc...NetShareEnumAll : the level-1 share enumeration that backs
#                        Explorer browsing, exercised over the SMB2 WRITE/READ
#                        ncacn_np transport (named subtest; pinned Samba image).
#   rpc.handles.lsarpc : DCE/RPC context (policy) handle association -- a handle
#                        opened in one session, used from another session, must
#                        fault with CONTEXT_MISMATCH, and a closed handle must
#                        too (each smbtorture pipe connection logs on a session
#                        of its own).
#   rpc.lsa.lookupnames : name->SID via LookupNames / LookupNames2 / LookupNames3
#                        (opnums 14/58/68), including well-known names and the
#                        NULL-name and policy-handle cases.
#   rpc.wkssvc...NetWkstaGetInfo : workstation info levels 100/101/102/502,
#                        exercising a multi-arm [switch_is] union.
#   rpc.dssetup         : DsRoleGetPrimaryDomainInformation levels 1-3 over
#                        the DSSETUP interface, which binds on the lsarpc pipe
#                        (the Windows permission editor asks it before its
#                        user picker opens).
set(SMBTORTURE_RPC_SUITES_ENABLED
    rpc.lsa.lookupsids
    rpc.lsa.lookupnames
    rpc.handles.lsarpc
    "rpc.srvsvc.srvsvc (admin access).NetShareEnumAll"
    rpc.wkssvc.wkssvc.NetWkstaGetInfo
    rpc.dssetup)

foreach(SUITE ${SMBTORTURE_RPC_SUITES_ENABLED})
    string(REGEX REPLACE "[^A-Za-z0-9]" "_" SUITE_ID ${SUITE})
    set(TEST_NAME chimera/server/smb/smbtorture_${SUITE_ID}_memfs)
    chimera_add_netns_test(${TEST_NAME} ${SMBTORTURE_CMD} -b memfs ${SUITE})
    set_tests_properties(${TEST_NAME} PROPERTIES
        ENVIRONMENT "${SMBTORTURE_LSAN}"
        SKIP_RETURN_CODE 77
        LABELS "smbtorture_rpc"
        TIMEOUT 300)
endforeach()

# smbtorture DCE/RPC conformance suites wired but DISABLED: each needs a server
# feature we don't have yet (but that is in NAS scope -- drop DISABLED once the
# feature lands).
#   rpc.lsalookup       : looks names up in trusted domains ("no trusts").
set(SMBTORTURE_RPC_SUITES_DISABLED
    rpc.lsalookup)

foreach(SUITE ${SMBTORTURE_RPC_SUITES_DISABLED})
    string(REGEX REPLACE "[^A-Za-z0-9]" "_" SUITE_ID ${SUITE})
    set(TEST_NAME chimera/server/smb/smbtorture_${SUITE_ID}_memfs)
    chimera_add_netns_test(${TEST_NAME} ${SMBTORTURE_CMD} -b memfs ${SUITE})
    set_tests_properties(${TEST_NAME} PROPERTIES
        ENVIRONMENT "${SMBTORTURE_LSAN}"
        SKIP_RETURN_CODE 77
        LABELS "smbtorture_rpc"
        DISABLED TRUE
        TIMEOUT 300)
endforeach()


# smbtorture SMB2 conformance — exploded matrix
#
# Every individual smb2.* subtest the Samba smbtorture client knows about is
# registered as its own ctest per backend (one server process per subtest).
# Running atomically prevents one failing subtest from masking the rest of a
# combined suite, and gives each failure its own clear log.
#
# The catalog was generated by `smbtorture --list smb2.*` (655 subtests) and
# the per-backend allowlists below were derived from a clean matrix run
# against the smbtorture binary in the Samba 4.23 devcontainer image.  Run
# `tools/smbtorture/regen.sh` to regenerate after a Samba upgrade or when
# adding backends.

# >>> SMBTORTURE_BLOCK_BEGIN (regenerate with tools/smbtorture/regen.sh)
# Every smb2.* atomic subtest the Samba smbtorture client knows about,
# one ctest per (subtest, backend).  Generated by tools/smbtorture/regen.sh.
set(SMBTORTURE_SUITES
    # smb2.acls
    smb2.acls.ACCESSBASED
    smb2.acls.CREATOR
    smb2.acls.DENY1
    smb2.acls.DYNAMIC
    smb2.acls.GENERIC
    smb2.acls.INHERITANCE
    smb2.acls.INHERITFLAGS
    smb2.acls.MXAC-NOT-GRANTED
    smb2.acls.OVERWRITE_READ_ONLY_FILE
    smb2.acls.OWNER
    smb2.acls.OWNER-RIGHTS
    smb2.acls.OWNER-RIGHTS-DENY
    smb2.acls.OWNER-RIGHTS-DENY1
    smb2.acls.SDFLAGSVSCHOWN
    # smb2.acls_non_canonical
    smb2.acls_non_canonical.flags
    # smb2.aio_delay
    smb2.aio_delay.aio_cancel
    # smb2.async_dosmode
    smb2.async_dosmode
    # smb2.bench
    smb2.bench.echo
    smb2.bench.oplock1
    smb2.bench.path-contention-shared
    smb2.bench.read
    smb2.bench.session-setup
    # smb2.change_notify_disabled
    smb2.change_notify_disabled.notfiy_disabled
    # smb2.charset
    "smb2.charset.Testing composite character (a umlaut)"
    "smb2.charset.Testing naked diacritical (umlaut)"
    "smb2.charset.Testing partial surrogate"
    "smb2.charset.Testing wide-a"
    # smb2.check-sharemode
    smb2.check-sharemode
    # smb2.compound
    smb2.compound.compound-break
    smb2.compound.compound-padding
    smb2.compound.create-write-close
    smb2.compound.interim1
    smb2.compound.interim2
    smb2.compound.interim3
    smb2.compound.invalid1
    smb2.compound.invalid2
    smb2.compound.invalid3
    smb2.compound.invalid4
    smb2.compound.related1
    smb2.compound.related2
    smb2.compound.related3
    smb2.compound.related4
    smb2.compound.related5
    smb2.compound.related6
    smb2.compound.related7
    smb2.compound.related8
    smb2.compound.related9
    smb2.compound.unrelated1
    # smb2.compound_async
    smb2.compound_async.create_lease_break_async
    smb2.compound_async.flush_close
    smb2.compound_async.flush_flush
    smb2.compound_async.getinfo_middle
    smb2.compound_async.read_read
    smb2.compound_async.rename_last
    smb2.compound_async.rename_middle
    smb2.compound_async.rename_non_compound_no_async
    smb2.compound_async.rename_same_srcdst_non_compound_no_async
    smb2.compound_async.write_write
    # smb2.compound_find
    smb2.compound_find.compound_find_close
    smb2.compound_find.compound_find_related
    smb2.compound_find.compound_find_unrelated
    # smb2.connect
    smb2.connect
    # smb2.create
    smb2.create.acldir
    smb2.create.aclfile
    smb2.create.bench-path-contention-shared
    smb2.create.blob
    smb2.create.brlocked
    smb2.create.delete
    smb2.create.dir-alloc-size
    smb2.create.dosattr_tmp_dir
    smb2.create.gentest
    smb2.create.impersonation
    smb2.create.leading-slash
    smb2.create.mkdir-dup
    smb2.create.mkdir-visible
    smb2.create.multi
    smb2.create.nulldacl
    smb2.create.open
    smb2.create.path-length
    smb2.create.quota-fake-file
    # smb2.create_no_streams
    smb2.create_no_streams.no_stream
    # smb2.credits
    smb2.credits.1conn_ipc_max_async_credits
    smb2.credits.1conn_notify_max_async_credits
    smb2.credits.2conn_ipc_max_async_credits
    smb2.credits.2conn_notify_max_async_credits
    smb2.credits.ipc_max_data_zero
    smb2.credits.multichannel_ipc_max_async_credits
    smb2.credits.multichannel_max_async_credits
    smb2.credits.session_setup_credits_granted
    smb2.credits.single_req_credits_granted
    smb2.credits.skipped_mid
    # smb2.delete-on-close-perms
    smb2.delete-on-close-perms.BUG14427
    smb2.delete-on-close-perms.CREATE
    "smb2.delete-on-close-perms.CREATE Existing"
    smb2.delete-on-close-perms.CREATE_IF
    "smb2.delete-on-close-perms.CREATE_IF Existing"
    smb2.delete-on-close-perms.FIND_and_set_DOC
    smb2.delete-on-close-perms.OVERWRITE_IF
    "smb2.delete-on-close-perms.OVERWRITE_IF Existing"
    smb2.delete-on-close-perms.READONLY
    # smb2.deny
    smb2.deny.deny1
    smb2.deny.deny2
    # smb2.dir
    smb2.dir.1kfiles_rename
    smb2.dir.file-index
    smb2.dir.find
    smb2.dir.fixed
    smb2.dir.large-files
    smb2.dir.many
    smb2.dir.modify
    smb2.dir.one
    smb2.dir.sorted
    # smb2.dirlease
    smb2.dirlease.hardlink
    smb2.dirlease.leases
    smb2.dirlease.oplocks
    smb2.dirlease.overwrite
    smb2.dirlease.rename
    smb2.dirlease.rename_dst_parent
    smb2.dirlease.setatime
    smb2.dirlease.setbtime
    smb2.dirlease.setctime
    smb2.dirlease.setdos
    smb2.dirlease.seteof
    smb2.dirlease.setmtime
    smb2.dirlease.unlink_different_initial_and_close
    smb2.dirlease.unlink_different_set_and_close
    smb2.dirlease.unlink_same_initial_and_close
    smb2.dirlease.unlink_same_set_and_close
    smb2.dirlease.v2_request
    smb2.dirlease.v2_request_parent
    # smb2.dosmode
    smb2.dosmode
    # smb2.durable-open
    smb2.durable-open.alloc-size
    smb2.durable-open.delete_on_close1
    smb2.durable-open.delete_on_close2
    smb2.durable-open.file-position
    smb2.durable-open.lease
    smb2.durable-open.lock-lease
    smb2.durable-open.lock-noW-lease
    smb2.durable-open.lock-oplock
    smb2.durable-open.open-lease
    smb2.durable-open.open-oplock
    smb2.durable-open.open2-lease
    smb2.durable-open.open2-oplock
    smb2.durable-open.oplock
    smb2.durable-open.read-only
    smb2.durable-open.reopen1
    smb2.durable-open.reopen1a
    smb2.durable-open.reopen1a-lease
    smb2.durable-open.reopen2
    smb2.durable-open.reopen2-lease
    smb2.durable-open.reopen2-lease-v2
    smb2.durable-open.reopen2a
    smb2.durable-open.reopen3
    smb2.durable-open.reopen4
    smb2.durable-open.reopen5
    smb2.durable-open.reopen6
    smb2.durable-open.stat-open
    # smb2.durable-open-disconnect
    smb2.durable-open-disconnect.open-oplock-disconnect
    # smb2.durable-v2-delay
    smb2.durable-v2-delay.durable_v2_reconnect_delay
    smb2.durable-v2-delay.durable_v2_reconnect_delay_msec
    # smb2.durable-v2-open
    smb2.durable-v2-open.app-instance
    smb2.durable-v2-open.create-blob
    smb2.durable-v2-open.durable-v2-setinfo
    smb2.durable-v2-open.keep-disconnected-rh-with-rh-open
    smb2.durable-v2-open.keep-disconnected-rh-with-rwh-open
    smb2.durable-v2-open.keep-disconnected-rh-with-stat-open
    smb2.durable-v2-open.keep-disconnected-rwh-with-stat-open
    smb2.durable-v2-open.lock-lease
    smb2.durable-v2-open.lock-noW-lease
    smb2.durable-v2-open.lock-oplock
    smb2.durable-v2-open.nonstat-and-lease
    smb2.durable-v2-open.open-lease
    smb2.durable-v2-open.open-oplock
    smb2.durable-v2-open.persistent-open-lease
    smb2.durable-v2-open.persistent-open-oplock
    smb2.durable-v2-open.purge-disconnected-rh-with-rename
    smb2.durable-v2-open.purge-disconnected-rh-with-share-none-open
    smb2.durable-v2-open.purge-disconnected-rh-with-write
    smb2.durable-v2-open.purge-disconnected-rwh-with-rh-open
    smb2.durable-v2-open.purge-disconnected-rwh-with-rwh-open
    smb2.durable-v2-open.reconnect-twice
    smb2.durable-v2-open.reopen1
    smb2.durable-v2-open.reopen1a
    smb2.durable-v2-open.reopen1a-lease
    smb2.durable-v2-open.reopen2
    smb2.durable-v2-open.reopen2-lease
    smb2.durable-v2-open.reopen2-lease-v2
    smb2.durable-v2-open.reopen2b
    smb2.durable-v2-open.reopen2c
    smb2.durable-v2-open.stat-and-lease
    smb2.durable-v2-open.statRH-and-lease
    smb2.durable-v2-open.two-different-lease
    smb2.durable-v2-open.two-same-lease
    # smb2.durable-v2-regressions
    smb2.durable-v2-regressions.durable_v2_reconnect_bug15624
    # smb2.ea
    smb2.ea.acl_xattr
    # smb2.fileid
    smb2.fileid.fileid
    smb2.fileid.fileid-dir
    smb2.fileid.unique
    smb2.fileid.unique-dir
    # smb2.getinfo
    smb2.getinfo.complex
    smb2.getinfo.fsinfo
    smb2.getinfo.getinfo_access
    smb2.getinfo.granted
    smb2.getinfo.normalized
    smb2.getinfo.qfile_buffercheck
    smb2.getinfo.qfs_buffercheck
    smb2.getinfo.qsec_buffercheck
    # smb2.hold-oplock
    smb2.hold-oplock
    # smb2.hold-sharemode
    smb2.hold-sharemode
    # smb2.ioctl
    smb2.ioctl.bug14607
    smb2.ioctl.bug14769
    smb2.ioctl.bug14788.NETWORK_INTERFACE
    smb2.ioctl.bug14788.VALIDATE_NEGOTIATE
    smb2.ioctl.compress_create_with_attr
    smb2.ioctl.compress_dir_inherit
    smb2.ioctl.compress_file_flag
    smb2.ioctl.compress_inherit_disable
    smb2.ioctl.compress_invalid_buf
    smb2.ioctl.compress_invalid_format
    smb2.ioctl.compress_notsup_get
    smb2.ioctl.compress_notsup_set
    smb2.ioctl.compress_perms
    smb2.ioctl.compress_query_file_attr
    smb2.ioctl.compress_set_file_attr
    "smb2.ioctl.copy-chunk streams"
    smb2.ioctl.copy_chunk_across_shares
    smb2.ioctl.copy_chunk_across_shares2
    smb2.ioctl.copy_chunk_across_shares3
    smb2.ioctl.copy_chunk_append
    smb2.ioctl.copy_chunk_bad_access
    smb2.ioctl.copy_chunk_bad_key
    smb2.ioctl.copy_chunk_bug15644
    smb2.ioctl.copy_chunk_dest_lock
    smb2.ioctl.copy_chunk_limits
    smb2.ioctl.copy_chunk_max_output_sz
    smb2.ioctl.copy_chunk_multi
    smb2.ioctl.copy_chunk_overwrite
    smb2.ioctl.copy_chunk_simple
    smb2.ioctl.copy_chunk_sparse_dest
    smb2.ioctl.copy_chunk_src_exceed
    smb2.ioctl.copy_chunk_src_exceed_multi
    smb2.ioctl.copy_chunk_src_is_dest
    smb2.ioctl.copy_chunk_src_is_dest_overlap
    smb2.ioctl.copy_chunk_src_lock
    smb2.ioctl.copy_chunk_tiny
    smb2.ioctl.copy_chunk_write_access
    smb2.ioctl.copy_chunk_zero_length
    smb2.ioctl.dup_extents_bad_handle
    smb2.ioctl.dup_extents_compressed_dest
    smb2.ioctl.dup_extents_compressed_src
    smb2.ioctl.dup_extents_dest_lock
    smb2.ioctl.dup_extents_len_beyond_dest
    smb2.ioctl.dup_extents_len_beyond_src
    smb2.ioctl.dup_extents_len_zero
    smb2.ioctl.dup_extents_simple
    smb2.ioctl.dup_extents_sparse_both
    smb2.ioctl.dup_extents_sparse_dest
    smb2.ioctl.dup_extents_sparse_src
    smb2.ioctl.dup_extents_src_is_dest
    smb2.ioctl.dup_extents_src_is_dest_overlap
    smb2.ioctl.dup_extents_src_lock
    smb2.ioctl.network_interface_info
    smb2.ioctl.req_resume_key
    smb2.ioctl.req_two_resume_keys
    smb2.ioctl.shadow_copy
    smb2.ioctl.sparse_compressed
    smb2.ioctl.sparse_copy_chunk
    smb2.ioctl.sparse_dir_flag
    smb2.ioctl.sparse_file_attr
    smb2.ioctl.sparse_file_flag
    smb2.ioctl.sparse_hole_dealloc
    smb2.ioctl.sparse_lock
    smb2.ioctl.sparse_perms
    smb2.ioctl.sparse_punch
    smb2.ioctl.sparse_punch_invalid
    smb2.ioctl.sparse_qar
    smb2.ioctl.sparse_qar_malformed
    smb2.ioctl.sparse_qar_multi
    smb2.ioctl.sparse_qar_ob1
    smb2.ioctl.sparse_qar_overflow
    smb2.ioctl.sparse_qar_truncated
    smb2.ioctl.sparse_set_nobuf
    smb2.ioctl.sparse_set_oversize
    smb2.ioctl.trim_simple
    # smb2.ioctl-on-stream
    smb2.ioctl-on-stream
    # smb2.kernel-oplocks
    smb2.kernel-oplocks.kernel_oplocks1
    smb2.kernel-oplocks.kernel_oplocks2
    smb2.kernel-oplocks.kernel_oplocks3
    smb2.kernel-oplocks.kernel_oplocks4
    smb2.kernel-oplocks.kernel_oplocks5
    smb2.kernel-oplocks.kernel_oplocks6
    smb2.kernel-oplocks.kernel_oplocks7
    smb2.kernel-oplocks.kernel_oplocks8
    # smb2.lease
    smb2.lease.break
    smb2.lease.break_twice
    smb2.lease.breaking1
    smb2.lease.breaking2
    smb2.lease.breaking3
    smb2.lease.breaking4
    smb2.lease.breaking5
    smb2.lease.breaking6
    smb2.lease.complex1
    smb2.lease.duplicate_create
    smb2.lease.duplicate_open
    smb2.lease.dynamic_share
    smb2.lease.initial_delete_disconnect
    smb2.lease.initial_delete_logoff
    smb2.lease.initial_delete_tdis
    smb2.lease.lease-epoch
    smb2.lease.lock1
    smb2.lease.multibreak
    smb2.lease.nobreakself
    smb2.lease.oplock
    smb2.lease.rename_dir_openfile
    smb2.lease.rename_wait
    smb2.lease.request
    smb2.lease.statopen
    smb2.lease.statopen2
    smb2.lease.statopen3
    smb2.lease.statopen4
    smb2.lease.timeout
    smb2.lease.timeout-disconnect
    smb2.lease.unlink
    smb2.lease.upgrade
    smb2.lease.upgrade2
    smb2.lease.upgrade3
    smb2.lease.v1_bug15148
    smb2.lease.v2_breaking3
    smb2.lease.v2_bug15148
    smb2.lease.v2_complex1
    smb2.lease.v2_complex2
    smb2.lease.v2_epoch1
    smb2.lease.v2_epoch2
    smb2.lease.v2_epoch3
    smb2.lease.v2_flags_breaking
    smb2.lease.v2_flags_parentkey
    smb2.lease.v2_rename
    smb2.lease.v2_rename_target_overwrite
    # smb2.lock
    smb2.lock.async
    smb2.lock.auto-unlock
    smb2.lock.cancel
    smb2.lock.cancel-logoff
    smb2.lock.cancel-tdis
    smb2.lock.contend
    smb2.lock.context
    smb2.lock.ctdb-delrec-deadlock
    smb2.lock.errorcode
    smb2.lock.lock
    smb2.lock.multiple-unlock
    smb2.lock.open-brlock-deadlock
    smb2.lock.overlap
    smb2.lock.range
    smb2.lock.replay_broken_windows
    smb2.lock.replay_smb3_specification_durable
    smb2.lock.replay_smb3_specification_multi
    smb2.lock.rw-exclusive
    smb2.lock.rw-none
    smb2.lock.rw-shared
    smb2.lock.stacking
    smb2.lock.truncate
    smb2.lock.unlock
    smb2.lock.valid-request
    smb2.lock.zerobytelength
    smb2.lock.zerobyteread
    # smb2.maxfid
    smb2.maxfid
    # smb2.maximum_allowed
    smb2.maximum_allowed.maximum_allowed
    smb2.maximum_allowed.read_only
    # smb2.mkdir
    smb2.mkdir
    # smb2.multichannel
    smb2.multichannel.bugs.bug_15346
    smb2.multichannel.generic.interface_info
    smb2.multichannel.generic.num_channels
    smb2.multichannel.leases.test1
    smb2.multichannel.leases.test2
    smb2.multichannel.leases.test3
    smb2.multichannel.leases.test4
    smb2.multichannel.oplocks.test1
    smb2.multichannel.oplocks.test2
    smb2.multichannel.oplocks.test3_specification
    smb2.multichannel.oplocks.test3_windows
    # smb2.name-mangling
    smb2.name-mangling.mangle
    smb2.name-mangling.mangled-mask
    # smb2.notify
    smb2.notify.basedir
    smb2.notify.close
    smb2.notify.dir
    smb2.notify.double
    smb2.notify.file
    smb2.notify.handle-permissions
    smb2.notify.invalid-reauth
    smb2.notify.logoff
    smb2.notify.mask
    smb2.notify.mask-change
    smb2.notify.overflow
    smb2.notify.rec
    smb2.notify.rmdir1
    smb2.notify.rmdir2
    smb2.notify.rmdir3
    smb2.notify.rmdir4
    smb2.notify.session-reconnect
    smb2.notify.tcon
    smb2.notify.tcp
    smb2.notify.tdis
    smb2.notify.tdis1
    smb2.notify.tree
    smb2.notify.valid-req
    # smb2.notify-inotify
    smb2.notify-inotify.inotify-rename
    # smb2.openattr
    smb2.openattr
    # smb2.oplock
    smb2.oplock.batch1
    smb2.oplock.batch10
    smb2.oplock.batch11
    smb2.oplock.batch12
    smb2.oplock.batch13
    smb2.oplock.batch14
    smb2.oplock.batch15
    smb2.oplock.batch16
    smb2.oplock.batch19
    smb2.oplock.batch2
    smb2.oplock.batch20
    smb2.oplock.batch21
    smb2.oplock.batch22a
    smb2.oplock.batch22b
    smb2.oplock.batch23
    smb2.oplock.batch24
    smb2.oplock.batch25
    smb2.oplock.batch26
    smb2.oplock.batch3
    smb2.oplock.batch4
    smb2.oplock.batch5
    smb2.oplock.batch6
    smb2.oplock.batch7
    smb2.oplock.batch8
    smb2.oplock.batch9
    smb2.oplock.batch9a
    smb2.oplock.brl1
    smb2.oplock.brl2
    smb2.oplock.brl3
    smb2.oplock.doc
    smb2.oplock.exclusive1
    smb2.oplock.exclusive2
    smb2.oplock.exclusive3
    smb2.oplock.exclusive4
    smb2.oplock.exclusive5
    smb2.oplock.exclusive6
    smb2.oplock.exclusive9
    smb2.oplock.levelii500
    smb2.oplock.levelii501
    smb2.oplock.levelii502
    smb2.oplock.statopen1
    smb2.oplock.stream1
    # smb2.read
    smb2.read.access
    smb2.read.bug14607
    smb2.read.dir
    smb2.read.eof
    smb2.read.position
    # smb2.rename
    smb2.rename.close-full-information
    smb2.rename.msword
    smb2.rename.no_share_delete_but_delete_access
    smb2.rename.no_share_delete_no_delete_access
    smb2.rename.no_sharing
    smb2.rename.rename-open
    smb2.rename.rename_dir_bench
    smb2.rename.rename_dir_openfile
    smb2.rename.share_delete_and_delete_access
    smb2.rename.share_delete_no_delete_access
    smb2.rename.simple
    smb2.rename.simple_modtime
    smb2.rename.simple_nodelete
    # smb2.replay
    smb2.replay.channel-sequence
    smb2.replay.dhv2-pending1l-vs-lease-sane
    smb2.replay.dhv2-pending1l-vs-lease-windows
    smb2.replay.dhv2-pending1l-vs-oplock-sane
    smb2.replay.dhv2-pending1l-vs-oplock-windows
    smb2.replay.dhv2-pending1n-vs-lease-sane
    smb2.replay.dhv2-pending1n-vs-lease-windows
    smb2.replay.dhv2-pending1n-vs-oplock-sane
    smb2.replay.dhv2-pending1n-vs-oplock-windows
    smb2.replay.dhv2-pending1n-vs-violation-lease-ack-sane
    smb2.replay.dhv2-pending1n-vs-violation-lease-ack-windows
    smb2.replay.dhv2-pending1n-vs-violation-lease-close-sane
    smb2.replay.dhv2-pending1n-vs-violation-lease-close-windows
    smb2.replay.dhv2-pending1o-vs-lease-sane
    smb2.replay.dhv2-pending1o-vs-lease-windows
    smb2.replay.dhv2-pending1o-vs-oplock-sane
    smb2.replay.dhv2-pending1o-vs-oplock-windows
    smb2.replay.dhv2-pending2l-vs-lease-sane
    smb2.replay.dhv2-pending2l-vs-lease-windows
    smb2.replay.dhv2-pending2l-vs-oplock-sane
    smb2.replay.dhv2-pending2l-vs-oplock-windows
    smb2.replay.dhv2-pending2n-vs-lease-sane
    smb2.replay.dhv2-pending2n-vs-lease-windows
    smb2.replay.dhv2-pending2n-vs-oplock-sane
    smb2.replay.dhv2-pending2n-vs-oplock-windows
    smb2.replay.dhv2-pending2o-vs-lease-sane
    smb2.replay.dhv2-pending2o-vs-lease-windows
    smb2.replay.dhv2-pending2o-vs-oplock-sane
    smb2.replay.dhv2-pending2o-vs-oplock-windows
    smb2.replay.dhv2-pending3l-vs-lease-sane
    smb2.replay.dhv2-pending3l-vs-lease-windows
    smb2.replay.dhv2-pending3l-vs-oplock-sane
    smb2.replay.dhv2-pending3l-vs-oplock-windows
    smb2.replay.dhv2-pending3n-vs-lease-sane
    smb2.replay.dhv2-pending3n-vs-lease-windows
    smb2.replay.dhv2-pending3n-vs-oplock-sane
    smb2.replay.dhv2-pending3n-vs-oplock-windows
    smb2.replay.dhv2-pending3o-vs-lease-sane
    smb2.replay.dhv2-pending3o-vs-lease-windows
    smb2.replay.dhv2-pending3o-vs-oplock-sane
    smb2.replay.dhv2-pending3o-vs-oplock-windows
    smb2.replay.durable-reconnect-replay1
    smb2.replay.durable-reconnect-replay2
    smb2.replay.durable-reconnect-replay3
    smb2.replay.replay-commands
    smb2.replay.replay-dhv2-lease-oplock
    smb2.replay.replay-dhv2-lease1
    smb2.replay.replay-dhv2-lease2
    smb2.replay.replay-dhv2-lease3
    smb2.replay.replay-dhv2-oplock-lease
    smb2.replay.replay-dhv2-oplock1
    smb2.replay.replay-dhv2-oplock2
    smb2.replay.replay-dhv2-oplock3
    smb2.replay.replay-regular
    smb2.replay.replay-twice-durable
    smb2.replay.replay3
    smb2.replay.replay4
    smb2.replay.replay5
    smb2.replay.replay6
    smb2.replay.replay7
    # smb2.rw
    smb2.rw.append
    smb2.rw.invalid
    smb2.rw.rw1
    smb2.rw.rw2
    # smb2.samba3misc
    smb2.samba3misc.localposixlock1
    # smb2.scan
    smb2.scan.find
    smb2.scan.getinfo
    smb2.scan.scan
    smb2.scan.setinfo
    # smb2.sdread
    smb2.sdread
    # smb2.secleak
    smb2.secleak
    # smb2.session
    smb2.session.anon-encryption1
    smb2.session.anon-encryption2
    smb2.session.anon-encryption3
    smb2.session.anon-signing1
    smb2.session.anon-signing2
    smb2.session.bind1
    smb2.session.bind2
    smb2.session.bind_different_user
    smb2.session.bind_invalid_auth
    smb2.session.bind_negative_smb202
    smb2.session.bind_negative_smb210d
    smb2.session.bind_negative_smb210s
    smb2.session.bind_negative_smb2to3d
    smb2.session.bind_negative_smb2to3s
    smb2.session.bind_negative_smb3encGtoCd
    smb2.session.bind_negative_smb3encGtoCs
    smb2.session.bind_negative_smb3signC30toGd
    smb2.session.bind_negative_smb3signC30toGs
    smb2.session.bind_negative_smb3signCtoGd
    smb2.session.bind_negative_smb3signCtoGs
    smb2.session.bind_negative_smb3signCtoHd
    smb2.session.bind_negative_smb3signCtoHs
    smb2.session.bind_negative_smb3signGtoC30d
    smb2.session.bind_negative_smb3signGtoC30s
    smb2.session.bind_negative_smb3signGtoCd
    smb2.session.bind_negative_smb3signGtoCs
    smb2.session.bind_negative_smb3signGtoH2Xd
    smb2.session.bind_negative_smb3signGtoH2Xs
    smb2.session.bind_negative_smb3signGtoHd
    smb2.session.bind_negative_smb3signGtoHs
    smb2.session.bind_negative_smb3signH2XtoGd
    smb2.session.bind_negative_smb3signH2XtoGs
    smb2.session.bind_negative_smb3signHtoCd
    smb2.session.bind_negative_smb3signHtoCs
    smb2.session.bind_negative_smb3signHtoGd
    smb2.session.bind_negative_smb3signHtoGs
    smb2.session.bind_negative_smb3sneCtoGd
    smb2.session.bind_negative_smb3sneCtoGs
    smb2.session.bind_negative_smb3sneGtoCd
    smb2.session.bind_negative_smb3sneGtoCs
    smb2.session.bind_negative_smb3sneGtoHd
    smb2.session.bind_negative_smb3sneGtoHs
    smb2.session.bind_negative_smb3sneHtoGd
    smb2.session.bind_negative_smb3sneHtoGs
    smb2.session.bind_negative_smb3to2d
    smb2.session.bind_negative_smb3to2s
    smb2.session.bind_negative_smb3to3d
    smb2.session.bind_negative_smb3to3s
    smb2.session.encryption-aes-128-ccm
    smb2.session.encryption-aes-128-gcm
    smb2.session.encryption-aes-256-ccm
    smb2.session.encryption-aes-256-gcm
    smb2.session.expire1e
    smb2.session.expire1n
    smb2.session.expire1s
    smb2.session.expire2e
    smb2.session.expire2s
    smb2.session.expire_disconnect
    smb2.session.ntlmssp_bug14932
    smb2.session.reauth1
    smb2.session.reauth2
    smb2.session.reauth3
    smb2.session.reauth4
    smb2.session.reauth5
    smb2.session.reauth6
    smb2.session.reconnect1
    smb2.session.reconnect2
    smb2.session.signing-aes-128-cmac
    smb2.session.signing-aes-128-gmac
    smb2.session.signing-hmac-sha-256
    smb2.session.two_logoff
    # smb2.session-id
    smb2.session-id
    # smb2.session-require-signing
    smb2.session-require-signing.bug15397
    # smb2.set-sparse-ioctl
    smb2.set-sparse-ioctl
    # smb2.setinfo
    smb2.setinfo
    # smb2.sharemode
    smb2.sharemode.access-sharemode
    smb2.sharemode.bug14375
    smb2.sharemode.sharemode-access
    # smb2.stream-inherit-perms
    smb2.stream-inherit-perms
    # smb2.streams
    smb2.streams.attributes1
    smb2.streams.attributes2
    smb2.streams.basefile-rename-with-open-stream
    smb2.streams.create-disposition
    smb2.streams.delete
    smb2.streams.dir
    smb2.streams.io
    smb2.streams.names
    smb2.streams.names2
    smb2.streams.names3
    smb2.streams.rename
    smb2.streams.rename2
    smb2.streams.sharemodes
    smb2.streams.zero-byte
    # smb2.tcon
    smb2.tcon
    # smb2.timestamp_resolution
    smb2.timestamp_resolution.resolution1
    # smb2.timestamps
    smb2.timestamps.delayed-1write
    smb2.timestamps.delayed-2write
    smb2.timestamps.delayed-write-vs-flush
    smb2.timestamps.delayed-write-vs-setbasic
    smb2.timestamps.delayed-write-vs-seteof
    smb2.timestamps.freeze-thaw
    smb2.timestamps.modern_write_time_update-1
    smb2.timestamps.modern_write_time_update-2
    smb2.timestamps.test_close_not_attrib
    smb2.timestamps.time_t_-1
    smb2.timestamps.time_t_-2
    smb2.timestamps.time_t_0
    smb2.timestamps.time_t_1
    smb2.timestamps.time_t_10000000000
    smb2.timestamps.time_t_15032385535
    smb2.timestamps.time_t_1968
    smb2.timestamps.time_t_4294967295
    # smb2.twrp
    smb2.twrp.listdir
    smb2.twrp.openroot
    smb2.twrp.stream
    smb2.twrp.write
    # smb2.winattr
    smb2.winattr
    # smb2.winattr2
    smb2.winattr2
    # smb2.zero-data-ioctl
    smb2.zero-data-ioctl
)

# memfs mounted with the windows_acl option: the engine makes the parent
# decisions against the resolved ACL.  Only the ACL and create-gate families are
# enabled; there is deliberately no explore registration for this backend.
set(SMBTORTURE_ENABLED_memfs_wacl
    smb2.acls.ACCESSBASED
    smb2.acls.CREATOR
    smb2.acls.DENY1
    smb2.acls.DYNAMIC
    smb2.acls.GENERIC
    smb2.acls.INHERITANCE
    smb2.acls.INHERITFLAGS
    smb2.acls.MXAC-NOT-GRANTED
    smb2.acls.OVERWRITE_READ_ONLY_FILE
    smb2.acls.OWNER
    smb2.acls.OWNER-RIGHTS
    smb2.acls.OWNER-RIGHTS-DENY
    smb2.acls.OWNER-RIGHTS-DENY1
    smb2.acls.SDFLAGSVSCHOWN
    smb2.create.mkdir-visible
)

set(SMBTORTURE_ENABLED_memfs
    # smb2.acls
    smb2.acls.ACCESSBASED
    smb2.acls.CREATOR
    smb2.acls.DENY1
    smb2.acls.DYNAMIC
    smb2.acls.GENERIC
    smb2.acls.INHERITANCE
    smb2.acls.INHERITFLAGS
    smb2.acls.MXAC-NOT-GRANTED
    smb2.acls.OVERWRITE_READ_ONLY_FILE
    smb2.acls.OWNER
    smb2.acls.OWNER-RIGHTS
    smb2.acls.OWNER-RIGHTS-DENY
    smb2.acls.OWNER-RIGHTS-DENY1
    smb2.acls.SDFLAGSVSCHOWN
    # smb2.async_dosmode
    smb2.async_dosmode
    # smb2.bench
    smb2.bench.echo
    smb2.bench.path-contention-shared
    smb2.bench.read
    smb2.bench.session-setup
    # smb2.change_notify_disabled
    smb2.change_notify_disabled.notfiy_disabled
    # smb2.charset
    "smb2.charset.Testing composite character (a umlaut)"
    "smb2.charset.Testing naked diacritical (umlaut)"
    # smb2.check-sharemode
    smb2.check-sharemode
    # smb2.compound
    smb2.compound.create-write-close
    smb2.compound.interim1
    smb2.compound.interim2
    smb2.compound.interim3
    smb2.compound.invalid1
    smb2.compound.invalid2
    smb2.compound.invalid3
    smb2.compound.invalid4
    smb2.compound.related1
    smb2.compound.related2
    smb2.compound.related3
    smb2.compound.related4
    smb2.compound.related5
    smb2.compound.related6
    smb2.compound.related7
    smb2.compound.related8
    smb2.compound.related9
    smb2.compound.unrelated1
    # smb2.compound_async
    smb2.compound_async.create_lease_break_async
    smb2.compound_async.flush_close
    smb2.compound_async.flush_flush
    smb2.compound_async.getinfo_middle
    smb2.compound_async.rename_last
    smb2.compound_async.rename_middle
    # smb2.compound_find
    smb2.compound_find.compound_find_close
    smb2.compound_find.compound_find_related
    smb2.compound_find.compound_find_unrelated
    # smb2.connect
    smb2.connect
    # smb2.create
    smb2.create.acldir
    smb2.create.aclfile
    smb2.create.blob
    smb2.create.bench-path-contention-shared
    smb2.create.brlocked
    smb2.create.delete
    smb2.create.dir-alloc-size
    smb2.create.dosattr_tmp_dir
    smb2.create.impersonation
    smb2.create.leading-slash
    smb2.create.mkdir-dup
    smb2.create.mkdir-visible
    smb2.create.multi
    smb2.create.open
    smb2.create.path-length
    # smb2.create_no_streams
    smb2.create_no_streams.no_stream
    # smb2.credits
    smb2.credits.1conn_ipc_max_async_credits
    smb2.credits.1conn_notify_max_async_credits
    smb2.credits.2conn_ipc_max_async_credits
    smb2.credits.2conn_notify_max_async_credits
    smb2.credits.ipc_max_data_zero
    smb2.credits.multichannel_ipc_max_async_credits
    smb2.credits.multichannel_max_async_credits
    smb2.credits.session_setup_credits_granted
    smb2.credits.single_req_credits_granted
    smb2.credits.skipped_mid
    # smb2.delete-on-close-perms
    smb2.delete-on-close-perms.BUG14427
    smb2.delete-on-close-perms.CREATE
    "smb2.delete-on-close-perms.CREATE Existing"
    smb2.delete-on-close-perms.CREATE_IF
    smb2.delete-on-close-perms.FIND_and_set_DOC
    smb2.delete-on-close-perms.OVERWRITE_IF
    # smb2.deny
    smb2.deny.deny1
    smb2.deny.deny2
    # smb2.dir
    smb2.dir.1kfiles_rename
    smb2.dir.file-index
    smb2.dir.find
    smb2.dir.fixed
    smb2.dir.many
    smb2.dir.sorted
    # smb2.dirlease
    smb2.dirlease.hardlink
    smb2.dirlease.leases
    smb2.dirlease.oplocks
    smb2.dirlease.overwrite
    smb2.dirlease.rename
    smb2.dirlease.rename_dst_parent
    smb2.dirlease.setatime
    smb2.dirlease.setbtime
    smb2.dirlease.setctime
    smb2.dirlease.setdos
    smb2.dirlease.seteof
    smb2.dirlease.setmtime
    smb2.dirlease.unlink_same_initial_and_close
    smb2.dirlease.unlink_same_set_and_close
    smb2.dirlease.v2_request
    smb2.dirlease.v2_request_parent
    # smb2.durable-open-disconnect
    smb2.durable-open-disconnect.open-oplock-disconnect
    # smb2.durable-open
    smb2.durable-open.delete_on_close2
    smb2.durable-open.file-position
    smb2.durable-open.lease
    smb2.durable-open.lock-lease
    smb2.durable-open.lock-noW-lease
    smb2.durable-open.lock-oplock
    smb2.durable-open.open-lease
    smb2.durable-open.open-oplock
    smb2.durable-open.open2-lease
    smb2.durable-open.open2-oplock
    smb2.durable-open.oplock
    smb2.durable-open.read-only
    smb2.durable-open.reopen1
    smb2.durable-open.reopen1a
    smb2.durable-open.reopen1a-lease
    smb2.durable-open.reopen2
    smb2.durable-open.reopen2-lease
    smb2.durable-open.reopen2-lease-v2
    smb2.durable-open.reopen2a
    smb2.durable-open.reopen3
    smb2.durable-open.reopen4
    smb2.durable-open.reopen5
    smb2.durable-open.reopen6
    smb2.durable-open.stat-open
    # smb2.durable-v2-delay
    smb2.durable-v2-delay.durable_v2_reconnect_delay
    smb2.durable-v2-delay.durable_v2_reconnect_delay_msec
    # smb2.durable-v2-open
    smb2.durable-v2-open.app-instance
    smb2.durable-v2-open.create-blob
    smb2.durable-v2-open.durable-v2-setinfo
    smb2.durable-v2-open.keep-disconnected-rh-with-rh-open
    smb2.durable-v2-open.keep-disconnected-rh-with-rwh-open
    smb2.durable-v2-open.keep-disconnected-rh-with-stat-open
    smb2.durable-v2-open.keep-disconnected-rwh-with-stat-open
    smb2.durable-v2-open.lock-lease
    smb2.durable-v2-open.lock-noW-lease
    smb2.durable-v2-open.lock-oplock
    smb2.durable-v2-open.open-lease
    smb2.durable-v2-open.open-oplock
    smb2.durable-v2-open.persistent-open-lease
    smb2.durable-v2-open.persistent-open-oplock
    smb2.durable-v2-open.purge-disconnected-rh-with-share-none-open
    smb2.durable-v2-open.purge-disconnected-rwh-with-rh-open
    smb2.durable-v2-open.purge-disconnected-rwh-with-rwh-open
    smb2.durable-v2-open.reconnect-twice
    smb2.durable-v2-open.reopen1
    smb2.durable-v2-open.reopen1a
    smb2.durable-v2-open.reopen1a-lease
    smb2.durable-v2-open.reopen2
    smb2.durable-v2-open.reopen2-lease
    smb2.durable-v2-open.reopen2-lease-v2
    smb2.durable-v2-open.reopen2b
    smb2.durable-v2-open.reopen2c
    smb2.durable-v2-open.stat-and-lease
    smb2.durable-v2-open.statRH-and-lease
    smb2.durable-v2-open.two-different-lease
    smb2.durable-v2-open.two-same-lease
    # smb2.durable-v2-regressions
    smb2.durable-v2-regressions.durable_v2_reconnect_bug15624
    # smb2.fileid
    smb2.fileid.fileid
    smb2.fileid.unique
    smb2.fileid.unique-dir
    # smb2.getinfo
    smb2.getinfo.complex
    smb2.getinfo.fsinfo
    smb2.getinfo.getinfo_access
    smb2.getinfo.granted
    smb2.getinfo.qfile_buffercheck
    smb2.getinfo.qfs_buffercheck
    smb2.getinfo.qsec_buffercheck
    # smb2.ioctl-on-stream
    smb2.ioctl-on-stream
    # smb2.ioctl
    smb2.ioctl.bug14607
    smb2.ioctl.bug14788.VALIDATE_NEGOTIATE
    smb2.ioctl.compress_create_with_attr
    smb2.ioctl.compress_dir_inherit
    smb2.ioctl.compress_file_flag
    smb2.ioctl.compress_inherit_disable
    smb2.ioctl.compress_invalid_buf
    smb2.ioctl.compress_invalid_format
    smb2.ioctl.compress_perms
    smb2.ioctl.compress_query_file_attr
    smb2.ioctl.compress_set_file_attr
    smb2.ioctl.copy_chunk_across_shares2
    smb2.ioctl.copy_chunk_append
    smb2.ioctl.copy_chunk_bad_access
    smb2.ioctl.copy_chunk_bad_key
    smb2.ioctl.copy_chunk_bug15644
    smb2.ioctl.copy_chunk_dest_lock
    smb2.ioctl.copy_chunk_limits
    smb2.ioctl.copy_chunk_max_output_sz
    smb2.ioctl.copy_chunk_multi
    smb2.ioctl.copy_chunk_overwrite
    smb2.ioctl.copy_chunk_simple
    smb2.ioctl.copy_chunk_sparse_dest
    smb2.ioctl.copy_chunk_src_exceed
    smb2.ioctl.copy_chunk_src_exceed_multi
    smb2.ioctl.copy_chunk_src_is_dest
    smb2.ioctl.copy_chunk_src_lock
    smb2.ioctl.copy_chunk_tiny
    smb2.ioctl.copy_chunk_write_access
    smb2.ioctl.copy_chunk_zero_length
    smb2.ioctl.dup_extents_bad_handle
    smb2.ioctl.dup_extents_compressed_dest
    smb2.ioctl.dup_extents_compressed_src
    smb2.ioctl.dup_extents_dest_lock
    smb2.ioctl.dup_extents_len_beyond_dest
    smb2.ioctl.dup_extents_len_beyond_src
    smb2.ioctl.dup_extents_len_zero
    smb2.ioctl.dup_extents_simple
    smb2.ioctl.dup_extents_sparse_both
    smb2.ioctl.dup_extents_sparse_dest
    smb2.ioctl.dup_extents_sparse_src
    smb2.ioctl.dup_extents_src_is_dest
    smb2.ioctl.dup_extents_src_is_dest_overlap
    smb2.ioctl.dup_extents_src_lock
    smb2.ioctl.network_interface_info
    smb2.ioctl.req_resume_key
    smb2.ioctl.req_two_resume_keys
    smb2.ioctl.shadow_copy
    smb2.ioctl.sparse_compressed
    smb2.ioctl.sparse_copy_chunk
    smb2.ioctl.sparse_dir_flag
    smb2.ioctl.sparse_file_attr
    smb2.ioctl.sparse_file_flag
    smb2.ioctl.sparse_hole_dealloc
    smb2.ioctl.sparse_lock
    smb2.ioctl.sparse_perms
    smb2.ioctl.sparse_punch
    smb2.ioctl.sparse_punch_invalid
    smb2.ioctl.sparse_qar
    smb2.ioctl.sparse_qar_malformed
    smb2.ioctl.sparse_qar_multi
    smb2.ioctl.sparse_qar_ob1
    smb2.ioctl.sparse_qar_overflow
    smb2.ioctl.sparse_qar_truncated
    smb2.ioctl.sparse_set_nobuf
    smb2.ioctl.sparse_set_oversize
    smb2.ioctl.trim_simple
    # smb2.kernel-oplocks
    smb2.kernel-oplocks.kernel_oplocks1
    smb2.kernel-oplocks.kernel_oplocks2
    smb2.kernel-oplocks.kernel_oplocks3
    smb2.kernel-oplocks.kernel_oplocks4
    smb2.kernel-oplocks.kernel_oplocks6
    smb2.kernel-oplocks.kernel_oplocks8
    # smb2.lease
    smb2.lease.break
    smb2.lease.breaking1
    smb2.lease.breaking2
    smb2.lease.breaking3
    smb2.lease.breaking5
    smb2.lease.breaking6
    smb2.lease.complex1
    smb2.lease.duplicate_create
    smb2.lease.duplicate_open
    smb2.lease.initial_delete_disconnect
    smb2.lease.initial_delete_logoff
    smb2.lease.initial_delete_tdis
    smb2.lease.multibreak
    smb2.lease.nobreakself
    smb2.lease.oplock
    smb2.lease.rename_wait
    smb2.lease.statopen
    smb2.lease.statopen2
    smb2.lease.statopen3
    smb2.lease.statopen4
    smb2.lease.unlink
    smb2.lease.upgrade
    smb2.lease.upgrade2
    smb2.lease.upgrade3
    smb2.lease.v1_bug15148
    smb2.lease.v2_breaking3
    smb2.lease.v2_bug15148
    smb2.lease.v2_complex1
    smb2.lease.v2_complex2
    smb2.lease.v2_epoch1
    smb2.lease.v2_epoch2
    smb2.lease.v2_epoch3
    smb2.lease.v2_flags_breaking
    smb2.lease.v2_flags_parentkey
    # smb2.lock
    smb2.lock.async
    smb2.lock.auto-unlock
    smb2.lock.cancel
    smb2.lock.cancel-logoff
    smb2.lock.cancel-tdis
    smb2.lock.contend
    smb2.lock.context
    smb2.lock.ctdb-delrec-deadlock
    smb2.lock.errorcode
    smb2.lock.lock
    smb2.lock.multiple-unlock
    smb2.lock.open-brlock-deadlock
    smb2.lock.overlap
    smb2.lock.range
    smb2.lock.replay_broken_windows
    smb2.lock.replay_smb3_specification_durable
    smb2.lock.replay_smb3_specification_multi
    smb2.lock.rw-exclusive
    smb2.lock.rw-none
    smb2.lock.rw-shared
    smb2.lock.stacking
    smb2.lock.truncate
    smb2.lock.unlock
    smb2.lock.valid-request
    smb2.lock.zerobytelength
    smb2.lock.zerobyteread
    # smb2.maxfid
    smb2.maxfid
    # smb2.maximum_allowed
    smb2.maximum_allowed.maximum_allowed
    smb2.maximum_allowed.read_only
    # smb2.mkdir
    smb2.mkdir
    # smb2.multichannel
    smb2.multichannel.bugs.bug_15346
    smb2.multichannel.generic.interface_info
    smb2.multichannel.generic.num_channels
    smb2.multichannel.leases.test1
    smb2.multichannel.leases.test3
    smb2.multichannel.oplocks.test1
    smb2.multichannel.oplocks.test2
    # smb2.notify-inotify
    smb2.notify-inotify.inotify-rename
    # smb2.notify
    smb2.notify.basedir
    smb2.notify.close
    smb2.notify.dir
    smb2.notify.double
    smb2.notify.file
    smb2.notify.handle-permissions
    smb2.notify.invalid-reauth
    smb2.notify.logoff
    smb2.notify.mask
    smb2.notify.overflow
    smb2.notify.rmdir1
    smb2.notify.rmdir2
    smb2.notify.rmdir3
    smb2.notify.rmdir4
    smb2.notify.session-reconnect
    smb2.notify.tcon
    smb2.notify.tcp
    smb2.notify.tdis
    smb2.notify.tdis1
    smb2.notify.valid-req
    # smb2.openattr
    smb2.openattr
    # smb2.oplock
    smb2.oplock.batch1
    smb2.oplock.batch10
    smb2.oplock.batch11
    smb2.oplock.batch12
    smb2.oplock.batch13
    smb2.oplock.batch14
    smb2.oplock.batch15
    smb2.oplock.batch16
    smb2.oplock.batch19
    smb2.oplock.batch2
    smb2.oplock.batch20
    smb2.oplock.batch21
    smb2.oplock.batch23
    smb2.oplock.batch24
    smb2.oplock.batch25
    smb2.oplock.batch3
    smb2.oplock.batch4
    smb2.oplock.batch5
    smb2.oplock.batch6
    smb2.oplock.batch7
    smb2.oplock.batch8
    smb2.oplock.brl1
    smb2.oplock.brl2
    smb2.oplock.brl3
    smb2.oplock.exclusive1
    smb2.oplock.exclusive2
    smb2.oplock.exclusive3
    smb2.oplock.exclusive4
    smb2.oplock.exclusive5
    smb2.oplock.exclusive6
    smb2.oplock.exclusive9
    smb2.oplock.levelii500
    smb2.oplock.levelii501
    smb2.oplock.levelii502
    # smb2.read
    smb2.read.access
    smb2.read.bug14607
    smb2.read.dir
    smb2.read.eof
    smb2.read.position
    # smb2.rename
    smb2.rename.close-full-information
    smb2.rename.msword
    smb2.rename.no_share_delete_but_delete_access
    smb2.rename.no_share_delete_no_delete_access
    smb2.rename.no_sharing
    smb2.rename.rename-open
    smb2.rename.rename_dir_bench
    smb2.rename.share_delete_and_delete_access
    smb2.rename.share_delete_no_delete_access
    smb2.rename.simple
    smb2.rename.simple_modtime
    smb2.rename.simple_nodelete
    # smb2.replay
    smb2.replay.channel-sequence
    smb2.replay.dhv2-pending1l-vs-lease-sane
    smb2.replay.dhv2-pending1l-vs-lease-windows
    smb2.replay.dhv2-pending1l-vs-oplock-sane
    smb2.replay.dhv2-pending1l-vs-oplock-windows
    smb2.replay.dhv2-pending1n-vs-lease-sane
    smb2.replay.dhv2-pending1n-vs-lease-windows
    smb2.replay.dhv2-pending1n-vs-oplock-sane
    smb2.replay.dhv2-pending1n-vs-oplock-windows
    smb2.replay.dhv2-pending1n-vs-violation-lease-ack-sane
    smb2.replay.dhv2-pending1n-vs-violation-lease-ack-windows
    smb2.replay.dhv2-pending1n-vs-violation-lease-close-sane
    smb2.replay.dhv2-pending1n-vs-violation-lease-close-windows
    smb2.replay.dhv2-pending1o-vs-lease-sane
    smb2.replay.dhv2-pending1o-vs-lease-windows
    smb2.replay.dhv2-pending1o-vs-oplock-sane
    smb2.replay.dhv2-pending1o-vs-oplock-windows
    smb2.replay.dhv2-pending2l-vs-lease-sane
    smb2.replay.dhv2-pending2l-vs-lease-windows
    smb2.replay.dhv2-pending2l-vs-oplock-sane
    smb2.replay.dhv2-pending2l-vs-oplock-windows
    smb2.replay.dhv2-pending2n-vs-lease-sane
    smb2.replay.dhv2-pending2n-vs-lease-windows
    smb2.replay.dhv2-pending2n-vs-oplock-sane
    smb2.replay.dhv2-pending2n-vs-oplock-windows
    smb2.replay.dhv2-pending2o-vs-lease-sane
    smb2.replay.dhv2-pending2o-vs-lease-windows
    smb2.replay.dhv2-pending2o-vs-oplock-sane
    smb2.replay.dhv2-pending2o-vs-oplock-windows
    smb2.replay.dhv2-pending3l-vs-lease-sane
    smb2.replay.dhv2-pending3l-vs-lease-windows
    smb2.replay.dhv2-pending3l-vs-oplock-sane
    smb2.replay.dhv2-pending3l-vs-oplock-windows
    smb2.replay.dhv2-pending3n-vs-lease-sane
    smb2.replay.dhv2-pending3n-vs-lease-windows
    smb2.replay.dhv2-pending3n-vs-oplock-sane
    smb2.replay.dhv2-pending3n-vs-oplock-windows
    smb2.replay.dhv2-pending3o-vs-lease-sane
    smb2.replay.dhv2-pending3o-vs-lease-windows
    smb2.replay.dhv2-pending3o-vs-oplock-sane
    smb2.replay.dhv2-pending3o-vs-oplock-windows
    smb2.replay.durable-reconnect-replay1
    smb2.replay.durable-reconnect-replay2
    smb2.replay.durable-reconnect-replay3
    smb2.replay.replay-commands
    smb2.replay.replay-dhv2-lease-oplock
    smb2.replay.replay-dhv2-lease1
    smb2.replay.replay-dhv2-lease2
    smb2.replay.replay-dhv2-lease3
    smb2.replay.replay-dhv2-oplock-lease
    smb2.replay.replay-dhv2-oplock1
    smb2.replay.replay-dhv2-oplock2
    smb2.replay.replay-dhv2-oplock3
    smb2.replay.replay-regular
    smb2.replay.replay-twice-durable
    smb2.replay.replay3
    smb2.replay.replay4
    smb2.replay.replay5
    smb2.replay.replay6
    smb2.replay.replay7
    # smb2.rw
    smb2.rw.append
    smb2.rw.invalid
    smb2.rw.rw1
    smb2.rw.rw2
    # smb2.scan
    smb2.scan.find
    smb2.scan.getinfo
    smb2.scan.scan
    smb2.scan.setinfo
    # smb2.sdread
    smb2.sdread
    # smb2.secleak
    smb2.secleak
    # smb2.session-id
    smb2.session-id
    # smb2.session-require-signing
    smb2.session-require-signing.bug15397
    # smb2.session
    smb2.session.anon-encryption1
    smb2.session.anon-encryption2
    smb2.session.anon-encryption3
    smb2.session.anon-signing1
    smb2.session.anon-signing2
    smb2.session.bind1
    smb2.session.bind2
    smb2.session.bind_different_user
    smb2.session.bind_invalid_auth
    smb2.session.bind_negative_smb3encGtoCd
    smb2.session.bind_negative_smb3encGtoCs
    smb2.session.bind_negative_smb3signC30toGd
    smb2.session.bind_negative_smb3signC30toGs
    smb2.session.bind_negative_smb3signCtoGd
    smb2.session.bind_negative_smb3signCtoGs
    smb2.session.bind_negative_smb3signCtoHd
    smb2.session.bind_negative_smb3signCtoHs
    smb2.session.bind_negative_smb3signGtoC30d
    smb2.session.bind_negative_smb3signGtoC30s
    smb2.session.bind_negative_smb3signGtoCd
    smb2.session.bind_negative_smb3signGtoCs
    smb2.session.bind_negative_smb3signGtoH2Xd
    smb2.session.bind_negative_smb3signGtoH2Xs
    smb2.session.bind_negative_smb3signGtoHd
    smb2.session.bind_negative_smb3signGtoHs
    smb2.session.bind_negative_smb3signH2XtoGd
    smb2.session.bind_negative_smb3signH2XtoGs
    smb2.session.bind_negative_smb3signHtoCd
    smb2.session.bind_negative_smb3signHtoCs
    smb2.session.bind_negative_smb3signHtoGd
    smb2.session.bind_negative_smb3signHtoGs
    smb2.session.bind_negative_smb3sneCtoGd
    smb2.session.bind_negative_smb3sneCtoGs
    smb2.session.bind_negative_smb3sneGtoCd
    smb2.session.bind_negative_smb3sneGtoCs
    smb2.session.bind_negative_smb3sneGtoHd
    smb2.session.bind_negative_smb3sneGtoHs
    smb2.session.bind_negative_smb3sneHtoGd
    smb2.session.bind_negative_smb3sneHtoGs
    smb2.session.bind_negative_smb3to2d
    smb2.session.bind_negative_smb3to2s
    smb2.session.bind_negative_smb3to3d
    smb2.session.bind_negative_smb3to3s
    smb2.session.encryption-aes-128-ccm
    smb2.session.encryption-aes-128-gcm
    smb2.session.encryption-aes-256-ccm
    smb2.session.encryption-aes-256-gcm
    smb2.session.expire1e
    smb2.session.expire1n
    smb2.session.expire1s
    smb2.session.expire2e
    smb2.session.expire2s
    smb2.session.expire_disconnect
    smb2.session.ntlmssp_bug14932
    smb2.session.reauth1
    smb2.session.reauth2
    smb2.session.reauth3
    smb2.session.reauth6
    smb2.session.reconnect2
    smb2.session.signing-aes-128-cmac
    smb2.session.signing-aes-128-gmac
    smb2.session.signing-hmac-sha-256
    smb2.session.two_logoff
    # smb2.set-sparse-ioctl
    smb2.set-sparse-ioctl
    # smb2.sharemode
    smb2.sharemode.access-sharemode
    smb2.sharemode.bug14375
    smb2.sharemode.sharemode-access
    # smb2.stream-inherit-perms
    smb2.stream-inherit-perms
    # smb2.streams
    smb2.streams.attributes1
    smb2.streams.attributes2
    smb2.streams.basefile-rename-with-open-stream
    smb2.streams.create-disposition
    smb2.streams.delete
    smb2.streams.dir
    smb2.streams.io
    smb2.streams.names
    smb2.streams.names2
    smb2.streams.names3
    smb2.streams.rename
    smb2.streams.rename2
    smb2.streams.sharemodes
    smb2.streams.zero-byte
    # smb2.tcon
    smb2.tcon
    # smb2.timestamps
    smb2.timestamps.delayed-1write
    smb2.timestamps.delayed-2write
    smb2.timestamps.delayed-write-vs-flush
    smb2.timestamps.delayed-write-vs-setbasic
    smb2.timestamps.delayed-write-vs-seteof
    smb2.timestamps.freeze-thaw
    smb2.timestamps.modern_write_time_update-1
    smb2.timestamps.modern_write_time_update-2
    smb2.timestamps.test_close_not_attrib
    smb2.timestamps.time_t_-1
    smb2.timestamps.time_t_-2
    smb2.timestamps.time_t_0
    smb2.timestamps.time_t_1
    smb2.timestamps.time_t_10000000000
    smb2.timestamps.time_t_15032385535
    smb2.timestamps.time_t_1968
    smb2.timestamps.time_t_4294967295
    # smb2.twrp
    smb2.twrp.openroot
    smb2.twrp.stream
    smb2.twrp.write
    # smb2.winattr
    smb2.winattr
    # smb2.winattr2
    smb2.winattr2
    # smb2.zero-data-ioctl
    smb2.zero-data-ioctl
    # attribute-only ("stat") opens acquire their requested oplock when sole
    smb2.oplock.batch9
    # attribute-only ("stat") opens acquire their requested oplock when sole
    smb2.oplock.batch9a
    # oplocks/leases on named streams (harness enables ADS for these subtests)
    smb2.oplock.batch26
    # oplocks/leases on named streams (harness enables ADS for these subtests)
    smb2.lease.request
    # delete-on-close via SET_INFO marks the file delete-pending
    smb2.oplock.doc
    # a share-conflicting open handle-breaks a conflicting RqLs lease (RWH->RW)
    smb2.lease.break_twice
    # rename source recall is a single handle-recall (RH->R), not a cascade
    smb2.lease.v2_rename
    # byte-range lock breaks a caching lease to NONE in a single shot, and a
    # fresh lease behind a lock is capped to NONE (lock-vs-caching conflict)
    smb2.lease.lock1
    # byte-range lock breaks a caching lease to NONE in a single shot, and a
    # fresh lease behind a lock is capped to NONE (lock-vs-caching conflict)
    smb2.lease.lease-epoch
    # batch oplock break-ack timeout duration (harness sets oplocktimeout=30)
    smb2.oplock.batch22a
    # renaming a directory breaks the handle leases of files open inside it
    smb2.lease.rename_dir_openfile
)

set(SMBTORTURE_ENABLED_linux
    # smb2.bench
    smb2.bench.echo
    smb2.bench.path-contention-shared
    smb2.bench.read
    smb2.bench.session-setup
    # smb2.change_notify_disabled
    smb2.change_notify_disabled.notfiy_disabled
    # smb2.charset
    "smb2.charset.Testing composite character (a umlaut)"
    "smb2.charset.Testing naked diacritical (umlaut)"
    # smb2.check-sharemode
    smb2.check-sharemode
    # smb2.compound
    smb2.compound.create-write-close
    smb2.compound.interim1
    smb2.compound.interim2
    smb2.compound.interim3
    smb2.compound.invalid1
    smb2.compound.invalid2
    smb2.compound.invalid3
    smb2.compound.invalid4
    smb2.compound.related1
    smb2.compound.related2
    smb2.compound.related3
    smb2.compound.related5
    smb2.compound.related6
    smb2.compound.related8
    smb2.compound.related9
    smb2.compound.unrelated1
    # smb2.compound_async
    smb2.compound_async.create_lease_break_async
    smb2.compound_async.flush_close
    smb2.compound_async.flush_flush
    smb2.compound_async.getinfo_middle
    smb2.compound_async.rename_last
    smb2.compound_async.rename_middle
    smb2.compound_async.rename_non_compound_no_async
    # smb2.compound_find
    smb2.compound_find.compound_find_close
    smb2.compound_find.compound_find_related
    smb2.compound_find.compound_find_unrelated
    # smb2.connect
    smb2.connect
    # smb2.create
    smb2.create.bench-path-contention-shared
    smb2.create.brlocked
    smb2.create.delete
    smb2.create.dir-alloc-size
    smb2.create.dosattr_tmp_dir
    smb2.create.impersonation
    smb2.create.leading-slash
    smb2.create.mkdir-dup
    smb2.create.multi
    smb2.create.path-length
    # smb2.create_no_streams
    smb2.create_no_streams.no_stream
    # smb2.credits
    smb2.credits.1conn_ipc_max_async_credits
    smb2.credits.1conn_notify_max_async_credits
    smb2.credits.2conn_ipc_max_async_credits
    smb2.credits.2conn_notify_max_async_credits
    smb2.credits.ipc_max_data_zero
    smb2.credits.multichannel_ipc_max_async_credits
    smb2.credits.multichannel_max_async_credits
    smb2.credits.session_setup_credits_granted
    smb2.credits.single_req_credits_granted
    smb2.credits.skipped_mid
    # smb2.delete-on-close-perms
    smb2.delete-on-close-perms.CREATE
    "smb2.delete-on-close-perms.CREATE Existing"
    smb2.delete-on-close-perms.CREATE_IF
    smb2.delete-on-close-perms.FIND_and_set_DOC
    smb2.delete-on-close-perms.OVERWRITE_IF
    # smb2.deny
    smb2.deny.deny1
    smb2.deny.deny2
    # smb2.dir
    smb2.dir.1kfiles_rename
    smb2.dir.file-index
    smb2.dir.find
    smb2.dir.fixed
    smb2.dir.many
    smb2.dir.sorted
    # smb2.dirlease
    smb2.dirlease.hardlink
    smb2.dirlease.leases
    smb2.dirlease.oplocks
    smb2.dirlease.overwrite
    smb2.dirlease.rename
    smb2.dirlease.setatime
    smb2.dirlease.setbtime
    smb2.dirlease.setctime
    smb2.dirlease.setdos
    smb2.dirlease.seteof
    smb2.dirlease.setmtime
    smb2.dirlease.unlink_same_initial_and_close
    smb2.dirlease.unlink_same_set_and_close
    smb2.dirlease.v2_request
    smb2.dirlease.v2_request_parent
    # smb2.durable-open-disconnect
    smb2.durable-open-disconnect.open-oplock-disconnect
    # smb2.durable-open
    smb2.durable-open.delete_on_close2
    smb2.durable-open.file-position
    smb2.durable-open.lease
    smb2.durable-open.lock-lease
    smb2.durable-open.lock-noW-lease
    smb2.durable-open.lock-oplock
    smb2.durable-open.open-lease
    smb2.durable-open.open-oplock
    smb2.durable-open.open2-oplock
    smb2.durable-open.oplock
    smb2.durable-open.reopen1
    smb2.durable-open.reopen1a
    smb2.durable-open.reopen1a-lease
    smb2.durable-open.reopen2
    smb2.durable-open.reopen2-lease
    smb2.durable-open.reopen2-lease-v2
    smb2.durable-open.reopen2a
    smb2.durable-open.reopen3
    smb2.durable-open.reopen4
    smb2.durable-open.reopen5
    smb2.durable-open.reopen6
    smb2.durable-open.stat-open
    # smb2.durable-v2-delay
    smb2.durable-v2-delay.durable_v2_reconnect_delay
    smb2.durable-v2-delay.durable_v2_reconnect_delay_msec
    # smb2.durable-v2-open
    smb2.durable-v2-open.app-instance
    smb2.durable-v2-open.create-blob
    smb2.durable-v2-open.durable-v2-setinfo
    smb2.durable-v2-open.keep-disconnected-rh-with-rh-open
    smb2.durable-v2-open.keep-disconnected-rh-with-rwh-open
    smb2.durable-v2-open.keep-disconnected-rh-with-stat-open
    smb2.durable-v2-open.keep-disconnected-rwh-with-stat-open
    smb2.durable-v2-open.lock-lease
    smb2.durable-v2-open.lock-noW-lease
    smb2.durable-v2-open.lock-oplock
    smb2.durable-v2-open.open-lease
    smb2.durable-v2-open.open-oplock
    smb2.durable-v2-open.persistent-open-lease
    smb2.durable-v2-open.persistent-open-oplock
    smb2.durable-v2-open.purge-disconnected-rh-with-share-none-open
    smb2.durable-v2-open.purge-disconnected-rwh-with-rh-open
    smb2.durable-v2-open.purge-disconnected-rwh-with-rwh-open
    smb2.durable-v2-open.reconnect-twice
    smb2.durable-v2-open.reopen1
    smb2.durable-v2-open.reopen1a
    smb2.durable-v2-open.reopen1a-lease
    smb2.durable-v2-open.reopen2
    smb2.durable-v2-open.reopen2-lease
    smb2.durable-v2-open.reopen2-lease-v2
    smb2.durable-v2-open.reopen2b
    smb2.durable-v2-open.reopen2c
    smb2.durable-v2-open.stat-and-lease
    smb2.durable-v2-open.statRH-and-lease
    smb2.durable-v2-open.two-different-lease
    smb2.durable-v2-open.two-same-lease
    # smb2.durable-v2-regressions
    smb2.durable-v2-regressions.durable_v2_reconnect_bug15624
    # smb2.fileid
    smb2.fileid.unique
    smb2.fileid.unique-dir
    # smb2.getinfo
    smb2.getinfo.fsinfo
    smb2.getinfo.granted
    smb2.getinfo.qfile_buffercheck
    smb2.getinfo.qfs_buffercheck
    smb2.getinfo.qsec_buffercheck
    # smb2.ioctl
    smb2.ioctl.bug14607
    smb2.ioctl.bug14788.VALIDATE_NEGOTIATE
    smb2.ioctl.compress_create_with_attr
    smb2.ioctl.compress_dir_inherit
    smb2.ioctl.compress_file_flag
    smb2.ioctl.compress_inherit_disable
    smb2.ioctl.compress_invalid_buf
    smb2.ioctl.compress_invalid_format
    smb2.ioctl.compress_perms
    smb2.ioctl.compress_query_file_attr
    smb2.ioctl.compress_set_file_attr
    smb2.ioctl.copy_chunk_across_shares2
    smb2.ioctl.copy_chunk_append
    smb2.ioctl.copy_chunk_bad_access
    smb2.ioctl.copy_chunk_bad_key
    smb2.ioctl.copy_chunk_bug15644
    smb2.ioctl.copy_chunk_dest_lock
    smb2.ioctl.copy_chunk_limits
    smb2.ioctl.copy_chunk_max_output_sz
    smb2.ioctl.copy_chunk_multi
    smb2.ioctl.copy_chunk_overwrite
    smb2.ioctl.copy_chunk_simple
    smb2.ioctl.copy_chunk_sparse_dest
    smb2.ioctl.copy_chunk_src_exceed
    smb2.ioctl.copy_chunk_src_exceed_multi
    smb2.ioctl.copy_chunk_src_is_dest
    smb2.ioctl.copy_chunk_src_lock
    smb2.ioctl.copy_chunk_tiny
    smb2.ioctl.copy_chunk_write_access
    smb2.ioctl.copy_chunk_zero_length
    smb2.ioctl.dup_extents_bad_handle
    smb2.ioctl.dup_extents_compressed_dest
    smb2.ioctl.dup_extents_compressed_src
    smb2.ioctl.dup_extents_dest_lock
    smb2.ioctl.dup_extents_len_beyond_dest
    smb2.ioctl.dup_extents_len_beyond_src
    smb2.ioctl.dup_extents_len_zero
    smb2.ioctl.dup_extents_simple
    smb2.ioctl.dup_extents_sparse_both
    smb2.ioctl.dup_extents_sparse_dest
    smb2.ioctl.dup_extents_src_is_dest
    smb2.ioctl.dup_extents_src_is_dest_overlap
    smb2.ioctl.dup_extents_src_lock
    smb2.ioctl.network_interface_info
    smb2.ioctl.req_resume_key
    smb2.ioctl.req_two_resume_keys
    smb2.ioctl.shadow_copy
    smb2.ioctl.sparse_compressed
    smb2.ioctl.sparse_copy_chunk
    smb2.ioctl.sparse_dir_flag
    smb2.ioctl.sparse_file_attr
    smb2.ioctl.sparse_hole_dealloc
    smb2.ioctl.sparse_lock
    smb2.ioctl.sparse_perms
    smb2.ioctl.sparse_punch
    smb2.ioctl.sparse_punch_invalid
    smb2.ioctl.sparse_qar_malformed
    smb2.ioctl.sparse_qar_multi
    smb2.ioctl.sparse_qar_ob1
    smb2.ioctl.sparse_qar_overflow
    smb2.ioctl.sparse_qar_truncated
    smb2.ioctl.trim_simple
    # smb2.kernel-oplocks
    smb2.kernel-oplocks.kernel_oplocks1
    smb2.kernel-oplocks.kernel_oplocks3
    # smb2.lease
    smb2.lease.break
    smb2.lease.breaking1
    smb2.lease.breaking2
    smb2.lease.breaking3
    smb2.lease.breaking5
    smb2.lease.breaking6
    smb2.lease.complex1
    smb2.lease.duplicate_create
    smb2.lease.duplicate_open
    smb2.lease.initial_delete_disconnect
    smb2.lease.initial_delete_logoff
    smb2.lease.initial_delete_tdis
    smb2.lease.multibreak
    smb2.lease.nobreakself
    smb2.lease.oplock
    smb2.lease.rename_wait
    smb2.lease.statopen
    smb2.lease.statopen2
    smb2.lease.statopen3
    smb2.lease.statopen4
    smb2.lease.unlink
    smb2.lease.upgrade
    smb2.lease.upgrade2
    smb2.lease.upgrade3
    smb2.lease.v1_bug15148
    smb2.lease.v2_breaking3
    smb2.lease.v2_bug15148
    smb2.lease.v2_complex1
    smb2.lease.v2_complex2
    smb2.lease.v2_epoch1
    smb2.lease.v2_epoch2
    smb2.lease.v2_epoch3
    smb2.lease.v2_flags_breaking
    smb2.lease.v2_flags_parentkey
    # smb2.lock
    smb2.lock.async
    smb2.lock.auto-unlock
    smb2.lock.cancel
    smb2.lock.cancel-logoff
    smb2.lock.cancel-tdis
    smb2.lock.contend
    smb2.lock.context
    smb2.lock.ctdb-delrec-deadlock
    smb2.lock.errorcode
    smb2.lock.lock
    smb2.lock.multiple-unlock
    smb2.lock.open-brlock-deadlock
    smb2.lock.overlap
    smb2.lock.range
    smb2.lock.replay_broken_windows
    smb2.lock.replay_smb3_specification_durable
    smb2.lock.replay_smb3_specification_multi
    smb2.lock.rw-exclusive
    smb2.lock.rw-none
    smb2.lock.rw-shared
    smb2.lock.stacking
    smb2.lock.truncate
    smb2.lock.unlock
    smb2.lock.valid-request
    smb2.lock.zerobytelength
    smb2.lock.zerobyteread
    # smb2.maxfid
    smb2.maxfid
    # smb2.maximum_allowed
    smb2.maximum_allowed.read_only
    # smb2.mkdir
    smb2.mkdir
    # smb2.multichannel
    smb2.multichannel.bugs.bug_15346
    smb2.multichannel.generic.interface_info
    smb2.multichannel.generic.num_channels
    smb2.multichannel.leases.test1
    smb2.multichannel.leases.test3
    smb2.multichannel.oplocks.test1
    smb2.multichannel.oplocks.test2
    # smb2.notify-inotify
    smb2.notify-inotify.inotify-rename
    # smb2.notify
    smb2.notify.basedir
    smb2.notify.close
    smb2.notify.dir
    smb2.notify.double
    smb2.notify.file
    smb2.notify.handle-permissions
    smb2.notify.invalid-reauth
    smb2.notify.logoff
    smb2.notify.mask
    smb2.notify.overflow
    smb2.notify.rmdir1
    smb2.notify.rmdir2
    smb2.notify.rmdir3
    smb2.notify.rmdir4
    smb2.notify.session-reconnect
    smb2.notify.tcon
    smb2.notify.tcp
    smb2.notify.tdis
    smb2.notify.tdis1
    # smb2.oplock
    smb2.oplock.batch1
    smb2.oplock.batch10
    smb2.oplock.batch11
    smb2.oplock.batch12
    smb2.oplock.batch13
    smb2.oplock.batch14
    smb2.oplock.batch15
    smb2.oplock.batch16
    smb2.oplock.batch19
    smb2.oplock.batch2
    smb2.oplock.batch20
    smb2.oplock.batch21
    smb2.oplock.batch23
    smb2.oplock.batch24
    smb2.oplock.batch25
    smb2.oplock.batch3
    smb2.oplock.batch4
    smb2.oplock.batch5
    smb2.oplock.batch6
    smb2.oplock.batch7
    smb2.oplock.batch8
    smb2.oplock.brl1
    smb2.oplock.brl2
    smb2.oplock.brl3
    smb2.oplock.exclusive1
    smb2.oplock.exclusive2
    smb2.oplock.exclusive3
    smb2.oplock.exclusive4
    smb2.oplock.exclusive5
    smb2.oplock.exclusive6
    smb2.oplock.exclusive9
    smb2.oplock.levelii500
    smb2.oplock.levelii501
    smb2.oplock.levelii502
    # smb2.read
    smb2.read.access
    smb2.read.bug14607
    smb2.read.dir
    smb2.read.eof
    smb2.read.position
    # smb2.rename
    smb2.rename.close-full-information
    smb2.rename.msword
    smb2.rename.no_share_delete_but_delete_access
    smb2.rename.no_share_delete_no_delete_access
    smb2.rename.no_sharing
    smb2.rename.rename-open
    smb2.rename.rename_dir_bench
    smb2.rename.share_delete_and_delete_access
    smb2.rename.share_delete_no_delete_access
    smb2.rename.simple
    smb2.rename.simple_modtime
    smb2.rename.simple_nodelete
    # smb2.replay
    smb2.replay.channel-sequence
    smb2.replay.dhv2-pending1l-vs-lease-sane
    smb2.replay.dhv2-pending1l-vs-lease-windows
    smb2.replay.dhv2-pending1l-vs-oplock-sane
    smb2.replay.dhv2-pending1l-vs-oplock-windows
    smb2.replay.dhv2-pending1n-vs-lease-sane
    smb2.replay.dhv2-pending1n-vs-lease-windows
    smb2.replay.dhv2-pending1n-vs-oplock-sane
    smb2.replay.dhv2-pending1n-vs-oplock-windows
    smb2.replay.dhv2-pending1n-vs-violation-lease-ack-sane
    smb2.replay.dhv2-pending1n-vs-violation-lease-ack-windows
    smb2.replay.dhv2-pending1n-vs-violation-lease-close-sane
    smb2.replay.dhv2-pending1n-vs-violation-lease-close-windows
    smb2.replay.dhv2-pending1o-vs-lease-sane
    smb2.replay.dhv2-pending1o-vs-lease-windows
    smb2.replay.dhv2-pending1o-vs-oplock-sane
    smb2.replay.dhv2-pending1o-vs-oplock-windows
    smb2.replay.dhv2-pending2l-vs-lease-sane
    smb2.replay.dhv2-pending2l-vs-lease-windows
    smb2.replay.dhv2-pending2l-vs-oplock-sane
    smb2.replay.dhv2-pending2l-vs-oplock-windows
    smb2.replay.dhv2-pending2n-vs-lease-sane
    smb2.replay.dhv2-pending2n-vs-lease-windows
    smb2.replay.dhv2-pending2n-vs-oplock-sane
    smb2.replay.dhv2-pending2n-vs-oplock-windows
    smb2.replay.dhv2-pending2o-vs-lease-sane
    smb2.replay.dhv2-pending2o-vs-lease-windows
    smb2.replay.dhv2-pending2o-vs-oplock-sane
    smb2.replay.dhv2-pending2o-vs-oplock-windows
    smb2.replay.dhv2-pending3l-vs-lease-sane
    smb2.replay.dhv2-pending3l-vs-lease-windows
    smb2.replay.dhv2-pending3l-vs-oplock-sane
    smb2.replay.dhv2-pending3l-vs-oplock-windows
    smb2.replay.dhv2-pending3n-vs-lease-sane
    smb2.replay.dhv2-pending3n-vs-lease-windows
    smb2.replay.dhv2-pending3n-vs-oplock-sane
    smb2.replay.dhv2-pending3n-vs-oplock-windows
    smb2.replay.dhv2-pending3o-vs-lease-sane
    smb2.replay.dhv2-pending3o-vs-lease-windows
    smb2.replay.dhv2-pending3o-vs-oplock-sane
    smb2.replay.dhv2-pending3o-vs-oplock-windows
    smb2.replay.durable-reconnect-replay1
    smb2.replay.durable-reconnect-replay2
    smb2.replay.durable-reconnect-replay3
    smb2.replay.replay-commands
    smb2.replay.replay-dhv2-lease3
    smb2.replay.replay-dhv2-oplock-lease
    smb2.replay.replay-dhv2-oplock1
    smb2.replay.replay-dhv2-oplock2
    smb2.replay.replay-dhv2-oplock3
    smb2.replay.replay-regular
    smb2.replay.replay-twice-durable
    smb2.replay.replay3
    smb2.replay.replay4
    smb2.replay.replay5
    smb2.replay.replay6
    smb2.replay.replay7
    # smb2.rw
    smb2.rw.append
    smb2.rw.invalid
    smb2.rw.rw1
    smb2.rw.rw2
    # smb2.scan
    smb2.scan.find
    smb2.scan.scan
    # smb2.sdread
    smb2.sdread
    # smb2.secleak
    smb2.secleak
    # smb2.session-id
    smb2.session-id
    # smb2.session-require-signing
    smb2.session-require-signing.bug15397
    # smb2.session
    smb2.session.anon-encryption1
    smb2.session.anon-encryption2
    smb2.session.anon-encryption3
    smb2.session.anon-signing1
    smb2.session.anon-signing2
    smb2.session.bind1
    smb2.session.bind2
    smb2.session.bind_different_user
    smb2.session.bind_invalid_auth
    smb2.session.bind_negative_smb3encGtoCd
    smb2.session.bind_negative_smb3encGtoCs
    smb2.session.bind_negative_smb3signC30toGd
    smb2.session.bind_negative_smb3signC30toGs
    smb2.session.bind_negative_smb3signCtoGd
    smb2.session.bind_negative_smb3signCtoGs
    smb2.session.bind_negative_smb3signCtoHd
    smb2.session.bind_negative_smb3signCtoHs
    smb2.session.bind_negative_smb3signGtoC30d
    smb2.session.bind_negative_smb3signGtoC30s
    smb2.session.bind_negative_smb3signGtoCd
    smb2.session.bind_negative_smb3signGtoCs
    smb2.session.bind_negative_smb3signGtoH2Xd
    smb2.session.bind_negative_smb3signGtoH2Xs
    smb2.session.bind_negative_smb3signGtoHd
    smb2.session.bind_negative_smb3signGtoHs
    smb2.session.bind_negative_smb3signH2XtoGd
    smb2.session.bind_negative_smb3signH2XtoGs
    smb2.session.bind_negative_smb3signHtoCd
    smb2.session.bind_negative_smb3signHtoCs
    smb2.session.bind_negative_smb3signHtoGd
    smb2.session.bind_negative_smb3signHtoGs
    smb2.session.bind_negative_smb3sneCtoGd
    smb2.session.bind_negative_smb3sneCtoGs
    smb2.session.bind_negative_smb3sneGtoCd
    smb2.session.bind_negative_smb3sneGtoCs
    smb2.session.bind_negative_smb3sneGtoHd
    smb2.session.bind_negative_smb3sneGtoHs
    smb2.session.bind_negative_smb3sneHtoGd
    smb2.session.bind_negative_smb3sneHtoGs
    smb2.session.bind_negative_smb3to2d
    smb2.session.bind_negative_smb3to2s
    smb2.session.bind_negative_smb3to3d
    smb2.session.bind_negative_smb3to3s
    smb2.session.encryption-aes-128-ccm
    smb2.session.encryption-aes-128-gcm
    smb2.session.encryption-aes-256-ccm
    smb2.session.encryption-aes-256-gcm
    smb2.session.expire1e
    smb2.session.expire1n
    smb2.session.expire1s
    smb2.session.expire2e
    smb2.session.expire2s
    smb2.session.expire_disconnect
    smb2.session.ntlmssp_bug14932
    smb2.session.reauth1
    smb2.session.reauth2
    smb2.session.reauth3
    smb2.session.reauth4
    smb2.session.reauth6
    smb2.session.reconnect2
    smb2.session.signing-aes-128-cmac
    smb2.session.signing-aes-128-gmac
    smb2.session.signing-hmac-sha-256
    smb2.session.two_logoff
    # smb2.set-sparse-ioctl
    smb2.set-sparse-ioctl
    # smb2.sharemode
    smb2.sharemode.access-sharemode
    smb2.sharemode.bug14375
    smb2.sharemode.sharemode-access
    # smb2.tcon
    smb2.tcon
    # smb2.timestamps
    smb2.timestamps.test_close_not_attrib
    # smb2.twrp
    smb2.twrp.openroot
    smb2.twrp.stream
    smb2.twrp.write
    # smb2.winattr2
    smb2.winattr2
    # smb2.zero-data-ioctl
    smb2.zero-data-ioctl
)

set(SMBTORTURE_ENABLED_io_uring
    # smb2.bench
    smb2.bench.echo
    smb2.bench.path-contention-shared
    smb2.bench.read
    smb2.bench.session-setup
    # smb2.change_notify_disabled
    smb2.change_notify_disabled.notfiy_disabled
    # smb2.charset
    "smb2.charset.Testing composite character (a umlaut)"
    "smb2.charset.Testing naked diacritical (umlaut)"
    # smb2.check-sharemode
    smb2.check-sharemode
    # smb2.compound
    smb2.compound.create-write-close
    smb2.compound.interim1
    smb2.compound.interim2
    smb2.compound.interim3
    smb2.compound.invalid1
    smb2.compound.invalid2
    smb2.compound.invalid3
    smb2.compound.invalid4
    smb2.compound.related1
    smb2.compound.related2
    smb2.compound.related3
    smb2.compound.related5
    smb2.compound.related6
    smb2.compound.related8
    smb2.compound.related9
    smb2.compound.unrelated1
    # smb2.compound_async
    smb2.compound_async.create_lease_break_async
    smb2.compound_async.flush_close
    smb2.compound_async.flush_flush
    smb2.compound_async.getinfo_middle
    smb2.compound_async.rename_last
    smb2.compound_async.rename_middle
    smb2.compound_async.rename_non_compound_no_async
    # smb2.compound_find
    smb2.compound_find.compound_find_close
    smb2.compound_find.compound_find_related
    smb2.compound_find.compound_find_unrelated
    # smb2.connect
    smb2.connect
    # smb2.create
    smb2.create.bench-path-contention-shared
    smb2.create.brlocked
    smb2.create.delete
    smb2.create.dir-alloc-size
    smb2.create.dosattr_tmp_dir
    smb2.create.impersonation
    smb2.create.leading-slash
    smb2.create.mkdir-dup
    smb2.create.multi
    smb2.create.path-length
    # smb2.create_no_streams
    smb2.create_no_streams.no_stream
    # smb2.credits
    smb2.credits.1conn_ipc_max_async_credits
    smb2.credits.1conn_notify_max_async_credits
    smb2.credits.2conn_ipc_max_async_credits
    smb2.credits.2conn_notify_max_async_credits
    smb2.credits.ipc_max_data_zero
    smb2.credits.multichannel_ipc_max_async_credits
    smb2.credits.multichannel_max_async_credits
    smb2.credits.session_setup_credits_granted
    smb2.credits.single_req_credits_granted
    smb2.credits.skipped_mid
    # smb2.delete-on-close-perms
    smb2.delete-on-close-perms.CREATE
    "smb2.delete-on-close-perms.CREATE Existing"
    smb2.delete-on-close-perms.CREATE_IF
    smb2.delete-on-close-perms.FIND_and_set_DOC
    smb2.delete-on-close-perms.OVERWRITE_IF
    # smb2.deny
    smb2.deny.deny1
    smb2.deny.deny2
    # smb2.dir
    smb2.dir.1kfiles_rename
    smb2.dir.file-index
    smb2.dir.find
    smb2.dir.fixed
    smb2.dir.many
    smb2.dir.sorted
    # smb2.dirlease
    smb2.dirlease.hardlink
    smb2.dirlease.leases
    smb2.dirlease.oplocks
    smb2.dirlease.overwrite
    smb2.dirlease.rename
    smb2.dirlease.setatime
    smb2.dirlease.setbtime
    smb2.dirlease.setctime
    smb2.dirlease.setdos
    smb2.dirlease.seteof
    smb2.dirlease.setmtime
    smb2.dirlease.unlink_same_initial_and_close
    smb2.dirlease.unlink_same_set_and_close
    smb2.dirlease.v2_request
    smb2.dirlease.v2_request_parent
    # smb2.durable-open-disconnect
    smb2.durable-open-disconnect.open-oplock-disconnect
    # smb2.durable-open
    smb2.durable-open.delete_on_close2
    smb2.durable-open.file-position
    smb2.durable-open.lease
    smb2.durable-open.lock-lease
    smb2.durable-open.lock-noW-lease
    smb2.durable-open.lock-oplock
    smb2.durable-open.open-lease
    smb2.durable-open.open-oplock
    smb2.durable-open.open2-lease
    smb2.durable-open.open2-oplock
    smb2.durable-open.oplock
    smb2.durable-open.reopen1
    smb2.durable-open.reopen1a
    smb2.durable-open.reopen1a-lease
    smb2.durable-open.reopen2
    smb2.durable-open.reopen2-lease
    smb2.durable-open.reopen2-lease-v2
    smb2.durable-open.reopen2a
    smb2.durable-open.reopen3
    smb2.durable-open.reopen4
    smb2.durable-open.reopen5
    smb2.durable-open.reopen6
    smb2.durable-open.stat-open
    # smb2.durable-v2-delay
    smb2.durable-v2-delay.durable_v2_reconnect_delay
    smb2.durable-v2-delay.durable_v2_reconnect_delay_msec
    # smb2.durable-v2-open
    smb2.durable-v2-open.app-instance
    smb2.durable-v2-open.create-blob
    smb2.durable-v2-open.durable-v2-setinfo
    smb2.durable-v2-open.keep-disconnected-rh-with-rh-open
    smb2.durable-v2-open.keep-disconnected-rh-with-rwh-open
    smb2.durable-v2-open.keep-disconnected-rh-with-stat-open
    smb2.durable-v2-open.keep-disconnected-rwh-with-stat-open
    smb2.durable-v2-open.lock-lease
    smb2.durable-v2-open.lock-noW-lease
    smb2.durable-v2-open.lock-oplock
    smb2.durable-v2-open.open-lease
    smb2.durable-v2-open.open-oplock
    smb2.durable-v2-open.persistent-open-lease
    smb2.durable-v2-open.persistent-open-oplock
    smb2.durable-v2-open.purge-disconnected-rh-with-share-none-open
    smb2.durable-v2-open.purge-disconnected-rwh-with-rh-open
    smb2.durable-v2-open.purge-disconnected-rwh-with-rwh-open
    smb2.durable-v2-open.reconnect-twice
    smb2.durable-v2-open.reopen1
    smb2.durable-v2-open.reopen1a
    smb2.durable-v2-open.reopen1a-lease
    smb2.durable-v2-open.reopen2
    smb2.durable-v2-open.reopen2-lease
    smb2.durable-v2-open.reopen2-lease-v2
    smb2.durable-v2-open.reopen2b
    smb2.durable-v2-open.reopen2c
    smb2.durable-v2-open.stat-and-lease
    smb2.durable-v2-open.statRH-and-lease
    smb2.durable-v2-open.two-different-lease
    smb2.durable-v2-open.two-same-lease
    # smb2.durable-v2-regressions
    smb2.durable-v2-regressions.durable_v2_reconnect_bug15624
    # smb2.fileid
    smb2.fileid.unique
    smb2.fileid.unique-dir
    # smb2.getinfo
    smb2.getinfo.fsinfo
    smb2.getinfo.granted
    smb2.getinfo.qfile_buffercheck
    smb2.getinfo.qfs_buffercheck
    smb2.getinfo.qsec_buffercheck
    # smb2.ioctl
    smb2.ioctl.bug14607
    smb2.ioctl.bug14788.VALIDATE_NEGOTIATE
    smb2.ioctl.compress_create_with_attr
    smb2.ioctl.compress_dir_inherit
    smb2.ioctl.compress_file_flag
    smb2.ioctl.compress_inherit_disable
    smb2.ioctl.compress_invalid_buf
    smb2.ioctl.compress_invalid_format
    smb2.ioctl.compress_perms
    smb2.ioctl.compress_query_file_attr
    smb2.ioctl.compress_set_file_attr
    smb2.ioctl.copy_chunk_across_shares2
    smb2.ioctl.copy_chunk_append
    smb2.ioctl.copy_chunk_bad_access
    smb2.ioctl.copy_chunk_bad_key
    smb2.ioctl.copy_chunk_bug15644
    smb2.ioctl.copy_chunk_dest_lock
    smb2.ioctl.copy_chunk_limits
    smb2.ioctl.copy_chunk_max_output_sz
    smb2.ioctl.copy_chunk_multi
    smb2.ioctl.copy_chunk_overwrite
    smb2.ioctl.copy_chunk_simple
    smb2.ioctl.copy_chunk_sparse_dest
    smb2.ioctl.copy_chunk_src_exceed
    smb2.ioctl.copy_chunk_src_exceed_multi
    smb2.ioctl.copy_chunk_src_is_dest
    smb2.ioctl.copy_chunk_src_lock
    smb2.ioctl.copy_chunk_tiny
    smb2.ioctl.copy_chunk_write_access
    smb2.ioctl.copy_chunk_zero_length
    smb2.ioctl.dup_extents_bad_handle
    smb2.ioctl.dup_extents_compressed_dest
    smb2.ioctl.dup_extents_compressed_src
    smb2.ioctl.dup_extents_dest_lock
    smb2.ioctl.dup_extents_len_beyond_dest
    smb2.ioctl.dup_extents_len_beyond_src
    smb2.ioctl.dup_extents_len_zero
    smb2.ioctl.dup_extents_simple
    smb2.ioctl.dup_extents_sparse_both
    smb2.ioctl.dup_extents_sparse_dest
    smb2.ioctl.dup_extents_src_is_dest
    smb2.ioctl.dup_extents_src_is_dest_overlap
    smb2.ioctl.dup_extents_src_lock
    smb2.ioctl.network_interface_info
    smb2.ioctl.req_resume_key
    smb2.ioctl.req_two_resume_keys
    smb2.ioctl.shadow_copy
    smb2.ioctl.sparse_compressed
    smb2.ioctl.sparse_copy_chunk
    smb2.ioctl.sparse_dir_flag
    smb2.ioctl.sparse_file_attr
    smb2.ioctl.sparse_hole_dealloc
    smb2.ioctl.sparse_lock
    smb2.ioctl.sparse_perms
    smb2.ioctl.sparse_punch
    smb2.ioctl.sparse_punch_invalid
    smb2.ioctl.sparse_qar_malformed
    smb2.ioctl.sparse_qar_multi
    smb2.ioctl.sparse_qar_ob1
    smb2.ioctl.sparse_qar_overflow
    smb2.ioctl.sparse_qar_truncated
    smb2.ioctl.trim_simple
    # smb2.kernel-oplocks
    smb2.kernel-oplocks.kernel_oplocks1
    smb2.kernel-oplocks.kernel_oplocks3
    # smb2.lease
    smb2.lease.break
    smb2.lease.breaking1
    smb2.lease.breaking2
    smb2.lease.breaking3
    smb2.lease.breaking5
    smb2.lease.breaking6
    smb2.lease.complex1
    smb2.lease.duplicate_create
    smb2.lease.duplicate_open
    smb2.lease.initial_delete_disconnect
    smb2.lease.initial_delete_logoff
    smb2.lease.initial_delete_tdis
    smb2.lease.multibreak
    smb2.lease.nobreakself
    smb2.lease.oplock
    smb2.lease.rename_wait
    smb2.lease.statopen
    smb2.lease.statopen2
    smb2.lease.statopen3
    smb2.lease.statopen4
    smb2.lease.unlink
    smb2.lease.upgrade
    smb2.lease.upgrade2
    smb2.lease.upgrade3
    smb2.lease.v1_bug15148
    smb2.lease.v2_breaking3
    smb2.lease.v2_bug15148
    smb2.lease.v2_complex1
    smb2.lease.v2_complex2
    smb2.lease.v2_epoch1
    smb2.lease.v2_epoch2
    smb2.lease.v2_epoch3
    smb2.lease.v2_flags_breaking
    smb2.lease.v2_flags_parentkey
    # smb2.lock
    smb2.lock.async
    smb2.lock.auto-unlock
    smb2.lock.cancel
    smb2.lock.cancel-logoff
    smb2.lock.cancel-tdis
    smb2.lock.contend
    smb2.lock.context
    smb2.lock.ctdb-delrec-deadlock
    smb2.lock.errorcode
    smb2.lock.lock
    smb2.lock.multiple-unlock
    smb2.lock.open-brlock-deadlock
    smb2.lock.overlap
    smb2.lock.range
    smb2.lock.replay_broken_windows
    smb2.lock.replay_smb3_specification_durable
    smb2.lock.replay_smb3_specification_multi
    smb2.lock.rw-exclusive
    smb2.lock.rw-none
    smb2.lock.rw-shared
    smb2.lock.stacking
    smb2.lock.truncate
    smb2.lock.unlock
    smb2.lock.valid-request
    smb2.lock.zerobytelength
    smb2.lock.zerobyteread
    # smb2.maxfid
    smb2.maxfid
    # smb2.maximum_allowed
    smb2.maximum_allowed.read_only
    # smb2.mkdir
    smb2.mkdir
    # smb2.multichannel
    smb2.multichannel.bugs.bug_15346
    smb2.multichannel.generic.interface_info
    smb2.multichannel.generic.num_channels
    smb2.multichannel.leases.test1
    smb2.multichannel.leases.test3
    smb2.multichannel.oplocks.test1
    smb2.multichannel.oplocks.test2
    # smb2.notify-inotify
    smb2.notify-inotify.inotify-rename
    # smb2.notify
    smb2.notify.basedir
    smb2.notify.close
    smb2.notify.dir
    smb2.notify.double
    smb2.notify.file
    smb2.notify.handle-permissions
    smb2.notify.invalid-reauth
    smb2.notify.logoff
    smb2.notify.mask
    smb2.notify.overflow
    smb2.notify.rmdir1
    smb2.notify.rmdir2
    smb2.notify.rmdir3
    smb2.notify.rmdir4
    smb2.notify.session-reconnect
    smb2.notify.tcon
    smb2.notify.tcp
    smb2.notify.tdis
    smb2.notify.tdis1
    # smb2.oplock
    smb2.oplock.batch1
    smb2.oplock.batch10
    smb2.oplock.batch11
    smb2.oplock.batch12
    smb2.oplock.batch13
    smb2.oplock.batch14
    smb2.oplock.batch15
    smb2.oplock.batch16
    smb2.oplock.batch19
    smb2.oplock.batch2
    smb2.oplock.batch20
    smb2.oplock.batch21
    smb2.oplock.batch23
    smb2.oplock.batch24
    smb2.oplock.batch25
    smb2.oplock.batch3
    smb2.oplock.batch4
    smb2.oplock.batch5
    smb2.oplock.batch6
    smb2.oplock.batch7
    smb2.oplock.batch8
    smb2.oplock.brl1
    smb2.oplock.brl2
    smb2.oplock.brl3
    smb2.oplock.exclusive1
    smb2.oplock.exclusive2
    smb2.oplock.exclusive3
    smb2.oplock.exclusive4
    smb2.oplock.exclusive5
    smb2.oplock.exclusive6
    smb2.oplock.exclusive9
    smb2.oplock.levelii500
    smb2.oplock.levelii501
    smb2.oplock.levelii502
    # smb2.read
    smb2.read.access
    smb2.read.bug14607
    smb2.read.dir
    smb2.read.eof
    smb2.read.position
    # smb2.rename
    smb2.rename.close-full-information
    smb2.rename.msword
    smb2.rename.no_share_delete_but_delete_access
    smb2.rename.no_share_delete_no_delete_access
    smb2.rename.no_sharing
    smb2.rename.rename-open
    smb2.rename.rename_dir_bench
    smb2.rename.share_delete_and_delete_access
    smb2.rename.share_delete_no_delete_access
    smb2.rename.simple
    smb2.rename.simple_modtime
    smb2.rename.simple_nodelete
    # smb2.replay
    smb2.replay.channel-sequence
    smb2.replay.dhv2-pending1l-vs-lease-sane
    smb2.replay.dhv2-pending1l-vs-lease-windows
    smb2.replay.dhv2-pending1l-vs-oplock-sane
    smb2.replay.dhv2-pending1l-vs-oplock-windows
    smb2.replay.dhv2-pending1n-vs-lease-sane
    smb2.replay.dhv2-pending1n-vs-lease-windows
    smb2.replay.dhv2-pending1n-vs-oplock-sane
    smb2.replay.dhv2-pending1n-vs-oplock-windows
    smb2.replay.dhv2-pending1n-vs-violation-lease-ack-sane
    smb2.replay.dhv2-pending1n-vs-violation-lease-ack-windows
    smb2.replay.dhv2-pending1n-vs-violation-lease-close-sane
    smb2.replay.dhv2-pending1n-vs-violation-lease-close-windows
    smb2.replay.dhv2-pending1o-vs-lease-sane
    smb2.replay.dhv2-pending1o-vs-lease-windows
    smb2.replay.dhv2-pending1o-vs-oplock-sane
    smb2.replay.dhv2-pending1o-vs-oplock-windows
    smb2.replay.dhv2-pending2l-vs-lease-sane
    smb2.replay.dhv2-pending2l-vs-lease-windows
    smb2.replay.dhv2-pending2l-vs-oplock-sane
    smb2.replay.dhv2-pending2l-vs-oplock-windows
    smb2.replay.dhv2-pending2n-vs-lease-sane
    smb2.replay.dhv2-pending2n-vs-lease-windows
    smb2.replay.dhv2-pending2n-vs-oplock-sane
    smb2.replay.dhv2-pending2n-vs-oplock-windows
    smb2.replay.dhv2-pending2o-vs-lease-sane
    smb2.replay.dhv2-pending2o-vs-lease-windows
    smb2.replay.dhv2-pending2o-vs-oplock-sane
    smb2.replay.dhv2-pending2o-vs-oplock-windows
    smb2.replay.dhv2-pending3l-vs-lease-sane
    smb2.replay.dhv2-pending3l-vs-lease-windows
    smb2.replay.dhv2-pending3l-vs-oplock-sane
    smb2.replay.dhv2-pending3l-vs-oplock-windows
    smb2.replay.dhv2-pending3n-vs-lease-sane
    smb2.replay.dhv2-pending3n-vs-lease-windows
    smb2.replay.dhv2-pending3n-vs-oplock-sane
    smb2.replay.dhv2-pending3n-vs-oplock-windows
    smb2.replay.dhv2-pending3o-vs-lease-sane
    smb2.replay.dhv2-pending3o-vs-lease-windows
    smb2.replay.dhv2-pending3o-vs-oplock-sane
    smb2.replay.dhv2-pending3o-vs-oplock-windows
    smb2.replay.durable-reconnect-replay1
    smb2.replay.durable-reconnect-replay2
    smb2.replay.durable-reconnect-replay3
    smb2.replay.replay-commands
    smb2.replay.replay-dhv2-lease3
    smb2.replay.replay-dhv2-oplock-lease
    smb2.replay.replay-dhv2-oplock1
    smb2.replay.replay-dhv2-oplock2
    smb2.replay.replay-dhv2-oplock3
    smb2.replay.replay-regular
    smb2.replay.replay-twice-durable
    smb2.replay.replay3
    smb2.replay.replay4
    smb2.replay.replay5
    smb2.replay.replay6
    smb2.replay.replay7
    # smb2.rw
    smb2.rw.append
    smb2.rw.invalid
    smb2.rw.rw1
    smb2.rw.rw2
    # smb2.scan
    smb2.scan.find
    smb2.scan.scan
    # smb2.sdread
    smb2.sdread
    # smb2.secleak
    smb2.secleak
    # smb2.session-id
    smb2.session-id
    # smb2.session-require-signing
    smb2.session-require-signing.bug15397
    # smb2.session
    smb2.session.anon-encryption1
    smb2.session.anon-encryption2
    smb2.session.anon-encryption3
    smb2.session.anon-signing1
    smb2.session.anon-signing2
    smb2.session.bind1
    smb2.session.bind2
    smb2.session.bind_different_user
    smb2.session.bind_invalid_auth
    smb2.session.bind_negative_smb3encGtoCd
    smb2.session.bind_negative_smb3encGtoCs
    smb2.session.bind_negative_smb3signC30toGd
    smb2.session.bind_negative_smb3signC30toGs
    smb2.session.bind_negative_smb3signCtoGd
    smb2.session.bind_negative_smb3signCtoGs
    smb2.session.bind_negative_smb3signCtoHd
    smb2.session.bind_negative_smb3signCtoHs
    smb2.session.bind_negative_smb3signGtoC30d
    smb2.session.bind_negative_smb3signGtoC30s
    smb2.session.bind_negative_smb3signGtoCd
    smb2.session.bind_negative_smb3signGtoCs
    smb2.session.bind_negative_smb3signGtoH2Xd
    smb2.session.bind_negative_smb3signGtoH2Xs
    smb2.session.bind_negative_smb3signGtoHd
    smb2.session.bind_negative_smb3signGtoHs
    smb2.session.bind_negative_smb3signH2XtoGd
    smb2.session.bind_negative_smb3signH2XtoGs
    smb2.session.bind_negative_smb3signHtoCd
    smb2.session.bind_negative_smb3signHtoCs
    smb2.session.bind_negative_smb3signHtoGd
    smb2.session.bind_negative_smb3signHtoGs
    smb2.session.bind_negative_smb3sneCtoGd
    smb2.session.bind_negative_smb3sneCtoGs
    smb2.session.bind_negative_smb3sneGtoCd
    smb2.session.bind_negative_smb3sneGtoCs
    smb2.session.bind_negative_smb3sneGtoHd
    smb2.session.bind_negative_smb3sneGtoHs
    smb2.session.bind_negative_smb3sneHtoGd
    smb2.session.bind_negative_smb3sneHtoGs
    smb2.session.bind_negative_smb3to2d
    smb2.session.bind_negative_smb3to2s
    smb2.session.bind_negative_smb3to3d
    smb2.session.bind_negative_smb3to3s
    smb2.session.encryption-aes-128-ccm
    smb2.session.encryption-aes-128-gcm
    smb2.session.encryption-aes-256-ccm
    smb2.session.encryption-aes-256-gcm
    smb2.session.expire1e
    smb2.session.expire1n
    smb2.session.expire1s
    smb2.session.expire2e
    smb2.session.expire2s
    smb2.session.expire_disconnect
    smb2.session.ntlmssp_bug14932
    smb2.session.reauth1
    smb2.session.reauth2
    smb2.session.reauth3
    smb2.session.reauth4
    smb2.session.reauth6
    smb2.session.reconnect2
    smb2.session.signing-aes-128-cmac
    smb2.session.signing-aes-128-gmac
    smb2.session.signing-hmac-sha-256
    smb2.session.two_logoff
    # smb2.set-sparse-ioctl
    smb2.set-sparse-ioctl
    # smb2.sharemode
    smb2.sharemode.access-sharemode
    smb2.sharemode.bug14375
    smb2.sharemode.sharemode-access
    # smb2.tcon
    smb2.tcon
    # smb2.timestamps
    smb2.timestamps.test_close_not_attrib
    # smb2.twrp
    smb2.twrp.openroot
    smb2.twrp.stream
    smb2.twrp.write
    # smb2.winattr2
    smb2.winattr2
    # smb2.zero-data-ioctl
    smb2.zero-data-ioctl
)

set(SMBTORTURE_ENABLED_cairn
    # smb2.acls
    smb2.acls.ACCESSBASED
    smb2.acls.CREATOR
    smb2.acls.DENY1
    smb2.acls.DYNAMIC
    smb2.acls.GENERIC
    smb2.acls.INHERITANCE
    smb2.acls.INHERITFLAGS
    smb2.acls.MXAC-NOT-GRANTED
    smb2.acls.OVERWRITE_READ_ONLY_FILE
    smb2.acls.OWNER
    smb2.acls.OWNER-RIGHTS
    smb2.acls.OWNER-RIGHTS-DENY
    smb2.acls.OWNER-RIGHTS-DENY1
    smb2.acls.SDFLAGSVSCHOWN
    # smb2.async_dosmode
    smb2.async_dosmode
    # smb2.bench
    smb2.bench.echo
    smb2.bench.path-contention-shared
    smb2.bench.read
    smb2.bench.session-setup
    # smb2.change_notify_disabled
    smb2.change_notify_disabled.notfiy_disabled
    # smb2.charset
    "smb2.charset.Testing composite character (a umlaut)"
    "smb2.charset.Testing naked diacritical (umlaut)"
    # smb2.check-sharemode
    smb2.check-sharemode
    # smb2.compound
    smb2.compound.create-write-close
    smb2.compound.interim1
    smb2.compound.interim2
    smb2.compound.interim3
    smb2.compound.invalid1
    smb2.compound.invalid2
    smb2.compound.invalid3
    smb2.compound.invalid4
    smb2.compound.related1
    smb2.compound.related2
    smb2.compound.related3
    smb2.compound.related4
    smb2.compound.related5
    smb2.compound.related6
    smb2.compound.related7
    smb2.compound.related8
    smb2.compound.related9
    smb2.compound.unrelated1
    # smb2.compound_async
    smb2.compound_async.create_lease_break_async
    smb2.compound_async.flush_close
    smb2.compound_async.flush_flush
    smb2.compound_async.getinfo_middle
    smb2.compound_async.rename_last
    smb2.compound_async.rename_middle
    # smb2.compound_find
    smb2.compound_find.compound_find_close
    smb2.compound_find.compound_find_related
    smb2.compound_find.compound_find_unrelated
    # smb2.connect
    smb2.connect
    # smb2.create
    smb2.create.bench-path-contention-shared
    smb2.create.brlocked
    smb2.create.delete
    smb2.create.dir-alloc-size
    smb2.create.dosattr_tmp_dir
    smb2.create.impersonation
    smb2.create.leading-slash
    smb2.create.mkdir-dup
    smb2.create.mkdir-visible
    smb2.create.multi
    smb2.create.open
    smb2.create.path-length
    # smb2.create_no_streams
    smb2.create_no_streams.no_stream
    # smb2.credits
    smb2.credits.1conn_ipc_max_async_credits
    smb2.credits.2conn_ipc_max_async_credits
    smb2.credits.ipc_max_data_zero
    smb2.credits.multichannel_ipc_max_async_credits
    smb2.credits.session_setup_credits_granted
    smb2.credits.single_req_credits_granted
    smb2.credits.skipped_mid
    # smb2.delete-on-close-perms
    smb2.delete-on-close-perms.BUG14427
    smb2.delete-on-close-perms.CREATE
    "smb2.delete-on-close-perms.CREATE Existing"
    smb2.delete-on-close-perms.CREATE_IF
    smb2.delete-on-close-perms.FIND_and_set_DOC
    smb2.delete-on-close-perms.OVERWRITE_IF
    # smb2.deny
    smb2.deny.deny1
    smb2.deny.deny2
    # smb2.dir
    smb2.dir.1kfiles_rename
    smb2.dir.file-index
    smb2.dir.find
    smb2.dir.many
    smb2.dir.sorted
    # smb2.dirlease
    smb2.dirlease.hardlink
    smb2.dirlease.leases
    smb2.dirlease.oplocks
    smb2.dirlease.overwrite
    smb2.dirlease.rename
    smb2.dirlease.rename_dst_parent
    smb2.dirlease.setatime
    smb2.dirlease.setbtime
    smb2.dirlease.setctime
    smb2.dirlease.setdos
    smb2.dirlease.seteof
    smb2.dirlease.setmtime
    smb2.dirlease.unlink_same_initial_and_close
    smb2.dirlease.unlink_same_set_and_close
    smb2.dirlease.v2_request
    smb2.dirlease.v2_request_parent
    # smb2.durable-open-disconnect
    smb2.durable-open-disconnect.open-oplock-disconnect
    # smb2.durable-open
    smb2.durable-open.delete_on_close2
    smb2.durable-open.file-position
    smb2.durable-open.lease
    smb2.durable-open.lock-lease
    smb2.durable-open.lock-noW-lease
    smb2.durable-open.lock-oplock
    smb2.durable-open.open-lease
    smb2.durable-open.open-oplock
    smb2.durable-open.open2-lease
    smb2.durable-open.open2-oplock
    smb2.durable-open.oplock
    smb2.durable-open.read-only
    smb2.durable-open.reopen1
    smb2.durable-open.reopen1a
    smb2.durable-open.reopen1a-lease
    smb2.durable-open.reopen2
    smb2.durable-open.reopen2-lease
    smb2.durable-open.reopen2-lease-v2
    smb2.durable-open.reopen2a
    smb2.durable-open.reopen3
    smb2.durable-open.reopen4
    smb2.durable-open.reopen5
    smb2.durable-open.reopen6
    smb2.durable-open.stat-open
    # smb2.durable-v2-delay
    smb2.durable-v2-delay.durable_v2_reconnect_delay
    smb2.durable-v2-delay.durable_v2_reconnect_delay_msec
    # smb2.durable-v2-open
    smb2.durable-v2-open.app-instance
    smb2.durable-v2-open.create-blob
    smb2.durable-v2-open.durable-v2-setinfo
    smb2.durable-v2-open.keep-disconnected-rh-with-rh-open
    smb2.durable-v2-open.keep-disconnected-rh-with-rwh-open
    smb2.durable-v2-open.keep-disconnected-rh-with-stat-open
    smb2.durable-v2-open.keep-disconnected-rwh-with-stat-open
    smb2.durable-v2-open.lock-lease
    smb2.durable-v2-open.lock-noW-lease
    smb2.durable-v2-open.lock-oplock
    smb2.durable-v2-open.open-lease
    smb2.durable-v2-open.open-oplock
    smb2.durable-v2-open.persistent-open-lease
    smb2.durable-v2-open.persistent-open-oplock
    smb2.durable-v2-open.purge-disconnected-rh-with-share-none-open
    smb2.durable-v2-open.purge-disconnected-rwh-with-rh-open
    smb2.durable-v2-open.purge-disconnected-rwh-with-rwh-open
    smb2.durable-v2-open.reconnect-twice
    smb2.durable-v2-open.reopen1
    smb2.durable-v2-open.reopen1a
    smb2.durable-v2-open.reopen1a-lease
    smb2.durable-v2-open.reopen2
    smb2.durable-v2-open.reopen2-lease
    smb2.durable-v2-open.reopen2-lease-v2
    smb2.durable-v2-open.reopen2b
    smb2.durable-v2-open.reopen2c
    smb2.durable-v2-open.stat-and-lease
    smb2.durable-v2-open.statRH-and-lease
    smb2.durable-v2-open.two-different-lease
    smb2.durable-v2-open.two-same-lease
    # smb2.durable-v2-regressions
    smb2.durable-v2-regressions.durable_v2_reconnect_bug15624
    # smb2.fileid
    smb2.fileid.unique
    smb2.fileid.unique-dir
    # smb2.getinfo
    smb2.getinfo.complex
    smb2.getinfo.fsinfo
    smb2.getinfo.getinfo_access
    smb2.getinfo.granted
    smb2.getinfo.qfile_buffercheck
    smb2.getinfo.qfs_buffercheck
    smb2.getinfo.qsec_buffercheck
    # smb2.ioctl
    smb2.ioctl.bug14607
    smb2.ioctl.bug14788.VALIDATE_NEGOTIATE
    smb2.ioctl.compress_create_with_attr
    smb2.ioctl.compress_dir_inherit
    smb2.ioctl.compress_file_flag
    smb2.ioctl.compress_inherit_disable
    smb2.ioctl.compress_invalid_buf
    smb2.ioctl.compress_invalid_format
    smb2.ioctl.compress_perms
    smb2.ioctl.compress_query_file_attr
    smb2.ioctl.compress_set_file_attr
    smb2.ioctl.copy_chunk_across_shares2
    smb2.ioctl.copy_chunk_append
    smb2.ioctl.copy_chunk_bad_access
    smb2.ioctl.copy_chunk_bad_key
    smb2.ioctl.copy_chunk_bug15644
    smb2.ioctl.copy_chunk_dest_lock
    smb2.ioctl.copy_chunk_limits
    smb2.ioctl.copy_chunk_max_output_sz
    smb2.ioctl.copy_chunk_multi
    smb2.ioctl.copy_chunk_overwrite
    smb2.ioctl.copy_chunk_simple
    smb2.ioctl.copy_chunk_sparse_dest
    smb2.ioctl.copy_chunk_src_exceed
    smb2.ioctl.copy_chunk_src_exceed_multi
    smb2.ioctl.copy_chunk_src_is_dest
    smb2.ioctl.copy_chunk_src_is_dest_overlap
    smb2.ioctl.copy_chunk_src_lock
    smb2.ioctl.copy_chunk_tiny
    smb2.ioctl.copy_chunk_write_access
    smb2.ioctl.copy_chunk_zero_length
    smb2.ioctl.dup_extents_bad_handle
    smb2.ioctl.dup_extents_compressed_dest
    smb2.ioctl.dup_extents_compressed_src
    smb2.ioctl.dup_extents_dest_lock
    smb2.ioctl.dup_extents_len_beyond_dest
    smb2.ioctl.dup_extents_len_beyond_src
    smb2.ioctl.dup_extents_len_zero
    smb2.ioctl.dup_extents_simple
    smb2.ioctl.dup_extents_sparse_both
    smb2.ioctl.dup_extents_sparse_dest
    smb2.ioctl.dup_extents_sparse_src
    smb2.ioctl.dup_extents_src_is_dest
    smb2.ioctl.dup_extents_src_is_dest_overlap
    smb2.ioctl.dup_extents_src_lock
    smb2.ioctl.network_interface_info
    smb2.ioctl.req_resume_key
    smb2.ioctl.req_two_resume_keys
    smb2.ioctl.shadow_copy
    smb2.ioctl.sparse_compressed
    smb2.ioctl.sparse_copy_chunk
    smb2.ioctl.sparse_dir_flag
    smb2.ioctl.sparse_file_attr
    smb2.ioctl.sparse_file_flag
    smb2.ioctl.sparse_hole_dealloc
    smb2.ioctl.sparse_lock
    smb2.ioctl.sparse_perms
    smb2.ioctl.sparse_punch
    smb2.ioctl.sparse_punch_invalid
    smb2.ioctl.sparse_qar
    smb2.ioctl.sparse_qar_malformed
    smb2.ioctl.sparse_qar_multi
    smb2.ioctl.sparse_qar_ob1
    smb2.ioctl.sparse_qar_overflow
    smb2.ioctl.sparse_qar_truncated
    smb2.ioctl.sparse_set_nobuf
    smb2.ioctl.sparse_set_oversize
    smb2.ioctl.trim_simple
    # smb2.kernel-oplocks
    smb2.kernel-oplocks.kernel_oplocks1
    smb2.kernel-oplocks.kernel_oplocks3
    smb2.kernel-oplocks.kernel_oplocks8
    # smb2.lease
    smb2.lease.break
    smb2.lease.breaking1
    smb2.lease.breaking2
    smb2.lease.breaking3
    smb2.lease.breaking5
    smb2.lease.breaking6
    smb2.lease.complex1
    smb2.lease.duplicate_create
    smb2.lease.duplicate_open
    smb2.lease.initial_delete_disconnect
    smb2.lease.initial_delete_logoff
    smb2.lease.initial_delete_tdis
    smb2.lease.multibreak
    smb2.lease.nobreakself
    smb2.lease.oplock
    smb2.lease.rename_wait
    smb2.lease.statopen
    smb2.lease.statopen2
    smb2.lease.statopen3
    smb2.lease.statopen4
    smb2.lease.unlink
    smb2.lease.upgrade
    smb2.lease.upgrade2
    smb2.lease.upgrade3
    smb2.lease.v1_bug15148
    smb2.lease.v2_breaking3
    smb2.lease.v2_bug15148
    smb2.lease.v2_complex1
    smb2.lease.v2_complex2
    smb2.lease.v2_epoch1
    smb2.lease.v2_epoch2
    smb2.lease.v2_epoch3
    smb2.lease.v2_flags_breaking
    smb2.lease.v2_flags_parentkey
    # smb2.lock
    smb2.lock.async
    smb2.lock.auto-unlock
    smb2.lock.cancel
    smb2.lock.cancel-logoff
    smb2.lock.cancel-tdis
    smb2.lock.contend
    smb2.lock.context
    smb2.lock.ctdb-delrec-deadlock
    smb2.lock.errorcode
    smb2.lock.lock
    smb2.lock.multiple-unlock
    smb2.lock.open-brlock-deadlock
    smb2.lock.overlap
    smb2.lock.range
    smb2.lock.replay_broken_windows
    smb2.lock.replay_smb3_specification_durable
    smb2.lock.replay_smb3_specification_multi
    smb2.lock.rw-exclusive
    smb2.lock.rw-none
    smb2.lock.rw-shared
    smb2.lock.stacking
    smb2.lock.truncate
    smb2.lock.unlock
    smb2.lock.valid-request
    smb2.lock.zerobytelength
    smb2.lock.zerobyteread
    # smb2.maxfid
    smb2.maxfid
    # smb2.maximum_allowed
    smb2.maximum_allowed.maximum_allowed
    smb2.maximum_allowed.read_only
    # smb2.mkdir
    smb2.mkdir
    # smb2.multichannel
    smb2.multichannel.bugs.bug_15346
    smb2.multichannel.generic.interface_info
    smb2.multichannel.generic.num_channels
    smb2.multichannel.leases.test1
    smb2.multichannel.leases.test3
    smb2.multichannel.oplocks.test1
    smb2.multichannel.oplocks.test2
    # smb2.notify-inotify
    smb2.notify-inotify.inotify-rename
    # smb2.notify
    smb2.notify.basedir
    smb2.notify.close
    smb2.notify.dir
    smb2.notify.double
    smb2.notify.file
    smb2.notify.handle-permissions
    smb2.notify.invalid-reauth
    smb2.notify.logoff
    smb2.notify.mask
    smb2.notify.overflow
    smb2.notify.rmdir1
    smb2.notify.rmdir2
    smb2.notify.rmdir3
    smb2.notify.rmdir4
    smb2.notify.session-reconnect
    smb2.notify.tcon
    smb2.notify.tcp
    smb2.notify.tdis
    smb2.notify.tdis1
    smb2.notify.valid-req
    # smb2.openattr
    smb2.openattr
    # smb2.oplock
    smb2.oplock.batch1
    smb2.oplock.batch10
    smb2.oplock.batch11
    smb2.oplock.batch12
    smb2.oplock.batch13
    smb2.oplock.batch14
    smb2.oplock.batch15
    smb2.oplock.batch16
    smb2.oplock.batch19
    smb2.oplock.batch2
    smb2.oplock.batch20
    smb2.oplock.batch21
    smb2.oplock.batch23
    smb2.oplock.batch24
    smb2.oplock.batch25
    smb2.oplock.batch3
    smb2.oplock.batch4
    smb2.oplock.batch5
    smb2.oplock.batch6
    smb2.oplock.batch7
    smb2.oplock.batch8
    smb2.oplock.brl1
    smb2.oplock.brl2
    smb2.oplock.brl3
    smb2.oplock.exclusive1
    smb2.oplock.exclusive2
    smb2.oplock.exclusive3
    smb2.oplock.exclusive4
    smb2.oplock.exclusive5
    smb2.oplock.exclusive6
    smb2.oplock.exclusive9
    smb2.oplock.levelii500
    smb2.oplock.levelii501
    smb2.oplock.levelii502
    # smb2.read
    smb2.read.access
    smb2.read.bug14607
    smb2.read.dir
    smb2.read.eof
    smb2.read.position
    # smb2.rename
    smb2.rename.close-full-information
    smb2.rename.msword
    smb2.rename.no_share_delete_but_delete_access
    smb2.rename.no_share_delete_no_delete_access
    smb2.rename.no_sharing
    smb2.rename.rename-open
    smb2.rename.rename_dir_bench
    smb2.rename.share_delete_and_delete_access
    smb2.rename.share_delete_no_delete_access
    smb2.rename.simple
    smb2.rename.simple_modtime
    smb2.rename.simple_nodelete
    # smb2.replay
    smb2.replay.channel-sequence
    smb2.replay.dhv2-pending1l-vs-lease-sane
    smb2.replay.dhv2-pending1l-vs-lease-windows
    smb2.replay.dhv2-pending1l-vs-oplock-sane
    smb2.replay.dhv2-pending1l-vs-oplock-windows
    smb2.replay.dhv2-pending1n-vs-lease-sane
    smb2.replay.dhv2-pending1n-vs-lease-windows
    smb2.replay.dhv2-pending1n-vs-oplock-sane
    smb2.replay.dhv2-pending1n-vs-oplock-windows
    smb2.replay.dhv2-pending1n-vs-violation-lease-ack-sane
    smb2.replay.dhv2-pending1n-vs-violation-lease-ack-windows
    smb2.replay.dhv2-pending1n-vs-violation-lease-close-sane
    smb2.replay.dhv2-pending1n-vs-violation-lease-close-windows
    smb2.replay.dhv2-pending1o-vs-lease-sane
    smb2.replay.dhv2-pending1o-vs-lease-windows
    smb2.replay.dhv2-pending1o-vs-oplock-sane
    smb2.replay.dhv2-pending1o-vs-oplock-windows
    smb2.replay.dhv2-pending2l-vs-lease-sane
    smb2.replay.dhv2-pending2l-vs-lease-windows
    smb2.replay.dhv2-pending2l-vs-oplock-sane
    smb2.replay.dhv2-pending2l-vs-oplock-windows
    smb2.replay.dhv2-pending2n-vs-lease-sane
    smb2.replay.dhv2-pending2n-vs-lease-windows
    smb2.replay.dhv2-pending2n-vs-oplock-sane
    smb2.replay.dhv2-pending2n-vs-oplock-windows
    smb2.replay.dhv2-pending2o-vs-lease-sane
    smb2.replay.dhv2-pending2o-vs-lease-windows
    smb2.replay.dhv2-pending2o-vs-oplock-sane
    smb2.replay.dhv2-pending2o-vs-oplock-windows
    smb2.replay.dhv2-pending3l-vs-lease-sane
    smb2.replay.dhv2-pending3l-vs-lease-windows
    smb2.replay.dhv2-pending3l-vs-oplock-sane
    smb2.replay.dhv2-pending3l-vs-oplock-windows
    smb2.replay.dhv2-pending3n-vs-lease-sane
    smb2.replay.dhv2-pending3n-vs-lease-windows
    smb2.replay.dhv2-pending3n-vs-oplock-sane
    smb2.replay.dhv2-pending3n-vs-oplock-windows
    smb2.replay.dhv2-pending3o-vs-lease-sane
    smb2.replay.dhv2-pending3o-vs-lease-windows
    smb2.replay.dhv2-pending3o-vs-oplock-sane
    smb2.replay.dhv2-pending3o-vs-oplock-windows
    smb2.replay.durable-reconnect-replay1
    smb2.replay.durable-reconnect-replay2
    smb2.replay.durable-reconnect-replay3
    smb2.replay.replay-commands
    smb2.replay.replay-dhv2-lease-oplock
    smb2.replay.replay-dhv2-lease1
    smb2.replay.replay-dhv2-lease2
    smb2.replay.replay-dhv2-lease3
    smb2.replay.replay-dhv2-oplock-lease
    smb2.replay.replay-dhv2-oplock1
    smb2.replay.replay-dhv2-oplock2
    smb2.replay.replay-dhv2-oplock3
    smb2.replay.replay-regular
    smb2.replay.replay-twice-durable
    smb2.replay.replay3
    smb2.replay.replay4
    smb2.replay.replay5
    smb2.replay.replay6
    smb2.replay.replay7
    # smb2.rw
    smb2.rw.append
    smb2.rw.invalid
    smb2.rw.rw1
    smb2.rw.rw2
    # smb2.scan
    smb2.scan.find
    smb2.scan.getinfo
    smb2.scan.scan
    smb2.scan.setinfo
    # smb2.sdread
    smb2.sdread
    # smb2.secleak
    smb2.secleak
    # smb2.session-id
    smb2.session-id
    # smb2.session-require-signing
    smb2.session-require-signing.bug15397
    # smb2.session
    smb2.session.anon-encryption1
    smb2.session.anon-encryption2
    smb2.session.anon-encryption3
    smb2.session.anon-signing1
    smb2.session.anon-signing2
    smb2.session.bind1
    smb2.session.bind2
    smb2.session.bind_different_user
    smb2.session.bind_invalid_auth
    smb2.session.bind_negative_smb3encGtoCd
    smb2.session.bind_negative_smb3encGtoCs
    smb2.session.bind_negative_smb3signC30toGd
    smb2.session.bind_negative_smb3signC30toGs
    smb2.session.bind_negative_smb3signCtoGd
    smb2.session.bind_negative_smb3signCtoGs
    smb2.session.bind_negative_smb3signCtoHd
    smb2.session.bind_negative_smb3signCtoHs
    smb2.session.bind_negative_smb3signGtoC30d
    smb2.session.bind_negative_smb3signGtoC30s
    smb2.session.bind_negative_smb3signGtoCd
    smb2.session.bind_negative_smb3signGtoCs
    smb2.session.bind_negative_smb3signGtoH2Xd
    smb2.session.bind_negative_smb3signGtoH2Xs
    smb2.session.bind_negative_smb3signGtoHd
    smb2.session.bind_negative_smb3signGtoHs
    smb2.session.bind_negative_smb3signH2XtoGd
    smb2.session.bind_negative_smb3signH2XtoGs
    smb2.session.bind_negative_smb3signHtoCd
    smb2.session.bind_negative_smb3signHtoCs
    smb2.session.bind_negative_smb3signHtoGd
    smb2.session.bind_negative_smb3signHtoGs
    smb2.session.bind_negative_smb3sneCtoGd
    smb2.session.bind_negative_smb3sneCtoGs
    smb2.session.bind_negative_smb3sneGtoCd
    smb2.session.bind_negative_smb3sneGtoCs
    smb2.session.bind_negative_smb3sneGtoHd
    smb2.session.bind_negative_smb3sneGtoHs
    smb2.session.bind_negative_smb3sneHtoGd
    smb2.session.bind_negative_smb3sneHtoGs
    smb2.session.bind_negative_smb3to2d
    smb2.session.bind_negative_smb3to2s
    smb2.session.bind_negative_smb3to3d
    smb2.session.bind_negative_smb3to3s
    smb2.session.encryption-aes-128-ccm
    smb2.session.encryption-aes-128-gcm
    smb2.session.encryption-aes-256-ccm
    smb2.session.encryption-aes-256-gcm
    smb2.session.expire1e
    smb2.session.expire1n
    smb2.session.expire1s
    smb2.session.expire2e
    smb2.session.expire2s
    smb2.session.expire_disconnect
    smb2.session.ntlmssp_bug14932
    smb2.session.reauth1
    smb2.session.reauth2
    smb2.session.reauth3
    smb2.session.reauth6
    smb2.session.reconnect2
    smb2.session.signing-aes-128-cmac
    smb2.session.signing-aes-128-gmac
    smb2.session.signing-hmac-sha-256
    smb2.session.two_logoff
    # smb2.set-sparse-ioctl
    smb2.set-sparse-ioctl
    # smb2.sharemode
    smb2.sharemode.access-sharemode
    smb2.sharemode.bug14375
    smb2.sharemode.sharemode-access
    # smb2.tcon
    smb2.tcon
    # smb2.timestamps
    smb2.timestamps.delayed-1write
    smb2.timestamps.delayed-2write
    smb2.timestamps.delayed-write-vs-flush
    smb2.timestamps.delayed-write-vs-setbasic
    smb2.timestamps.delayed-write-vs-seteof
    smb2.timestamps.freeze-thaw
    smb2.timestamps.modern_write_time_update-1
    smb2.timestamps.modern_write_time_update-2
    smb2.timestamps.test_close_not_attrib
    smb2.timestamps.time_t_-1
    smb2.timestamps.time_t_-2
    smb2.timestamps.time_t_0
    smb2.timestamps.time_t_1
    smb2.timestamps.time_t_10000000000
    smb2.timestamps.time_t_15032385535
    smb2.timestamps.time_t_1968
    smb2.timestamps.time_t_4294967295
    # smb2.twrp
    smb2.twrp.openroot
    smb2.twrp.stream
    smb2.twrp.write
    # smb2.winattr
    smb2.winattr
    # smb2.winattr2
    smb2.winattr2
    # smb2.zero-data-ioctl
    smb2.zero-data-ioctl
    # named streams (cairn keeps each stream as an inode of its own)
    smb2.fileid.fileid
    smb2.ioctl-on-stream
    smb2.kernel-oplocks.kernel_oplocks2
    smb2.kernel-oplocks.kernel_oplocks4
    smb2.kernel-oplocks.kernel_oplocks6
    smb2.stream-inherit-perms
    smb2.streams.attributes1
    smb2.streams.attributes2
    smb2.streams.basefile-rename-with-open-stream
    smb2.streams.create-disposition
    smb2.streams.delete
    smb2.streams.dir
    smb2.streams.io
    smb2.streams.names
    smb2.streams.names2
    # smb2.streams.names3 opens the base file by a re-cased path; cairn
    # has no case-insensitive name lookup (memfs_dirent_find_ci) yet
    smb2.streams.rename
    smb2.streams.rename2
    smb2.streams.sharemodes
    smb2.streams.zero-byte
    smb2.oplock.batch26
    smb2.lease.request
)

set(SMBTORTURE_ENABLED_diskfs_io_uring
    # smb2.acls
    smb2.acls.ACCESSBASED
    smb2.acls.CREATOR
    smb2.acls.DENY1
    smb2.acls.DYNAMIC
    smb2.acls.GENERIC
    smb2.acls.INHERITANCE
    smb2.acls.INHERITFLAGS
    smb2.acls.MXAC-NOT-GRANTED
    smb2.acls.OVERWRITE_READ_ONLY_FILE
    smb2.acls.OWNER
    smb2.acls.OWNER-RIGHTS
    smb2.acls.OWNER-RIGHTS-DENY
    smb2.acls.OWNER-RIGHTS-DENY1
    smb2.acls.SDFLAGSVSCHOWN
    # smb2.async_dosmode
    smb2.async_dosmode
    # smb2.bench
    smb2.bench.echo
    smb2.bench.path-contention-shared
    smb2.bench.read
    smb2.bench.session-setup
    # smb2.change_notify_disabled
    smb2.change_notify_disabled.notfiy_disabled
    # smb2.charset
    "smb2.charset.Testing composite character (a umlaut)"
    "smb2.charset.Testing naked diacritical (umlaut)"
    # smb2.check-sharemode
    smb2.check-sharemode
    # smb2.compound
    smb2.compound.create-write-close
    smb2.compound.interim1
    smb2.compound.interim2
    smb2.compound.interim3
    smb2.compound.invalid1
    smb2.compound.invalid2
    smb2.compound.invalid3
    smb2.compound.invalid4
    smb2.compound.related1
    smb2.compound.related2
    smb2.compound.related3
    smb2.compound.related4
    smb2.compound.related5
    smb2.compound.related6
    smb2.compound.related7
    smb2.compound.related8
    smb2.compound.related9
    smb2.compound.unrelated1
    # smb2.compound_async
    smb2.compound_async.create_lease_break_async
    smb2.compound_async.flush_close
    smb2.compound_async.flush_flush
    smb2.compound_async.getinfo_middle
    smb2.compound_async.rename_last
    smb2.compound_async.rename_middle
    # smb2.compound_find
    smb2.compound_find.compound_find_close
    smb2.compound_find.compound_find_related
    smb2.compound_find.compound_find_unrelated
    # smb2.connect
    smb2.connect
    # smb2.create
    smb2.create.acldir
    smb2.create.aclfile
    smb2.create.bench-path-contention-shared
    smb2.create.brlocked
    smb2.create.delete
    smb2.create.dir-alloc-size
    smb2.create.dosattr_tmp_dir
    smb2.create.impersonation
    smb2.create.leading-slash
    smb2.create.mkdir-dup
    smb2.create.mkdir-visible
    smb2.create.multi
    smb2.create.open
    smb2.create.path-length
    # smb2.create_no_streams
    smb2.create_no_streams.no_stream
    # smb2.credits
    smb2.credits.1conn_ipc_max_async_credits
    smb2.credits.1conn_notify_max_async_credits
    smb2.credits.2conn_ipc_max_async_credits
    smb2.credits.2conn_notify_max_async_credits
    smb2.credits.ipc_max_data_zero
    smb2.credits.multichannel_ipc_max_async_credits
    smb2.credits.multichannel_max_async_credits
    smb2.credits.session_setup_credits_granted
    smb2.credits.single_req_credits_granted
    smb2.credits.skipped_mid
    # smb2.delete-on-close-perms
    smb2.delete-on-close-perms.BUG14427
    smb2.delete-on-close-perms.CREATE
    "smb2.delete-on-close-perms.CREATE Existing"
    smb2.delete-on-close-perms.CREATE_IF
    smb2.delete-on-close-perms.FIND_and_set_DOC
    smb2.delete-on-close-perms.OVERWRITE_IF
    # smb2.deny
    smb2.deny.deny1
    smb2.deny.deny2
    # smb2.dir
    smb2.dir.1kfiles_rename
    smb2.dir.file-index
    smb2.dir.find
    smb2.dir.fixed
    smb2.dir.many
    smb2.dir.sorted
    # smb2.dirlease
    smb2.dirlease.hardlink
    smb2.dirlease.leases
    smb2.dirlease.oplocks
    smb2.dirlease.overwrite
    smb2.dirlease.rename
    smb2.dirlease.rename_dst_parent
    smb2.dirlease.setatime
    smb2.dirlease.setbtime
    smb2.dirlease.setctime
    smb2.dirlease.setdos
    smb2.dirlease.seteof
    smb2.dirlease.setmtime
    smb2.dirlease.unlink_same_initial_and_close
    smb2.dirlease.unlink_same_set_and_close
    smb2.dirlease.v2_request
    smb2.dirlease.v2_request_parent
    # smb2.durable-open-disconnect
    smb2.durable-open-disconnect.open-oplock-disconnect
    # smb2.durable-open
    smb2.durable-open.delete_on_close2
    smb2.durable-open.file-position
    smb2.durable-open.lease
    smb2.durable-open.lock-lease
    smb2.durable-open.lock-noW-lease
    smb2.durable-open.lock-oplock
    smb2.durable-open.open-lease
    smb2.durable-open.open-oplock
    smb2.durable-open.open2-oplock
    smb2.durable-open.oplock
    smb2.durable-open.read-only
    smb2.durable-open.reopen1
    smb2.durable-open.reopen1a
    smb2.durable-open.reopen1a-lease
    smb2.durable-open.reopen2
    smb2.durable-open.reopen2-lease
    smb2.durable-open.reopen2-lease-v2
    smb2.durable-open.reopen2a
    smb2.durable-open.reopen3
    smb2.durable-open.reopen4
    smb2.durable-open.reopen5
    smb2.durable-open.reopen6
    smb2.durable-open.stat-open
    # smb2.durable-v2-delay
    smb2.durable-v2-delay.durable_v2_reconnect_delay
    smb2.durable-v2-delay.durable_v2_reconnect_delay_msec
    # smb2.durable-v2-open
    smb2.durable-v2-open.app-instance
    smb2.durable-v2-open.create-blob
    smb2.durable-v2-open.durable-v2-setinfo
    smb2.durable-v2-open.keep-disconnected-rh-with-rh-open
    smb2.durable-v2-open.keep-disconnected-rh-with-rwh-open
    smb2.durable-v2-open.keep-disconnected-rh-with-stat-open
    smb2.durable-v2-open.keep-disconnected-rwh-with-stat-open
    smb2.durable-v2-open.lock-lease
    smb2.durable-v2-open.lock-noW-lease
    smb2.durable-v2-open.lock-oplock
    smb2.durable-v2-open.open-lease
    smb2.durable-v2-open.open-oplock
    smb2.durable-v2-open.persistent-open-lease
    smb2.durable-v2-open.persistent-open-oplock
    smb2.durable-v2-open.purge-disconnected-rh-with-share-none-open
    smb2.durable-v2-open.purge-disconnected-rwh-with-rh-open
    smb2.durable-v2-open.purge-disconnected-rwh-with-rwh-open
    smb2.durable-v2-open.reconnect-twice
    smb2.durable-v2-open.reopen1
    smb2.durable-v2-open.reopen1a
    smb2.durable-v2-open.reopen1a-lease
    smb2.durable-v2-open.reopen2
    smb2.durable-v2-open.reopen2-lease
    smb2.durable-v2-open.reopen2-lease-v2
    smb2.durable-v2-open.reopen2b
    smb2.durable-v2-open.reopen2c
    smb2.durable-v2-open.stat-and-lease
    smb2.durable-v2-open.statRH-and-lease
    smb2.durable-v2-open.two-different-lease
    smb2.durable-v2-open.two-same-lease
    # smb2.durable-v2-regressions
    smb2.durable-v2-regressions.durable_v2_reconnect_bug15624
    # smb2.fileid
    smb2.fileid.unique
    smb2.fileid.unique-dir
    # smb2.getinfo
    smb2.getinfo.complex
    smb2.getinfo.fsinfo
    smb2.getinfo.getinfo_access
    smb2.getinfo.granted
    smb2.getinfo.qfile_buffercheck
    smb2.getinfo.qfs_buffercheck
    smb2.getinfo.qsec_buffercheck
    # smb2.ioctl
    smb2.ioctl.bug14607
    smb2.ioctl.bug14788.VALIDATE_NEGOTIATE
    smb2.ioctl.compress_create_with_attr
    smb2.ioctl.compress_dir_inherit
    smb2.ioctl.compress_file_flag
    smb2.ioctl.compress_inherit_disable
    smb2.ioctl.compress_invalid_buf
    smb2.ioctl.compress_invalid_format
    smb2.ioctl.compress_perms
    smb2.ioctl.compress_query_file_attr
    smb2.ioctl.compress_set_file_attr
    smb2.ioctl.copy_chunk_across_shares2
    smb2.ioctl.copy_chunk_append
    smb2.ioctl.copy_chunk_bad_access
    smb2.ioctl.copy_chunk_bad_key
    smb2.ioctl.copy_chunk_bug15644
    smb2.ioctl.copy_chunk_dest_lock
    smb2.ioctl.copy_chunk_limits
    smb2.ioctl.copy_chunk_max_output_sz
    smb2.ioctl.copy_chunk_multi
    smb2.ioctl.copy_chunk_overwrite
    smb2.ioctl.copy_chunk_simple
    smb2.ioctl.copy_chunk_sparse_dest
    smb2.ioctl.copy_chunk_src_exceed
    smb2.ioctl.copy_chunk_src_exceed_multi
    smb2.ioctl.copy_chunk_src_is_dest
    smb2.ioctl.copy_chunk_src_is_dest_overlap
    smb2.ioctl.copy_chunk_src_lock
    smb2.ioctl.copy_chunk_tiny
    smb2.ioctl.copy_chunk_write_access
    smb2.ioctl.copy_chunk_zero_length
    smb2.ioctl.dup_extents_bad_handle
    smb2.ioctl.dup_extents_compressed_dest
    smb2.ioctl.dup_extents_compressed_src
    smb2.ioctl.dup_extents_dest_lock
    smb2.ioctl.dup_extents_len_beyond_dest
    smb2.ioctl.dup_extents_len_beyond_src
    smb2.ioctl.dup_extents_len_zero
    smb2.ioctl.dup_extents_simple
    smb2.ioctl.dup_extents_sparse_both
    smb2.ioctl.dup_extents_sparse_dest
    smb2.ioctl.dup_extents_sparse_src
    smb2.ioctl.dup_extents_src_is_dest
    smb2.ioctl.dup_extents_src_is_dest_overlap
    smb2.ioctl.dup_extents_src_lock
    smb2.ioctl.network_interface_info
    smb2.ioctl.req_resume_key
    smb2.ioctl.req_two_resume_keys
    smb2.ioctl.shadow_copy
    smb2.ioctl.sparse_compressed
    smb2.ioctl.sparse_copy_chunk
    smb2.ioctl.sparse_dir_flag
    smb2.ioctl.sparse_file_attr
    smb2.ioctl.sparse_file_flag
    smb2.ioctl.sparse_hole_dealloc
    smb2.ioctl.sparse_lock
    smb2.ioctl.sparse_perms
    smb2.ioctl.sparse_punch
    smb2.ioctl.sparse_punch_invalid
    smb2.ioctl.sparse_qar
    smb2.ioctl.sparse_qar_malformed
    smb2.ioctl.sparse_qar_multi
    smb2.ioctl.sparse_qar_ob1
    smb2.ioctl.sparse_qar_overflow
    smb2.ioctl.sparse_qar_truncated
    smb2.ioctl.sparse_set_nobuf
    smb2.ioctl.sparse_set_oversize
    smb2.ioctl.trim_simple
    # smb2.kernel-oplocks
    smb2.kernel-oplocks.kernel_oplocks1
    smb2.kernel-oplocks.kernel_oplocks3
    smb2.kernel-oplocks.kernel_oplocks8
    # smb2.lease
    smb2.lease.break
    smb2.lease.breaking1
    smb2.lease.breaking2
    smb2.lease.breaking3
    smb2.lease.breaking5
    smb2.lease.breaking6
    smb2.lease.complex1
    smb2.lease.duplicate_create
    smb2.lease.duplicate_open
    smb2.lease.initial_delete_disconnect
    smb2.lease.initial_delete_logoff
    smb2.lease.initial_delete_tdis
    smb2.lease.multibreak
    smb2.lease.nobreakself
    smb2.lease.oplock
    smb2.lease.rename_wait
    smb2.lease.statopen
    smb2.lease.statopen2
    smb2.lease.statopen3
    smb2.lease.statopen4
    smb2.lease.unlink
    smb2.lease.upgrade
    smb2.lease.upgrade2
    smb2.lease.upgrade3
    smb2.lease.v1_bug15148
    smb2.lease.v2_breaking3
    smb2.lease.v2_bug15148
    smb2.lease.v2_complex1
    smb2.lease.v2_complex2
    smb2.lease.v2_epoch1
    smb2.lease.v2_epoch2
    smb2.lease.v2_epoch3
    smb2.lease.v2_flags_breaking
    smb2.lease.v2_flags_parentkey
    # smb2.lock
    smb2.lock.async
    smb2.lock.auto-unlock
    smb2.lock.cancel
    smb2.lock.cancel-logoff
    smb2.lock.cancel-tdis
    smb2.lock.contend
    smb2.lock.context
    smb2.lock.ctdb-delrec-deadlock
    smb2.lock.errorcode
    smb2.lock.lock
    smb2.lock.multiple-unlock
    smb2.lock.open-brlock-deadlock
    smb2.lock.overlap
    smb2.lock.range
    smb2.lock.replay_broken_windows
    smb2.lock.replay_smb3_specification_durable
    smb2.lock.replay_smb3_specification_multi
    smb2.lock.rw-exclusive
    smb2.lock.rw-none
    smb2.lock.rw-shared
    smb2.lock.stacking
    smb2.lock.truncate
    smb2.lock.unlock
    smb2.lock.valid-request
    smb2.lock.zerobytelength
    smb2.lock.zerobyteread
    # smb2.maxfid
    smb2.maxfid
    # smb2.maximum_allowed
    smb2.maximum_allowed.maximum_allowed
    smb2.maximum_allowed.read_only
    # smb2.mkdir
    smb2.mkdir
    # smb2.multichannel
    smb2.multichannel.bugs.bug_15346
    smb2.multichannel.generic.interface_info
    smb2.multichannel.generic.num_channels
    smb2.multichannel.leases.test1
    smb2.multichannel.leases.test3
    smb2.multichannel.oplocks.test1
    smb2.multichannel.oplocks.test2
    # smb2.notify-inotify
    smb2.notify-inotify.inotify-rename
    # smb2.notify
    smb2.notify.basedir
    smb2.notify.close
    smb2.notify.dir
    smb2.notify.double
    smb2.notify.file
    smb2.notify.handle-permissions
    smb2.notify.invalid-reauth
    smb2.notify.logoff
    smb2.notify.mask
    smb2.notify.overflow
    smb2.notify.rmdir1
    smb2.notify.rmdir2
    smb2.notify.rmdir3
    smb2.notify.rmdir4
    smb2.notify.session-reconnect
    smb2.notify.tcon
    smb2.notify.tcp
    smb2.notify.tdis
    smb2.notify.tdis1
    smb2.notify.valid-req
    # smb2.openattr
    smb2.openattr
    # smb2.oplock
    smb2.oplock.batch1
    smb2.oplock.batch10
    smb2.oplock.batch11
    smb2.oplock.batch12
    smb2.oplock.batch13
    smb2.oplock.batch14
    smb2.oplock.batch15
    smb2.oplock.batch16
    smb2.oplock.batch19
    smb2.oplock.batch2
    smb2.oplock.batch20
    smb2.oplock.batch21
    smb2.oplock.batch23
    smb2.oplock.batch24
    smb2.oplock.batch25
    smb2.oplock.batch3
    smb2.oplock.batch4
    smb2.oplock.batch5
    smb2.oplock.batch6
    smb2.oplock.batch7
    smb2.oplock.batch8
    smb2.oplock.brl1
    smb2.oplock.brl2
    smb2.oplock.brl3
    smb2.oplock.exclusive1
    smb2.oplock.exclusive2
    smb2.oplock.exclusive3
    smb2.oplock.exclusive4
    smb2.oplock.exclusive5
    smb2.oplock.exclusive6
    smb2.oplock.exclusive9
    smb2.oplock.levelii500
    smb2.oplock.levelii501
    smb2.oplock.levelii502
    # smb2.read
    smb2.read.access
    smb2.read.bug14607
    smb2.read.dir
    smb2.read.eof
    smb2.read.position
    # smb2.rename
    smb2.rename.close-full-information
    smb2.rename.msword
    smb2.rename.no_share_delete_but_delete_access
    smb2.rename.no_share_delete_no_delete_access
    smb2.rename.no_sharing
    smb2.rename.rename-open
    smb2.rename.rename_dir_bench
    smb2.rename.share_delete_and_delete_access
    smb2.rename.share_delete_no_delete_access
    smb2.rename.simple
    smb2.rename.simple_modtime
    smb2.rename.simple_nodelete
    # smb2.replay
    smb2.replay.channel-sequence
    smb2.replay.dhv2-pending1l-vs-lease-sane
    smb2.replay.dhv2-pending1l-vs-lease-windows
    smb2.replay.dhv2-pending1l-vs-oplock-sane
    smb2.replay.dhv2-pending1l-vs-oplock-windows
    smb2.replay.dhv2-pending1n-vs-lease-sane
    smb2.replay.dhv2-pending1n-vs-lease-windows
    smb2.replay.dhv2-pending1n-vs-oplock-sane
    smb2.replay.dhv2-pending1n-vs-oplock-windows
    smb2.replay.dhv2-pending1n-vs-violation-lease-ack-sane
    smb2.replay.dhv2-pending1n-vs-violation-lease-ack-windows
    smb2.replay.dhv2-pending1n-vs-violation-lease-close-sane
    smb2.replay.dhv2-pending1n-vs-violation-lease-close-windows
    smb2.replay.dhv2-pending1o-vs-lease-sane
    smb2.replay.dhv2-pending1o-vs-lease-windows
    smb2.replay.dhv2-pending1o-vs-oplock-sane
    smb2.replay.dhv2-pending1o-vs-oplock-windows
    smb2.replay.dhv2-pending2l-vs-lease-sane
    smb2.replay.dhv2-pending2l-vs-lease-windows
    smb2.replay.dhv2-pending2l-vs-oplock-sane
    smb2.replay.dhv2-pending2l-vs-oplock-windows
    smb2.replay.dhv2-pending2n-vs-lease-sane
    smb2.replay.dhv2-pending2n-vs-lease-windows
    smb2.replay.dhv2-pending2n-vs-oplock-sane
    smb2.replay.dhv2-pending2n-vs-oplock-windows
    smb2.replay.dhv2-pending2o-vs-lease-sane
    smb2.replay.dhv2-pending2o-vs-lease-windows
    smb2.replay.dhv2-pending2o-vs-oplock-sane
    smb2.replay.dhv2-pending2o-vs-oplock-windows
    smb2.replay.dhv2-pending3l-vs-lease-sane
    smb2.replay.dhv2-pending3l-vs-lease-windows
    smb2.replay.dhv2-pending3l-vs-oplock-sane
    smb2.replay.dhv2-pending3l-vs-oplock-windows
    smb2.replay.dhv2-pending3n-vs-lease-sane
    smb2.replay.dhv2-pending3n-vs-lease-windows
    smb2.replay.dhv2-pending3n-vs-oplock-sane
    smb2.replay.dhv2-pending3n-vs-oplock-windows
    smb2.replay.dhv2-pending3o-vs-lease-sane
    smb2.replay.dhv2-pending3o-vs-lease-windows
    smb2.replay.dhv2-pending3o-vs-oplock-sane
    smb2.replay.dhv2-pending3o-vs-oplock-windows
    smb2.replay.durable-reconnect-replay1
    smb2.replay.durable-reconnect-replay2
    smb2.replay.durable-reconnect-replay3
    smb2.replay.replay-commands
    smb2.replay.replay-dhv2-lease-oplock
    smb2.replay.replay-dhv2-lease1
    smb2.replay.replay-dhv2-lease2
    smb2.replay.replay-dhv2-lease3
    smb2.replay.replay-dhv2-oplock-lease
    smb2.replay.replay-dhv2-oplock1
    smb2.replay.replay-dhv2-oplock2
    smb2.replay.replay-dhv2-oplock3
    smb2.replay.replay-regular
    smb2.replay.replay-twice-durable
    smb2.replay.replay3
    smb2.replay.replay4
    smb2.replay.replay5
    smb2.replay.replay6
    smb2.replay.replay7
    # smb2.rw
    smb2.rw.append
    smb2.rw.invalid
    smb2.rw.rw1
    smb2.rw.rw2
    # smb2.scan
    smb2.scan.find
    smb2.scan.getinfo
    smb2.scan.scan
    smb2.scan.setinfo
    # smb2.sdread
    smb2.sdread
    # smb2.secleak
    smb2.secleak
    # smb2.session-id
    smb2.session-id
    # smb2.session-require-signing
    smb2.session-require-signing.bug15397
    # smb2.session
    smb2.session.anon-encryption1
    smb2.session.anon-encryption2
    smb2.session.anon-encryption3
    smb2.session.anon-signing1
    smb2.session.anon-signing2
    smb2.session.bind1
    smb2.session.bind2
    smb2.session.bind_different_user
    smb2.session.bind_invalid_auth
    smb2.session.bind_negative_smb3encGtoCd
    smb2.session.bind_negative_smb3encGtoCs
    smb2.session.bind_negative_smb3signC30toGd
    smb2.session.bind_negative_smb3signC30toGs
    smb2.session.bind_negative_smb3signCtoGd
    smb2.session.bind_negative_smb3signCtoGs
    smb2.session.bind_negative_smb3signCtoHd
    smb2.session.bind_negative_smb3signCtoHs
    smb2.session.bind_negative_smb3signGtoC30d
    smb2.session.bind_negative_smb3signGtoC30s
    smb2.session.bind_negative_smb3signGtoCd
    smb2.session.bind_negative_smb3signGtoCs
    smb2.session.bind_negative_smb3signGtoH2Xd
    smb2.session.bind_negative_smb3signGtoH2Xs
    smb2.session.bind_negative_smb3signGtoHd
    smb2.session.bind_negative_smb3signGtoHs
    smb2.session.bind_negative_smb3signH2XtoGd
    smb2.session.bind_negative_smb3signH2XtoGs
    smb2.session.bind_negative_smb3signHtoCd
    smb2.session.bind_negative_smb3signHtoCs
    smb2.session.bind_negative_smb3signHtoGd
    smb2.session.bind_negative_smb3signHtoGs
    smb2.session.bind_negative_smb3sneCtoGd
    smb2.session.bind_negative_smb3sneCtoGs
    smb2.session.bind_negative_smb3sneGtoCd
    smb2.session.bind_negative_smb3sneGtoCs
    smb2.session.bind_negative_smb3sneGtoHd
    smb2.session.bind_negative_smb3sneGtoHs
    smb2.session.bind_negative_smb3sneHtoGd
    smb2.session.bind_negative_smb3sneHtoGs
    smb2.session.bind_negative_smb3to2d
    smb2.session.bind_negative_smb3to2s
    smb2.session.bind_negative_smb3to3d
    smb2.session.bind_negative_smb3to3s
    smb2.session.encryption-aes-128-ccm
    smb2.session.encryption-aes-128-gcm
    smb2.session.encryption-aes-256-ccm
    smb2.session.encryption-aes-256-gcm
    smb2.session.expire1e
    smb2.session.expire1n
    smb2.session.expire1s
    smb2.session.expire2e
    smb2.session.expire2s
    smb2.session.expire_disconnect
    smb2.session.ntlmssp_bug14932
    smb2.session.reauth1
    smb2.session.reauth2
    smb2.session.reauth3
    smb2.session.reauth6
    smb2.session.reconnect2
    smb2.session.signing-aes-128-cmac
    smb2.session.signing-aes-128-gmac
    smb2.session.signing-hmac-sha-256
    smb2.session.two_logoff
    # smb2.set-sparse-ioctl
    smb2.set-sparse-ioctl
    # smb2.sharemode
    smb2.sharemode.access-sharemode
    smb2.sharemode.bug14375
    smb2.sharemode.sharemode-access
    # smb2.tcon
    smb2.tcon
    # smb2.timestamps
    smb2.timestamps.delayed-1write
    smb2.timestamps.delayed-2write
    smb2.timestamps.delayed-write-vs-flush
    smb2.timestamps.delayed-write-vs-setbasic
    smb2.timestamps.delayed-write-vs-seteof
    smb2.timestamps.freeze-thaw
    smb2.timestamps.modern_write_time_update-1
    smb2.timestamps.modern_write_time_update-2
    smb2.timestamps.test_close_not_attrib
    smb2.timestamps.time_t_-1
    smb2.timestamps.time_t_-2
    smb2.timestamps.time_t_0
    smb2.timestamps.time_t_1
    smb2.timestamps.time_t_10000000000
    smb2.timestamps.time_t_15032385535
    smb2.timestamps.time_t_1968
    smb2.timestamps.time_t_4294967295
    # smb2.twrp
    smb2.twrp.openroot
    smb2.twrp.stream
    smb2.twrp.write
    # smb2.winattr
    smb2.winattr
    # smb2.winattr2
    smb2.winattr2
    # smb2.zero-data-ioctl
    smb2.zero-data-ioctl
    # named streams (diskfs keeps each stream as an inode of its own)
    smb2.fileid.fileid
    smb2.ioctl-on-stream
    smb2.kernel-oplocks.kernel_oplocks2
    smb2.kernel-oplocks.kernel_oplocks4
    smb2.kernel-oplocks.kernel_oplocks6
    smb2.stream-inherit-perms
    smb2.streams.attributes1
    smb2.streams.attributes2
    smb2.streams.basefile-rename-with-open-stream
    smb2.streams.create-disposition
    smb2.streams.delete
    smb2.streams.dir
    smb2.streams.io
    smb2.streams.names
    smb2.streams.names2
    # smb2.streams.names3 opens the base file by a re-cased path; diskfs
    # has no case-insensitive name lookup (memfs_dirent_find_ci) yet
    smb2.streams.rename
    # smb2.streams.rename2 renames to and from the unnamed data stream, which
    # diskfs does not do
    smb2.streams.sharemodes
    smb2.streams.zero-byte
    smb2.oplock.batch26
    smb2.lease.request
)

set(SMBTORTURE_ENABLED_diskfs_aio
    # smb2.acls
    smb2.acls.ACCESSBASED
    smb2.acls.CREATOR
    smb2.acls.DENY1
    smb2.acls.DYNAMIC
    smb2.acls.GENERIC
    smb2.acls.INHERITANCE
    smb2.acls.INHERITFLAGS
    smb2.acls.MXAC-NOT-GRANTED
    smb2.acls.OVERWRITE_READ_ONLY_FILE
    smb2.acls.OWNER
    smb2.acls.OWNER-RIGHTS
    smb2.acls.OWNER-RIGHTS-DENY
    smb2.acls.OWNER-RIGHTS-DENY1
    smb2.acls.SDFLAGSVSCHOWN
    # smb2.async_dosmode
    smb2.async_dosmode
    # smb2.bench
    smb2.bench.echo
    smb2.bench.path-contention-shared
    smb2.bench.read
    smb2.bench.session-setup
    # smb2.change_notify_disabled
    smb2.change_notify_disabled.notfiy_disabled
    # smb2.charset
    "smb2.charset.Testing composite character (a umlaut)"
    "smb2.charset.Testing naked diacritical (umlaut)"
    # smb2.check-sharemode
    smb2.check-sharemode
    # smb2.compound
    smb2.compound.create-write-close
    smb2.compound.interim1
    smb2.compound.interim2
    smb2.compound.interim3
    smb2.compound.invalid1
    smb2.compound.invalid2
    smb2.compound.invalid3
    smb2.compound.invalid4
    smb2.compound.related1
    smb2.compound.related2
    smb2.compound.related3
    smb2.compound.related4
    smb2.compound.related5
    smb2.compound.related6
    smb2.compound.related7
    smb2.compound.related8
    smb2.compound.related9
    smb2.compound.unrelated1
    # smb2.compound_async
    smb2.compound_async.create_lease_break_async
    smb2.compound_async.flush_close
    smb2.compound_async.flush_flush
    smb2.compound_async.getinfo_middle
    smb2.compound_async.rename_last
    smb2.compound_async.rename_middle
    # smb2.compound_find
    smb2.compound_find.compound_find_close
    smb2.compound_find.compound_find_related
    smb2.compound_find.compound_find_unrelated
    # smb2.connect
    smb2.connect
    # smb2.create
    smb2.create.acldir
    smb2.create.aclfile
    smb2.create.bench-path-contention-shared
    smb2.create.brlocked
    smb2.create.delete
    smb2.create.dir-alloc-size
    smb2.create.dosattr_tmp_dir
    smb2.create.impersonation
    smb2.create.leading-slash
    smb2.create.mkdir-dup
    smb2.create.mkdir-visible
    smb2.create.multi
    smb2.create.open
    smb2.create.path-length
    # smb2.create_no_streams
    smb2.create_no_streams.no_stream
    # smb2.credits
    smb2.credits.1conn_ipc_max_async_credits
    smb2.credits.2conn_ipc_max_async_credits
    smb2.credits.ipc_max_data_zero
    smb2.credits.multichannel_ipc_max_async_credits
    smb2.credits.session_setup_credits_granted
    smb2.credits.single_req_credits_granted
    smb2.credits.skipped_mid
    # smb2.delete-on-close-perms
    smb2.delete-on-close-perms.BUG14427
    smb2.delete-on-close-perms.CREATE
    "smb2.delete-on-close-perms.CREATE Existing"
    smb2.delete-on-close-perms.CREATE_IF
    smb2.delete-on-close-perms.FIND_and_set_DOC
    smb2.delete-on-close-perms.OVERWRITE_IF
    # smb2.deny
    smb2.deny.deny1
    smb2.deny.deny2
    # smb2.dir
    smb2.dir.1kfiles_rename
    smb2.dir.file-index
    smb2.dir.find
    smb2.dir.fixed
    smb2.dir.many
    smb2.dir.sorted
    # smb2.dirlease
    smb2.dirlease.hardlink
    smb2.dirlease.leases
    smb2.dirlease.oplocks
    smb2.dirlease.overwrite
    smb2.dirlease.rename
    smb2.dirlease.rename_dst_parent
    smb2.dirlease.setatime
    smb2.dirlease.setbtime
    smb2.dirlease.setctime
    smb2.dirlease.setdos
    smb2.dirlease.seteof
    smb2.dirlease.setmtime
    smb2.dirlease.unlink_same_initial_and_close
    smb2.dirlease.unlink_same_set_and_close
    smb2.dirlease.v2_request
    smb2.dirlease.v2_request_parent
    # smb2.durable-open-disconnect
    smb2.durable-open-disconnect.open-oplock-disconnect
    # smb2.durable-open
    smb2.durable-open.delete_on_close2
    smb2.durable-open.file-position
    smb2.durable-open.lease
    smb2.durable-open.lock-lease
    smb2.durable-open.lock-noW-lease
    smb2.durable-open.lock-oplock
    smb2.durable-open.open-lease
    smb2.durable-open.open-oplock
    smb2.durable-open.open2-oplock
    smb2.durable-open.oplock
    smb2.durable-open.read-only
    smb2.durable-open.reopen1
    smb2.durable-open.reopen1a
    smb2.durable-open.reopen1a-lease
    smb2.durable-open.reopen2
    smb2.durable-open.reopen2-lease
    smb2.durable-open.reopen2-lease-v2
    smb2.durable-open.reopen2a
    smb2.durable-open.reopen3
    smb2.durable-open.reopen4
    smb2.durable-open.reopen5
    smb2.durable-open.reopen6
    smb2.durable-open.stat-open
    # smb2.durable-v2-delay
    smb2.durable-v2-delay.durable_v2_reconnect_delay
    smb2.durable-v2-delay.durable_v2_reconnect_delay_msec
    # smb2.durable-v2-open
    smb2.durable-v2-open.app-instance
    smb2.durable-v2-open.create-blob
    smb2.durable-v2-open.durable-v2-setinfo
    smb2.durable-v2-open.keep-disconnected-rh-with-rh-open
    smb2.durable-v2-open.keep-disconnected-rh-with-rwh-open
    smb2.durable-v2-open.keep-disconnected-rh-with-stat-open
    smb2.durable-v2-open.keep-disconnected-rwh-with-stat-open
    smb2.durable-v2-open.lock-lease
    smb2.durable-v2-open.lock-noW-lease
    smb2.durable-v2-open.lock-oplock
    smb2.durable-v2-open.open-lease
    smb2.durable-v2-open.open-oplock
    smb2.durable-v2-open.persistent-open-lease
    smb2.durable-v2-open.persistent-open-oplock
    smb2.durable-v2-open.purge-disconnected-rh-with-share-none-open
    smb2.durable-v2-open.purge-disconnected-rwh-with-rh-open
    smb2.durable-v2-open.purge-disconnected-rwh-with-rwh-open
    smb2.durable-v2-open.reconnect-twice
    smb2.durable-v2-open.reopen1
    smb2.durable-v2-open.reopen1a
    smb2.durable-v2-open.reopen1a-lease
    smb2.durable-v2-open.reopen2
    smb2.durable-v2-open.reopen2-lease
    smb2.durable-v2-open.reopen2-lease-v2
    smb2.durable-v2-open.reopen2b
    smb2.durable-v2-open.reopen2c
    smb2.durable-v2-open.stat-and-lease
    smb2.durable-v2-open.statRH-and-lease
    smb2.durable-v2-open.two-different-lease
    smb2.durable-v2-open.two-same-lease
    # smb2.durable-v2-regressions
    smb2.durable-v2-regressions.durable_v2_reconnect_bug15624
    # smb2.fileid
    smb2.fileid.unique
    smb2.fileid.unique-dir
    # smb2.getinfo
    smb2.getinfo.complex
    smb2.getinfo.fsinfo
    smb2.getinfo.getinfo_access
    smb2.getinfo.granted
    smb2.getinfo.qfile_buffercheck
    smb2.getinfo.qfs_buffercheck
    smb2.getinfo.qsec_buffercheck
    # smb2.ioctl
    smb2.ioctl.bug14607
    smb2.ioctl.bug14788.VALIDATE_NEGOTIATE
    smb2.ioctl.compress_create_with_attr
    smb2.ioctl.compress_dir_inherit
    smb2.ioctl.compress_file_flag
    smb2.ioctl.compress_inherit_disable
    smb2.ioctl.compress_invalid_buf
    smb2.ioctl.compress_invalid_format
    smb2.ioctl.compress_perms
    smb2.ioctl.compress_query_file_attr
    smb2.ioctl.compress_set_file_attr
    smb2.ioctl.copy_chunk_across_shares2
    smb2.ioctl.copy_chunk_append
    smb2.ioctl.copy_chunk_bad_access
    smb2.ioctl.copy_chunk_bad_key
    smb2.ioctl.copy_chunk_bug15644
    smb2.ioctl.copy_chunk_dest_lock
    smb2.ioctl.copy_chunk_limits
    smb2.ioctl.copy_chunk_max_output_sz
    smb2.ioctl.copy_chunk_multi
    smb2.ioctl.copy_chunk_overwrite
    smb2.ioctl.copy_chunk_simple
    smb2.ioctl.copy_chunk_sparse_dest
    smb2.ioctl.copy_chunk_src_exceed
    smb2.ioctl.copy_chunk_src_exceed_multi
    smb2.ioctl.copy_chunk_src_is_dest
    smb2.ioctl.copy_chunk_src_is_dest_overlap
    smb2.ioctl.copy_chunk_src_lock
    smb2.ioctl.copy_chunk_tiny
    smb2.ioctl.copy_chunk_write_access
    smb2.ioctl.copy_chunk_zero_length
    smb2.ioctl.dup_extents_bad_handle
    smb2.ioctl.dup_extents_compressed_dest
    smb2.ioctl.dup_extents_compressed_src
    smb2.ioctl.dup_extents_dest_lock
    smb2.ioctl.dup_extents_len_beyond_dest
    smb2.ioctl.dup_extents_len_beyond_src
    smb2.ioctl.dup_extents_len_zero
    smb2.ioctl.dup_extents_simple
    smb2.ioctl.dup_extents_sparse_both
    smb2.ioctl.dup_extents_sparse_dest
    smb2.ioctl.dup_extents_sparse_src
    smb2.ioctl.dup_extents_src_is_dest
    smb2.ioctl.dup_extents_src_is_dest_overlap
    smb2.ioctl.dup_extents_src_lock
    smb2.ioctl.network_interface_info
    smb2.ioctl.req_resume_key
    smb2.ioctl.req_two_resume_keys
    smb2.ioctl.shadow_copy
    smb2.ioctl.sparse_compressed
    smb2.ioctl.sparse_copy_chunk
    smb2.ioctl.sparse_dir_flag
    smb2.ioctl.sparse_file_attr
    smb2.ioctl.sparse_file_flag
    smb2.ioctl.sparse_hole_dealloc
    smb2.ioctl.sparse_lock
    smb2.ioctl.sparse_perms
    smb2.ioctl.sparse_punch
    smb2.ioctl.sparse_punch_invalid
    smb2.ioctl.sparse_qar
    smb2.ioctl.sparse_qar_malformed
    smb2.ioctl.sparse_qar_multi
    smb2.ioctl.sparse_qar_ob1
    smb2.ioctl.sparse_qar_overflow
    smb2.ioctl.sparse_qar_truncated
    smb2.ioctl.sparse_set_nobuf
    smb2.ioctl.sparse_set_oversize
    smb2.ioctl.trim_simple
    # smb2.kernel-oplocks
    smb2.kernel-oplocks.kernel_oplocks1
    smb2.kernel-oplocks.kernel_oplocks3
    smb2.kernel-oplocks.kernel_oplocks8
    # smb2.lease
    smb2.lease.break
    smb2.lease.breaking1
    smb2.lease.breaking2
    smb2.lease.breaking3
    smb2.lease.breaking5
    smb2.lease.breaking6
    smb2.lease.complex1
    smb2.lease.duplicate_create
    smb2.lease.duplicate_open
    smb2.lease.initial_delete_disconnect
    smb2.lease.initial_delete_logoff
    smb2.lease.initial_delete_tdis
    smb2.lease.multibreak
    smb2.lease.nobreakself
    smb2.lease.oplock
    smb2.lease.rename_wait
    smb2.lease.statopen
    smb2.lease.statopen2
    smb2.lease.statopen3
    smb2.lease.statopen4
    smb2.lease.unlink
    smb2.lease.upgrade
    smb2.lease.upgrade2
    smb2.lease.upgrade3
    smb2.lease.v1_bug15148
    smb2.lease.v2_breaking3
    smb2.lease.v2_bug15148
    smb2.lease.v2_complex1
    smb2.lease.v2_complex2
    smb2.lease.v2_epoch1
    smb2.lease.v2_epoch2
    smb2.lease.v2_epoch3
    smb2.lease.v2_flags_breaking
    smb2.lease.v2_flags_parentkey
    # smb2.lock
    smb2.lock.async
    smb2.lock.auto-unlock
    smb2.lock.cancel
    smb2.lock.cancel-logoff
    smb2.lock.cancel-tdis
    smb2.lock.contend
    smb2.lock.context
    smb2.lock.ctdb-delrec-deadlock
    smb2.lock.errorcode
    smb2.lock.lock
    smb2.lock.multiple-unlock
    smb2.lock.open-brlock-deadlock
    smb2.lock.overlap
    smb2.lock.range
    smb2.lock.replay_broken_windows
    smb2.lock.replay_smb3_specification_durable
    smb2.lock.replay_smb3_specification_multi
    smb2.lock.rw-exclusive
    smb2.lock.rw-none
    smb2.lock.rw-shared
    smb2.lock.stacking
    smb2.lock.truncate
    smb2.lock.unlock
    smb2.lock.valid-request
    smb2.lock.zerobytelength
    smb2.lock.zerobyteread
    # smb2.maxfid
    smb2.maxfid
    # smb2.maximum_allowed
    smb2.maximum_allowed.maximum_allowed
    smb2.maximum_allowed.read_only
    # smb2.mkdir
    smb2.mkdir
    # smb2.multichannel
    smb2.multichannel.bugs.bug_15346
    smb2.multichannel.generic.interface_info
    smb2.multichannel.generic.num_channels
    smb2.multichannel.leases.test1
    smb2.multichannel.leases.test3
    smb2.multichannel.oplocks.test1
    smb2.multichannel.oplocks.test2
    # smb2.notify-inotify
    smb2.notify-inotify.inotify-rename
    # smb2.notify
    smb2.notify.basedir
    smb2.notify.close
    smb2.notify.dir
    smb2.notify.double
    smb2.notify.file
    smb2.notify.handle-permissions
    smb2.notify.invalid-reauth
    smb2.notify.logoff
    smb2.notify.mask
    smb2.notify.overflow
    smb2.notify.rmdir1
    smb2.notify.rmdir2
    smb2.notify.rmdir3
    smb2.notify.rmdir4
    smb2.notify.session-reconnect
    smb2.notify.tcon
    smb2.notify.tcp
    smb2.notify.tdis
    smb2.notify.tdis1
    smb2.notify.valid-req
    # smb2.openattr
    smb2.openattr
    # smb2.oplock
    smb2.oplock.batch1
    smb2.oplock.batch10
    smb2.oplock.batch11
    smb2.oplock.batch12
    smb2.oplock.batch13
    smb2.oplock.batch14
    smb2.oplock.batch15
    smb2.oplock.batch16
    smb2.oplock.batch19
    smb2.oplock.batch2
    smb2.oplock.batch20
    smb2.oplock.batch21
    smb2.oplock.batch23
    smb2.oplock.batch24
    smb2.oplock.batch25
    smb2.oplock.batch3
    smb2.oplock.batch4
    smb2.oplock.batch5
    smb2.oplock.batch6
    smb2.oplock.batch7
    smb2.oplock.batch8
    smb2.oplock.brl1
    smb2.oplock.brl2
    smb2.oplock.brl3
    smb2.oplock.exclusive1
    smb2.oplock.exclusive2
    smb2.oplock.exclusive3
    smb2.oplock.exclusive4
    smb2.oplock.exclusive5
    smb2.oplock.exclusive6
    smb2.oplock.exclusive9
    smb2.oplock.levelii500
    smb2.oplock.levelii501
    smb2.oplock.levelii502
    # smb2.read
    smb2.read.access
    smb2.read.bug14607
    smb2.read.dir
    smb2.read.eof
    smb2.read.position
    # smb2.rename
    smb2.rename.close-full-information
    smb2.rename.msword
    smb2.rename.no_share_delete_but_delete_access
    smb2.rename.no_share_delete_no_delete_access
    smb2.rename.no_sharing
    smb2.rename.rename-open
    smb2.rename.rename_dir_bench
    smb2.rename.share_delete_and_delete_access
    smb2.rename.share_delete_no_delete_access
    smb2.rename.simple
    smb2.rename.simple_modtime
    smb2.rename.simple_nodelete
    # smb2.replay
    smb2.replay.channel-sequence
    smb2.replay.dhv2-pending1l-vs-lease-sane
    smb2.replay.dhv2-pending1l-vs-lease-windows
    smb2.replay.dhv2-pending1l-vs-oplock-sane
    smb2.replay.dhv2-pending1l-vs-oplock-windows
    smb2.replay.dhv2-pending1n-vs-lease-sane
    smb2.replay.dhv2-pending1n-vs-lease-windows
    smb2.replay.dhv2-pending1n-vs-oplock-sane
    smb2.replay.dhv2-pending1n-vs-oplock-windows
    smb2.replay.dhv2-pending1n-vs-violation-lease-ack-sane
    smb2.replay.dhv2-pending1n-vs-violation-lease-ack-windows
    smb2.replay.dhv2-pending1n-vs-violation-lease-close-sane
    smb2.replay.dhv2-pending1n-vs-violation-lease-close-windows
    smb2.replay.dhv2-pending1o-vs-lease-sane
    smb2.replay.dhv2-pending1o-vs-lease-windows
    smb2.replay.dhv2-pending1o-vs-oplock-sane
    smb2.replay.dhv2-pending1o-vs-oplock-windows
    smb2.replay.dhv2-pending2l-vs-lease-sane
    smb2.replay.dhv2-pending2l-vs-lease-windows
    smb2.replay.dhv2-pending2l-vs-oplock-sane
    smb2.replay.dhv2-pending2l-vs-oplock-windows
    smb2.replay.dhv2-pending2n-vs-lease-sane
    smb2.replay.dhv2-pending2n-vs-lease-windows
    smb2.replay.dhv2-pending2n-vs-oplock-sane
    smb2.replay.dhv2-pending2n-vs-oplock-windows
    smb2.replay.dhv2-pending2o-vs-lease-sane
    smb2.replay.dhv2-pending2o-vs-lease-windows
    smb2.replay.dhv2-pending2o-vs-oplock-sane
    smb2.replay.dhv2-pending2o-vs-oplock-windows
    smb2.replay.dhv2-pending3l-vs-lease-sane
    smb2.replay.dhv2-pending3l-vs-lease-windows
    smb2.replay.dhv2-pending3l-vs-oplock-sane
    smb2.replay.dhv2-pending3l-vs-oplock-windows
    smb2.replay.dhv2-pending3n-vs-lease-sane
    smb2.replay.dhv2-pending3n-vs-lease-windows
    smb2.replay.dhv2-pending3n-vs-oplock-sane
    smb2.replay.dhv2-pending3n-vs-oplock-windows
    smb2.replay.dhv2-pending3o-vs-lease-sane
    smb2.replay.dhv2-pending3o-vs-lease-windows
    smb2.replay.dhv2-pending3o-vs-oplock-sane
    smb2.replay.dhv2-pending3o-vs-oplock-windows
    smb2.replay.durable-reconnect-replay1
    smb2.replay.durable-reconnect-replay2
    smb2.replay.durable-reconnect-replay3
    smb2.replay.replay-commands
    smb2.replay.replay-dhv2-lease-oplock
    smb2.replay.replay-dhv2-lease1
    smb2.replay.replay-dhv2-lease2
    smb2.replay.replay-dhv2-lease3
    smb2.replay.replay-dhv2-oplock-lease
    smb2.replay.replay-dhv2-oplock1
    smb2.replay.replay-dhv2-oplock2
    smb2.replay.replay-dhv2-oplock3
    smb2.replay.replay-regular
    smb2.replay.replay-twice-durable
    smb2.replay.replay3
    smb2.replay.replay4
    smb2.replay.replay5
    smb2.replay.replay6
    smb2.replay.replay7
    # smb2.rw
    smb2.rw.append
    smb2.rw.invalid
    smb2.rw.rw1
    smb2.rw.rw2
    # smb2.scan
    smb2.scan.find
    smb2.scan.getinfo
    smb2.scan.scan
    smb2.scan.setinfo
    # smb2.sdread
    smb2.sdread
    # smb2.secleak
    smb2.secleak
    # smb2.session-id
    smb2.session-id
    # smb2.session-require-signing
    smb2.session-require-signing.bug15397
    # smb2.session
    smb2.session.anon-encryption1
    smb2.session.anon-encryption2
    smb2.session.anon-encryption3
    smb2.session.anon-signing1
    smb2.session.anon-signing2
    smb2.session.bind1
    smb2.session.bind2
    smb2.session.bind_different_user
    smb2.session.bind_invalid_auth
    smb2.session.bind_negative_smb3encGtoCd
    smb2.session.bind_negative_smb3encGtoCs
    smb2.session.bind_negative_smb3signC30toGd
    smb2.session.bind_negative_smb3signC30toGs
    smb2.session.bind_negative_smb3signCtoGd
    smb2.session.bind_negative_smb3signCtoGs
    smb2.session.bind_negative_smb3signCtoHd
    smb2.session.bind_negative_smb3signCtoHs
    smb2.session.bind_negative_smb3signGtoC30d
    smb2.session.bind_negative_smb3signGtoC30s
    smb2.session.bind_negative_smb3signGtoCd
    smb2.session.bind_negative_smb3signGtoCs
    smb2.session.bind_negative_smb3signGtoH2Xd
    smb2.session.bind_negative_smb3signGtoH2Xs
    smb2.session.bind_negative_smb3signGtoHd
    smb2.session.bind_negative_smb3signGtoHs
    smb2.session.bind_negative_smb3signH2XtoGd
    smb2.session.bind_negative_smb3signH2XtoGs
    smb2.session.bind_negative_smb3signHtoCd
    smb2.session.bind_negative_smb3signHtoCs
    smb2.session.bind_negative_smb3signHtoGd
    smb2.session.bind_negative_smb3signHtoGs
    smb2.session.bind_negative_smb3sneCtoGd
    smb2.session.bind_negative_smb3sneCtoGs
    smb2.session.bind_negative_smb3sneGtoCd
    smb2.session.bind_negative_smb3sneGtoCs
    smb2.session.bind_negative_smb3sneGtoHd
    smb2.session.bind_negative_smb3sneGtoHs
    smb2.session.bind_negative_smb3sneHtoGd
    smb2.session.bind_negative_smb3sneHtoGs
    smb2.session.bind_negative_smb3to2d
    smb2.session.bind_negative_smb3to2s
    smb2.session.bind_negative_smb3to3d
    smb2.session.bind_negative_smb3to3s
    smb2.session.encryption-aes-128-ccm
    smb2.session.encryption-aes-128-gcm
    smb2.session.encryption-aes-256-ccm
    smb2.session.encryption-aes-256-gcm
    smb2.session.expire1e
    smb2.session.expire1n
    smb2.session.expire1s
    smb2.session.expire2e
    smb2.session.expire2s
    smb2.session.expire_disconnect
    smb2.session.ntlmssp_bug14932
    smb2.session.reauth1
    smb2.session.reauth2
    smb2.session.reauth3
    smb2.session.reauth6
    smb2.session.reconnect2
    smb2.session.signing-aes-128-cmac
    smb2.session.signing-aes-128-gmac
    smb2.session.signing-hmac-sha-256
    smb2.session.two_logoff
    # smb2.set-sparse-ioctl
    smb2.set-sparse-ioctl
    # smb2.sharemode
    smb2.sharemode.access-sharemode
    smb2.sharemode.bug14375
    smb2.sharemode.sharemode-access
    # smb2.tcon
    smb2.tcon
    # smb2.timestamps
    smb2.timestamps.delayed-1write
    smb2.timestamps.delayed-2write
    smb2.timestamps.delayed-write-vs-flush
    smb2.timestamps.delayed-write-vs-setbasic
    smb2.timestamps.delayed-write-vs-seteof
    smb2.timestamps.freeze-thaw
    smb2.timestamps.modern_write_time_update-1
    smb2.timestamps.modern_write_time_update-2
    smb2.timestamps.test_close_not_attrib
    smb2.timestamps.time_t_-1
    smb2.timestamps.time_t_-2
    smb2.timestamps.time_t_0
    smb2.timestamps.time_t_1
    smb2.timestamps.time_t_10000000000
    smb2.timestamps.time_t_15032385535
    smb2.timestamps.time_t_1968
    smb2.timestamps.time_t_4294967295
    # smb2.twrp
    smb2.twrp.openroot
    smb2.twrp.stream
    smb2.twrp.write
    # smb2.winattr
    smb2.winattr
    # smb2.winattr2
    smb2.winattr2
    # smb2.zero-data-ioctl
    smb2.zero-data-ioctl
    # named streams (diskfs keeps each stream as an inode of its own)
    smb2.fileid.fileid
    smb2.ioctl-on-stream
    smb2.kernel-oplocks.kernel_oplocks2
    smb2.kernel-oplocks.kernel_oplocks4
    smb2.kernel-oplocks.kernel_oplocks6
    smb2.stream-inherit-perms
    smb2.streams.attributes1
    smb2.streams.attributes2
    smb2.streams.basefile-rename-with-open-stream
    smb2.streams.create-disposition
    smb2.streams.delete
    smb2.streams.dir
    smb2.streams.io
    smb2.streams.names
    smb2.streams.names2
    # smb2.streams.names3 opens the base file by a re-cased path; diskfs
    # has no case-insensitive name lookup (memfs_dirent_find_ci) yet
    smb2.streams.rename
    # smb2.streams.rename2 renames to and from the unnamed data stream, which
    # diskfs does not do
    smb2.streams.sharemodes
    smb2.streams.zero-byte
    smb2.oplock.batch26
    smb2.lease.request
)

# >>> SMBTORTURE_BLOCK_END

set(SMBTORTURE_JUNIT_DIR ${CMAKE_BINARY_DIR}/smbtorture-junit
    CACHE PATH "Directory for per-subtest smbtorture JUnit XML output.")

# Register the subtests the gating suite does NOT run -- everything in the
# catalog that add_smbtorture_backend_tests() skips, i.e. the per-backend
# complement of the generated allowlist plus the entries held back by
# SMBTORTURE_DISABLED_SUBTESTS.  Together the two labels cover the catalog
# exactly once per backend, so `ctest -L smbtorture_explore -R smb2_streams` is
# a one-liner for iterating on one area without hand-running the matrix.
#
# OFF by default and adds nothing to the gating suite: these are the cells known
# to fail, hang, or flake, so the label exists to make them addressable, not to
# gate on them.  Use tools/smbtorture/regen.sh --report-only for a full matrix
# measurement; this is for local iteration on a single family.
option(SMBTORTURE_EXPLORE_TESTS
       "Register the currently-unenabled smbtorture subtests under the \
smbtorture_explore label (off by default; not part of the gating suite)." OFF)

# A whole suite's subtests run in ONE server+netns+smbtorture invocation instead
# of one each.  smbtorture is a fast C client (~0.4s startup), but that per-test
# tax (fork+exec the daemon, set up the netns, start the client) is paid ~1800
# times across the matrix; consolidating per suite removes ~75% of those
# invocations and the CPU they burn -- the metric that matters for the parallel
# suite, not any single test's wall (a test that sleeps 70s costs ~no CPU and
# just parks a slot).  The ONLY suites kept per-subtest are the timing-fragile
# oplock / lease / durable-handle break state machines, whose pass/fail asserts
# on real-time break delivery can flake when many of them share one in-process
# server under load; isolating them preserves today's behavior.  Slow-but-
# deterministic suites (notify, bench, timestamps, ...) consolidate -- their
# waits are sleeps, not CPU.  This list is hand-curated (fragility is a property
# of the test's break-timing assertions, not something a timing sweep detects);
# add a suite here if a consolidated run makes it flaky.
# >>> SMBTORTURE_ISOLATE_BEGIN
set(SMBTORTURE_ISOLATE_SUITES
    smb2.durable-open
    smb2.durable-v2-delay
    smb2.durable-v2-open
    smb2.lease
    smb2.oplock
    # smb2.replay must ALSO stay per-subtest for a second, non-timing reason: the
    # driver selects the replay-vs-pending-create profile per subtest name
    # (server.protocols.smb.replay_pending_windows for dhv2-pending*-windows,
    # default for *-sane), and those two profiles cannot coexist in one
    # daemon.  A consolidated run would put every subtest in whichever profile
    # the batch happened to select and fail the other half.
    smb2.replay
    # smb2.session needs per-subtest isolation: the anon-encryption* cases make
    # the test driver enable SMB3 transport encryption for the whole daemon, and
    # a globally-encrypt-all daemon changes the behaviour other session subtests
    # depend on (e.g. reconnect2 / bind_invalid_auth encrypt their traffic, then
    # an encrypted request on a session torn down out from under the connection
    # is handled differently than the unencrypted form they assert).  Running
    # each session subtest in its own daemon keeps the encryption knob scoped to
    # the cases that actually opt into it.
    smb2.session
)
# >>> SMBTORTURE_ISOLATE_END

# Subtests excluded from every backend's run, regardless of the generated
# allowlists above.  Use this for tests that flake for reasons we understand
# but have not yet fixed, so the merge queue is not gated on them.  Hand-curated
# (survives tools/smbtorture/regen.sh, which only rewrites the SUITES/ENABLED
# blocks); each entry should cite why and where the fix is tracked.
#
#   smb2.compound_async.rename_last -- asserts the compound CREATE reply is still
#     undelivered immediately after the client's lease-break ack (compound.c
#     :3239).  chimera is correct (it holds the parked rename the full break
#     window and completes it only on the ack) and already emits the ack reply
#     ~1 event-loop turn ahead of the rename reply, but real servers get a larger
#     gap for free from storage latency; our zero-latency in-memory completion
#     collapses it to ~tens of microseconds, so under CI CPU saturation the
#     smbtorture client drains both replies in one loop pass and the assertion
#     trips.  It is a client-side timing assumption, not a protocol guarantee
#     (Samba's own fix forced a synchronous rename rather than ordering the
#     replies).  Disabled pending a decision on the principled mitigation
#     (see #733).  rename_middle shares the family but asserts before the ack
#     and has not been observed flaking, so it stays enabled.
#
#   The smb2.ioctl.sparse_*/dup_extents_* subtests below run now that chimera
#   advertises FILE_SUPPORTS_SPARSE_FILES / FILE_SUPPORTS_BLOCK_REFCOUNTING, but
#   each exercises a sparse/clone edge case chimera does not yet implement
#   correctly on any backend.  Tracked for follow-up in
#   project_smb_ioctl_sparse (the passing majority of the family is enabled):
#     smb2.ioctl.sparse_punch / sparse_hole_dealloc -- FSCTL_SET_ZERO_DATA must
#       deallocate so a subsequent QUERY_ALLOCATED_RANGES reports the hole; a
#       partial-block punch currently leaves the block allocated-but-zeroed.
#     smb2.ioctl.sparse_lock -- SET_ZERO_DATA over a byte-range-locked region
#       must fail STATUS_FILE_LOCK_CONFLICT; needs a range-lock conflict probe.
#     smb2.ioctl.sparse_perms -- a residual SET_SPARSE/zero-data access-check
#       case still permits an under-privileged handle.
#     smb2.ioctl.sparse_qar_malformed -- a malformed QAR input buffer must be
#       rejected STATUS_INVALID_PARAMETER (input validation).
#     smb2.ioctl.sparse_qar_truncated -- a too-small output buffer must emit the
#       ranges that fit and STATUS_BUFFER_OVERFLOW; the partial-emit path is
#       incomplete.
#     smb2.ioctl.dup_extents_sparse_dest -- cloning into a sparse destination
#       that was pre-extended via SetEndOfFile is wrongly rejected by the
#       destination-EOF guard.
set(SMBTORTURE_DISABLED_SUBTESTS
    smb2.compound_async.rename_last
    smb2.ioctl.dup_extents_sparse_dest
    smb2.ioctl.sparse_hole_dealloc
    smb2.ioctl.sparse_lock
    smb2.ioctl.sparse_perms
    smb2.ioctl.sparse_punch
    smb2.ioctl.sparse_qar_malformed
    smb2.ioctl.sparse_qar_truncated
    # Acknowledging a LEVEL_II break (to NONE) on an open that is not Breaking:
    # this Samba test asserts STATUS_INVALID_OPLOCK_PROTOCOL, but MS-SMB2
    # 3.3.5.22.1 (and the MS-SMB2Model conformance suite,
    # OplockOnShareWithForceLevel2WithoutSOFS) mandate STATUS_INVALID_DEVICE_STATE
    # for an ack of II/NONE while not Breaking.  The two expectations are mutually
    # exclusive; chimera follows the spec.  The test's own comment notes Windows
    # was historically inconsistent here (NT_STATUS_OK vs OPLOCK_PROTOCOL).
    smb2.oplock.levelii500
    # A single write / truncating open breaks a lease to the state that op
    # leaves valid, in ONE notification (MS-SMB2 3.3.4.7): a truncating OVERWRITE
    # of an RWH lease breaks straight to NONE.  chimera does exactly that, and
    # smb2.lease.breaking2 (the same scenario, no intervening open) confirms it.
    # These two tests instead assert Samba's INCREMENTAL choreography for a
    # single overwrite that arrives after a plain open has already dropped the
    # write cache: RWH->RH (the plain open), then RH->R, then R->NONE across
    # three acks.  That step-per-ack laddering of one operation is a Samba
    # implementation detail, not a protocol requirement; chimera's one-shot
    # break to the floor is compliant, so the tests' manual per-step ack
    # sequence desyncs against it.  We use smbtorture to improve chimera's SMB
    # behaviour, not to be bug-for-bug compatible with Samba, so these are held
    # back rather than chased.  (The parked opens resume correctly for a
    # conformant client -- see breaking2.)
    smb2.lease.breaking3
    smb2.lease.v2_breaking3
    # The lease breaks this test is about all arrive as it expects; what fails
    # is its cleanup.  smbtorture 4.23 closes the handle its second connection
    # opened through the FIRST connection's tree (answered FILE_CLOSED, which
    # it does not check), so that open is still there when smb2_deltree marks
    # the file for deletion.  A file marked for deletion stays, delete-pending,
    # until its last open closes (MS-FSA), so the directory is not empty and
    # the deltree fails.  It passed only while chimera removed such a file at
    # once.  Samba's master closes the handle on the right tree; enable this
    # again with an smbtorture that carries that fix.
    smb2.dirlease.overwrite
)

# Group the (backend-agnostic) subtest catalog by parent suite -- the first two
# dotted components, e.g. smb2.acls.OWNER -> smb2.acls, smb2.async_dosmode ->
# smb2.async_dosmode.  Done once; the per-backend macro then filters by that
# backend's allowlist.
set(SMBTORTURE_PARENTS "")
foreach(_sub ${SMBTORTURE_SUITES})
    string(REGEX MATCH "^[^.]+\\.[^.]+" _p "${_sub}")
    string(REGEX REPLACE "[^A-Za-z0-9]" "_" _pid "${_p}")
    if(NOT "${_p}" IN_LIST SMBTORTURE_PARENTS)
        list(APPEND SMBTORTURE_PARENTS "${_p}")
        set(SMBTORTURE_PID_${_p} "${_pid}")
        set(SMBTORTURE_SUBS_${_pid} "")
    endif()
    list(APPEND SMBTORTURE_SUBS_${_pid} "${_sub}")
endforeach()

# One consolidated ctest entry running a suite's enabled subtests in a single
# server+netns; the harness converts smbtorture's per-subtest stream to JUnit
# (SMBTORTURE_JUNIT_FILE) so the CI report still names individual failures.
function(_smbtorture_add_suite backend parent pid)
    set(name chimera/server/smb/smbtorture_${pid}_${backend})
    add_test(NAME ${name}
        COMMAND ${CMAKE_SOURCE_DIR}/scripts/netns_test_wrapper.sh
                ${SMBTORTURE_CMD} -b ${backend} ${ARGN})
    # smb2.maxfid opens 65520 files and closes them all -- 131k namespace
    # operations, each an intent-log transaction on the journalling backends --
    # so what it measures is how fast a backend commits metadata, and it needs
    # several times the budget of an ordinary suite.  tools/smbtorture/regen.sh
    # special-cases the same subtest for the same reason; this is the ctest half
    # of that, which the earlier fix missed.  Under ASAN it is slower again,
    # which is why cairn times out here at a budget it clears in the matrix.
    set(_timeout 600)
    if(parent STREQUAL "smb2.maxfid")
        set(_timeout 1200)
    endif()

    set_tests_properties(${name} PROPERTIES
        LABELS "smbtorture"
        ENVIRONMENT "${SMBTORTURE_LSAN};SMBTORTURE_JUNIT_FILE=${SMBTORTURE_JUNIT_DIR}/smbtorture_${pid}_${backend}.xml;SMBTORTURE_JUNIT_CONVERTER=${CMAKE_SOURCE_DIR}/scripts/smbtorture_to_junit.py"
        SKIP_RETURN_CODE 77
        TIMEOUT ${_timeout})
endfunction()

# One per-subtest ctest entry (timing-fragile suites keep their isolation).
function(_smbtorture_add_subtest backend subtest)
    string(REGEX REPLACE "[^A-Za-z0-9]" "_" sid "${subtest}")
    set(name chimera/server/smb/smbtorture_${sid}_${backend})
    add_test(NAME ${name}
        COMMAND ${CMAKE_SOURCE_DIR}/scripts/netns_test_wrapper.sh
                ${SMBTORTURE_CMD} -b ${backend} ${subtest})
    set_tests_properties(${name} PROPERTIES
        LABELS "smbtorture"
        ENVIRONMENT "${SMBTORTURE_LSAN}"
        SKIP_RETURN_CODE 77
        TIMEOUT 300)
    # The durable-open families assert on lease/oplock-break timing that gets
    # tight under CPU contention; serialize them against each other.
    if(subtest MATCHES "^smb2\\.durable-(v2-)?open\\.")
        set_tests_properties(${name} PROPERTIES
            RESOURCE_LOCK smb_durable_oplock_family)
    endif()
endfunction()

# One per-subtest ctest entry for a subtest the gating suite does not run.
# Mirrors _smbtorture_add_subtest's properties (SKIP_RETURN_CODE 77, 300s, the
# durable-family resource lock, the LSAN suppressions) so a subtest promoted out
# of here into the allowlist behaves identically, and reuses the JUnit converter
# so an explore run still produces per-subtest XML.
function(_smbtorture_add_explore backend subtest)
    string(REGEX REPLACE "[^A-Za-z0-9]" "_" sid "${subtest}")
    set(name chimera/server/smb/smbtorture_explore_${sid}_${backend})
    add_test(NAME ${name}
        COMMAND ${CMAKE_SOURCE_DIR}/scripts/netns_test_wrapper.sh
                ${SMBTORTURE_CMD} -b ${backend} ${subtest})
    set_tests_properties(${name} PROPERTIES
        LABELS "smbtorture_explore"
        ENVIRONMENT "${SMBTORTURE_LSAN};SMBTORTURE_JUNIT_FILE=${SMBTORTURE_JUNIT_DIR}/smbtorture_explore_${sid}_${backend}.xml;SMBTORTURE_JUNIT_CONVERTER=${CMAKE_SOURCE_DIR}/scripts/smbtorture_to_junit.py"
        SKIP_RETURN_CODE 77
        TIMEOUT 300)
    if(subtest MATCHES "^smb2\\.durable-(v2-)?open\\.")
        set_tests_properties(${name} PROPERTIES
            RESOURCE_LOCK smb_durable_oplock_family)
    endif()
endfunction()

macro(add_smbtorture_explore_tests backend)
    foreach(_sub ${SMBTORTURE_SUITES})
        # The complement of what the gating suite registers: not enabled for this
        # backend, or enabled but held back by the disabled list.
        if(NOT "${_sub}" IN_LIST SMBTORTURE_ENABLED_${backend}
           OR "${_sub}" IN_LIST SMBTORTURE_DISABLED_SUBTESTS)
            _smbtorture_add_explore(${backend} "${_sub}")
        endif()
    endforeach()
endmacro()

# Named streams are a per-server-process config knob, but a consolidated suite
# runs all of its subtests in ONE process -- so registering an ADS-needing
# subtest alongside siblings that do not need it would turn the feature on for
# the whole suite.  That silently couples ~43 currently-passing subtests across
# five suites to a flag they never asked for, and makes ctest disagree with the
# per-subtest matrix in tools/smbtorture/regen.sh (where the allowlist is exact).
# So a suite with a MIX of ADS and non-ADS subtests is split: the plain subtests
# keep their consolidated entry, and each ADS subtest gets its own.  A suite
# whose enabled subtests ALL need ADS (smb2.streams) stays consolidated -- every
# member wants the flag, so there is nothing to scope it away from.
macro(add_smbtorture_backend_tests backend)
    foreach(_parent ${SMBTORTURE_PARENTS})
        set(_pid ${SMBTORTURE_PID_${_parent}})
        set(_plain "")
        set(_ads "")
        foreach(_sub ${SMBTORTURE_SUBS_${_pid}})
            if("${_sub}" IN_LIST SMBTORTURE_DISABLED_SUBTESTS)
                continue()
            endif()
            if(NOT "${_sub}" IN_LIST SMBTORTURE_ENABLED_${backend})
                continue()
            endif()
            _smbtorture_needs_ads("${_sub}" _needs_ads)
            if(_needs_ads)
                list(APPEND _ads "${_sub}")
            else()
                list(APPEND _plain "${_sub}")
            endif()
        endforeach()
        if("${_parent}" IN_LIST SMBTORTURE_ISOLATE_SUITES)
            foreach(_sub ${_plain} ${_ads})
                _smbtorture_add_subtest(${backend} "${_sub}")
            endforeach()
        elseif(_plain AND _ads)
            # _smbtorture_add_suite names the ctest entry from the mangled PARENT
            # and _smbtorture_add_subtest from the mangled SUBTEST, which are the
            # same string for a bare two-component test.  So if the suite's own
            # bare name is the ADS member, registering both here would be a
            # duplicate add_test NAME and cmake would hard-fail.  No parent in
            # today's catalog has both a bare entry and dotted siblings, but the
            # three bare ADS entries (smb2.ioctl-on-stream, smb2.sdread,
            # smb2.stream-inherit-perms) are exactly that shape -- a Samba image
            # upgrade that adds a subtest under one of them would trip it.  Split
            # the whole suite in that case; every entry then gets a distinct name.
            if("${_parent}" IN_LIST _ads)
                foreach(_sub ${_plain} ${_ads})
                    _smbtorture_add_subtest(${backend} "${_sub}")
                endforeach()
            else()
                _smbtorture_add_suite(${backend} "${_parent}" "${_pid}" ${_plain})
                foreach(_sub ${_ads})
                    _smbtorture_add_subtest(${backend} "${_sub}")
                endforeach()
            endif()
        elseif(_plain)
            _smbtorture_add_suite(${backend} "${_parent}" "${_pid}" ${_plain})
        elseif(_ads)
            _smbtorture_add_suite(${backend} "${_parent}" "${_pid}" ${_ads})
        endif()
    endforeach()
endmacro()

# The suites drive the Samba `smbtorture` client, which is only installed in the
# netns test environment (devcontainer image, via samba-testsuite).  Distro CI
# Test jobs build + run the unit tests without it, so only register the suites
# when the client is actually present -- otherwise every suite would fail with
# "smbtorture not found in PATH".
find_program(SMBTORTURE_EXECUTABLE smbtorture)

if(CHIMERA_NETNS_TESTING AND SMBTORTURE_EXECUTABLE)
    # Deterministic regression coverage for the disconnect-vs-reconnect races
    # on durable handles: CHIMERA_SMB_TEST_DISCONNECT_DELAY_MS holds the
    # server-side disconnect teardown so the reconnecting client's CREATE always
    # lands while the first connection's handle teardown is still in flight --
    # the interleaving a loaded CI runner only hits occasionally.  Exercises:
    #   - .lease / .oplock: a conflicting open vs the disconnect (close-not-park
    #     MS-SMB2 3.3.7.1, yielded-reclaim, parked-CREATE re-arbitration).
    #   - .reopen2b: the same client's durable reconnect racing the teardown
    #     parking (eager park-on-disconnect; otherwise OBJECT_NAME_NOT_FOUND).
    #   - .open2-lease: a conflicting open vs a disconnected RH-lease durable
    #     holder whose share reservation has not parked/yielded yet -- a pure
    #     SHARE conflict (no breakable handle-cache to park on) that retries
    #     until the disconnect yields it (otherwise SHARING_VIOLATION).
    #     open2-oplock exercises the same window through the batch-break path.
    foreach(_sub smb2.durable-open.lease smb2.durable-open.oplock
                 smb2.durable-open.open2-lease smb2.durable-open.open2-oplock
                 smb2.durable-v2-open.reopen2b)
        string(REGEX REPLACE "[^A-Za-z0-9]" "_" _sid "${_sub}")
        set(_name chimera/server/smb/smbtorture_${_sid}_disconnect_race_memfs)
        add_test(NAME ${_name}
            COMMAND ${CMAKE_SOURCE_DIR}/scripts/netns_test_wrapper.sh
                    ${SMBTORTURE_CMD} -b memfs ${_sub})
        set_tests_properties(${_name} PROPERTIES
            ENVIRONMENT "${SMBTORTURE_LSAN};CHIMERA_SMB_TEST_DISCONNECT_DELAY_MS=50"
            SKIP_RETURN_CODE 77
            TIMEOUT 300
            RESOURCE_LOCK smb_durable_oplock_family)
    endforeach()

    # PRE-NOTIFY race coverage: CHIMERA_SMB_TEST_DISCONNECT_NOTIFY_DELAY_MS holds
    # the START of the disconnect callback -- BEFORE conn->disconnecting is set --
    # so a conflicting CREATE lands while the durable holder still looks fully live
    # (create_conn != NULL, disconnecting == 0) and only its bind reveals the peer
    # FIN (evpl_bind_is_closing()).  This is the window CHIMERA_SMB_TEST_DISCONNECT
    # _DELAY_MS (which delays teardown only AFTER disconnecting is set) cannot
    # model, and the one that defeated #839 in CI.  open2-lease is the canonical
    # case: a disconnected non-persistent RH-lease durable holder must yield to a
    # second client's open.
    foreach(_sub smb2.durable-open.open2-lease smb2.durable-open.open2-oplock)
        string(REGEX REPLACE "[^A-Za-z0-9]" "_" _sid "${_sub}")
        set(_name chimera/server/smb/smbtorture_${_sid}_prenotify_race_memfs)
        add_test(NAME ${_name}
            COMMAND ${CMAKE_SOURCE_DIR}/scripts/netns_test_wrapper.sh
                    ${SMBTORTURE_CMD} -b memfs ${_sub})
        set_tests_properties(${_name} PROPERTIES
            ENVIRONMENT "${SMBTORTURE_LSAN};CHIMERA_SMB_TEST_DISCONNECT_NOTIFY_DELAY_MS=50"
            SKIP_RETURN_CODE 77
            TIMEOUT 300
            RESOURCE_LOCK smb_durable_oplock_family)
    endforeach()

    add_smbtorture_backend_tests(memfs)
    add_smbtorture_backend_tests(memfs_wacl)
    add_smbtorture_backend_tests(linux)
    add_smbtorture_backend_tests(diskfs_io_uring)
    if(HAVE_LIBAIO_USABLE)
        add_smbtorture_backend_tests(diskfs_aio)
    endif()
    if(CAIRN_ENABLED)
        add_smbtorture_backend_tests(cairn)
    endif()
    if(IO_URING_ENABLED)
        add_smbtorture_backend_tests(io_uring)
    endif()

    # Same backend set, gated on the option so the default ctest set is unchanged.
    if(SMBTORTURE_EXPLORE_TESTS)
        add_smbtorture_explore_tests(memfs)
        add_smbtorture_explore_tests(linux)
        add_smbtorture_explore_tests(diskfs_io_uring)
        if(HAVE_LIBAIO_USABLE)
            add_smbtorture_explore_tests(diskfs_aio)
        endif()
        if(CAIRN_ENABLED)
            add_smbtorture_explore_tests(cairn)
        endif()
        if(IO_URING_ENABLED)
            add_smbtorture_explore_tests(io_uring)
        endif()
    endif()
elseif(CHIMERA_NETNS_TESTING)
    message(STATUS "smbtorture tests: disabled (smbtorture client not found; "
            "install samba-testsuite to enable)")
endif()

endif() # NOT WIN32: external Samba drivers use Unix processes and tools.
