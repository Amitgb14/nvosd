cmake_minimum_required(VERSION 3.25)
project(nvosd VERSION 0.0.1 LANGUAGES CXX C)  # the release; see CHANGELOG.md
# Pre-release label, shown after the number ("0.0.1-beta"); empty for a
# final release.
set(NVOSD_PRERELEASE beta)
if(NVOSD_PRERELEASE)
  set(NVOSD_VERSION_STRING ${PROJECT_VERSION}-${NVOSD_PRERELEASE})
else()
  set(NVOSD_VERSION_STRING ${PROJECT_VERSION})
endif()

# Ceph is built separately with its own CMake (scripts/build-ceph.sh) into
# CEPH_BUILD; we compile against its headers and link its libraries.
set(CEPH_SRC   ${CMAKE_SOURCE_DIR}/third_party/ceph CACHE PATH "Ceph source tree")
set(CEPH_BUILD ${CMAKE_SOURCE_DIR}/build/ceph      CACHE PATH "Ceph build tree")

set(CMAKE_CXX_STANDARD 23)
set(CMAKE_CXX_STANDARD_REQUIRED ON)
set(CMAKE_EXPORT_COMPILE_COMMANDS ON)
if(NOT CMAKE_BUILD_TYPE)
  set(CMAKE_BUILD_TYPE RelWithDebInfo)
endif()

# Same definitions and flags Ceph uses for its own tools (osdmaptool).
add_library(ceph_deps INTERFACE)
target_compile_definitions(ceph_deps INTERFACE
  BOOST_ASIO_DISABLE_THREAD_KEYWORD_EXTENSION BOOST_ASIO_NO_TS_EXECUTORS
  BOOST_ALLOW_DEPRECATED_HEADERS HAVE_CONFIG_H _FILE_OFFSET_BITS=64
  _GNU_SOURCE _REENTRANT _THREAD_SAFE __CEPH__ __STDC_FORMAT_MACROS)
target_include_directories(ceph_deps INTERFACE
  ${CEPH_BUILD}/src/include ${CEPH_SRC}/src)
target_include_directories(ceph_deps SYSTEM INTERFACE
  ${CEPH_BUILD}/boost/include ${CEPH_BUILD}/include
  ${CEPH_SRC}/src/xxHash ${CEPH_SRC}/src/fmt/include)
target_compile_options(ceph_deps INTERFACE
  -fno-builtin-malloc -fno-builtin-calloc -fno-builtin-realloc
  -fno-builtin-free -fno-strict-aliasing -fsigned-char -ftemplate-depth-1024)
set(_b ${CEPH_BUILD}/boost/lib)
target_link_libraries(ceph_deps INTERFACE
  ${CEPH_BUILD}/lib/libglobal.a
  ${CEPH_BUILD}/lib/libceph-common.so.2
  ${CEPH_BUILD}/lib/libcommon_utf8.a
  ${CEPH_BUILD}/lib/libextblkdev.a
  cap
  ${_b}/libboost_context.a ${_b}/libboost_thread.a ${_b}/libboost_atomic.a
  ${_b}/libboost_chrono.a ${_b}/libboost_system.a ${_b}/libboost_random.a
  ${_b}/libboost_program_options.a ${_b}/libboost_date_time.a
  ${_b}/libboost_iostreams.a ${_b}/libboost_regex.a
  ${CEPH_BUILD}/lib/libfmt.a
  blkid crypto udev z dl rt resolv atomic)
target_link_options(ceph_deps INTERFACE
  -Wl,-rpath,${CEPH_BUILD}/lib)

add_compile_options(-Wall -Wextra -Wno-unused-parameter -Wno-unknown-pragmas
  -Wno-ignored-qualifiers -Wno-calloc-transposed-args -Wno-array-bounds)  # last three: Ceph headers

# The version string: the number above and the commit, read on every build.
add_custom_target(nvosd_git_commit
  COMMAND ${CMAKE_COMMAND} -DSRC=${CMAKE_SOURCE_DIR} -DOUT=${CMAKE_BINARY_DIR}/gen/nvosd_git.h
          -P ${CMAKE_SOURCE_DIR}/cmake/git_version.cmake
  BYPRODUCTS ${CMAKE_BINARY_DIR}/gen/nvosd_git.h)
add_library(nvosd_version STATIC src/version.cc)
target_include_directories(nvosd_version PUBLIC ${CMAKE_SOURCE_DIR}/src PRIVATE ${CMAKE_BINARY_DIR}/gen)
target_compile_definitions(nvosd_version PRIVATE NVOSD_VERSION="${NVOSD_VERSION_STRING}")
add_dependencies(nvosd_version nvosd_git_commit)

# Runtime: coroutine tasks and the per-core reactor (no Ceph dependency).
add_library(nvosd_rt STATIC src/rt/reactor.cc src/rt/io_faults.cc)
target_include_directories(nvosd_rt PUBLIC ${CMAKE_SOURCE_DIR}/src)
target_link_libraries(nvosd_rt PUBLIC aio)

# Network: TCP and the msgr2 server on the reactor (uses Ceph's frame code).
add_library(nvosd_net STATIC src/net/tcp.cc src/net/msgr2.cc src/net/session.cc)
target_link_libraries(nvosd_net PUBLIC nvosd_rt ceph_deps)

# The OSD: monitor session, OSDMap, boot, client op handling.
add_library(nvosd_osd STATIC src/osd/mon_session.cc src/osd/osd.cc src/osd/cls_lock.cc
  src/osd/crush_update.cc src/osd/op_caps.cc src/osd/health.cc
  src/osd/peers.cc src/osd/pg.cc src/osd/watch.cc
  src/osd/recovery.cc src/osd/push.cc src/osd/commands.cc src/osd/op_history.cc
  src/osd/scrub.cc)
# The OSD's maps: made from what the monitors send, and stored (also for nvosd-store).
add_library(nvosd_maps STATIC src/osd/map_builder.cc src/osd/map_store.cc)
target_link_libraries(nvosd_maps PUBLIC nvosd_store ceph_osd_reuse)
target_link_libraries(nvosd_osd PUBLIC nvosd_maps)
# Our client (benchmarks, tests): fan-out writes.
add_library(nvosd_client STATIC src/client/client.cc)
target_link_libraries(nvosd_client PUBLIC nvosd_net ceph_osd_reuse)

# The cls_* API that Ceph's class plugins call: an object library, so every
# function is in the binary (plugins reach them through dlopen, not links).
add_library(nvosd_objclass OBJECT src/osd/objclass.cc)
target_link_libraries(nvosd_objclass PUBLIC nvosd_net nvosd_store ceph_osd_reuse)
target_link_libraries(nvosd_osd PUBLIC nvosd_objclass)
include(cmake/classes.cmake)  # NVOSD_CLASS_DIR, NVOSD_CLASSES
target_compile_definitions(nvosd_osd PRIVATE NVOSD_CLASS_DIR="${NVOSD_CLASS_DIR}")
target_link_libraries(nvosd_osd PUBLIC nvosd_net nvosd_store ceph_osd_reuse nvosd_version)

# Ceph's OSD-side code we reuse unchanged (not in libceph-common): the
# transaction encoding, PG log, and the peering state machine.
set(_cs ${CEPH_SRC}/src)
add_library(ceph_osd_reuse STATIC
  ${_cs}/os/Transaction.cc ${_cs}/osd/PGLog.cc ${_cs}/osd/PeeringState.cc
  ${_cs}/osd/MissingLoc.cc ${_cs}/osd/PGStateUtils.cc ${_cs}/osd/osd_perf_counters.cc
  ${_cs}/osd/OSDCap.cc)
target_link_libraries(ceph_osd_reuse PUBLIC ceph_deps)
# PeeringState's reaction lists exceed Boost.MPL's default size (Ceph does
# the same).
target_compile_definitions(ceph_osd_reuse PUBLIC
  BOOST_MPL_CFG_NO_PREPROCESSED_HEADERS BOOST_MPL_LIMIT_LIST_SIZE=30)
target_compile_options(ceph_osd_reuse PRIVATE -w)

# The store, and the translation from Ceph transactions.
add_library(nvosd_store STATIC src/store/btree.cc src/store/index.cc src/store/store.cc src/store/ceph_txn.cc
  src/store/staged.cc)
target_link_libraries(nvosd_store PUBLIC nvosd_rt ceph_deps ceph_osd_reuse)

add_subdirectory(tools/probe)
add_subdirectory(tools/osd)
add_subdirectory(tools/bench)
add_subdirectory(tools/msgrtest)
add_subdirectory(tools/diskbench)
add_subdirectory(tools/store)

enable_testing()
find_package(GTest REQUIRED)
add_executable(rt_test tests/rt_test.cc)
target_link_libraries(rt_test PRIVATE nvosd_rt GTest::gtest_main)
add_test(NAME rt_test COMMAND rt_test)
add_executable(net_test tests/net_test.cc)
target_link_libraries(net_test PRIVATE nvosd_net ceph_osd_reuse GTest::gtest)
add_test(NAME net_test COMMAND net_test)
add_executable(net_budget_test tests/net_budget_test.cc)
target_link_libraries(net_budget_test PRIVATE nvosd_rt GTest::gtest_main)
add_test(NAME net_budget_test COMMAND net_budget_test)
add_executable(osd_boot_test tests/osd_boot_test.cc)
target_link_libraries(osd_boot_test PRIVATE nvosd_rt GTest::gtest_main)
add_test(NAME osd_boot_test COMMAND osd_boot_test)
add_executable(cache_sim_test tests/cache_sim_test.cc)  # bench/cache-sim, header only
target_link_libraries(cache_sim_test PRIVATE GTest::gtest_main)
add_test(NAME cache_sim_test COMMAND cache_sim_test)
add_executable(store_test tests/store_test.cc)
target_link_libraries(store_test PRIVATE nvosd_store GTest::gtest_main)
target_compile_definitions(store_test PRIVATE NVOSD_TEST_DATA="${CMAKE_SOURCE_DIR}/tests/data"
                                              NVOSD_STORE_TOOL="$<TARGET_FILE:nvosd-store>")
add_dependencies(store_test nvosd-store)
add_test(NAME store_test COMMAND store_test)
add_executable(commit_track_test tests/commit_track_test.cc)
target_link_libraries(commit_track_test PRIVATE nvosd_store GTest::gtest_main)
add_test(NAME commit_track_test COMMAND commit_track_test)
# Its lines run (no numbers).
add_test(NAME op_cost_runs COMMAND nvosd-op-cost --check)
add_executable(store_format_test tests/store_format_test.cc)
target_link_libraries(store_format_test PRIVATE nvosd_store GTest::gtest_main)
target_compile_definitions(store_format_test PRIVATE NVOSD_TEST_DATA="${CMAKE_SOURCE_DIR}/tests/data"
                                                     NVOSD_STORE_TOOL="$<TARGET_FILE:nvosd-store>")
add_dependencies(store_format_test nvosd-store)
add_test(NAME store_format_test COMMAND store_format_test)
set_tests_properties(store_format_test PROPERTIES TIMEOUT 600)
add_executable(store_read_test tests/store_read_test.cc)
target_link_libraries(store_read_test PRIVATE nvosd_store GTest::gtest_main)
target_compile_definitions(store_read_test PRIVATE NVOSD_TEST_DATA="${CMAKE_SOURCE_DIR}/tests/data")
add_test(NAME store_read_test COMMAND store_read_test)
add_executable(osd_crush_test tests/osd_crush_test.cc src/osd/crush_update.cc)
target_include_directories(osd_crush_test PRIVATE ${CMAKE_SOURCE_DIR}/src)
target_link_libraries(osd_crush_test PRIVATE ceph_deps GTest::gtest_main)
add_test(NAME osd_crush_test COMMAND osd_crush_test)
add_executable(osd_full_test tests/osd_full_test.cc)
target_include_directories(osd_full_test PRIVATE ${CMAKE_SOURCE_DIR}/src)
target_link_libraries(osd_full_test PRIVATE ceph_deps GTest::gtest_main)
add_test(NAME osd_full_test COMMAND osd_full_test)
add_executable(osd_room_test tests/osd_room_test.cc src/osd/push.cc)
target_link_libraries(osd_room_test PRIVATE nvosd_store GTest::gtest_main)
add_test(NAME osd_room_test COMMAND osd_room_test)
# It takes about two minutes beside other tests. When a write never ends it waits for that
# without a limit of its own.
set_tests_properties(osd_room_test PROPERTIES TIMEOUT 600)
add_executable(osd_boot_retry_test tests/osd_boot_retry_test.cc)
target_link_libraries(osd_boot_retry_test PRIVATE nvosd_rt GTest::gtest_main)
add_test(NAME osd_boot_retry_test COMMAND osd_boot_retry_test)
add_executable(osd_health_test tests/osd_health_test.cc src/osd/health.cc)
target_link_libraries(osd_health_test PRIVATE nvosd_store GTest::gtest_main)
target_compile_definitions(osd_health_test PRIVATE NVOSD_TEST_DATA="${CMAKE_SOURCE_DIR}/tests/data")
foreach(part RANGE 2)  # thirds: some cases have to wait for long
  add_test(NAME osd_health_test_${part} COMMAND osd_health_test)
  set_tests_properties(osd_health_test_${part} PROPERTIES
    ENVIRONMENT "GTEST_TOTAL_SHARDS=3;GTEST_SHARD_INDEX=${part}")
endforeach()
add_executable(osd_strays_test tests/osd_strays_test.cc)
target_include_directories(osd_strays_test PRIVATE ${CMAKE_SOURCE_DIR}/src)
target_link_libraries(osd_strays_test PRIVATE GTest::gtest_main)
add_test(NAME osd_strays_test COMMAND osd_strays_test)
add_executable(osd_clog_test tests/osd_clog_test.cc)
target_include_directories(osd_clog_test PRIVATE ${CMAKE_SOURCE_DIR}/src)
target_link_libraries(osd_clog_test PRIVATE ceph_osd_reuse GTest::gtest_main)
add_test(NAME osd_clog_test COMMAND osd_clog_test)
add_executable(osd_scrub_test tests/osd_scrub_test.cc)
target_include_directories(osd_scrub_test PRIVATE ${CMAKE_SOURCE_DIR}/src)
target_link_libraries(osd_scrub_test PRIVATE ceph_osd_reuse GTest::gtest_main)
add_test(NAME osd_scrub_test COMMAND osd_scrub_test)
add_executable(osd_push_test tests/osd_push_test.cc src/osd/push.cc)
target_link_libraries(osd_push_test PRIVATE nvosd_store GTest::gtest_main)
add_test(NAME osd_push_test COMMAND osd_push_test)
add_executable(staged_test tests/staged_test.cc)
target_include_directories(staged_test PRIVATE ${CMAKE_SOURCE_DIR}/src)
target_link_libraries(staged_test PRIVATE nvosd_store GTest::gtest_main)
add_test(NAME staged_test COMMAND staged_test)
add_executable(osd_replies_test tests/osd_replies_test.cc)
target_link_libraries(osd_replies_test PRIVATE nvosd_rt ceph_osd_reuse GTest::gtest_main)
add_test(NAME osd_replies_test COMMAND osd_replies_test)
add_executable(osd_pull_test tests/osd_pull_test.cc)
target_link_libraries(osd_pull_test PRIVATE nvosd_rt ceph_osd_reuse GTest::gtest_main)
add_test(NAME osd_pull_test COMMAND osd_pull_test)
add_executable(osd_flags_test tests/osd_flags_test.cc)
target_link_libraries(osd_flags_test PRIVATE nvosd_rt ceph_osd_reuse GTest::gtest_main)
add_test(NAME osd_flags_test COMMAND osd_flags_test)
add_executable(osd_compression_test tests/osd_compression_test.cc)
target_include_directories(osd_compression_test PRIVATE ${CMAKE_SOURCE_DIR}/src)
target_link_libraries(osd_compression_test PRIVATE ceph_osd_reuse GTest::gtest_main)
add_test(NAME osd_compression_test COMMAND osd_compression_test)
add_executable(osd_pg_num_test tests/osd_pg_num_test.cc)
target_include_directories(osd_pg_num_test PRIVATE ${CMAKE_SOURCE_DIR}/src)
target_link_libraries(osd_pg_num_test PRIVATE ceph_osd_reuse GTest::gtest_main)
add_test(NAME osd_pg_num_test COMMAND osd_pg_num_test)
add_executable(osd_prior_test tests/osd_prior_test.cc)
target_include_directories(osd_prior_test PRIVATE ${CMAKE_SOURCE_DIR}/src)
target_link_libraries(osd_prior_test PRIVATE ceph_osd_reuse GTest::gtest_main)
add_test(NAME osd_prior_test COMMAND osd_prior_test)
add_executable(osd_unfound_test tests/osd_unfound_test.cc src/osd/commands.cc)
target_link_libraries(osd_unfound_test PRIVATE nvosd_rt ceph_osd_reuse GTest::gtest_main)
add_test(NAME osd_unfound_test COMMAND osd_unfound_test)
add_executable(osd_op_history_test tests/osd_op_history_test.cc src/osd/op_history.cc)
target_link_libraries(osd_op_history_test PRIVATE nvosd_rt ceph_osd_reuse GTest::gtest_main)
add_test(NAME osd_op_history_test COMMAND osd_op_history_test)
add_executable(nvstore_events_test tests/nvstore_events_test.cc)
target_link_libraries(nvstore_events_test PRIVATE nvosd_store GTest::gtest_main)
add_test(NAME nvstore_events_test COMMAND nvstore_events_test)
# Only whether it compiles: it is built, and runs, in a Ceph tree of its own (scripts/build-ceph-nvstore.sh).
add_library(nvstore_compiles OBJECT src/nvstore/NvStore.cc)
target_link_libraries(nvstore_compiles PRIVATE nvosd_store)
add_executable(osd_resent_test tests/osd_resent_test.cc)
target_link_libraries(osd_resent_test PRIVATE nvosd_rt ceph_osd_reuse GTest::gtest_main)
add_test(NAME osd_resent_test COMMAND osd_resent_test)
add_executable(osd_backfill_test tests/osd_backfill_test.cc)
target_link_libraries(osd_backfill_test PRIVATE nvosd_rt ceph_osd_reuse GTest::gtest_main)
add_test(NAME osd_backfill_test COMMAND osd_backfill_test)
add_executable(osd_read_repair_test tests/osd_read_repair_test.cc)
target_link_libraries(osd_read_repair_test PRIVATE nvosd_rt GTest::gtest_main)
add_test(NAME osd_read_repair_test COMMAND osd_read_repair_test)
add_executable(osd_held_test tests/osd_held_test.cc)
target_link_libraries(osd_held_test PRIVATE nvosd_rt GTest::gtest_main)
foreach(part RANGE 2)  # thirds, at the same time with ctest -j
  add_test(NAME osd_held_test_${part} COMMAND osd_held_test)
  set_tests_properties(osd_held_test_${part} PROPERTIES
    ENVIRONMENT "GTEST_TOTAL_SHARDS=3;GTEST_SHARD_INDEX=${part}")
endforeach()
add_executable(osd_dropped_test tests/osd_dropped_test.cc)
target_include_directories(osd_dropped_test PRIVATE ${CMAKE_SOURCE_DIR}/src)
target_link_libraries(osd_dropped_test PRIVATE GTest::gtest_main)
add_test(NAME osd_dropped_test COMMAND osd_dropped_test)
# peers.cc itself, against tests/fake's monitor session.
add_executable(osd_heartbeat_test tests/osd_heartbeat_test.cc src/osd/peers.cc)
target_include_directories(osd_heartbeat_test BEFORE PRIVATE ${CMAKE_SOURCE_DIR}/tests/fake)
target_link_libraries(osd_heartbeat_test PRIVATE nvosd_net ceph_osd_reuse GTest::gtest_main)
add_test(NAME osd_heartbeat_test COMMAND osd_heartbeat_test)
add_executable(osd_caps_test tests/osd_caps_test.cc)
target_link_libraries(osd_caps_test PRIVATE nvosd_osd nvosd_objclass GTest::gtest)
set_target_properties(osd_caps_test PROPERTIES ENABLE_EXPORTS ON)  # for class plugins
target_compile_definitions(osd_caps_test PRIVATE NVOSD_CLASS_DIR="${NVOSD_CLASS_DIR}")
add_test(NAME osd_caps_test COMMAND osd_caps_test)
if(CMAKE_CXX_COMPILER_ID STREQUAL "GNU")
  # GCC 14.3.1 crashes in this file when its garbage collector runs at a bad
  # moment: leave it out. (The code it makes is the same.)
  set_source_files_properties(tests/osd_caps_test.cc PROPERTIES
    COMPILE_OPTIONS "--param=ggc-min-heapsize=8000000")
endif()
add_executable(osd_peers_test tests/osd_peers_test.cc src/osd/peers.cc)
target_include_directories(osd_peers_test BEFORE PRIVATE ${CMAKE_SOURCE_DIR}/tests/fake)
target_link_libraries(osd_peers_test PRIVATE nvosd_net ceph_osd_reuse GTest::gtest)
add_test(NAME osd_peers_test COMMAND osd_peers_test)
add_executable(osd_removal_test tests/osd_removal_test.cc)
target_link_libraries(osd_removal_test PRIVATE nvosd_osd nvosd_objclass GTest::gtest)
target_compile_definitions(osd_removal_test PRIVATE NVOSD_TEST_DATA="${CMAKE_SOURCE_DIR}/tests/data")
set_target_properties(osd_removal_test PROPERTIES ENABLE_EXPORTS ON)  # for class plugins
add_test(NAME osd_removal_test COMMAND osd_removal_test)
add_executable(osd_quiet_test tests/osd_quiet_test.cc)
target_link_libraries(osd_quiet_test PRIVATE nvosd_osd nvosd_objclass GTest::gtest)
set_target_properties(osd_quiet_test PROPERTIES ENABLE_EXPORTS ON)  # for class plugins
add_dependencies(osd_quiet_test nvosd_classes)
add_test(NAME osd_quiet_test COMMAND osd_quiet_test)
add_executable(osd_maps_test tests/osd_maps_test.cc)
target_link_libraries(osd_maps_test PRIVATE nvosd_osd nvosd_objclass GTest::gtest)
set_target_properties(osd_maps_test PROPERTIES ENABLE_EXPORTS ON)  # for class plugins
add_test(NAME osd_maps_test COMMAND osd_maps_test)
add_executable(osd_limits_test tests/osd_limits_test.cc)
target_link_libraries(osd_limits_test PRIVATE nvosd_osd nvosd_objclass GTest::gtest)
set_target_properties(osd_limits_test PROPERTIES ENABLE_EXPORTS ON)  # for class plugins
target_compile_definitions(osd_limits_test PRIVATE NVOSD_CLASS_DIR="${NVOSD_CLASS_DIR}")
add_test(NAME osd_limits_test COMMAND osd_limits_test)
add_executable(osd_classes_test tests/osd_classes_test.cc)
target_link_libraries(osd_classes_test PRIVATE nvosd_osd nvosd_objclass GTest::gtest)
set_target_properties(osd_classes_test PROPERTIES ENABLE_EXPORTS ON)  # for class plugins
target_compile_definitions(osd_classes_test PRIVATE NVOSD_CLASS_DIR="${NVOSD_CLASS_DIR}" NVOSD_CLASSES="${NVOSD_CLASS_NAMES}")
add_dependencies(osd_classes_test nvosd_classes)
add_test(NAME osd_classes_test COMMAND osd_classes_test)
# Every class finds in nvosd-osd itself what it calls (a test program can have more, or less).
add_test(NAME osd_class_symbols_test COMMAND ${CMAKE_SOURCE_DIR}/tests/osd_class_symbols_test.sh
  $<TARGET_FILE:nvosd-osd> ${NVOSD_CLASS_DIR} ${NVOSD_CLASSES})
# A Ceph without one of their sources is refused at configure.
add_test(NAME classes_cmake_test COMMAND ${CMAKE_SOURCE_DIR}/tests/classes_cmake_test.sh ${CMAKE_COMMAND} ${CEPH_SRC})
add_executable(osd_fence_test tests/osd_fence_test.cc)
target_include_directories(osd_fence_test PRIVATE ${CMAKE_SOURCE_DIR}/src)
target_link_libraries(osd_fence_test PRIVATE ceph_osd_reuse GTest::gtest)
add_test(NAME osd_fence_test COMMAND osd_fence_test)
add_executable(osd_mixed_test tests/osd_mixed_test.cc)
target_include_directories(osd_mixed_test PRIVATE ${CMAKE_SOURCE_DIR}/src)
target_link_libraries(osd_mixed_test PRIVATE ceph_osd_reuse GTest::gtest_main)
add_test(NAME osd_mixed_test COMMAND osd_mixed_test)
# The test cluster's scripts, against stubs of podman and ceph.
add_test(NAME scripts_test COMMAND ${CMAKE_SOURCE_DIR}/tests/scripts_test.sh)
add_test(NAME osd_options_test COMMAND ${CMAKE_SOURCE_DIR}/tests/osd_options_test.sh $<TARGET_FILE:nvosd-osd>)
add_test(NAME osd_hung_start_test COMMAND ${CMAKE_SOURCE_DIR}/tests/osd_hung_start_test.sh $<TARGET_FILE:nvosd-osd>)
add_executable(osd_watch_test tests/osd_watch_test.cc src/osd/watch.cc)
target_link_libraries(osd_watch_test PRIVATE nvosd_net nvosd_store ceph_osd_reuse GTest::gtest)
add_test(NAME osd_watch_test COMMAND osd_watch_test)
add_executable(client_test tests/client_test.cc)
target_link_libraries(client_test PRIVATE nvosd_client GTest::gtest)
add_test(NAME client_test COMMAND client_test)
add_executable(key_length_test tests/key_length_test.cc)  # bench/key-length
target_link_libraries(key_length_test PRIVATE GTest::gtest_main)
add_test(NAME key_length_test COMMAND key_length_test)
add_executable(version_test tests/version_test.cc)
target_link_libraries(version_test PRIVATE nvosd_version GTest::gtest_main)
target_compile_definitions(version_test PRIVATE NVOSD_TEST_PROJECT_VERSION="${PROJECT_VERSION}"
                                                   NVOSD_TEST_PRERELEASE="${NVOSD_PRERELEASE}")
add_test(NAME version_test COMMAND version_test)
add_test(NAME osd_version COMMAND nvosd-osd --version)
set_tests_properties(osd_version PROPERTIES PASS_REGULAR_EXPRESSION "^nvosd-osd ${NVOSD_VERSION_STRING} \\(")
# deploy/nvosd-deploy.sh, against stubs of podman and ceph.
add_test(NAME deploy_test COMMAND ${CMAKE_SOURCE_DIR}/deploy/test-deploy.sh)
# bench/kvcache: the parts that need no cluster. (test_rados_l2.py needs lmcache: by hand.)
find_package(Python3 COMPONENTS Interpreter)
if(Python3_FOUND)
  foreach(t kvbench ttft)
    add_test(NAME kvcache_${t}_test COMMAND ${Python3_EXECUTABLE} ${CMAKE_SOURCE_DIR}/bench/kvcache/test_${t}.py)
  endforeach()
endif()
add_executable(read-buffers bench/read-buffers/buffers.cc)
target_link_libraries(read-buffers PRIVATE aio pthread)
add_test(NAME read_buffers_test COMMAND ${CMAKE_SOURCE_DIR}/tests/read_buffers_test.sh $<TARGET_FILE:read-buffers> ${CMAKE_BINARY_DIR})
