cmake_minimum_required(VERSION 3.25)
project(nvosd CXX C)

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

add_compile_options(-Wall -Wextra -Wno-unused-parameter -Wno-unknown-pragmas)

add_subdirectory(tools/probe)
