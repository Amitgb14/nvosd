# The object classes nvosd-osd loads (libcls_*.so), all in NVOSD_CLASS_DIR; their names are
# in NVOSD_CLASSES (NVOSD_CLASS_NAMES: with spaces). rbd and lock are those of the Ceph build. The rest is what Ceph's S3
# gateway (radosgw) calls. Ceph makes three of them (rgw, rgw_gc, otp) only with the whole
# gateway, which needs far more packages, so they are compiled here, from its unchanged
# sources. The lists are those of ceph/src/cls/CMakeLists.txt (v21.2.0): compare them when
# third_party/ceph moves to another version. osd_classes_test loads every one.
set(NVOSD_CLASS_DIR ${CMAKE_BINARY_DIR}/classes)
set(NVOSD_CLASSES rbd lock)
set(_json common/ceph_json.cc)
set(_class_rgw cls/rgw/cls_rgw.cc cls/rgw/cls_rgw_ops.cc cls/rgw/cls_rgw_types.cc ${_json})
set(_class_rgw_gc cls/rgw_gc/cls_rgw_gc.cc cls/queue/cls_queue_src.cc ${_json})
set(_class_user cls/user/cls_user.cc)
set(_class_version cls/version/cls_version.cc)
set(_class_refcount cls/refcount/cls_refcount.cc cls/refcount/cls_refcount_ops.cc ${_json})
set(_class_log cls/log/cls_log.cc)
set(_class_timeindex cls/timeindex/cls_timeindex.cc)
set(_class_queue cls/queue/cls_queue.cc cls/queue/cls_queue_src.cc ${_json})
set(_class_2pc_queue cls/2pc_queue/cls_2pc_queue.cc cls/queue/cls_queue_src.cc ${_json})
set(_class_fifo cls/fifo/cls_fifo.cc)
set(_class_otp cls/otp/cls_otp.cc)
set(_build rgw rgw_gc user version refcount log timeindex queue 2pc_queue fifo otp)

# (Before anything is compiled, and all of them at once.)
set(_missing "")
foreach(c IN LISTS _build)
  foreach(f IN LISTS _class_${c})
    if(NOT EXISTS ${CEPH_SRC}/src/${f})
      string(APPEND _missing "\n  class ${c}: src/${f}")
    endif()
  endforeach()
endforeach()
if(_missing)
  message(FATAL_ERROR "The Ceph source in ${CEPH_SRC} does not have these files of the object classes "
    "for S3:${_missing}\nnvosd builds them as Ceph v21.2.0 does. For another version, change the lists in "
    "cmake/classes.cmake to those of its src/cls/CMakeLists.txt.")
endif()

find_path(LIBOATH_INCLUDE_DIR liboath/oath.h)
find_library(LIBOATH_LIBRARY oath)
if(NOT LIBOATH_INCLUDE_DIR OR NOT LIBOATH_LIBRARY)
  message(WARNING "liboath not found (liboath-devel): built without the object class otp. "
    "S3 works, but not multi-factor deletes")
  list(REMOVE_ITEM _build otp)
endif()

add_custom_target(nvosd_classes ALL)
foreach(c IN LISTS _build)
  list(TRANSFORM _class_${c} PREPEND ${CEPH_SRC}/src/)
  add_library(cls_${c} SHARED ${_class_${c}})
  # As Ceph's: what they do not have themselves they find in nvosd-osd, the cls_* functions
  # and libceph-common.
  target_include_directories(cls_${c} PRIVATE
    $<TARGET_PROPERTY:ceph_deps,INTERFACE_INCLUDE_DIRECTORIES> ${CEPH_SRC}/src/rgw/driver/rados ${CEPH_SRC}/src/rgw)
  target_include_directories(cls_${c} SYSTEM PRIVATE $<TARGET_PROPERTY:ceph_deps,INTERFACE_SYSTEM_INCLUDE_DIRECTORIES>)
  target_compile_definitions(cls_${c} PRIVATE $<TARGET_PROPERTY:ceph_deps,INTERFACE_COMPILE_DEFINITIONS>)
  target_compile_options(cls_${c} PRIVATE $<TARGET_PROPERTY:ceph_deps,INTERFACE_COMPILE_OPTIONS> -w)
  set_target_properties(cls_${c} PROPERTIES CXX_VISIBILITY_PRESET hidden
    LIBRARY_OUTPUT_DIRECTORY ${NVOSD_CLASS_DIR})
  add_dependencies(nvosd_classes cls_${c})
endforeach()
target_link_libraries(cls_rgw PRIVATE ${CEPH_BUILD}/lib/libfmt.a)
target_link_libraries(cls_fifo PRIVATE ${CEPH_BUILD}/lib/libfmt.a)
if(TARGET cls_otp)
  target_include_directories(cls_otp PRIVATE ${LIBOATH_INCLUDE_DIR})
  target_link_libraries(cls_otp PRIVATE ${LIBOATH_LIBRARY})
endif()
file(MAKE_DIRECTORY ${NVOSD_CLASS_DIR})
foreach(c rbd lock)
  file(CREATE_LINK ${CEPH_BUILD}/lib/libcls_${c}.so ${NVOSD_CLASS_DIR}/libcls_${c}.so SYMBOLIC)
endforeach()
list(APPEND NVOSD_CLASSES ${_build})
list(JOIN NVOSD_CLASSES " " NVOSD_CLASS_NAMES)
