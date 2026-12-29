add_executable(nvosd-osd main.cc)
target_link_libraries(nvosd-osd PRIVATE nvosd_osd nvosd_objclass)
set_target_properties(nvosd-osd PROPERTIES ENABLE_EXPORTS ON)  # for class plugins
add_dependencies(nvosd-osd nvosd_classes)

# tcmalloc, as ceph-osd uses: with glibc malloc the reactor's allocations
# scatter as the daemon runs, and every CPU-bound step of a write gets
# 1.3-2.5x slower within minutes (QD1 replicated write 130 -> 145 us);
# with tcmalloc it holds at ~120 us, with less memory.
option(NVOSD_TCMALLOC "Link nvosd-osd with tcmalloc" ON)
if(NVOSD_TCMALLOC)
  find_library(TCMALLOC_LIB NAMES tcmalloc_minimal tcmalloc)
  if(TCMALLOC_LIB)
    target_link_libraries(nvosd-osd PRIVATE ${TCMALLOC_LIB})
    message(STATUS "nvosd-osd: tcmalloc ${TCMALLOC_LIB}")
  else()
    message(WARNING "tcmalloc not found: nvosd-osd uses the system malloc")
  endif()
endif()
