add_executable(nvosd-bench main.cc)
target_link_libraries(nvosd-bench PRIVATE nvosd_client)
add_executable(nvosd-op-cost op_cost.cc)
target_link_libraries(nvosd-op-cost PRIVATE nvosd_osd nvosd_objclass)
set_target_properties(nvosd-op-cost PROPERTIES ENABLE_EXPORTS ON)  # for class plugins
if(NVOSD_TCMALLOC AND TCMALLOC_LIB)  # as nvosd-osd (tools/osd)
  target_link_libraries(nvosd-op-cost PRIVATE ${TCMALLOC_LIB})
endif()
