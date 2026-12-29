add_executable(nvosd-store main.cc)
target_link_libraries(nvosd-store PRIVATE nvosd_maps nvosd_store nvosd_rt)
