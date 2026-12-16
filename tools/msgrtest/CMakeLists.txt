add_executable(nvosd-msgr-server server.cc)
target_link_libraries(nvosd-msgr-server PRIVATE nvosd_net)
add_executable(nvosd-msgr-client client.cc)
target_link_libraries(nvosd-msgr-client PRIVATE ceph_deps)
