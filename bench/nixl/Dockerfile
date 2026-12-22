# Client build and run environment: the Ceph v21.2.0 image (librados) plus a
# compiler. rados/ is copied from third_party/ceph by bench.sh.
FROM quay.io/ceph/ceph:v21.2.0
RUN dnf -y install --setopt=install_weak_deps=False gcc-c++ git cmake libaio-devel python3-pip python3-devel patch \
 && pip3 install meson ninja pybind11
COPY rados /usr/include/rados
RUN ln -sf librados.so.2 /usr/lib64/librados.so
