# For the scripts here: where things are, as absolute paths (cluster.sh changes its directory), and which images.
R=$(cd "$H/../.." && pwd); export WORK=$(realpath -ms "${WORK:-$R/build/model-load}") IMG=${IMG:-quay.io/ceph/ceph:v21.2.0}
[[ $WORK$R != *[[:space:]]* ]] || { echo "a path with a space in it does not work here: $WORK, $R"; exit 2; }
export FIO_IMG=${FIO_IMG:-localhost/nvload-fio:$(tr -c 'A-Za-z0-9_.\n-' - <<<"${IMG##*:}")}   # prepare.sh builds it
# lock_work [NAME]: one at a time in $WORK: a cluster (lock), and a whole run (run.lock). What is started here and stays (containers, OSDs, FUSE programs) must hold neither these
# nor one of the caller's: close_fds.
lock_work() { mkdir -p $WORK; exec {LOCKFD}>$WORK/${1:-lock}; flock -n $LOCKFD || { echo "another run is using $WORK"; exit 97; }; }
close_fds() { local f; for f in /proc/$BASHPID/fd/*; do f=${f##*/}; ((f < 3 || f == 255)) || eval "exec $f>&-"; done; }
podman() { ( close_fds; exec podman "$@" ); }
