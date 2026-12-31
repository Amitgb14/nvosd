#include "osd/oob_window.h"

#ifdef NVOSD_RDMA

#include <cstring>
#include <vector>

#include "ofi_rma/ofi_rma.h"

namespace nvosd::oob {
namespace {
struct OfiWindow : Window {
  explicit OfiWindow(size_t size) : mem(size) {}
  ~OfiWindow() override { ofi_rma_ep_close(ep); }
  int open(const std::string& provider, const std::string& node, std::string* err) {
    ofi_rma_config c;
    ofi_rma_config_init(&c);
    c.provider = provider.c_str();
    if (!node.empty()) c.node = node.c_str();
    c.progress_thread = true;  // (some providers place what comes only while they are asked)
    char why[512] = "";
    int r = ofi_rma_ep_open(&c, &ep, why, sizeof why);
    if (r == 0) r = ofi_rma_window_register(ep, mem.data(), mem.size(), nullptr, OFI_RMA_REMOTE_WRITE, &w);
    if (r < 0) *err = "cannot lend memory with libfabric's provider " + provider + ": " + (*why ? why : strerror(-r));
    return r;
  }
  char* data() override { return mem.data(); }
  size_t size() const override { return mem.size(); }
  std::string token(size_t off, size_t len) override {
    char b[OFI_RMA_TOKEN_MAX];
    return ofi_rma_window_token(ep, &w, off, len, b, sizeof b) > 0 ? b : "";
  }
  void sync() override { ofi_rma_ep_sync(ep); }
  void revoke() override { ofi_rma_window_deregister(ep, w.id); }
  std::vector<char> mem;
  ofi_rma_ep* ep = nullptr;
  ofi_rma_window w{};
};
}  // namespace
std::unique_ptr<Window> Window::open(const std::string& provider, const std::string& node, size_t size, std::string* err) {
  auto w = std::make_unique<OfiWindow>(size);
  if (w->open(provider, node, err) < 0) return nullptr;
  return w;
}
}  // namespace nvosd::oob

#else

namespace nvosd::oob {
std::unique_ptr<Window> Window::open(const std::string&, const std::string&, size_t, std::string* err) {
  *err = "built without RDMA (cmake -DNVOSD_RDMA=ON, with libfabric-devel)";
  return nullptr;
}
}  // namespace nvosd::oob

#endif
