// Until nvosd-osd has cls_get_object_info() (#169): cls_rgw does not load without it. It uses what it gets only for
// the text of log lines, so zeros do for a measurement. Not for anything else.
class object_info_t;
alignas(64) static char nothing[4096];
const object_info_t& cls_get_object_info(void*) { return reinterpret_cast<const object_info_t&>(nothing); }
