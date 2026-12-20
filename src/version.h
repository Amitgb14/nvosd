#pragma once

namespace nvosd {

// The release number, from project(VERSION) in CMakeLists.txt: "0.1.0".
const char* version_number();

// The release number and the commit built from: "0.1.0 (1a43bd2b29)".
// The commit ends in "-dirty" when src/, tools/ or CMakeLists.txt had
// uncommitted changes, and is "unknown" outside a git checkout.
const char* version();

}  // namespace nvosd
