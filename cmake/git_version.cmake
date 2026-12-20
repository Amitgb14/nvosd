# Writes OUT, a header with the commit nvosd is built from, for
# src/version.cc. Run on every build (cmake -DSRC=... -DOUT=... -P this);
# OUT is rewritten only when the commit changes, so an unchanged build
# recompiles nothing. "-dirty": src/, tools/ or CMakeLists.txt have
# uncommitted changes. "unknown": not built from a git checkout.
execute_process(COMMAND git -C "${SRC}" rev-parse --short=10 HEAD
                OUTPUT_VARIABLE commit RESULT_VARIABLE r
                OUTPUT_STRIP_TRAILING_WHITESPACE ERROR_QUIET)
if(NOT r EQUAL 0 OR commit STREQUAL "")
  set(commit unknown)
else()
  execute_process(COMMAND git -C "${SRC}" status --porcelain --untracked-files=no
                          -- src tools CMakeLists.txt
                  OUTPUT_VARIABLE changes ERROR_QUIET)
  if(NOT changes STREQUAL "")
    set(commit "${commit}-dirty")
  endif()
endif()
set(text "#define NVOSD_GIT_COMMIT \"${commit}\"\n")
set(old "")
if(EXISTS "${OUT}")
  file(READ "${OUT}" old)
endif()
if(NOT old STREQUAL text)
  file(WRITE "${OUT}" "${text}")
endif()
