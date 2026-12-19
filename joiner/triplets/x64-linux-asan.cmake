# Dependencies built with the same sanitizers as the asan presets. Abseil's
# container layout differs under ASan, so mixing instrumented and
# uninstrumented builds aborts at runtime.
set(VCPKG_TARGET_ARCHITECTURE x64)
set(VCPKG_CRT_LINKAGE dynamic)
set(VCPKG_LIBRARY_LINKAGE static)
set(VCPKG_CMAKE_SYSTEM_NAME Linux)
set(VCPKG_C_FLAGS "-fsanitize=address,undefined -fno-omit-frame-pointer")
set(VCPKG_CXX_FLAGS "-fsanitize=address,undefined -fno-omit-frame-pointer")
set(VCPKG_LINKER_FLAGS "-fsanitize=address,undefined")
