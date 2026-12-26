#pragma once
#include "commands.hpp"

// Internal interface between the two guest DSOs. Only EGL can change which
// thread owns the single GLES context.
extern "C" bool vxGlControl(vx::graphics::Cmd cmd, vx::u32 width = 0, vx::u32 height = 0) noexcept;
extern "C" void vxGlCurrent(bool current) noexcept;
