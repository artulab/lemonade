#pragma once

namespace lemon {
namespace cluster {

// lemond runs in this mode, as a hidden subcommand, to tie a child's lifetime
// to its own on platforms where the OS cannot (macOS has no parent-death
// signal). Usage: lemond --supervise-child [--pid-file PATH] -- PROGRAM [ARGS...]
constexpr const char* kSuperviseChildFlag = "--supervise-child";

// Starts PROGRAM and waits. Stops it when this process's parent exits or when
// this process gets SIGTERM, SIGINT or SIGHUP. Returns PROGRAM's exit code,
// 128 + signal when it was killed by a signal, or 127 when it could not start.
// POSIX only; returns 1 on Windows, which uses a job object instead.
int run_child_supervisor(int argc, char** argv);

} // namespace cluster
} // namespace lemon
