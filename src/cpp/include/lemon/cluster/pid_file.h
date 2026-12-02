#pragma once

#include <string>

namespace lemon {
namespace cluster {

// Records a process this worker started, with the executable it runs, so a
// later lemond can stop it if it outlived the worker that started it.
void write_pid_file(const std::string& path, int pid, const std::string& executable);

void remove_pid_file(const std::string& path);

// Stops the process a pid file names if it is still running and still runs
// the recorded executable, so a recycled pid is never touched. Removes the
// file. Returns true when a process was stopped.
bool stop_stale_process(const std::string& path);

// The executable a running process was started from; empty when unknown.
std::string process_executable(int pid);

} // namespace cluster
} // namespace lemon
