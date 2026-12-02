#pragma once

#ifdef _WIN32
#include <winsock2.h>
#include <windows.h>

namespace lemon {
namespace utils {

// Puts this process in a job object that kills every remaining member when the
// last handle closes, so child processes (llama-server, ggml-rpc-server) end
// when this process exits for any reason: graceful quit, crash, taskkill or
// uninstall. ProcessManager never passes CREATE_BREAKAWAY_FROM_JOB, so every
// child inherits the job. The handle is deliberately never closed.
inline void kill_children_on_exit() {
    static HANDLE job = nullptr;
    if (job) return;
    job = CreateJobObjectA(nullptr, nullptr);
    if (!job) return;

    JOBOBJECT_EXTENDED_LIMIT_INFORMATION jeli = {};
    jeli.BasicLimitInformation.LimitFlags = JOB_OBJECT_LIMIT_KILL_ON_JOB_CLOSE;
    SetInformationJobObject(job, JobObjectExtendedLimitInformation, &jeli, sizeof(jeli));
    AssignProcessToJobObject(job, GetCurrentProcess());
}

} // namespace utils
} // namespace lemon
#endif
