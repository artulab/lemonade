#include "lemon/cluster/pid_file.h"

#include <chrono>
#include <filesystem>
#include <fstream>
#include <thread>
#include "lemon/utils/path_utils.h"

#ifdef _WIN32
    #include <windows.h>
#else
    #include <csignal>
    #include <cerrno>
    #include <climits>
    #include <unistd.h>
    #ifdef __APPLE__
        #include <libproc.h>
    #endif
#endif

namespace fs = std::filesystem;

namespace lemon {
namespace cluster {

namespace {

std::string canonical(const std::string& path) {
    std::error_code ec;
    fs::path resolved = fs::weakly_canonical(utils::path_from_utf8(path), ec);
    return ec ? path : utils::path_to_utf8(resolved);
}

bool process_alive(int pid) {
#ifdef _WIN32
    HANDLE h = OpenProcess(PROCESS_QUERY_LIMITED_INFORMATION | SYNCHRONIZE, FALSE, static_cast<DWORD>(pid));
    if (!h) return false;
    const bool alive = WaitForSingleObject(h, 0) == WAIT_TIMEOUT;
    CloseHandle(h);
    return alive;
#else
    return ::kill(pid, 0) == 0 || errno == EPERM;
#endif
}

void terminate(int pid) {
#ifdef _WIN32
    HANDLE h = OpenProcess(PROCESS_TERMINATE | SYNCHRONIZE, FALSE, static_cast<DWORD>(pid));
    if (!h) return;
    TerminateProcess(h, 1);
    WaitForSingleObject(h, 5000);
    CloseHandle(h);
#else
    ::kill(pid, SIGTERM);
    const auto deadline = std::chrono::steady_clock::now() + std::chrono::seconds(5);
    while (process_alive(pid) && std::chrono::steady_clock::now() < deadline) {
        std::this_thread::sleep_for(std::chrono::milliseconds(50));
    }
    if (process_alive(pid)) {
        ::kill(pid, SIGKILL);
    }
#endif
}

} // namespace

std::string process_executable(int pid) {
    if (pid <= 0) return "";
#ifdef _WIN32
    HANDLE h = OpenProcess(PROCESS_QUERY_LIMITED_INFORMATION, FALSE, static_cast<DWORD>(pid));
    if (!h) return "";
    char buffer[MAX_PATH];
    DWORD size = MAX_PATH;
    std::string path = QueryFullProcessImageNameA(h, 0, buffer, &size) ? std::string(buffer, size) : "";
    CloseHandle(h);
    return path.empty() ? path : canonical(path);
#elif defined(__APPLE__)
    char buffer[PROC_PIDPATHINFO_MAXSIZE];
    return proc_pidpath(pid, buffer, sizeof(buffer)) > 0 ? canonical(buffer) : "";
#else
    char buffer[PATH_MAX];
    const std::string link = "/proc/" + std::to_string(pid) + "/exe";
    const ssize_t len = readlink(link.c_str(), buffer, sizeof(buffer) - 1);
    if (len <= 0) return "";
    buffer[len] = '\0';
    return canonical(buffer);
#endif
}

void write_pid_file(const std::string& path, int pid, const std::string& executable) {
    if (path.empty()) return;
    std::error_code ec;
    fs::create_directories(utils::path_from_utf8(path).parent_path(), ec);
    std::ofstream out(utils::path_from_utf8(path), std::ios::trunc);
    out << pid << "\n" << canonical(executable) << "\n";
}

void remove_pid_file(const std::string& path) {
    if (path.empty()) return;
    std::error_code ec;
    fs::remove(utils::path_from_utf8(path), ec);
}

bool stop_stale_process(const std::string& path) {
    if (path.empty()) return false;
    std::ifstream in(utils::path_from_utf8(path));
    int pid = 0;
    std::string executable;
    if (!(in >> pid) || !(in >> std::ws && std::getline(in, executable))) {
        in.close();
        remove_pid_file(path);
        return false;
    }
    in.close();
    bool stopped = false;
    if (pid > 0 && process_alive(pid) && !executable.empty() &&
        process_executable(pid) == executable) {
        terminate(pid);
        stopped = true;
    }
    remove_pid_file(path);
    return stopped;
}

} // namespace cluster
} // namespace lemon
