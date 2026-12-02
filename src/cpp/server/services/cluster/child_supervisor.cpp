#include "lemon/cluster/child_supervisor.h"

#include <cstdio>
#include <string>
#include <vector>
#include "lemon/cluster/pid_file.h"

#ifndef _WIN32
    #include <csignal>
    #include <cerrno>
    #include <spawn.h>
    #include <sys/wait.h>
    #include <time.h>
    #include <unistd.h>

extern char** environ;
#endif

namespace lemon {
namespace cluster {

#ifdef _WIN32

int run_child_supervisor(int, char**) {
    std::fprintf(stderr, "%s is not available on Windows\n", kSuperviseChildFlag);
    return 1;
}

#else

namespace {

volatile sig_atomic_t g_stop_requested = 0;

void request_stop(int) {
    g_stop_requested = 1;
}

void sleep_ms(long ms) {
    timespec ts{ms / 1000, (ms % 1000) * 1000000L};
    nanosleep(&ts, nullptr);
}

int exit_code(int status) {
    if (WIFEXITED(status)) return WEXITSTATUS(status);
    if (WIFSIGNALED(status)) return 128 + WTERMSIG(status);
    return 1;
}

// SIGTERM first so the child can release its port and GPU, SIGKILL after 5 s.
int stop_child(pid_t child) {
    ::kill(child, SIGTERM);
    int status = 0;
    for (int i = 0; i < 100; ++i) {
        if (waitpid(child, &status, WNOHANG) == child) return exit_code(status);
        sleep_ms(50);
    }
    ::kill(child, SIGKILL);
    while (waitpid(child, &status, 0) < 0 && errno == EINTR) {
    }
    return exit_code(status);
}

} // namespace

int run_child_supervisor(int argc, char** argv) {
    std::string pid_file;
    int i = 2;
    if (i + 1 < argc && std::string(argv[i]) == "--pid-file") {
        pid_file = argv[i + 1];
        i += 2;
    }
    if (i >= argc || std::string(argv[i]) != "--" || i + 1 >= argc) {
        std::fprintf(stderr, "usage: lemond %s [--pid-file PATH] -- PROGRAM [ARGS...]\n",
                     kSuperviseChildFlag);
        return 2;
    }
    const std::string program = argv[i + 1];
    std::vector<char*> child_argv(argv + i + 1, argv + argc);
    child_argv.push_back(nullptr);

    const pid_t parent = getppid();
    struct sigaction action {};
    action.sa_handler = request_stop;
    sigemptyset(&action.sa_mask);
    for (int sig : {SIGTERM, SIGINT, SIGHUP}) {
        sigaction(sig, &action, nullptr);
    }

    pid_t child = 0;
    if (posix_spawnp(&child, program.c_str(), nullptr, nullptr, child_argv.data(), environ) != 0) {
        std::fprintf(stderr, "could not start %s\n", program.c_str());
        return 127;
    }
    // posix_spawnp returns after the exec, so the child already runs PROGRAM.
    const std::string executable = process_executable(child);
    write_pid_file(pid_file, child, executable.empty() ? program : executable);

    // The parent's exit reparents this process, so a changed parent id is the
    // portable parent-death signal.
    int code = 1;
    int status = 0;
    while (true) {
        const pid_t done = waitpid(child, &status, WNOHANG);
        if (done == child) {
            code = exit_code(status);
            break;
        }
        if (g_stop_requested || getppid() != parent) {
            code = stop_child(child);
            break;
        }
        sleep_ms(100);
    }
    remove_pid_file(pid_file);
    return code;
}

#endif

} // namespace cluster
} // namespace lemon
