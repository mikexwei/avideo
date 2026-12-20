// Keep the signed LaunchAgent alive as the responsible app for its Python child.
#include <spawn.h>
#include <sys/wait.h>
#include <errno.h>
#include <stdio.h>

extern char **environ;

int main(void) {
    char *args[] = {".venv/bin/python", "-m", "core.service_manager", "consumer", "--supervisor", NULL};
    pid_t pid;
    int status;
    int error = posix_spawn(&pid, args[0], NULL, NULL, args, environ);
    if (error) {
        errno = error;
        perror("AVideo Consumer");
        return 1;
    }
    while (waitpid(pid, &status, 0) == -1)
        if (errno != EINTR) return 1;
    return WIFEXITED(status) ? WEXITSTATUS(status) : 1;
}
