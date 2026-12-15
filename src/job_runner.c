#define _POSIX_C_SOURCE 200809L

#include "job_runner.h"

#include <unistd.h>
#include <stdlib.h>
#include <string.h>
#include <errno.h>
#include <fcntl.h>
#include <signal.h>
#include <sys/wait.h>

static void reset_job(Job *job)
{
    memset(job, 0, sizeof(*job));
    job->pid = -1;
    job->output_fd = -1;
    job->exit_code = -1;
}

int start_job(Job *job, const char *job_id, int timeout,
              const char *command)
{
    int pipefd[2];
    int flags;
    int output_store_fd;

    if (job == NULL || job_id == NULL || command == NULL || timeout <= 0 ||
        strlen(job_id) >= JOB_ID_LEN) {
        errno = EINVAL;
        return -1;
    }

    reset_job(job);

    job->output_file = tmpfile();
    if (job->output_file == NULL) {
        perror("tmpfile");
        return -1;
    }

    output_store_fd = fileno(job->output_file);
    flags = fcntl(output_store_fd, F_GETFD);
    if (flags == -1 || fcntl(output_store_fd, F_SETFD, flags | FD_CLOEXEC) == -1) {
        perror("fcntl output file");
        fclose(job->output_file);
        job->output_file = NULL;
        return -1;
    }

    if (pipe(pipefd) == -1) {
        perror("pipe");
        fclose(job->output_file);
        job->output_file = NULL;
        return -1;
    }

    if (fcntl(pipefd[0], F_SETFD, FD_CLOEXEC) == -1) {
        perror("fcntl pipe cloexec");
        close(pipefd[0]);
        close(pipefd[1]);
        fclose(job->output_file);
        job->output_file = NULL;
        return -1;
    }

    flags = fcntl(pipefd[0], F_GETFL);
    if (flags == -1 || fcntl(pipefd[0], F_SETFL, flags | O_NONBLOCK) == -1) {
        perror("fcntl pipe");
        close(pipefd[0]);
        close(pipefd[1]);
        fclose(job->output_file);
        job->output_file = NULL;
        return -1;
    }

    if (clock_gettime(CLOCK_MONOTONIC, &job->start_time) == -1) {
        perror("clock_gettime");
        close(pipefd[0]);
        close(pipefd[1]);
        fclose(job->output_file);
        job->output_file = NULL;
        return -1;
    }

    pid_t pid = fork();
    if (pid == -1) {
        perror("fork");
        close(pipefd[0]);
        close(pipefd[1]);
        fclose(job->output_file);
        job->output_file = NULL;
        return -1;
    }

    if (pid == 0) {
        if (setpgid(0, 0) == -1) {
            _exit(127);
        }

        close(pipefd[0]);
        close(output_store_fd);

        if (dup2(pipefd[1], STDOUT_FILENO) == -1 ||
            dup2(pipefd[1], STDERR_FILENO) == -1) {
            _exit(127);
        }

        close(pipefd[1]);
        execl("/bin/sh", "sh", "-c", command, (char *)NULL);
        _exit(127);
    }

    if (setpgid(pid, pid) == -1 && errno != EACCES && errno != ESRCH) {
        int saved_errno = errno;
        kill(pid, SIGKILL);
        while (waitpid(pid, NULL, 0) == -1 && errno == EINTR) {
        }
        close(pipefd[0]);
        close(pipefd[1]);
        fclose(job->output_file);
        job->output_file = NULL;
        errno = saved_errno;
        perror("setpgid");
        return -1;
    }

    close(pipefd[1]);

    job->active = 1;
    job->child_reaped = 0;
    snprintf(job->job_id, sizeof(job->job_id), "%s", job_id);
    job->pid = pid;
    job->timeout = timeout;
    job->output_fd = pipefd[0];
    job->output_size = 0;
    job->state = JOB_RUNNING;
    job->exit_code = -1;
    job->term_signal = 0;

    return 0;
}

int drain_job_output(Job *job)
{
    char buffer[4096];

    if (job == NULL || job->output_fd < 0) {
        return 0;
    }

    for (;;) {
        ssize_t count = read(job->output_fd, buffer, sizeof(buffer));

        if (count > 0) {
            size_t written = fwrite(buffer, 1, (size_t)count, job->output_file);
            if (written != (size_t)count) {
                perror("fwrite output");
                return -1;
            }
            job->output_size += count;
        } else if (count == 0) {
            close(job->output_fd);
            job->output_fd = -1;
            return 1;
        } else if (errno == EINTR) {
            continue;
        } else if (errno == EAGAIN || errno == EWOULDBLOCK) {
            return 0;
        } else {
            perror("read job output");
            return -1;
        }
    }
}

int check_job(Job *job)
{
    int status;
    pid_t result;

    if (job == NULL || !job->active) {
        return -1;
    }

    if (job->child_reaped) {
        return 1;
    }

    do {
        result = waitpid(job->pid, &status, WNOHANG);
    } while (result == -1 && errno == EINTR);

    if (result == 0) {
        return 0;
    }

    if (result == -1) {
        perror("waitpid");
        return -1;
    }

    job->child_reaped = 1;

    if (WIFEXITED(status)) {
        job->exit_code = WEXITSTATUS(status);
        if (job->state == JOB_RUNNING) {
            job->state = JOB_DONE;
        }
    } else if (WIFSIGNALED(status)) {
        job->term_signal = WTERMSIG(status);
        if (job->state == JOB_RUNNING) {
            job->state = JOB_KILLED;
        }
    }

    /* The shell may have left background descendants holding the output pipe. */
    if (kill(-job->pid, SIGKILL) == -1 && errno != ESRCH) {
        perror("kill remaining process group");
    }

    return 1;
}

static double elapsed_seconds(const struct timespec *start,
                              const struct timespec *now)
{
    return (double)(now->tv_sec - start->tv_sec) +
           (double)(now->tv_nsec - start->tv_nsec) / 1e9;
}

int check_timeout(Job *job)
{
    struct timespec now;

    if (job == NULL || !job->active || job->state != JOB_RUNNING ||
        job->child_reaped) {
        return 0;
    }

    if (clock_gettime(CLOCK_MONOTONIC, &now) == -1) {
        perror("clock_gettime");
        return -1;
    }

    if (elapsed_seconds(&job->start_time, &now) < job->timeout) {
        return 0;
    }

    if (kill(-job->pid, SIGKILL) == -1) {
        if (errno == ESRCH) {
            return 0;
        }
        perror("kill timeout");
        return -1;
    }

    job->state = JOB_TIMEOUT;
    return 1;
}

int cancel_job(Job *job)
{
    if (job == NULL || !job->active || job->state != JOB_RUNNING ||
        job->child_reaped) {
        return 0;
    }

    if (kill(-job->pid, SIGKILL) == -1) {
        if (errno == ESRCH) {
            return 0;
        }
        perror("kill cancel");
        return -1;
    }

    job->state = JOB_CANCELLED;
    return 1;
}

int job_is_complete(const Job *job)
{
    return job != NULL && job->active && job->child_reaped &&
           job->output_fd == -1;
}

void force_kill_job(Job *job)
{
    if (job == NULL || !job->active) {
        return;
    }

    job->state = JOB_KILLED;
    job->term_signal = SIGKILL;
    (void)kill(-job->pid, SIGKILL);

    if (!job->child_reaped) {
        while (waitpid(job->pid, NULL, 0) == -1 && errno == EINTR) {
        }
        job->child_reaped = 1;
    }

    (void)kill(-job->pid, SIGKILL);

    if (job->output_fd >= 0) {
        char buffer[4096];
        for (;;) {
            ssize_t count = read(job->output_fd, buffer, sizeof(buffer));
            if (count > 0) {
                size_t written = fwrite(buffer, 1, (size_t)count, job->output_file);
                if (written == (size_t)count) {
                    job->output_size += count;
                }
            } else if (count == 0) {
                break;
            } else if (errno == EINTR) {
                continue;
            } else {
                break;
            }
        }
        close(job->output_fd);
        job->output_fd = -1;
    }
}

void cleanup_job(Job *job)
{
    if (job == NULL) {
        return;
    }

    if (job->output_fd >= 0) {
        close(job->output_fd);
    }
    if (job->output_file != NULL) {
        fclose(job->output_file);
    }
    reset_job(job);
}