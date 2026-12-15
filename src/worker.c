#define _POSIX_C_SOURCE 200809L

#include "job_runner.h"

#include <stdio.h>
#include <stdlib.h>
#include <string.h>
#include <errno.h>
#include <limits.h>
#include <unistd.h>
#include <signal.h>
#include <poll.h>
#include <fcntl.h>
#include <sys/socket.h>
#include <netdb.h>

#define INPUT_CAP 65536
#define COMMAND_CAP 8192
#define IO_TIMEOUT_MS 500

static volatile sig_atomic_t stop_requested = 0;

static void handle_stop(int sig)
{
    (void)sig;
    stop_requested = 1;
}

static int parse_positive_int(const char *text, int max_value, int *value)
{
    char *end = NULL;
    long parsed;

    errno = 0;
    parsed = strtol(text, &end, 10);
    if (errno != 0 || end == text || *end != '\0' ||
        parsed <= 0 || parsed > max_value) {
        return -1;
    }

    *value = (int)parsed;
    return 0;
}

static int connect_to_server(const char *host, const char *port)
{
    struct addrinfo hints;
    struct addrinfo *addresses = NULL;
    struct addrinfo *address;
    int socket_fd = -1;
    int result;

    memset(&hints, 0, sizeof(hints));
    hints.ai_family = AF_UNSPEC;
    hints.ai_socktype = SOCK_STREAM;

    result = getaddrinfo(host, port, &hints, &addresses);
    if (result != 0) {
        fprintf(stderr, "getaddrinfo: %s\n", gai_strerror(result));
        return -1;
    }

    for (address = addresses; address != NULL; address = address->ai_next) {
        socket_fd = socket(address->ai_family, address->ai_socktype,
                           address->ai_protocol);
        if (socket_fd == -1) {
            continue;
        }

        if (connect(socket_fd, address->ai_addr, address->ai_addrlen) == 0) {
            break;
        }

        close(socket_fd);
        socket_fd = -1;
    }

    freeaddrinfo(addresses);

    if (socket_fd == -1) {
        perror("connect");
    }

    return socket_fd;
}

static int send_all(int socket_fd, const void *data, size_t length,
                    int timeout_ms)
{
    const char *cursor = data;
    size_t sent = 0;

    while (sent < length) {
        ssize_t count = send(socket_fd, cursor + sent, length - sent,
                             MSG_DONTWAIT | MSG_NOSIGNAL);

        if (count > 0) {
            sent += (size_t)count;
            continue;
        }

        if (count == -1 && errno == EINTR) {
            if (stop_requested) {
                return -1;
            }
            continue;
        }

        if (count == -1 && (errno == EAGAIN || errno == EWOULDBLOCK)) {
            struct pollfd pfd = {
                .fd = socket_fd,
                .events = POLLOUT
            };
            int ready = poll(&pfd, 1, timeout_ms);

            if (ready > 0 && (pfd.revents & POLLOUT)) {
                continue;
            }
            if (ready == -1 && errno == EINTR && !stop_requested) {
                continue;
            }
            return -1;
        }

        return -1;
    }

    return 0;
}

static int send_line(int socket_fd, const char *line)
{
    return send_all(socket_fd, line, strlen(line), IO_TIMEOUT_MS);
}

static int send_job_result(int socket_fd, Job *job, int timeout_ms)
{
    char header[256];
    const char *status_name;
    int status_value = 0;
    size_t header_length;
    char buffer[4096];
    off_t remaining;

    switch (job->state) {
        case JOB_DONE:
            status_name = "DONE";
            status_value = job->exit_code;
            break;
        case JOB_KILLED:
            status_name = "KILLED_SIGNAL";
            status_value = job->term_signal;
            break;
        case JOB_TIMEOUT:
            status_name = "KILLED_TIMEOUT";
            break;
        case JOB_CANCELLED:
            status_name = "CANCELLED";
            break;
        default:
            errno = EINVAL;
            return -1;
    }

    if (fflush(job->output_file) == EOF ||
        fseeko(job->output_file, 0, SEEK_SET) == -1) {
        perror("prepare job output");
        return -1;
    }

    int written = snprintf(header, sizeof(header),
                           "RESULT %s %s %d %lld\n",
                           job->job_id, status_name, status_value,
                           (long long)job->output_size);
    if (written < 0 || (size_t)written >= sizeof(header)) {
        errno = EOVERFLOW;
        return -1;
    }

    header_length = (size_t)written;
    if (send_all(socket_fd, header, header_length, timeout_ms) == -1) {
        return -1;
    }

    remaining = job->output_size;
    while (remaining > 0) {
        size_t wanted = remaining < (off_t)sizeof(buffer)
                            ? (size_t)remaining : sizeof(buffer);
        size_t count = fread(buffer, 1, wanted, job->output_file);

        if (count == 0) {
            if (ferror(job->output_file)) {
                perror("read stored output");
            } else {
                fprintf(stderr, "Unexpected end of stored output\n");
            }
            return -1;
        }

        if (send_all(socket_fd, buffer, count, timeout_ms) == -1) {
            return -1;
        }

        remaining -= (off_t)count;
    }

    /* A separator after the exact-length output payload. */
    return send_all(socket_fd, "\n", 1, timeout_ms);
}

static Job *find_job(Job jobs[], int k, const char *job_id)
{
    for (int i = 0; i < k; i++) {
        if (jobs[i].active && strcmp(jobs[i].job_id, job_id) == 0) {
            return &jobs[i];
        }
    }
    return NULL;
}

static Job *find_free_slot(Job jobs[], int k)
{
    for (int i = 0; i < k; i++) {
        if (!jobs[i].active) {
            return &jobs[i];
        }
    }
    return NULL;
}

static int handle_server_line(int socket_fd, Job jobs[], int k, char *line)
{
    if (strncmp(line, "RUN ", 4) == 0) {
        char *job_id = line + 4;
        char *separator = strchr(job_id, ' ');
        char *timeout_text;
        char *command;
        int timeout;
        Job *slot;
        char error_line[256];

        if (separator == NULL) {
            return send_line(socket_fd, "ERROR BAD_RUN\n");
        }
        *separator = '\0';
        timeout_text = separator + 1;
        separator = strchr(timeout_text, ' ');
        if (separator == NULL) {
            return send_line(socket_fd, "ERROR BAD_RUN\n");
        }
        *separator = '\0';
        command = separator + 1;

        if (job_id[0] == '\0' || strlen(job_id) >= JOB_ID_LEN ||
            command[0] == '\0' ||
            parse_positive_int(timeout_text, INT_MAX, &timeout) == -1) {
            return send_line(socket_fd, "ERROR BAD_RUN\n");
        }

        if (find_job(jobs, k, job_id) != NULL) {
            snprintf(error_line, sizeof(error_line), "ERROR DUPLICATE_JOB %s\n",
                     job_id);
            return send_line(socket_fd, error_line);
        }

        slot = find_free_slot(jobs, k);
        if (slot == NULL) {
            return send_line(socket_fd, "ERROR WORKER_BUSY\n");
        }

        if (start_job(slot, job_id, timeout, command) == -1) {
            snprintf(error_line, sizeof(error_line), "ERROR START_FAILED %s\n",
                     job_id);
            return send_line(socket_fd, error_line);
        }

        fprintf(stderr, "Started job %s (PID %d)\n", job_id, (int)slot->pid);
        return 0;
    }

    if (strncmp(line, "CANCEL ", 7) == 0) {
        const char *job_id = line + 7;
        Job *job = find_job(jobs, k, job_id);

        if (job == NULL) {
            char error_line[256];
            snprintf(error_line, sizeof(error_line), "ERROR UNKNOWN_JOB %s\n",
                     job_id);
            return send_line(socket_fd, error_line);
        }

        if (check_job(job) == -1) {
            return -1;
        }
        return cancel_job(job) < 0 ? -1 : 0;
    }

    if (strcmp(line, "SHUTDOWN") == 0) {
        stop_requested = 1;
        return 0;
    }

    if (strcmp(line, "PING") == 0) {
        return send_line(socket_fd, "PONG\n");
    }

    return send_line(socket_fd, "ERROR UNKNOWN_COMMAND\n");
}

static int receive_messages(int socket_fd, Job jobs[], int k,
                            char input[INPUT_CAP], size_t *used)
{
    char chunk[4096];

    for (;;) {
        ssize_t count = recv(socket_fd, chunk, sizeof(chunk), MSG_DONTWAIT);

        if (count > 0) {
            if (*used + (size_t)count >= INPUT_CAP) {
                fprintf(stderr, "Worker input buffer is full\n");
                return -1;
            }
            memcpy(input + *used, chunk, (size_t)count);
            *used += (size_t)count;
        } else if (count == 0) {
            return -1;
        } else if (errno == EINTR) {
            if (stop_requested) {
                return 0;
            }
            continue;
        } else if (errno == EAGAIN || errno == EWOULDBLOCK) {
            break;
        } else {
            perror("recv");
            return -1;
        }

        /* Process complete lines after each recv, freeing input space. */
        for (;;) {
            char *newline = memchr(input, '\n', *used);
            if (newline == NULL) {
                break;
            }

            size_t line_length = (size_t)(newline - input);
            if (line_length > 0 && input[line_length - 1] == '\r') {
                line_length--;
            }
            input[line_length] = '\0';

            if (handle_server_line(socket_fd, jobs, k, input) == -1) {
                return -1;
            }

            size_t consumed = (size_t)(newline - input) + 1;
            memmove(input, input + consumed, *used - consumed);
            *used -= consumed;
        }
    }

    return 0;
}

static void shutdown_jobs(Job jobs[], int k, int socket_fd, int can_report)
{
    /* First kill and reap every running job. */
    for (int i = 0; i < k; i++) {
        if (jobs[i].active) {
            force_kill_job(&jobs[i]);
        }
    }

    /* Then make a best-effort status report. Never wait indefinitely. */
    if (can_report && socket_fd >= 0) {
        for (int i = 0; i < k; i++) {
            if (jobs[i].active) {
                char line[256];
                int n = snprintf(line, sizeof(line),
                                 "RESULT %s KILLED_SIGNAL 9 0\n\n",
                                 jobs[i].job_id);
                if (n < 0 || (size_t)n >= sizeof(line) ||
                    send_all(socket_fd, line, (size_t)n, 150) == -1) {
                    break;
                }
            }
        }
    }

    for (int i = 0; i < k; i++) {
        if (jobs[i].active) {
            cleanup_job(&jobs[i]);
        }
    }
}

int main(int argc, char *argv[])
{
    int k = 1;
    int socket_fd;
    struct sigaction sa;
    Job *jobs = NULL;
    struct pollfd *pollfds = NULL;
    char hello[64];
    char input[INPUT_CAP];
    size_t input_used = 0;
    int connected = 1;

    if (argc != 3 && argc != 4) {
        fprintf(stderr, "Usage: %s <server_ip> <port> [K]\n", argv[0]);
        return 1;
    }

    if (argc == 4 && parse_positive_int(argv[3], INT_MAX, &k) == -1) {
        fprintf(stderr, "K must be a positive integer\n");
        return 1;
    }

    jobs = calloc((size_t)k, sizeof(*jobs));
    pollfds = calloc((size_t)k + 1, sizeof(*pollfds));
    if (jobs == NULL || pollfds == NULL) {
        perror("allocate worker slots");
        free(jobs);
        free(pollfds);
        return 1;
    }

    memset(&sa, 0, sizeof(sa));
    sa.sa_handler = handle_stop;
    sigemptyset(&sa.sa_mask);
    sa.sa_flags = 0;
    if (sigaction(SIGTERM, &sa, NULL) == -1 ||
        sigaction(SIGINT, &sa, NULL) == -1) {
        perror("sigaction");
        return 1;
    }

    socket_fd = connect_to_server(argv[1], argv[2]);
    if (socket_fd == -1) {
        free(jobs);
        free(pollfds);
        return 1;
    }

    if (fcntl(socket_fd, F_SETFD, FD_CLOEXEC) == -1) {
        perror("fcntl socket");
        close(socket_fd);
        free(jobs);
        free(pollfds);
        return 1;
    }

    snprintf(hello, sizeof(hello), "HELLO %d\n", k);
    if (send_line(socket_fd, hello) == -1) {
        perror("send HELLO");
        close(socket_fd);
        free(jobs);
        free(pollfds);
        return 1;
    }

    printf("worker: connected to %s:%s, K=%d\n", argv[1], argv[2], k);
    fflush(stdout);

    while (connected && !stop_requested) {
        nfds_t count = 1;

        pollfds[0].fd = socket_fd;
        pollfds[0].events = POLLIN;
        pollfds[0].revents = 0;

        for (int i = 0; i < k; i++) {
            if (jobs[i].active && jobs[i].output_fd >= 0) {
                pollfds[count].fd = jobs[i].output_fd;
                pollfds[count].events = POLLIN | POLLHUP;
                pollfds[count].revents = 0;
                count++;
            }
        }

        int ready = poll(pollfds, count, 100);
        if (ready == -1) {
            if (errno == EINTR) {
                continue;
            }
            perror("poll");
            connected = 0;
            break;
        }

        if (pollfds[0].revents & POLLIN) {
            if (receive_messages(socket_fd, jobs, k, input, &input_used) == -1) {
                connected = 0;
                break;
            }
        }

        if (pollfds[0].revents & (POLLERR | POLLHUP | POLLNVAL)) {
            connected = 0;
            break;
        }

        for (int i = 0; i < k; i++) {
            if (!jobs[i].active) {
                continue;
            }

            if (jobs[i].output_fd >= 0 && drain_job_output(&jobs[i]) == -1) {
                connected = 0;
                break;
            }

            int child_status = check_job(&jobs[i]);
            if (child_status == -1) {
                connected = 0;
                break;
            }

            if (!jobs[i].child_reaped && check_timeout(&jobs[i]) == -1) {
                connected = 0;
                break;
            }

            if (job_is_complete(&jobs[i])) {
                if (send_job_result(socket_fd, &jobs[i], IO_TIMEOUT_MS) == -1) {
                    connected = 0;
                    break;
                }

                fprintf(stderr, "Finished job %s\n", jobs[i].job_id);
                cleanup_job(&jobs[i]);
            }
        }
    }

    shutdown_jobs(jobs, k, socket_fd, connected && stop_requested);
    close(socket_fd);
    free(jobs);
    free(pollfds);

    if (!connected && !stop_requested) {
        fprintf(stderr, "Server connection lost; worker stopped its jobs\n");
        return 1;
    }

    return 0;
}