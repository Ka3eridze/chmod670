#define _POSIX_C_SOURCE 200809L

#include "protocol.h"
#include "jobs.h"
#include "scheduler.h"

#include <errno.h>
#include <fcntl.h>
#include <netinet/in.h>
#include <pthread.h>
#include <semaphore.h>
#include <signal.h>
#include <stdio.h>
#include <stdlib.h>
#include <string.h>
#include <sys/socket.h>
#include <sys/stat.h>
#include <unistd.h>

#define POOL_SIZE 16
#define MAX_COOKS 1024
#define SHELF_SIZE 64
#define MAX_WORKERS 64

struct shelf {
    sem_t empty, full, mutex;
    int in, out;
    int slot[SHELF_SIZE];
};

struct worker_conn {
    int used;
    int wid;
    int fd;
};

static struct shelf store;
static struct shelf *s = &store;

static pthread_mutex_t workers_lock = PTHREAD_MUTEX_INITIALIZER;
static struct worker_conn workers[MAX_WORKERS];
static int next_wid = 1;

static pthread_mutex_t cooks_lock = PTHREAD_MUTEX_INITIALIZER;
static int free_cooks = 0;
static int all_cooks = 0;

static int listen_fd = -1;

static void on_term(int sig)
{
    const char msg[] = "server: shutting down\n";
    ssize_t r;
    (void)sig;
    r = write(STDOUT_FILENO, msg, sizeof msg - 1);
    (void)r;
    close(listen_fd);
    _exit(0);
}

static void shelf_put(int c)
{
    sem_wait(&s->empty);
    sem_wait(&s->mutex);
    s->slot[s->in] = c;
    s->in = (s->in + 1) % SHELF_SIZE;
    sem_post(&s->mutex);
    sem_post(&s->full);
}

static int shelf_take(void)
{
    int c;
    sem_wait(&s->full);
    sem_wait(&s->mutex);
    c = s->slot[s->out];
    s->out = (s->out + 1) % SHELF_SIZE;
    sem_post(&s->mutex);
    sem_post(&s->empty);
    return c;
}

static int send_text(int fd, const char *text)
{
    size_t len = strlen(text);
    return proto_send_all(fd, text, len) == (ssize_t)len ? 0 : -1;
}

static int worker_send(int wid, const char *line)
{
    int rc = -1;
    pthread_mutex_lock(&workers_lock);
    for (int i = 0; i < MAX_WORKERS; i++) {
        if (workers[i].used && workers[i].wid == wid) {
            rc = send_text(workers[i].fd, line);
            break;
        }
    }
    pthread_mutex_unlock(&workers_lock);
    return rc;
}

static int send_job(int wid, job_t *j)
{
    char line[PROTO_MAX_LINE + 64];

    snprintf(line, sizeof line, "RUN %s %d %s\n", j->id, j->timeout, j->command);
    if (worker_send(wid, line) != 0) {
        printf("server: could not send job %s to worker %d\n", j->id, wid);
        fflush(stdout);
        return -1;
    }
    printf("server: job %s sent to worker %d\n", j->id, wid);
    fflush(stdout);
    return 0;
}

static int send_kill(int wid, const char *id)
{
    char line[64];
    snprintf(line, sizeof line, "CANCEL %s\n", id);
    return worker_send(wid, line);
}

static void do_submit(int c, char *args)
{
    int timeout, priority, used = 0;
    char reply[64];
    job_t *j;

    if (sscanf(args, "%d %d %n", &timeout, &priority, &used) != 2 || used == 0 ||
        timeout < 1 || priority < 0 || priority > 9 || args[used] == '\0') {
        send_text(c, "ERR BAD_REQUEST\n");
        return;
    }
    j = job_create(args + used, timeout, priority);
    if (j == NULL) {
        send_text(c, "ERR INTERNAL\n");
        return;
    }
    printf("server: job %s accepted: %s (timeout %d, priority %d)\n",
           j->id, j->command, timeout, priority);
    fflush(stdout);
    sched_add(j);
    snprintf(reply, sizeof reply, "OK %s\n", j->id);
    send_text(c, reply);
}

static void do_status(int c, const char *id)
{
    char reply[128], text[64];
    int detail;
    job_t *j = job_find(id);

    if (j == NULL) {
        snprintf(reply, sizeof reply, "ERR UNKNOWN %s\n", id);
    } else {
        job_state_t state = job_get_state(j, &detail);
        job_state_text(state, detail, text, sizeof text);
        snprintf(reply, sizeof reply, "STATE %s %s\n", id, text);
    }
    send_text(c, reply);
}

static void do_cancel(int c, const char *id)
{
    char reply[128];
    job_t *j = job_find(id);

    if (j == NULL)
        snprintf(reply, sizeof reply, "ERR UNKNOWN %s\n", id);
    else if (job_cancel(j)) {
        snprintf(reply, sizeof reply, "CANCELLED %s\n", id);
        printf("server: job %s cancelled\n", id);
        fflush(stdout);
    } else
        snprintf(reply, sizeof reply, "ALREADY_FINISHED %s\n", id);
    send_text(c, reply);
}

static void do_fetch(int c, const char *id)
{
    char reply[128], path[128], buffer[4096];
    job_t *j = job_find(id);
    off_t size = 0;
    int fd;

    if (j == NULL) {
        snprintf(reply, sizeof reply, "ERR UNKNOWN %s\n", id);
        send_text(c, reply);
        return;
    }
    if (!job_is_finished(job_get_state(j, NULL))) {
        snprintf(reply, sizeof reply, "ERR NOT_FINISHED %s\n", id);
        send_text(c, reply);
        return;
    }

    job_output_path(j, path, sizeof path);
    fd = open(path, O_RDONLY);
    if (fd >= 0) {
        size = lseek(fd, 0, SEEK_END);
        lseek(fd, 0, SEEK_SET);
        if (size < 0)
            size = 0;
    }
    snprintf(reply, sizeof reply, "DATA %lld\n", (long long)size);
    if (send_text(c, reply) == 0) {
        off_t left = size;
        while (left > 0) {
            ssize_t n = read(fd, buffer, sizeof buffer);
            if (n <= 0)
                break;
            if (proto_send_all(c, buffer, (size_t)n) != n)
                break;
            left -= n;
        }
    }
    if (fd >= 0)
        close(fd);
}

static int good_id(const char *id)
{
    return id[0] != '\0' && strlen(id) < JOB_ID_MAX && strchr(id, ' ') == NULL;
}

static void serve_client(int c, char *line)
{
    printf("server: client connected: %s\n", line);
    fflush(stdout);

    if (strncmp(line, "SUBMIT ", 7) == 0)
        do_submit(c, line + 7);
    else if (strncmp(line, "STATUS ", 7) == 0 && good_id(line + 7))
        do_status(c, line + 7);
    else if (strncmp(line, "CANCEL ", 7) == 0 && good_id(line + 7))
        do_cancel(c, line + 7);
    else if (strncmp(line, "FETCH ", 6) == 0 && good_id(line + 6))
        do_fetch(c, line + 6);
    else
        send_text(c, "ERR BAD_REQUEST\n");
}

static int save_output(int c, job_t *j, long size)
{
    char path[128], buffer[4096];
    int fd = -1;

    if (j != NULL) {
        job_output_path(j, path, sizeof path);
        fd = open(path, O_WRONLY | O_CREAT | O_TRUNC, 0644);
    }
    while (size > 0) {
        size_t chunk = size > (long)sizeof buffer ? sizeof buffer : (size_t)size;
        if (proto_read_exact(c, buffer, chunk) != 0) {
            if (fd >= 0)
                close(fd);
            return -1;
        }
        if (fd >= 0 && write(fd, buffer, chunk) != (ssize_t)chunk) {
            close(fd);
            fd = -1;
        }
        size -= (long)chunk;
    }
    if (fd >= 0) {
        fsync(fd);
        close(fd);
    }
    return proto_read_exact(c, buffer, 1);
}

static int handle_result(int c, int wid, char *args)
{
    char id[JOB_ID_MAX], status[32], text[64];
    int value;
    long size;
    job_state_t state;
    job_t *j;

    if (sscanf(args, "%31s %31s %d %ld", id, status, &value, &size) != 4 || size < 0)
        return -1;

    j = job_find(id);
    if (save_output(c, j, size) != 0)
        return -1;

    if (strcmp(status, "DONE") == 0)
        state = J_DONE;
    else if (strcmp(status, "KILLED_TIMEOUT") == 0)
        state = J_KILLED_TIMEOUT;
    else if (strcmp(status, "KILLED_SIGNAL") == 0)
        state = J_KILLED_SIGNAL;
    else
        state = J_CANCELLED;

    if (j != NULL && job_set_state(j, state, value)) {
        job_state_text(state, value, text, sizeof text);
        printf("server: job %s finished on worker %d: %s\n", id, wid, text);
    } else {
        printf("server: worker %d reported %s %s (state kept)\n", wid, id, status);
    }
    fflush(stdout);
    sched_slot_release(wid);
    return 0;
}

static void serve_worker(int c, int K)
{
    char line[PROTO_MAX_LINE + 1];
    int wid = -1;

    pthread_mutex_lock(&workers_lock);
    for (int i = 0; i < MAX_WORKERS; i++) {
        if (!workers[i].used) {
            workers[i].used = 1;
            workers[i].wid = next_wid++;
            workers[i].fd = c;
            wid = workers[i].wid;
            break;
        }
    }
    pthread_mutex_unlock(&workers_lock);

    if (wid >= 0 && sched_worker_add(wid, K) != 0) {
        pthread_mutex_lock(&workers_lock);
        for (int i = 0; i < MAX_WORKERS; i++)
            if (workers[i].used && workers[i].wid == wid)
                workers[i].used = 0;
        pthread_mutex_unlock(&workers_lock);
        wid = -1;
    }
    if (wid < 0) {
        printf("server: too many workers, connection refused\n");
        fflush(stdout);
        return;
    }
    printf("server: worker %d connected, K=%d\n", wid, K);
    fflush(stdout);

    while (proto_read_line(c, line, sizeof line) >= 0) {
        if (strncmp(line, "RESULT ", 7) == 0) {
            if (handle_result(c, wid, line + 7) != 0)
                break;
        } else if (strncmp(line, "ERROR START_FAILED ", 19) == 0) {
            job_t *j = job_find(line + 19);
            if (j != NULL && job_set_state(j, J_QUEUED, 0)) {
                job_set_worker(j, -1);
                sched_requeue(j);
            }
            sched_slot_release(wid);
        } else if (line[0] != '\0') {
            printf("server: worker %d says: %s\n", wid, line);
            fflush(stdout);
        }
    }

    pthread_mutex_lock(&workers_lock);
    for (int i = 0; i < MAX_WORKERS; i++)
        if (workers[i].used && workers[i].wid == wid)
            workers[i].used = 0;
    pthread_mutex_unlock(&workers_lock);

    sched_worker_remove(wid);
    printf("server: worker %d disconnected\n", wid);
    fflush(stdout);
    jobs_worker_lost(wid);
}

static void *cook(void *arg)
{
    char line[PROTO_MAX_LINE + 1];
    int K;
    (void)arg;

    while (1) {
        int c = shelf_take();
        if (proto_read_line(c, line, sizeof line) >= 0) {
            if (sscanf(line, "HELLO %d", &K) == 1 && K > 0)
                serve_worker(c, K);
            else
                serve_client(c, line);
        }
        close(c);

        pthread_mutex_lock(&cooks_lock);
        free_cooks++;
        pthread_mutex_unlock(&cooks_lock);
    }
    return NULL;
}

static void hand_to_cook(int c)
{
    pthread_t t;
    int hire = 0;
    int number = 0;

    pthread_mutex_lock(&cooks_lock);
    if (free_cooks > 0) {
        free_cooks--;
    } else if (all_cooks < MAX_COOKS) {
        all_cooks++;
        number = all_cooks;
        hire = 1;
    }
    pthread_mutex_unlock(&cooks_lock);

    if (hire) {
        if (pthread_create(&t, NULL, cook, NULL) != 0) {
            pthread_mutex_lock(&cooks_lock);
            all_cooks--;
            pthread_mutex_unlock(&cooks_lock);
        } else {
            printf("server: all cooks busy, hired cook %d\n", number);
            fflush(stdout);
        }
    }
    shelf_put(c);
}

static int open_listen(int port)
{
    struct sockaddr_in addr;
    int one = 1;
    int fd = socket(AF_INET, SOCK_STREAM, 0);

    if (fd < 0) {
        perror("socket");
        return -1;
    }
    setsockopt(fd, SOL_SOCKET, SO_REUSEADDR, &one, sizeof one);

    memset(&addr, 0, sizeof addr);
    addr.sin_family = AF_INET;
    addr.sin_addr.s_addr = htonl(INADDR_ANY);
    addr.sin_port = htons(port);

    if (bind(fd, (struct sockaddr *)&addr, sizeof addr) < 0) {
        perror("bind");
        close(fd);
        return -1;
    }
    if (listen(fd, 64) < 0) {
        perror("listen");
        close(fd);
        return -1;
    }
    return fd;
}

int main(int argc, char *argv[])
{
    struct sigaction sa;
    pthread_t cooks[POOL_SIZE];
    int port;

    if (argc != 2 || (port = atoi(argv[1])) <= 0 || port > 65535) {
        fprintf(stderr, "Usage: %s <port>\n", argv[0]);
        return 1;
    }

    signal(SIGPIPE, SIG_IGN);
    mkdir(OUTPUT_DIR, 0755);

    sched_init();
    if (getenv("SCHED_TRACE") != NULL)
        sched_set_trace(stdout);

    if (jobs_init() != 0)
        return 1;
    jobs_set_kill_hook(send_kill);

    listen_fd = open_listen(port);
    if (listen_fd < 0)
        return 1;

    memset(&sa, 0, sizeof sa);
    sa.sa_handler = on_term;
    sigemptyset(&sa.sa_mask);
    sigaction(SIGTERM, &sa, NULL);
    sigaction(SIGINT, &sa, NULL);

    printf("server: listening on port %d\n", port);
    fflush(stdout);

    jobs_recover();
    if (sched_dispatcher_start(send_job) != 0) {
        fprintf(stderr, "server: cannot start dispatcher\n");
        return 1;
    }

    sem_init(&s->empty, 0, SHELF_SIZE);
    sem_init(&s->full, 0, 0);
    sem_init(&s->mutex, 0, 1);
    s->in = 0;
    s->out = 0;
    for (int i = 0; i < POOL_SIZE; i++)
        pthread_create(&cooks[i], NULL, cook, NULL);
    free_cooks = POOL_SIZE;
    all_cooks = POOL_SIZE;

    while (1) {
        int c = accept(listen_fd, NULL, NULL);
        if (c < 0) {
            if (errno == EINTR)
                continue;
            perror("accept");
            continue;
        }
        hand_to_cook(c);
    }
    return 0;
}