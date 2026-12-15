#include "jobs.h"
#include "journal.h"
#include "scheduler.h"

#include <pthread.h>
#include <stdio.h>
#include <stdlib.h>
#include <string.h>
#include <time.h>

static pthread_mutex_t table_lock = PTHREAD_MUTEX_INITIALIZER;
static job_t **table = NULL;
static int table_size = 0;
static int next_number = 1;
static int journal_fd = -1;
static int replayed = 0;
static int (*send_kill)(int wid, const char *id) = NULL;

static int id_to_number(const char *id)
{
    const char *prefix = TEAM_PREFIX "-";
    size_t len = strlen(prefix);
    char *end = NULL;
    long n;

    if (id == NULL || strncmp(id, prefix, len) != 0)
        return -1;
    if (id[len] < '1' || id[len] > '9')
        return -1;
    n = strtol(id + len, &end, 10);
    if (*end != '\0' || n < 1 || n > 100000000)
        return -1;
    return (int)n;
}

static int table_put(job_t *j)
{
    if (j->number > table_size) {
        int new_size = table_size == 0 ? 64 : table_size;
        while (new_size < j->number)
            new_size *= 2;
        job_t **bigger = realloc(table, sizeof(job_t *) * new_size);
        if (bigger == NULL)
            return -1;
        for (int i = table_size; i < new_size; i++)
            bigger[i] = NULL;
        table = bigger;
        table_size = new_size;
    }
    table[j->number - 1] = j;
    if (j->number >= next_number)
        next_number = j->number + 1;
    return 0;
}

static job_t *table_get(int number)
{
    if (number < 1 || number > table_size)
        return NULL;
    return table[number - 1];
}

static job_t *new_job(int number, const char *command, int timeout, int priority)
{
    job_t *j = calloc(1, sizeof(job_t));
    if (j == NULL)
        return NULL;
    j->command = strdup(command);
    if (j->command == NULL) {
        free(j);
        return NULL;
    }
    j->number = number;
    snprintf(j->id, sizeof(j->id), "%s-%d", TEAM_PREFIX, number);
    j->timeout = timeout;
    j->priority = priority;
    j->submit_time = (long)time(NULL);
    j->state = J_QUEUED;
    j->detail = 0;
    j->worker = -1;
    j->next = NULL;
    return j;
}

int job_is_finished(job_state_t state)
{
    return state == J_DONE || state == J_KILLED_TIMEOUT ||
           state == J_KILLED_SIGNAL || state == J_CANCELLED;
}

void job_state_text(job_state_t state, int detail, char *buffer, int size)
{
    switch (state) {
    case J_QUEUED:
        snprintf(buffer, size, "QUEUED");
        break;
    case J_RUNNING:
        snprintf(buffer, size, "RUNNING");
        break;
    case J_DONE:
        snprintf(buffer, size, "DONE %d", detail);
        break;
    case J_KILLED_TIMEOUT:
        snprintf(buffer, size, "KILLED TIMEOUT");
        break;
    case J_KILLED_SIGNAL:
        snprintf(buffer, size, "KILLED SIGNAL %d", detail);
        break;
    case J_CANCELLED:
        snprintf(buffer, size, "CANCELLED");
        break;
    }
}

static int state_from_text(const char *text, job_state_t *state, int *detail)
{
    *detail = 0;
    if (strcmp(text, "QUEUED") == 0)
        *state = J_QUEUED;
    else if (strcmp(text, "RUNNING") == 0)
        *state = J_RUNNING;
    else if (sscanf(text, "DONE %d", detail) == 1)
        *state = J_DONE;
    else if (strcmp(text, "KILLED TIMEOUT") == 0)
        *state = J_KILLED_TIMEOUT;
    else if (sscanf(text, "KILLED SIGNAL %d", detail) == 1)
        *state = J_KILLED_SIGNAL;
    else if (strcmp(text, "CANCELLED") == 0)
        *state = J_CANCELLED;
    else
        return -1;
    return 0;
}

static int allowed(job_state_t from, job_state_t to)
{
    if (job_is_finished(from))
        return 0;
    if (from == J_QUEUED)
        return to == J_RUNNING || to == J_CANCELLED;
    if (from == J_RUNNING)
        return to != J_RUNNING;
    return 0;
}

static void apply(char *line)
{
    char id[JOB_ID_MAX];
    int timeout, priority, used = 0;
    job_state_t state;
    int detail;
    job_t *j;

    if (strncmp(line, "SUBMIT ", 7) == 0) {
        if (sscanf(line + 7, "%31s %d %d %n", id, &timeout, &priority, &used) != 3 || used == 0)
            return;
        int number = id_to_number(id);
        if (number < 0 || table_get(number) != NULL)
            return;
        j = new_job(number, line + 7 + used, timeout, priority);
        if (j != NULL && table_put(j) != 0) {
            free(j->command);
            free(j);
        }
        return;
    }

    if (strncmp(line, "STATE ", 6) == 0) {
        if (sscanf(line + 6, "%31s %n", id, &used) != 1 || used == 0)
            return;
        j = table_get(id_to_number(id));
        if (j == NULL || state_from_text(line + 6 + used, &state, &detail) != 0)
            return;
        j->state = state;
        j->detail = detail;
    }
}

int jobs_init(void)
{
    char line[JOURNAL_LINE];
    int r = journal_read_open(JOURNAL_FILE);
    while (journal_next(r, line, sizeof line) == 1) {
        apply(line);
        replayed++;
    }
    journal_read_close(r);

    journal_fd = journal_open(JOURNAL_FILE);
    if (journal_fd < 0) {
        perror("server: journal_open");
        return -1;
    }
    return 0;
}

void jobs_set_kill_hook(int (*kill_hook)(int wid, const char *id))
{
    send_kill = kill_hook;
}

job_t *job_create(const char *command, int timeout, int priority)
{
    char line[JOURNAL_LINE];
    job_t *j;

    pthread_mutex_lock(&table_lock);
    j = new_job(next_number, command, timeout, priority);
    if (j == NULL) {
        pthread_mutex_unlock(&table_lock);
        return NULL;
    }
    snprintf(line, sizeof line, "SUBMIT %s %d %d %s", j->id, timeout, priority, command);
    if (journal_append(journal_fd, line) != 0 || table_put(j) != 0) {
        pthread_mutex_unlock(&table_lock);
        fprintf(stderr, "server: could not journal %s\n", j->id);
        free(j->command);
        free(j);
        return NULL;
    }
    pthread_mutex_unlock(&table_lock);
    return j;
}

job_t *job_find(const char *id)
{
    job_t *j;
    pthread_mutex_lock(&table_lock);
    j = table_get(id_to_number(id));
    pthread_mutex_unlock(&table_lock);
    return j;
}

static int set_state_locked(job_t *j, job_state_t state, int detail)
{
    char line[128];
    char text[64];

    if (!allowed(j->state, state))
        return 0;
    job_state_text(state, detail, text, sizeof text);
    snprintf(line, sizeof line, "STATE %s %s", j->id, text);
    if (journal_append(journal_fd, line) != 0)
        fprintf(stderr, "server: journal write failed for %s\n", j->id);
    j->state = state;
    j->detail = detail;
    return 1;
}

int job_set_state(job_t *j, job_state_t state, int detail)
{
    int changed;
    pthread_mutex_lock(&table_lock);
    changed = set_state_locked(j, state, detail);
    pthread_mutex_unlock(&table_lock);
    return changed;
}

job_state_t job_get_state(job_t *j, int *detail)
{
    job_state_t state;
    pthread_mutex_lock(&table_lock);
    state = j->state;
    if (detail != NULL)
        *detail = j->detail;
    pthread_mutex_unlock(&table_lock);
    return state;
}

void job_set_worker(job_t *j, int wid)
{
    pthread_mutex_lock(&table_lock);
    j->worker = wid;
    pthread_mutex_unlock(&table_lock);
}

int job_get_worker(job_t *j)
{
    int wid;
    pthread_mutex_lock(&table_lock);
    wid = j->worker;
    pthread_mutex_unlock(&table_lock);
    return wid;
}

int job_send_kill(job_t *j)
{
    int wid = job_get_worker(j);
    if (wid < 0 || send_kill == NULL)
        return -1;
    return send_kill(wid, j->id);
}

int job_cancel(job_t *j)
{
    job_state_t old;

    pthread_mutex_lock(&table_lock);
    old = j->state;
    if (job_is_finished(old)) {
        pthread_mutex_unlock(&table_lock);
        return 0;
    }
    if (old == J_QUEUED)
        sched_remove(j->id);
    set_state_locked(j, J_CANCELLED, 0);
    pthread_mutex_unlock(&table_lock);

    if (old == J_RUNNING)
        job_send_kill(j);
    return 1;
}

void job_output_path(const job_t *j, char *buffer, int size)
{
    snprintf(buffer, size, "%s/%s.out", OUTPUT_DIR, j->id);
}

void jobs_recover(void)
{
    int requeued = 0, queued = 0;

    if (replayed > 0)
        printf("server: replayed %d journal lines, next id %s-%d\n",
               replayed, TEAM_PREFIX, next_number);

    for (int n = 1; n < next_number; n++) {
        job_t *j = table_get(n);
        if (j == NULL)
            continue;
        if (j->state == J_RUNNING) {
            job_set_worker(j, -1);
            job_set_state(j, J_QUEUED, 0);
            requeued++;
        }
        if (j->state == J_QUEUED) {
            sched_add(j);
            queued++;
        }
    }
    if (requeued > 0 || queued > 0)
        printf("server: recovery put %d jobs back in the queue (%d were RUNNING)\n",
               queued, requeued);
}

void jobs_worker_lost(int wid)
{
    for (int n = 1; ; n++) {
        job_t *j;
        int lost = 0;

        pthread_mutex_lock(&table_lock);
        if (n >= next_number) {
            pthread_mutex_unlock(&table_lock);
            break;
        }
        j = table_get(n);
        if (j != NULL && j->worker == wid && j->state == J_RUNNING) {
            j->worker = -1;
            lost = set_state_locked(j, J_QUEUED, 0);
        }
        pthread_mutex_unlock(&table_lock);

        if (lost) {
            printf("server: job %s lost its worker, back to QUEUED\n", j->id);
            sched_requeue(j);
        }
    }
}
