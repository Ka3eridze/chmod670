#ifndef JOB_RUNNER_H
#define JOB_RUNNER_H

#include <sys/types.h>
#include <time.h>
#include <stdio.h>

#define JOB_ID_LEN 64

typedef enum {
    JOB_RUNNING,
    JOB_DONE,
    JOB_KILLED,
    JOB_TIMEOUT,
    JOB_CANCELLED
} JobState;

typedef struct {
    int active;
    int child_reaped;
    char job_id[JOB_ID_LEN];
    pid_t pid;
    int timeout;
    int output_fd;
    FILE *output_file;
    off_t output_size;
    JobState state;
    int exit_code;
    int term_signal;
    struct timespec start_time;
} Job;

int start_job(Job *job, const char *job_id, int timeout,
              const char *command);
int drain_job_output(Job *job);
int check_job(Job *job);
int check_timeout(Job *job);
int cancel_job(Job *job);
int job_is_complete(const Job *job);
void cleanup_job(Job *job);
void force_kill_job(Job *job);

#endif
