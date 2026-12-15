#ifndef JOBS_H
#define JOBS_H

#define TEAM_PREFIX "T12"

#define JOB_ID_MAX 32
#define JOURNAL_FILE "jobs.log"
#define OUTPUT_DIR "out"

typedef enum {
    J_QUEUED,
    J_RUNNING,
    J_DONE,
    J_KILLED_TIMEOUT,
    J_KILLED_SIGNAL,
    J_CANCELLED
} job_state_t;

typedef struct job {
    char id[JOB_ID_MAX];
    int number;
    char *command;
    int timeout;
    int priority;
    long submit_time;
    job_state_t state;
    int detail;
    int worker;
    struct job *next;
} job_t;

int jobs_init(void);
void jobs_set_kill_hook(int (*kill_hook)(int wid, const char *id));

job_t *job_create(const char *command, int timeout, int priority);
job_t *job_find(const char *id);

int job_set_state(job_t *j, job_state_t state, int detail);
job_state_t job_get_state(job_t *j, int *detail);
void job_set_worker(job_t *j, int wid);
int job_get_worker(job_t *j);
int job_send_kill(job_t *j);

int job_is_finished(job_state_t state);
void job_state_text(job_state_t state, int detail, char *buffer, int size);

int job_cancel(job_t *j);

void job_output_path(const job_t *j, char *buffer, int size);

void jobs_recover(void);
void jobs_worker_lost(int wid);

#endif
