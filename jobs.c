/*
    Modified for junban in 2026 by junban contributors.
    Task Spooler - a task queue system for the unix user
    Copyright (C) 2007-2013  Lluís Batlle i Rossell

    Please find the license in the provided COPYING file.
*/
#include <stdlib.h>
#include <unistd.h>
#include <stdio.h>
#include <string.h>
#include <sys/time.h>
#include <time.h>
#include <signal.h>
#include <math.h>
#include "main.h"

static struct Job *firstjob = 0;

/* The totals. The server sets max_slots, the CPUs, from total_cpus()
 * whenever it wakes. junban treats the GPU as one device a job uses alone;
 * it does not assign devices, so it never counts more than one. */
int max_slots = 1;
int max_gpus = 1;

/* A job without -c asks for every CPU. No job takes more than the total,
 * so one that asks for at least that much takes them all and runs alone.
 * What a job takes is worked out from the total each time, never stored,
 * so a new total applies to every job, running or queued, at once. */
int job_takes_all(const struct Job *job)
{
    return job->cpus_unspecified || job->num_slots > max_slots;
}

int job_cpus(const struct Job *job)
{
    return job_takes_all(job) ? max_slots : job->num_slots;
}

/* What the running jobs take. This may exceed a lowered total until enough
 * of them end. */
static void in_use(int *cpus, int *gpus)
{
    const struct Job *p;
    *cpus = *gpus = 0;
    for (p = firstjob; p; p = p->next)
        if (p->state == RUNNING) {
            *cpus += job_cpus(p);
            *gpus += p->num_gpus;
        }
}

/* Globals */
static struct Job *first_finished_job = 0;
static int jobids = 0;
int max_jobs;

static int build_order(struct Job ***out);
static void shortage(const struct Job *job, struct Job *const *order, int nq,
                     int *ahead, int *short_cpus, int *short_gpus);


static void send_list_line(int s, const char * str)
{
    struct msg m;

    /* Message */
    m.type = LIST_LINE;
    m.u.size = strlen(str) + 1;

    send_msg(s, &m);

    /* Send the line */
    send_bytes(s, str, m.u.size);
}

static struct Job * findjob(int jobid)
{
    struct Job *p;

    /* Show Queued or Running jobs */
    p = firstjob;
    while(p != 0)
    {
        if (p->jobid == jobid)
            return p;
        p = p->next;
    }

    return 0;
}

static int count_not_finished_jobs()
{
    int count=0;
    struct Job *p;

    /* Show Queued or Running jobs */
    p = firstjob;
    while(p != 0)
    {
        ++count;
        p = p->next;
    }
    return count;
}

void s_mark_job_running(int jobid)
{
    struct Job *p;
    p = findjob(jobid);
    if (!p)
        error("Cannot mark the jobid %i RUNNING.", jobid);
    p->state = RUNNING;
    p->started_at = monotime();
}

const char * jstate2string(enum Jobstate s)
{
    const char * jobstate;
    switch(s)
    {
        case QUEUED:
            jobstate = "queued";
            break;
        case RUNNING:
            jobstate = "running";
            break;
        case FINISHED:
            jobstate = "finished";
            break;
        case HOLDING_CLIENT:
            jobstate = "queue-full";
            break;
        default:
            jobstate = "unknown";
            break;
    }
    return jobstate;
}

int s_has_jobs(void)
{
    return firstjob != NULL;
}

static void send_view(int socket, const struct Job *job)
{
    struct msg message = {0};
    struct Job_view view;
    job_view(job, &view);
    message.type = SNAPSHOT_ROW;
    message.u.max_slots = max_slots;
    send_msg(socket, &message);
    send_bytes(socket, (const char *)&view, sizeof(view));
}

void s_snapshot(int socket, int all)
{
    struct Job *p, **order = NULL, *finished[20];
    struct msg end = {0};
    int nq, count = 0, limit = all ? 20 : 5;
    for (p = firstjob; p; p = p->next)
        if (p->state == RUNNING) send_view(socket, p);
    nq = build_order(&order);
    for (int i = 0; i < nq; ++i)
        send_view(socket, order[i]);
    free(order);
    /* Listings show only the newest 20 of the kept results. */
    for (p = first_finished_job; p; p = p->next)
        finished[count++ % 20] = p;
    for (int i = count - 1; i >= 0 && i >= count - 20 && limit; --i, --limit)
        send_view(socket, finished[i % 20]);
    end.type = SNAPSHOT_END;
    end.u.snapshot_end.max_slots = max_slots;
    end.u.snapshot_end.next_jobid = jobids;
    end.u.snapshot_end.max_gpus = max_gpus;
    send_msg(socket, &end);
}

void s_wait_notice(int socket, int jobid)
{
    struct Job *job = findjob(jobid), *p, **order = NULL;
    struct msg end = {0};
    char line[512], timing[128], cpus[32];
    struct Job_view queued;
    int nq, ahead = 0, short_cpus = 0, short_gpus = 0;
    if (!job || job->state != QUEUED || job->kill_requested) return;
    nq = build_order(&order);
    shortage(job, order, nq, &ahead, &short_cpus, &short_gpus);
    free(order);
    job_view(job, &queued);
    view_cpus(&queued, cpus, sizeof(cpus));
    snprintf(line, sizeof(line), "id=%d queued, cpus=%s, gpus=%d, %d ahead, waiting for %s\n",
             jobid, cpus, queued.gpus, ahead,
             short_cpus && short_gpus ? "cpus and gpus" : short_gpus ? "gpus" : "cpus");
    send_list_line(socket, line);
    for (p = firstjob; p; p = p->next) {
        struct Job_view view;
        if (p->state != RUNNING) continue;
        job_view(p, &view);
        view_fields(&view, timing, sizeof(timing));
        view_cpus(&view, cpus, sizeof(cpus));
        snprintf(line, sizeof(line), "  running id=%d dir=%s cpus=%s gpus=%d %s\n",
                 p->jobid, view.label, cpus, view.gpus, timing);
        send_list_line(socket, line);
    }
    end.type = NOTICE_END;
    send_msg(socket, &end);
}

static struct Job * newjobptr()
{
    struct Job *p;

    if (firstjob == 0)
    {
        firstjob = (struct Job *) malloc(sizeof(*firstjob));
        firstjob->next = 0;
        firstjob->command = 0;
        return firstjob;
    }

    p = firstjob;
    while(p->next != 0)
        p = p->next;

    p->next = (struct Job *) malloc(sizeof(*p));
    p->next->next = 0;
    p->next->command = 0;

    return p->next;
}

/* Returns job id or -1 on error */
/* Read a NUL-terminated string of size bytes into a new buffer, or leave
 * *dst NULL for size 0. Returns 0 if the client went away. */
static int recv_string(int s, int size, char **dst)
{
    if (size <= 0) return 1;
    if (!(*dst = malloc((size_t)size)))
        error("Cannot allocate memory in s_newjob (%i)", size);
    if (recv_bytes(s, *dst, size) != size) return 0;
    (*dst)[size - 1] = '\0';
    return 1;
}

int s_newjob(int s, struct msg *m)
{
    struct Job *p;
    char *log_dir = NULL;

    p = newjobptr();

    p->jobid = jobids++;
    if (count_not_finished_jobs() <= max_jobs)
        p->state = QUEUED;
    else
        p->state = HOLDING_CLIENT;
    p->cpus_unspecified = m->u.newjob.num_slots == 0;
    p->estimate = 0;
    p->queued_at = monotime();
    p->started_at = p->finished_at = 0;
    p->finished_wall = 0;
    memset(&p->result, 0, sizeof(p->result));
    p->client_lost = 0;
    p->finish_pending = p->stop_kill_sent = 0;
    p->stop_deadline = 0;
    p->delayed = 0;
    p->planned = 0;
    p->late = 0;
    p->gpu_passed = 0;
    p->num_slots = m->u.newjob.num_slots;
    p->num_gpus = m->u.newjob.num_gpus;
    p->pid = 0;
    p->kill_requested = 0;
    p->should_keep_finished = p->state != HOLDING_CLIENT;
    p->label = 0;
    p->tag = 0;
    p->log = 0;

    if (recv_bytes(s, (char *)&p->estimate, sizeof(p->estimate)) != (int)sizeof(p->estimate) ||
        !p->estimate)
        goto disconnected;

    if (!recv_string(s, m->u.newjob.command_size, &p->command) ||
        !recv_string(s, m->u.newjob.label_size, &p->label) ||
        !recv_string(s, m->u.newjob.tag_size, &p->tag) ||
        !recv_string(s, m->u.newjob.log_size, &log_dir))
        goto disconnected;

    /* The client sends the log directory; the file is named after the job ID. */
    if (log_dir) {
        size_t size = strlen(log_dir) + 16;
        if (!(p->log = malloc(size))) error("Cannot allocate memory in s_newjob");
        snprintf(p->log, size, "%s%d.log", log_dir, p->jobid);
        free(log_dir);
    }

    return p->jobid;
disconnected:
    free(log_dir);
    {
        struct Result result = {0};
        p->should_keep_finished = 0;
        result.errorlevel = 125;
        job_finished(&result, p->jobid);
    }
    return -1;
}

/* Scheduling.
 *
 * Every job declares an estimate (--estimate / -e). Waiting jobs keep their
 * arrival order in firstjob; build_order() computes the planned queue order
 * without mutating firstjob, placing each GPU job ahead of waiting CPU jobs
 * that can run beside it unless a job was already passed by a started GPU
 * job (or in this pass) or lacks remaining CPUs.
 *
 * All waiting jobs (including jobs started without -c) have slack equal to a
 * fifth of their estimate. A later job in the planned order may start now
 * only if doing so delays no waiting job past its remaining slack. */

#define SLACK_SHARE 0.2
#define MAX_PLAN_DURATION 1e12

/* When next_run_job last looked at the jobs. */
static double looked_at = 0;

struct Step {
    double at;
    int cpus, gpus;
};

struct Plan {
    struct Step *step;
    int n, cap;
};

/* Cap durations so start + run never loses 1-second resolution in double. */
static double job_length(const struct Job *job)
{
    double len = job->estimate ? (double)job->estimate : 60.0;
    return len > MAX_PLAN_DURATION ? MAX_PLAN_DURATION : len;
}

static double slack(const struct Job *job)
{
    return SLACK_SHARE * job_length(job);
}

/* When a running job is expected to end. Most overruns are short, so a job
 * past its estimate is expected a minute later, then 15, 30, 60 minutes
 * later and so on (Tsafrir, Etsion and Feitelson, 2007). */
static double expected_end(const struct Job *job, double now)
{
    double end = job->started_at + job_length(job), more = 60;
    for (; end <= now; more = more == 60 ? 900 : more * 2) end += more;
    return end;
}

static int in_list_before(const struct Job *a, const struct Job *b)
{
    const struct Job *p;
    for (p = firstjob; p; p = p->next) {
        if (p == a) return 1;
        if (p == b) return 0;
    }
    return 0;
}

/* Build the planned queue order of active QUEUED jobs without mutating
 * firstjob or Job->gpu_passed. */
static int build_order_for(struct Job ***out, const struct Job *skip,
                           const struct Job *extra_passed)
{
    struct Job *p, **order;
    int *vpassed, nq = 0;
    *out = NULL;
    for (p = firstjob; p; p = p->next)
        if (p->state == QUEUED && !p->kill_requested && p != skip) ++nq;
    if (!nq) return 0;
    if (!(order = malloc((size_t)nq * sizeof(*order))) ||
        !(vpassed = malloc((size_t)nq * sizeof(*vpassed))))
        error("Cannot allocate memory for queue order");
    nq = 0;
    for (p = firstjob; p; p = p->next)
        if (p->state == QUEUED && !p->kill_requested && p != skip) {
            order[nq] = p;
            vpassed[nq] = p->gpu_passed || p == extra_passed;
            ++nq;
        }
    for (int i = 0; i < nq; ++i) {
        if (!order[i]->num_gpus) continue;
        int place = i;
        for (int j = i - 1; j >= 0; --j) {
            if (order[j]->num_gpus > 0 || vpassed[j] ||
                job_cpus(order[j]) > max_slots - job_cpus(order[i]))
                break;
            place = j;
        }
        if (place < i) {
            struct Job *job = order[i];
            int jp = vpassed[i];
            memmove(order + place + 1, order + place,
                    (size_t)(i - place) * sizeof(*order));
            memmove(vpassed + place + 1, vpassed + place,
                    (size_t)(i - place) * sizeof(*vpassed));
            order[place] = job;
            vpassed[place] = jp;
            vpassed[place + 1] = 1;
        }
    }
    free(vpassed);
    *out = order;
    return nq;
}

static int build_order(struct Job ***out)
{
    return build_order_for(out, NULL, NULL);
}

static struct Job *passed_behind(struct Job *const *order, int nq, int pos)
{
    if (order[pos]->num_gpus > 0 && pos + 1 < nq) {
        struct Job *behind = order[pos + 1];
        if (!behind->num_gpus && in_list_before(behind, order[pos]))
            return behind;
    }
    return NULL;
}

static void plan_insert(struct Plan *pl, int i, struct Step step)
{
    if (pl->n == pl->cap) {
        pl->cap = pl->cap ? pl->cap * 2 : 64;
        if (!(pl->step = realloc(pl->step, (size_t)pl->cap * sizeof(*pl->step))))
            error("Cannot allocate memory for the plan");
    }
    memmove(pl->step + i + 1, pl->step + i, (size_t)(pl->n - i) * sizeof(*pl->step));
    pl->step[i] = step;
    ++pl->n;
}

static int plan_split(struct Plan *pl, double t)
{
    int i = pl->n - 1;
    while (pl->step[i].at > t) --i;
    if (pl->step[i].at == t) return i;
    plan_insert(pl, i + 1, (struct Step){t, pl->step[i].cpus, pl->step[i].gpus});
    return i + 1;
}

static void plan_take(struct Plan *pl, double start, double run, int cpus, int gpus)
{
    int i = plan_split(pl, start);
    int end = run < INFINITY ? plan_split(pl, start + run) : pl->n;
    for (; i < end; ++i) {
        pl->step[i].cpus -= cpus;
        pl->step[i].gpus -= gpus;
    }
}

static void plan_running(struct Plan *pl, double now, const struct Job *starting)
{
    const struct Job *p;
    int cpus, gpus;
    in_use(&cpus, &gpus);
    pl->n = 0;
    plan_insert(pl, 0, (struct Step){now, max_slots - cpus, max_gpus - gpus});
    for (p = firstjob; p; p = p->next) {
        if (p->state != RUNNING) continue;
        plan_take(pl, expected_end(p, now), INFINITY, -job_cpus(p), -p->num_gpus);
    }
    if (starting)
        plan_take(pl, now, job_length(starting), job_cpus(starting), starting->num_gpus);
}

static double plan_fit(const struct Plan *pl, const struct Job *job)
{
    double run = job_length(job);
    int i, j;
    for (i = 0; i < pl->n; i = j + 1) {
        for (j = i; j < pl->n && pl->step[j].at < pl->step[i].at + run; ++j)
            if (pl->step[j].cpus < job_cpus(job) || pl->step[j].gpus < job->num_gpus) break;
        if (j == pl->n || pl->step[j].at >= pl->step[i].at + run) return pl->step[i].at;
    }
    return INFINITY;
}

static int plan_waiting(struct Plan *pl, struct Job *const *order, int nq, int check)
{
    for (int i = 0; i < nq; ++i) {
        struct Job *p = order[i];
        double start = plan_fit(pl, p);
        if (!check) p->planned = start;
        else {
            p->late = start > p->planned ? start - p->planned : 0;
            if (p->late > 0 && p->delayed + p->late > slack(p) + 1e-9) return 0;
        }
        plan_take(pl, start, job_length(p), job_cpus(p), p->num_gpus);
    }
    return 1;
}

int next_run_job(void)
{
    int free_cpus, free_gpus;
    double now = looked_at = monotime();
    struct Job **order = NULL, **cand = NULL, *chosen = NULL, *mark = NULL;
    int nq = build_order(&order), cand_nq = 0, chosen_pos = -1;
    struct Plan pl = {0};
    in_use(&free_cpus, &free_gpus);
    free_cpus = max_slots - free_cpus;
    free_gpus = max_gpus - free_gpus;
    for (int i = 0; i < nq && !chosen; ++i) {
        struct Job *p = order[i], *extra;
        if (job_cpus(p) > free_cpus || p->num_gpus > free_gpus) continue;
        extra = passed_behind(order, nq, i);
        if (i == 0) {
            chosen = p;
            chosen_pos = 0;
            mark = extra;
            break;
        }
        if (!pl.n) {
            plan_running(&pl, now, NULL);
            plan_waiting(&pl, order, nq, 0);
        }
        free(cand);
        cand = NULL;
        cand_nq = build_order_for(&cand, p, extra);
        plan_running(&pl, now, p);
        if (plan_waiting(&pl, cand, cand_nq, 1)) {
            chosen = p;
            chosen_pos = i;
            mark = extra;
        }
    }
    free(pl.step);
    if (!chosen) {
        free(cand);
        free(order);
        return -1;
    }
    if (chosen_pos > 0) {
        for (int i = 0; i < cand_nq; ++i)
            cand[i]->delayed += cand[i]->late;
    }
    if (mark) mark->gpu_passed = 1;
    free(cand);
    free(order);
    return chosen->jobid;
}

static void shortage(const struct Job *job, struct Job *const *order, int nq,
                     int *ahead, int *short_cpus, int *short_gpus)
{
    int free_cpus, free_gpus;
    const struct Job *p;
    int count = 0;
    in_use(&free_cpus, &free_gpus);
    free_cpus = max_slots - free_cpus;
    free_gpus = max_gpus - free_gpus;
    for (p = firstjob; p; p = p->next)
        if (p->state == RUNNING) ++count;
    for (int i = 0; i < nq && order[i] != job; ++i) {
        ++count;
        free_cpus = free_cpus > job_cpus(order[i]) ? free_cpus - job_cpus(order[i]) : 0;
        free_gpus = free_gpus > order[i]->num_gpus ? free_gpus - order[i]->num_gpus : 0;
    }
    *ahead = count;
    *short_cpus = job_cpus(job) > free_cpus;
    *short_gpus = job->num_gpus > free_gpus;
}

/* junban keeps the results of the last 1000 finished jobs, so junban wait
 * can report a job that finished long ago. ls shows the newest 20. */
static int get_max_finished_jobs()
{
    return 1000;
}

/* A negative ID asks for the ID the next job will get. */
void s_job_info(int socket, int jobid)
{
    struct Job *p;
    if (jobid < 0) {
        struct msg next = {0};
        next.type = JOB_INFO;
        next.u.jobid = jobids;
        send_msg(socket, &next);
        return;
    }
    p = findjob(jobid);
    if (!p)
        for (p = first_finished_job; p && p->jobid != jobid; p = p->next) {}
    if (p) send_view(socket, p);
    else {
        struct msg unknown = {0};
        unknown.type = NEWJOB_NOK;
        send_msg(socket, &unknown);
    }
}

/* Add the job to the finished queue. */
static void new_finished_job(struct Job *j)
{
    struct Job *p;
    int count, max;

    max = get_max_finished_jobs();
    count = 0;

    if (first_finished_job == 0 && count < max)
    {
        first_finished_job = j;
        first_finished_job->next = 0;
        return;
    }

    ++count;

    /* Case of max = 0 */
    if (count > max)
    {
        return;
    }

    p = first_finished_job;
    while(p->next != 0)
    {
        p = p->next;
        ++count;
    }

    /* If too many jobs, wipe out the first */
    if (count >= max)
    {
        struct Job *tmp;
        tmp = first_finished_job;
        first_finished_job = first_finished_job->next;
        free(tmp->command);
        free(tmp->label);
        free(tmp->tag);
        free(tmp->log);
        free(tmp);
    }
    p->next = j;
    p->next->next = 0;

    return;
}

static int job_is_in_state(int jobid, enum Jobstate state)
{
    struct Job *p;

    p = findjob(jobid);
    if (p == 0)
        return 0;
    if (p->state == state)
        return 1;
    return 0;
}

int job_is_holding_client(int jobid)
{
    return job_is_in_state(jobid, HOLDING_CLIENT);
}

void job_finished(const struct Result *result, int jobid)
{
    struct Job *p;

    p = findjob(jobid);
    if (p == 0)
        error("on jobid %i finished, it doesn't exist", jobid);

    /* The job may be not only in running state, but also in other states, as
     * we call this to clean up the jobs list in case of the client closing the
     * connection. */
    p->state = FINISHED;
    p->result = *result;
    p->finished_at = monotime();
    p->finished_wall = (long long)time(NULL);

    /* Find the pointing node, to
     * update it removing the finished job. */
    {
        struct Job **jpointer = 0;
        struct Job *newfirst = p->next;
        if (firstjob == p)
            jpointer = &firstjob;
        else
        {
            struct Job *p2;
            p2 = firstjob;
            while(p2 != 0)
            {
                if (p2->next == p)
                {
                    jpointer = &(p2->next);
                    break;
                }
                p2 = p2->next;
            }
        }

        /* Retain accepted jobs in the finished history. */
        if (p->should_keep_finished)
            new_finished_job(p);

        /* Remove it from the run queue */
        if (jpointer == 0)
            error("Cannot remove a finished job from the "
                "queue list (jobid=%i)", p->jobid);

        *jpointer = newfirst;
        if (!p->should_keep_finished) {
            free(p->command);
            free(p->label);
            free(p->tag);
            free(p->log);
            free(p);
        }
    }
}

static void request_group_stop(struct Job *job)
{
    if (job->stop_deadline) return;
    job->stop_deadline = monotime() + 5;
    if (job->pid > 0) kill(-job->pid, SIGTERM);
}

/* Also check at the server boundary: a completion report alone cannot
 * release slots while members of the registered group still exist. */
void s_end_job(const struct Result *result, int jobid)
{
    struct Job *job = findjob(jobid);
    if (!job) return;
    if (job->state == RUNNING && process_group_alive(job->pid)) {
        job->result = *result;
        job->finish_pending = 1;
        return;
    }
    job_finished(result, jobid);
}

double s_next_wake(void)
{
    struct Job *job;
    double now = monotime(), wake = -1;
    int has_queued = 0;
    for (job = firstjob; job; job = job->next) {
        if (job->finish_pending || job->stop_deadline) return 0.1;
        if (job->state == QUEUED && !job->kill_requested) has_queued = 1;
    }
    if (!has_queued) return -1;
    for (job = firstjob; job; job = job->next) {
        double left;
        if (job->state != RUNNING) continue;
        left = expected_end(job, looked_at) - now;
        if (wake < 0 || left < wake) wake = left > 0 ? left : 0;
    }
    return wake > 3600 ? 3600 : wake;
}

void s_poll_jobs(void)
{
    struct Job *job = firstjob;
    double now = monotime();
    while (job) {
        struct Job *next = job->next;
        int alive = job->state == RUNNING && process_group_alive(job->pid);
        if (alive && job->stop_deadline && now >= job->stop_deadline &&
            !job->stop_kill_sent) {
            kill(-job->pid, SIGKILL);
            job->stop_kill_sent = 1;
        }
        if (job->finish_pending && !alive) {
            struct Result result = job->result;
            int id = job->jobid;
            job_finished(&result, id);
        }
        job = next;
    }
}

void s_process_runjob_ok(int jobid, int pid)
{
    struct Job *p;
    p = findjob(jobid);
    if (p == 0)
        error("Job %i already run not found on runjob_ok", jobid);
    if (p->state != RUNNING)
        error("Job %i not running, but %i on runjob_ok", jobid,
                p->state);

    p->pid = pid;
    if (p->kill_requested && pid > 0) kill(-pid, SIGTERM);
}

/* Return 2 for a queued job (caller removes its connection), 1 for running. */
int s_kill_job(int jobid)
{
    struct Job *p = findjob(jobid);
    if (!p) return 0;
    p->kill_requested = 1;
    if (p->state != RUNNING) return 2;
    request_group_stop(p);
    return 1;
}

void s_terminate_job(int jobid)
{
    struct Job *p = findjob(jobid);
    struct Result result = {0};
    if (!p) return;
    if (!p->kill_requested) p->client_lost = 1;
    if (p->state == RUNNING) request_group_stop(p);
    result.errorlevel = 125;
    s_end_job(&result, jobid);
}

void s_send_runjob(int s, int jobid)
{
    struct msg m = {0};
    struct Job *p;

    p = findjob(jobid);
    if (p == 0) 
        error("Job %i was expected to run", jobid);


    m.type = RUNJOB;

    send_msg(s, &m);
}

void s_get_max_slots(int s)
{
    struct msg m;

    /* Message */
    m.type = GET_MAX_SLOTS_OK;
    m.u.snapshot_end.max_slots = max_slots;
    m.u.snapshot_end.max_gpus = max_gpus;

    send_msg(s, &m);
}

static void dump_job_struct(FILE *out, const struct Job *p)
{
    fprintf(out, "  new_job\n");
    fprintf(out, "    jobid %i\n", p->jobid);
    fprintf(out, "    command \"%s\"\n", p->command);
    fprintf(out, "    state %s\n",
            jstate2string(p->state));
    fprintf(out, "    result.errorlevel %i\n", p->result.errorlevel);
    fprintf(out, "    pid %i\n", p->pid);
    fprintf(out, "    should_keep_finished %i\n", p->should_keep_finished);
}

void dump_jobs_struct(FILE *out)
{
    const struct Job *p;

    fprintf(out, "New_jobs\n");

    p = firstjob;
    while (p != 0)
    {
        dump_job_struct(out, p);
        p = p->next;
    }

    p = first_finished_job;
    while (p != 0)
    {
        dump_job_struct(out, p);
        p = p->next;
    }
}


/* Live upgrade: the queue state, written by the old server and read back by
 * the new one after exec. Every field is written by name, not as a raw
 * struct, so a later version can still read it; LIVE_STATE_VERSION changes
 * whenever the layout does. */
/* A failed write shows in ferror(f), which the writer checks once at the
 * end, so the old server keeps running if it cannot save. */
void live_put(FILE *f, const void *data, size_t size)
{
    if (size) fwrite(data, size, 1, f);
}

void live_get(FILE *f, void *data, size_t size)
{
    if (size && fread(data, size, 1, f) != 1) error("cannot read live state");
}

void live_put_string(FILE *f, const char *s)
{
    int size = s ? (int)strlen(s) + 1 : 0;
    live_put(f, &size, sizeof(size));
    live_put(f, s, (size_t)size);
}

char *live_get_string(FILE *f)
{
    int size;
    char *s;
    live_get(f, &size, sizeof(size));
    if (size <= 0) return NULL;
    if (!(s = malloc((size_t)size))) error("cannot allocate live state");
    live_get(f, s, (size_t)size);
    s[size - 1] = '\0';
    return s;
}

static void put_job(FILE *f, const struct Job *p)
{
    int state = p->state;
    live_put(f, &p->jobid, sizeof(p->jobid));
    live_put_string(f, p->command);
    live_put(f, &state, sizeof(state));
    live_put(f, &p->result, sizeof(p->result));
    live_put(f, &p->should_keep_finished, sizeof(p->should_keep_finished));
    live_put(f, &p->pid, sizeof(p->pid));
    live_put_string(f, p->label);
    live_put_string(f, p->tag);
    live_put_string(f, p->log);
    live_put(f, &p->num_slots, sizeof(p->num_slots));
    live_put(f, &p->num_gpus, sizeof(p->num_gpus));
    live_put(f, &p->cpus_unspecified, sizeof(p->cpus_unspecified));
    live_put(f, &p->kill_requested, sizeof(p->kill_requested));
    live_put(f, &p->client_lost, sizeof(p->client_lost));
    live_put(f, &p->estimate, sizeof(p->estimate));
    live_put(f, &p->queued_at, sizeof(p->queued_at));
    live_put(f, &p->started_at, sizeof(p->started_at));
    live_put(f, &p->finished_at, sizeof(p->finished_at));
    live_put(f, &p->finished_wall, sizeof(p->finished_wall));
    live_put(f, &p->finish_pending, sizeof(p->finish_pending));
    live_put(f, &p->stop_kill_sent, sizeof(p->stop_kill_sent));
    live_put(f, &p->stop_deadline, sizeof(p->stop_deadline));
}

static struct Job *get_job(FILE *f)
{
    struct Job *p = calloc(1, sizeof(*p));
    int state;
    if (!p) error("cannot allocate live state");
    live_get(f, &p->jobid, sizeof(p->jobid));
    p->command = live_get_string(f);
    live_get(f, &state, sizeof(state));
    p->state = (enum Jobstate)state;
    live_get(f, &p->result, sizeof(p->result));
    live_get(f, &p->should_keep_finished, sizeof(p->should_keep_finished));
    live_get(f, &p->pid, sizeof(p->pid));
    p->label = live_get_string(f);
    p->tag = live_get_string(f);
    p->log = live_get_string(f);
    live_get(f, &p->num_slots, sizeof(p->num_slots));
    live_get(f, &p->num_gpus, sizeof(p->num_gpus));
    live_get(f, &p->cpus_unspecified, sizeof(p->cpus_unspecified));
    live_get(f, &p->kill_requested, sizeof(p->kill_requested));
    live_get(f, &p->client_lost, sizeof(p->client_lost));
    live_get(f, &p->estimate, sizeof(p->estimate));
    live_get(f, &p->queued_at, sizeof(p->queued_at));
    live_get(f, &p->started_at, sizeof(p->started_at));
    live_get(f, &p->finished_at, sizeof(p->finished_at));
    live_get(f, &p->finished_wall, sizeof(p->finished_wall));
    live_get(f, &p->finish_pending, sizeof(p->finish_pending));
    live_get(f, &p->stop_kill_sent, sizeof(p->stop_kill_sent));
    live_get(f, &p->stop_deadline, sizeof(p->stop_deadline));
    return p;
}

static void put_list(FILE *f, const struct Job *p)
{
    int count = 0;
    const struct Job *q;
    for (q = p; q; q = q->next) ++count;
    live_put(f, &count, sizeof(count));
    for (; p; p = p->next) put_job(f, p);
}

static struct Job *get_list(FILE *f)
{
    struct Job *first = NULL, **next = &first;
    int count;
    live_get(f, &count, sizeof(count));
    while (count-- > 0) {
        *next = get_job(f);
        next = &(*next)->next;
    }
    return first;
}

/* The CPUs and GPUs in use stay in the layout, which 0.4.0 defined, so
 * the server can switch between versions; they are worked out again. */
void s_save_jobs(FILE *f)
{
    int cpus, gpus;
    in_use(&cpus, &gpus);
    live_put(f, &jobids, sizeof(jobids));
    live_put(f, &cpus, sizeof(cpus));
    live_put(f, &gpus, sizeof(gpus));
    live_put(f, &max_slots, sizeof(max_slots));
    live_put(f, &max_gpus, sizeof(max_gpus));
    put_list(f, firstjob);
    put_list(f, first_finished_job);
}

void s_load_jobs(FILE *f)
{
    int in_use_cpus, in_use_gpus;
    live_get(f, &jobids, sizeof(jobids));
    live_get(f, &in_use_cpus, sizeof(in_use_cpus));
    live_get(f, &in_use_gpus, sizeof(in_use_gpus));
    live_get(f, &max_slots, sizeof(max_slots));
    live_get(f, &max_gpus, sizeof(max_gpus));
    firstjob = get_list(f);
    first_finished_job = get_list(f);
}
