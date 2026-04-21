/*
 * engine.c - Supervised Multi-Container Runtime (User Space)
 * COMPLETE IMPLEMENTATION
 */

#define _GNU_SOURCE
#include <errno.h>
#include <fcntl.h>
#include <limits.h>
#include <pthread.h>
#include <sched.h>
#include <signal.h>
#include <stdio.h>
#include <stdlib.h>
#include <string.h>
#include <sys/ioctl.h>
#include <sys/mount.h>
#include <sys/socket.h>
#include <sys/stat.h>
#include <sys/types.h>
#include <sys/un.h>
#include <sys/wait.h>
#include <time.h>
#include <unistd.h>

#include "monitor_ioctl.h"

#define STACK_SIZE          (1024 * 1024)
#define CONTAINER_ID_LEN    32
#define CONTROL_PATH        "/tmp/mini_runtime.sock"
#define LOG_DIR             "logs"
#define CONTROL_MESSAGE_LEN 256
#define CHILD_COMMAND_LEN   256
#define LOG_CHUNK_SIZE      4096
#define LOG_BUFFER_CAPACITY 16
#define DEFAULT_SOFT_LIMIT  (40UL << 20)
#define DEFAULT_HARD_LIMIT  (64UL << 20)
#define DEVICE_NAME         "container_monitor"

/* ------------------------------------------------------------------ */
/* Data structure definitions                                          */
/* ------------------------------------------------------------------ */

typedef enum {
    CMD_SUPERVISOR = 0,
    CMD_START,
    CMD_RUN,
    CMD_PS,
    CMD_LOGS,
    CMD_STOP
} command_kind_t;

typedef enum {
    CONTAINER_STARTING = 0,
    CONTAINER_RUNNING,
    CONTAINER_STOPPED,
    CONTAINER_KILLED,
    CONTAINER_EXITED
} container_state_t;

typedef struct container_record {
    char            id[CONTAINER_ID_LEN];
    pid_t           host_pid;
    time_t          started_at;
    container_state_t state;
    unsigned long   soft_limit_bytes;
    unsigned long   hard_limit_bytes;
    int             exit_code;
    int             exit_signal;
    char            log_path[PATH_MAX];
    int             stop_requested;   /* set to 1 before sending SIGTERM */
    struct container_record *next;
} container_record_t;

typedef struct {
    char   container_id[CONTAINER_ID_LEN];
    size_t length;
    char   data[LOG_CHUNK_SIZE];
} log_item_t;

typedef struct {
    log_item_t      items[LOG_BUFFER_CAPACITY];
    size_t          head;
    size_t          tail;
    size_t          count;
    int             shutting_down;
    pthread_mutex_t mutex;
    pthread_cond_t  not_empty;
    pthread_cond_t  not_full;
} bounded_buffer_t;

typedef struct {
    command_kind_t kind;
    char           container_id[CONTAINER_ID_LEN];
    char           rootfs[PATH_MAX];
    char           command[CHILD_COMMAND_LEN];
    unsigned long  soft_limit_bytes;
    unsigned long  hard_limit_bytes;
    int            nice_value;
} control_request_t;

typedef struct {
    int  status;
    char message[CONTROL_MESSAGE_LEN];
} control_response_t;

typedef struct {
    char id[CONTAINER_ID_LEN];
    char rootfs[PATH_MAX];
    char command[CHILD_COMMAND_LEN];
    int  nice_value;
    int  log_write_fd;
} child_config_t;

typedef struct {
    int                server_fd;
    int                monitor_fd;
    int                should_stop;
    pthread_t          logger_thread;
    bounded_buffer_t   log_buffer;
    pthread_mutex_t    metadata_lock;
    container_record_t *containers;
} supervisor_ctx_t;

/* Producer thread argument */
typedef struct {
    int              read_fd;
    char             container_id[CONTAINER_ID_LEN];
    bounded_buffer_t *buf;
} producer_arg_t;

/* Client handler thread argument */
typedef struct {
    int              client_fd;
    supervisor_ctx_t *ctx;
} client_arg_t;

/* ------------------------------------------------------------------ */
/* Global state                                                        */
/* ------------------------------------------------------------------ */

static supervisor_ctx_t     *g_supervisor       = NULL;
static volatile sig_atomic_t g_shutdown         = 0;
/* Condition variable broadcast whenever any container changes state  */
static pthread_cond_t        g_container_exited = PTHREAD_COND_INITIALIZER;

/* ------------------------------------------------------------------ */
/* Utility / helpers (kept from boilerplate)                           */
/* ------------------------------------------------------------------ */

static void usage(const char *prog)
{
    fprintf(stderr,
            "Usage:\n"
            "  %s supervisor <base-rootfs>\n"
            "  %s start <id> <container-rootfs> <command> "
                "[--soft-mib N] [--hard-mib N] [--nice N]\n"
            "  %s run   <id> <container-rootfs> <command> "
                "[--soft-mib N] [--hard-mib N] [--nice N]\n"
            "  %s ps\n"
            "  %s logs <id>\n"
            "  %s stop <id>\n",
            prog, prog, prog, prog, prog, prog);
}

static int parse_mib_flag(const char *flag,
                          const char *value,
                          unsigned long *target_bytes)
{
    char *end = NULL;
    unsigned long mib;

    errno = 0;
    mib = strtoul(value, &end, 10);
    if (errno != 0 || end == value || *end != '\0') {
        fprintf(stderr, "Invalid value for %s: %s\n", flag, value);
        return -1;
    }
    if (mib > ULONG_MAX / (1UL << 20)) {
        fprintf(stderr, "Value for %s is too large: %s\n", flag, value);
        return -1;
    }
    *target_bytes = mib * (1UL << 20);
    return 0;
}

static int parse_optional_flags(control_request_t *req,
                                int argc, char *argv[], int start_index)
{
    int i;
    for (i = start_index; i < argc; i += 2) {
        char *end = NULL;
        long  nv;

        if (i + 1 >= argc) {
            fprintf(stderr, "Missing value for option: %s\n", argv[i]);
            return -1;
        }
        if (strcmp(argv[i], "--soft-mib") == 0) {
            if (parse_mib_flag("--soft-mib", argv[i+1],
                               &req->soft_limit_bytes) != 0) return -1;
            continue;
        }
        if (strcmp(argv[i], "--hard-mib") == 0) {
            if (parse_mib_flag("--hard-mib", argv[i+1],
                               &req->hard_limit_bytes) != 0) return -1;
            continue;
        }
        if (strcmp(argv[i], "--nice") == 0) {
            errno = 0;
            nv = strtol(argv[i+1], &end, 10);
            if (errno != 0 || end == argv[i+1] || *end != '\0' ||
                nv < -20 || nv > 19) {
                fprintf(stderr,
                        "Invalid value for --nice (expected -20..19): %s\n",
                        argv[i+1]);
                return -1;
            }
            req->nice_value = (int)nv;
            continue;
        }
        fprintf(stderr, "Unknown option: %s\n", argv[i]);
        return -1;
    }
    if (req->soft_limit_bytes > req->hard_limit_bytes) {
        fprintf(stderr,
                "Invalid limits: soft limit cannot exceed hard limit\n");
        return -1;
    }
    return 0;
}

static const char *state_to_string(container_state_t state)
{
    switch (state) {
    case CONTAINER_STARTING: return "starting";
    case CONTAINER_RUNNING:  return "running";
    case CONTAINER_STOPPED:  return "stopped";
    case CONTAINER_KILLED:   return "killed";
    case CONTAINER_EXITED:   return "exited";
    default:                 return "unknown";
    }
}

/* ------------------------------------------------------------------ */
/* Bounded buffer                                                      */
/* ------------------------------------------------------------------ */

static int bounded_buffer_init(bounded_buffer_t *buf)
{
    int rc;
    memset(buf, 0, sizeof(*buf));
    rc = pthread_mutex_init(&buf->mutex, NULL);
    if (rc != 0) return rc;
    rc = pthread_cond_init(&buf->not_empty, NULL);
    if (rc != 0) { pthread_mutex_destroy(&buf->mutex); return rc; }
    rc = pthread_cond_init(&buf->not_full, NULL);
    if (rc != 0) {
        pthread_cond_destroy(&buf->not_empty);
        pthread_mutex_destroy(&buf->mutex);
        return rc;
    }
    return 0;
}

static void bounded_buffer_destroy(bounded_buffer_t *buf)
{
    pthread_cond_destroy(&buf->not_full);
    pthread_cond_destroy(&buf->not_empty);
    pthread_mutex_destroy(&buf->mutex);
}

static void bounded_buffer_begin_shutdown(bounded_buffer_t *buf)
{
    pthread_mutex_lock(&buf->mutex);
    buf->shutting_down = 1;
    pthread_cond_broadcast(&buf->not_empty);
    pthread_cond_broadcast(&buf->not_full);
    pthread_mutex_unlock(&buf->mutex);
}

/*
 * bounded_buffer_push
 * Producer inserts a log chunk.
 * Blocks while the buffer is full (unless shutting down).
 * Returns 0 on success, -1 if buffer is full during shutdown (drop item).
 */
int bounded_buffer_push(bounded_buffer_t *buf, const log_item_t *item)
{
    pthread_mutex_lock(&buf->mutex);

    while (buf->count == LOG_BUFFER_CAPACITY) {
        if (buf->shutting_down) {
            /* Drop item rather than block forever during shutdown */
            pthread_mutex_unlock(&buf->mutex);
            return -1;
        }
        pthread_cond_wait(&buf->not_full, &buf->mutex);
    }

    buf->items[buf->tail] = *item;
    buf->tail = (buf->tail + 1) % LOG_BUFFER_CAPACITY;
    buf->count++;
    pthread_cond_signal(&buf->not_empty);
    pthread_mutex_unlock(&buf->mutex);
    return 0;
}

/*
 * bounded_buffer_pop
 * Consumer removes a log chunk.
 * Waits while buffer is empty (unless shutting down and empty).
 * Returns 0 with item filled on success, -1 when empty + shutting down.
 * Drains all remaining items before returning -1.
 */
int bounded_buffer_pop(bounded_buffer_t *buf, log_item_t *item)
{
    pthread_mutex_lock(&buf->mutex);

    while (buf->count == 0) {
        if (buf->shutting_down) {
            /* Nothing left and we're shutting down: signal consumer to exit */
            pthread_mutex_unlock(&buf->mutex);
            return -1;
        }
        pthread_cond_wait(&buf->not_empty, &buf->mutex);
    }

    *item = buf->items[buf->head];
    buf->head = (buf->head + 1) % LOG_BUFFER_CAPACITY;
    buf->count--;
    pthread_cond_signal(&buf->not_full);
    pthread_mutex_unlock(&buf->mutex);
    return 0;
}

/* ------------------------------------------------------------------ */
/* Logging thread (consumer)                                           */
/* ------------------------------------------------------------------ */

/*
 * logging_thread
 * Pops log chunks from the bounded buffer and appends them to
 * per-container log files in LOG_DIR/<container_id>.log.
 * Exits cleanly once shutdown is signalled and the buffer is drained.
 */
void *logging_thread(void *arg)
{
    supervisor_ctx_t *ctx = (supervisor_ctx_t *)arg;
    log_item_t item;

    while (bounded_buffer_pop(&ctx->log_buffer, &item) == 0) {
        char log_path[PATH_MAX];
        snprintf(log_path, sizeof(log_path),
                 "%s/%s.log", LOG_DIR, item.container_id);

        int fd = open(log_path, O_WRONLY | O_CREAT | O_APPEND, 0644);
        if (fd >= 0) {
            ssize_t written = write(fd, item.data, item.length);
            (void)written;
            close(fd);
        }
    }
    return NULL;
}

/* ------------------------------------------------------------------ */
/* Container child function (runs inside new namespaces)              */
/* ------------------------------------------------------------------ */

/*
 * child_fn
 * Entry point for the cloned container process.
 * Sets hostname, isolates mounts, chroots, mounts /proc,
 * redirects output to the logging pipe, then execs the command.
 */
int child_fn(void *arg)
{
    child_config_t *cfg = (child_config_t *)arg;

    /* UTS namespace: give the container its own hostname */
    if (sethostname(cfg->id, strlen(cfg->id)) < 0)
        perror("[container] sethostname");

    /* Mount namespace: make all current mounts private so our
       mounts do not propagate back to the host */
    if (mount(NULL, "/", NULL, MS_PRIVATE | MS_REC, NULL) < 0) {
        /* Non-fatal: some environments restrict this */
    }

    /* Filesystem isolation: chroot into the container's rootfs */
    if (chroot(cfg->rootfs) < 0) {
        perror("[container] chroot");
        return 1;
    }
    if (chdir("/") < 0) {
        perror("[container] chdir");
        return 1;
    }

    /* Mount /proc so tools like ps work inside the container */
    if (mkdir("/proc", 0755) < 0 && errno != EEXIST) {
        /* non-fatal */
    }
    if (mount("proc", "/proc", "proc", 0, NULL) < 0) {
        /* non-fatal: /proc may already be mounted */
    }

    /* Scheduling: apply nice value if requested */
    if (cfg->nice_value != 0)
        { int _r = nice(cfg->nice_value); (void)_r; }

    /* IPC: redirect stdout and stderr to the supervisor's logging pipe */
    if (cfg->log_write_fd >= 0) {
        if (dup2(cfg->log_write_fd, STDOUT_FILENO) < 0)
            perror("[container] dup2 stdout");
        if (dup2(cfg->log_write_fd, STDERR_FILENO) < 0)
            perror("[container] dup2 stderr");
        close(cfg->log_write_fd);
    }

    /* Parse the command string into argv for execvp */
    char cmd_copy[CHILD_COMMAND_LEN];
    strncpy(cmd_copy, cfg->command, sizeof(cmd_copy) - 1);
    cmd_copy[sizeof(cmd_copy) - 1] = '\0';

    char *argv_exec[64];
    int   argc_exec = 0;
    char *tok = strtok(cmd_copy, " ");
    while (tok && argc_exec < 63) {
        argv_exec[argc_exec++] = tok;
        tok = strtok(NULL, " ");
    }
    argv_exec[argc_exec] = NULL;

    if (argc_exec > 0) {
        execvp(argv_exec[0], argv_exec);
        fprintf(stderr, "[container] execvp(%s): %s\n",
                argv_exec[0], strerror(errno));
    }
    return 1;
}

/* ------------------------------------------------------------------ */
/* Kernel monitor ioctl wrappers (provided, kept as-is)               */
/* ------------------------------------------------------------------ */

int register_with_monitor(int monitor_fd,
                          const char *container_id,
                          pid_t host_pid,
                          unsigned long soft_limit_bytes,
                          unsigned long hard_limit_bytes)
{
    struct monitor_request req;
    memset(&req, 0, sizeof(req));
    req.pid = host_pid;
    req.soft_limit_bytes = soft_limit_bytes;
    req.hard_limit_bytes = hard_limit_bytes;
    strncpy(req.container_id, container_id, sizeof(req.container_id) - 1);
    if (ioctl(monitor_fd, MONITOR_REGISTER, &req) < 0)
        return -1;
    return 0;
}

int unregister_from_monitor(int monitor_fd,
                            const char *container_id,
                            pid_t host_pid)
{
    struct monitor_request req;
    memset(&req, 0, sizeof(req));
    req.pid = host_pid;
    strncpy(req.container_id, container_id, sizeof(req.container_id) - 1);
    if (ioctl(monitor_fd, MONITOR_UNREGISTER, &req) < 0)
        return -1;
    return 0;
}

/* ------------------------------------------------------------------ */
/* Producer thread: reads container pipe -> bounded buffer            */
/* ------------------------------------------------------------------ */

static void *producer_thread_fn(void *arg)
{
    producer_arg_t *p = (producer_arg_t *)arg;
    char tmp[LOG_CHUNK_SIZE];
    ssize_t n;

    while ((n = read(p->read_fd, tmp, sizeof(tmp))) > 0) {
        log_item_t item;
        memset(&item, 0, sizeof(item));
        strncpy(item.container_id, p->container_id, CONTAINER_ID_LEN - 1);
        item.length = (size_t)n;
        memcpy(item.data, tmp, (size_t)n);
        if (bounded_buffer_push(p->buf, &item) < 0)
            break; /* Shut down: drop remaining data */
    }

    close(p->read_fd);
    free(p);
    return NULL;
}

/* ------------------------------------------------------------------ */
/* Reaper thread: collects exited containers                           */
/* ------------------------------------------------------------------ */

/*
 * reaper_fn
 * Runs in a dedicated thread with SIGCHLD blocked everywhere else.
 * Uses sigtimedwait to receive SIGCHLD, then calls waitpid to reap
 * all exited children and update their container records.
 * Broadcasts g_container_exited so run handlers unblock.
 */
static void *reaper_fn(void *arg)
{
    supervisor_ctx_t *ctx = (supervisor_ctx_t *)arg;
    sigset_t mask;
    sigemptyset(&mask);
    sigaddset(&mask, SIGCHLD);

    while (!ctx->should_stop) {
        struct timespec ts;
        ts.tv_sec  = 1;
        ts.tv_nsec = 0;
        /* Wait up to 1 s for SIGCHLD; loop re-checks should_stop */
        sigtimedwait(&mask, NULL, &ts);

        int   wstatus;
        pid_t pid;
        while ((pid = waitpid(-1, &wstatus, WNOHANG)) > 0) {
            pthread_mutex_lock(&ctx->metadata_lock);

            container_record_t *c = ctx->containers;
            while (c && c->host_pid != pid) c = c->next;

            if (c) {
                if (WIFEXITED(wstatus)) {
                    c->exit_code = WEXITSTATUS(wstatus);
                    c->state = c->stop_requested
                               ? CONTAINER_STOPPED : CONTAINER_EXITED;
                } else if (WIFSIGNALED(wstatus)) {
                    c->exit_signal = WTERMSIG(wstatus);
                    c->state = c->stop_requested
                               ? CONTAINER_STOPPED : CONTAINER_KILLED;
                }
                /* Notify kernel module that this PID is done */
                if (ctx->monitor_fd >= 0)
                    unregister_from_monitor(ctx->monitor_fd, c->id, pid);
            }

            /* Wake any run handlers waiting for this container */
            pthread_cond_broadcast(&g_container_exited);
            pthread_mutex_unlock(&ctx->metadata_lock);
        }
    }
    return NULL;
}

/* ------------------------------------------------------------------ */
/* spawn_container: clone + setup + register                           */
/* ------------------------------------------------------------------ */

static container_record_t *spawn_container(supervisor_ctx_t *ctx,
                                            const control_request_t *req)
{
    /* Resolve rootfs to absolute path before entering namespace */
    char abs_rootfs[PATH_MAX];
    if (realpath(req->rootfs, abs_rootfs) == NULL) {
        fprintf(stderr, "Cannot resolve rootfs '%s': %s\n",
                req->rootfs, strerror(errno));
        return NULL;
    }

    /* Pipe: container stdout/stderr -> supervisor logging pipeline */
    int pipefd[2];
    if (pipe(pipefd) < 0) { perror("pipe"); return NULL; }

    /* Child config is heap-allocated; the child reads it and then execs
       (exec frees all memory, so no leak in the child) */
    child_config_t *cfg = calloc(1, sizeof(*cfg));
    if (!cfg) { close(pipefd[0]); close(pipefd[1]); return NULL; }
    strncpy(cfg->id,      req->container_id, CONTAINER_ID_LEN - 1);
    strncpy(cfg->rootfs,  abs_rootfs,        PATH_MAX - 1);
    strncpy(cfg->command, req->command,       CHILD_COMMAND_LEN - 1);
    cfg->nice_value   = req->nice_value;
    cfg->log_write_fd = pipefd[1];

    /* Allocate container record BEFORE clone to avoid a reaper race */
    container_record_t *record = calloc(1, sizeof(*record));
    if (!record) { free(cfg); close(pipefd[0]); close(pipefd[1]); return NULL; }
    strncpy(record->id, req->container_id, CONTAINER_ID_LEN - 1);
    record->started_at        = time(NULL);
    record->state             = CONTAINER_STARTING;
    record->soft_limit_bytes  = req->soft_limit_bytes;
    record->hard_limit_bytes  = req->hard_limit_bytes;
    snprintf(record->log_path, PATH_MAX, "%s/%s.log",
             LOG_DIR, req->container_id);

    /* Allocate child stack (1 MiB, grows downward) */
    char *stack = malloc(STACK_SIZE);
    if (!stack) {
        free(record); free(cfg);
        close(pipefd[0]); close(pipefd[1]);
        return NULL;
    }
    char *stack_top = stack + STACK_SIZE;

    /* Insert record into the list while holding the lock, then clone.
       This way the reaper always finds the record even if the child
       exits before we return from clone(). */
    pthread_mutex_lock(&ctx->metadata_lock);
    record->next   = ctx->containers;
    ctx->containers = record;

    pid_t pid = clone(child_fn, stack_top,
                      CLONE_NEWPID | CLONE_NEWUTS | CLONE_NEWNS | SIGCHLD,
                      cfg);

    if (pid < 0) {
        /* Remove the record we just prepended */
        ctx->containers = record->next;
        pthread_mutex_unlock(&ctx->metadata_lock);
        perror("clone");
        free(stack); free(record); free(cfg);
        close(pipefd[0]); close(pipefd[1]);
        return NULL;
    }

    record->host_pid = pid;
    record->state    = CONTAINER_RUNNING;
    pthread_mutex_unlock(&ctx->metadata_lock);

    /* Parent side: close the write end of the pipe */
    close(pipefd[1]);

    /* Register container PID with the kernel monitor */
    if (ctx->monitor_fd >= 0)
        register_with_monitor(ctx->monitor_fd, record->id, pid,
                              record->soft_limit_bytes,
                              record->hard_limit_bytes);

    /* Start producer thread to ferry container output -> log buffer */
    producer_arg_t *parg = malloc(sizeof(*parg));
    if (parg) {
        parg->read_fd = pipefd[0];
        strncpy(parg->container_id, req->container_id, CONTAINER_ID_LEN - 1);
        parg->buf = &ctx->log_buffer;
        pthread_t prod_tid;
        if (pthread_create(&prod_tid, NULL, producer_thread_fn, parg) == 0)
            pthread_detach(prod_tid);
        else { free(parg); close(pipefd[0]); }
    } else {
        close(pipefd[0]);
    }

    /* NOTE: `stack` is intentionally not freed here.
       The child process is running on this stack. It will be freed
       when the container exits and the reaper calls waitpid, at which
       point the stack pages are reclaimed by the kernel (the child's
       address space is destroyed). */
    (void)stack;

    return record;
}

/* ------------------------------------------------------------------ */
/* Per-connection handler thread                                        */
/* ------------------------------------------------------------------ */

static void *handle_client(void *arg)
{
    client_arg_t     *ca  = (client_arg_t *)arg;
    int               fd  = ca->client_fd;
    supervisor_ctx_t *ctx = ca->ctx;
    free(ca);

    control_request_t  req;
    control_response_t resp;
    memset(&resp, 0, sizeof(resp));

    /* Read exactly one control_request_t */
    ssize_t n = recv(fd, &req, sizeof(req), MSG_WAITALL);
    if (n != (ssize_t)sizeof(req)) {
        close(fd);
        return NULL;
    }

    switch (req.kind) {

    /* ---- CMD_START: spawn container, return immediately ---- */
    case CMD_START: {
        container_record_t *rec = spawn_container(ctx, &req);
        if (!rec) {
            resp.status = -1;
            snprintf(resp.message, CONTROL_MESSAGE_LEN,
                     "ERROR: failed to start container '%s'",
                     req.container_id);
        } else {
            resp.status = 0;
            snprintf(resp.message, CONTROL_MESSAGE_LEN,
                     "Started container '%s'  (host PID %d)",
                     rec->id, rec->host_pid);
        }
        (void)send(fd, &resp, sizeof(resp), 0);
        break;
    }

    /* ---- CMD_RUN: spawn container, block until it exits ---- */
    case CMD_RUN: {
        container_record_t *rec = spawn_container(ctx, &req);
        if (!rec) {
            resp.status = -1;
            snprintf(resp.message, CONTROL_MESSAGE_LEN,
                     "ERROR: failed to start container '%s'",
                     req.container_id);
            (void)send(fd, &resp, sizeof(resp), 0);
            break;
        }

        /* Wait for this container to reach a terminal state.
           g_container_exited is broadcast by the reaper whenever any
           container exits; we loop to handle spurious wakeups. */
        pthread_mutex_lock(&ctx->metadata_lock);
        while (rec->state == CONTAINER_STARTING ||
               rec->state == CONTAINER_RUNNING) {
            pthread_cond_wait(&g_container_exited, &ctx->metadata_lock);
        }
        int code  = rec->exit_code;
        int sig   = rec->exit_signal;
        container_state_t st = rec->state;
        pthread_mutex_unlock(&ctx->metadata_lock);

        resp.status = 0;
        if (sig != 0)
            snprintf(resp.message, CONTROL_MESSAGE_LEN,
                     "Container '%s' %s  (signal %d)",
                     rec->id, state_to_string(st), sig);
        else
            snprintf(resp.message, CONTROL_MESSAGE_LEN,
                     "Container '%s' %s  (exit code %d)",
                     rec->id, state_to_string(st), code);
        (void)send(fd, &resp, sizeof(resp), 0);
        break;
    }

    /* ---- CMD_PS: list all tracked containers ---- */
    case CMD_PS: {
        resp.status = 0;
        snprintf(resp.message, CONTROL_MESSAGE_LEN, "Container list:");
        (void)send(fd, &resp, sizeof(resp), 0);

        /* Send a header line */
        const char *hdr =
            "ID               PID      STATE       STARTED    "
            "SOFT(MiB) HARD(MiB)\n"
            "------------------------------------------------------------"
            "-----------\n";
        (void)send(fd, hdr, strlen(hdr), 0);

        pthread_mutex_lock(&ctx->metadata_lock);
        container_record_t *c = ctx->containers;
        while (c) {
            char ts_buf[32];
            struct tm *tmi = localtime(&c->started_at);
            strftime(ts_buf, sizeof(ts_buf), "%H:%M:%S", tmi);

            char line[512];
            snprintf(line, sizeof(line),
                     "%-16s %-8d %-11s %-10s %-9lu %-9lu\n",
                     c->id, c->host_pid, state_to_string(c->state),
                     ts_buf,
                     c->soft_limit_bytes >> 20,
                     c->hard_limit_bytes >> 20);
            (void)send(fd, line, strlen(line), 0);
            c = c->next;
        }
        pthread_mutex_unlock(&ctx->metadata_lock);
        break;
    }

    /* ---- CMD_LOGS: stream a container's log file ---- */
    case CMD_LOGS: {
        char log_path[PATH_MAX];
        snprintf(log_path, sizeof(log_path),
                 "%s/%s.log", LOG_DIR, req.container_id);

        int lfd = open(log_path, O_RDONLY);
        if (lfd < 0) {
            resp.status = -1;
            snprintf(resp.message, CONTROL_MESSAGE_LEN,
                     "No log found for container '%s'",
                     req.container_id);
            (void)send(fd, &resp, sizeof(resp), 0);
        } else {
            resp.status = 0;
            snprintf(resp.message, CONTROL_MESSAGE_LEN,
                     "Logs for '%s':", req.container_id);
            (void)send(fd, &resp, sizeof(resp), 0);

            char buf[4096];
            ssize_t r;
            while ((r = read(lfd, buf, sizeof(buf))) > 0)
                (void)send(fd, buf, (size_t)r, 0);
            close(lfd);
        }
        break;
    }

    /* ---- CMD_STOP: send SIGTERM to a running container ---- */
    case CMD_STOP: {
        pthread_mutex_lock(&ctx->metadata_lock);
        container_record_t *c = ctx->containers;
        while (c && strcmp(c->id, req.container_id) != 0) c = c->next;

        if (!c) {
            pthread_mutex_unlock(&ctx->metadata_lock);
            resp.status = -1;
            snprintf(resp.message, CONTROL_MESSAGE_LEN,
                     "Container '%s' not found", req.container_id);
            (void)send(fd, &resp, sizeof(resp), 0);
            break;
        }
        if (c->state != CONTAINER_RUNNING &&
            c->state != CONTAINER_STARTING) {
            const char *st = state_to_string(c->state);
            pthread_mutex_unlock(&ctx->metadata_lock);
            resp.status = -1;
            snprintf(resp.message, CONTROL_MESSAGE_LEN,
                     "Container '%s' is not running (state: %s)",
                     req.container_id, st);
            (void)send(fd, &resp, sizeof(resp), 0);
            break;
        }

        /* Mark stop as requested BEFORE sending the signal so the
           reaper can classify the exit as STOPPED, not KILLED */
        c->stop_requested = 1;
        pid_t pid = c->host_pid;
        pthread_mutex_unlock(&ctx->metadata_lock);

        kill(pid, SIGTERM);

        resp.status = 0;
        snprintf(resp.message, CONTROL_MESSAGE_LEN,
                 "Sent SIGTERM to container '%s' (PID %d)",
                 req.container_id, pid);
        (void)send(fd, &resp, sizeof(resp), 0);
        break;
    }

    default:
        resp.status = -1;
        snprintf(resp.message, CONTROL_MESSAGE_LEN,
                 "Unknown command kind %d", req.kind);
        (void)send(fd, &resp, sizeof(resp), 0);
        break;
    }

    close(fd);
    return NULL;
}

/* ------------------------------------------------------------------ */
/* Signal handlers                                                     */
/* ------------------------------------------------------------------ */

static void shutdown_handler(int sig)
{
    (void)sig;
    g_shutdown = 1;
    /* Interrupt the accept() call so the supervisor can exit cleanly */
    if (g_supervisor && g_supervisor->server_fd >= 0)
        shutdown(g_supervisor->server_fd, SHUT_RDWR);
}

/* ------------------------------------------------------------------ */
/* run_supervisor: the long-running daemon                             */
/* ------------------------------------------------------------------ */

static int run_supervisor(const char *rootfs)
{
    supervisor_ctx_t ctx;
    memset(&ctx, 0, sizeof(ctx));
    ctx.server_fd  = -1;
    ctx.monitor_fd = -1;
    g_supervisor   = &ctx;

    /* Block SIGCHLD in the main thread BEFORE creating any threads.
       All subsequently created threads inherit this mask, so SIGCHLD
       is blocked process-wide. The dedicated reaper thread uses
       sigtimedwait to receive it safely. */
    sigset_t sigchld_mask;
    sigemptyset(&sigchld_mask);
    sigaddset(&sigchld_mask, SIGCHLD);
    pthread_sigmask(SIG_BLOCK, &sigchld_mask, NULL);

    /* Install SIGINT / SIGTERM handlers for graceful shutdown */
    struct sigaction sa;
    memset(&sa, 0, sizeof(sa));
    sa.sa_handler = shutdown_handler;
    sigaction(SIGINT,  &sa, NULL);
    sigaction(SIGTERM, &sa, NULL);

    /* Initialise the metadata lock */
    if (pthread_mutex_init(&ctx.metadata_lock, NULL) != 0) {
        perror("pthread_mutex_init");
        return 1;
    }

    /* Initialise the bounded log buffer */
    if (bounded_buffer_init(&ctx.log_buffer) != 0) {
        perror("bounded_buffer_init");
        pthread_mutex_destroy(&ctx.metadata_lock);
        return 1;
    }

    /* Create the log directory */
    (void)mkdir(LOG_DIR, 0755);

    /* Open the kernel monitor device (non-fatal if module not loaded) */
    ctx.monitor_fd = open("/dev/" DEVICE_NAME, O_RDWR);
    if (ctx.monitor_fd < 0)
        fprintf(stderr,
                "[supervisor] Warning: /dev/%s not available (%s). "
                "Kernel monitoring disabled.\n",
                DEVICE_NAME, strerror(errno));

    /* Create the UNIX domain control socket */
    (void)unlink(CONTROL_PATH);
    ctx.server_fd = socket(AF_UNIX, SOCK_STREAM, 0);
    if (ctx.server_fd < 0) { perror("socket"); return 1; }

    struct sockaddr_un addr;
    memset(&addr, 0, sizeof(addr));
    addr.sun_family = AF_UNIX;
    strncpy(addr.sun_path, CONTROL_PATH, sizeof(addr.sun_path) - 1);
    if (bind(ctx.server_fd, (struct sockaddr *)&addr, sizeof(addr)) < 0) {
        perror("bind"); return 1;
    }
    if (listen(ctx.server_fd, 32) < 0) { perror("listen"); return 1; }

    /* Start the logging consumer thread */
    if (pthread_create(&ctx.logger_thread, NULL, logging_thread, &ctx) != 0) {
        perror("pthread_create logger"); return 1;
    }

    /* Start the reaper thread */
    pthread_t reaper_tid;
    if (pthread_create(&reaper_tid, NULL, reaper_fn, &ctx) != 0) {
        perror("pthread_create reaper"); return 1;
    }

    printf("[supervisor] Started. Control socket: %s\n", CONTROL_PATH);
    printf("[supervisor] Base rootfs: %s\n", rootfs);
    printf("[supervisor] Press Ctrl-C to shut down.\n");
    fflush(stdout);

    /* Accept loop: each connection is handled in a detached thread */
    while (!g_shutdown) {
        int client_fd = accept(ctx.server_fd, NULL, NULL);
        if (client_fd < 0) {
            if (errno == EINTR || errno == ECONNABORTED) continue;
            break; /* Shutdown or real error */
        }
        client_arg_t *ca = malloc(sizeof(*ca));
        if (!ca) { close(client_fd); continue; }
        ca->client_fd = client_fd;
        ca->ctx       = &ctx;

        pthread_t tid;
        if (pthread_create(&tid, NULL, handle_client, ca) == 0)
            pthread_detach(tid);
        else { free(ca); close(client_fd); }
    }

    /* ---- Graceful shutdown ---- */
    printf("\n[supervisor] Shutting down...\n");
    fflush(stdout);

    /* Kill all still-running containers */
    pthread_mutex_lock(&ctx.metadata_lock);
    container_record_t *c = ctx.containers;
    while (c) {
        if (c->state == CONTAINER_RUNNING ||
            c->state == CONTAINER_STARTING) {
            c->stop_requested = 1;
            kill(c->host_pid, SIGTERM);
        }
        c = c->next;
    }
    pthread_mutex_unlock(&ctx.metadata_lock);

    /* Give containers up to 1 s to exit */
    sleep(1);

    /* Signal reaper to stop and wait for it (exits within ~1 s) */
    ctx.should_stop = 1;
    pthread_join(reaper_tid, NULL);

    /* Flush and stop the logger */
    bounded_buffer_begin_shutdown(&ctx.log_buffer);
    pthread_join(ctx.logger_thread, NULL);

    /* Release resources */
    close(ctx.server_fd);
    (void)unlink(CONTROL_PATH);
    if (ctx.monitor_fd >= 0) close(ctx.monitor_fd);

    pthread_mutex_lock(&ctx.metadata_lock);
    container_record_t *cur = ctx.containers;
    while (cur) {
        container_record_t *nxt = cur->next;
        free(cur);
        cur = nxt;
    }
    pthread_mutex_unlock(&ctx.metadata_lock);

    bounded_buffer_destroy(&ctx.log_buffer);
    pthread_mutex_destroy(&ctx.metadata_lock);

    printf("[supervisor] Done.\n");
    return 0;
}

/* ------------------------------------------------------------------ */
/* send_control_request: CLI client path                               */
/* ------------------------------------------------------------------ */

static int send_control_request(const control_request_t *req)
{
    int fd = socket(AF_UNIX, SOCK_STREAM, 0);
    if (fd < 0) { perror("socket"); return 1; }

    struct sockaddr_un addr;
    memset(&addr, 0, sizeof(addr));
    addr.sun_family = AF_UNIX;
    strncpy(addr.sun_path, CONTROL_PATH, sizeof(addr.sun_path) - 1);

    if (connect(fd, (struct sockaddr *)&addr, sizeof(addr)) < 0) {
        fprintf(stderr,
                "Cannot connect to supervisor at %s: %s\n"
                "Is the supervisor running? "
                "Start it with: sudo ./engine supervisor <rootfs-base>\n",
                CONTROL_PATH, strerror(errno));
        close(fd);
        return 1;
    }

    /* Send the request */
    if (send(fd, req, sizeof(*req), 0) != (ssize_t)sizeof(*req)) {
        perror("send"); close(fd); return 1;
    }

    /* Read the fixed-size response header */
    control_response_t resp;
    ssize_t n = recv(fd, &resp, sizeof(resp), MSG_WAITALL);
    if (n != (ssize_t)sizeof(resp)) {
        fprintf(stderr, "Failed to receive response from supervisor\n");
        close(fd);
        return 1;
    }
    printf("%s\n", resp.message);

    /* Read any additional streamed data (ps listing, log file content) */
    char buf[4096];
    ssize_t r;
    while ((r = recv(fd, buf, sizeof(buf) - 1, 0)) > 0) {
        buf[r] = '\0';
        printf("%s", buf);
    }
    fflush(stdout);

    close(fd);
    return (resp.status == 0) ? 0 : 1;
}

/* ------------------------------------------------------------------ */
/* CLI command dispatchers (kept from boilerplate)                     */
/* ------------------------------------------------------------------ */

static int cmd_start(int argc, char *argv[])
{
    control_request_t req;
    if (argc < 5) {
        fprintf(stderr,
                "Usage: %s start <id> <container-rootfs> <command>"
                " [--soft-mib N] [--hard-mib N] [--nice N]\n", argv[0]);
        return 1;
    }
    memset(&req, 0, sizeof(req));
    req.kind = CMD_START;
    strncpy(req.container_id, argv[2], sizeof(req.container_id) - 1);
    strncpy(req.rootfs,       argv[3], sizeof(req.rootfs)        - 1);
    strncpy(req.command,      argv[4], sizeof(req.command)       - 1);
    req.soft_limit_bytes = DEFAULT_SOFT_LIMIT;
    req.hard_limit_bytes = DEFAULT_HARD_LIMIT;
    if (parse_optional_flags(&req, argc, argv, 5) != 0) return 1;
    return send_control_request(&req);
}

static int cmd_run(int argc, char *argv[])
{
    control_request_t req;
    if (argc < 5) {
        fprintf(stderr,
                "Usage: %s run <id> <container-rootfs> <command>"
                " [--soft-mib N] [--hard-mib N] [--nice N]\n", argv[0]);
        return 1;
    }
    memset(&req, 0, sizeof(req));
    req.kind = CMD_RUN;
    strncpy(req.container_id, argv[2], sizeof(req.container_id) - 1);
    strncpy(req.rootfs,       argv[3], sizeof(req.rootfs)        - 1);
    strncpy(req.command,      argv[4], sizeof(req.command)       - 1);
    req.soft_limit_bytes = DEFAULT_SOFT_LIMIT;
    req.hard_limit_bytes = DEFAULT_HARD_LIMIT;
    if (parse_optional_flags(&req, argc, argv, 5) != 0) return 1;
    return send_control_request(&req);
}

static int cmd_ps(void)
{
    control_request_t req;
    memset(&req, 0, sizeof(req));
    req.kind = CMD_PS;
    return send_control_request(&req);
}

static int cmd_logs(int argc, char *argv[])
{
    control_request_t req;
    if (argc < 3) {
        fprintf(stderr, "Usage: %s logs <id>\n", argv[0]);
        return 1;
    }
    memset(&req, 0, sizeof(req));
    req.kind = CMD_LOGS;
    strncpy(req.container_id, argv[2], sizeof(req.container_id) - 1);
    return send_control_request(&req);
}

static int cmd_stop(int argc, char *argv[])
{
    control_request_t req;
    if (argc < 3) {
        fprintf(stderr, "Usage: %s stop <id>\n", argv[0]);
        return 1;
    }
    memset(&req, 0, sizeof(req));
    req.kind = CMD_STOP;
    strncpy(req.container_id, argv[2], sizeof(req.container_id) - 1);
    return send_control_request(&req);
}

/* ------------------------------------------------------------------ */
/* main                                                                */
/* ------------------------------------------------------------------ */

int main(int argc, char *argv[])
{
    if (argc < 2) { usage(argv[0]); return 1; }

    if (strcmp(argv[1], "supervisor") == 0) {
        if (argc < 3) {
            fprintf(stderr, "Usage: %s supervisor <base-rootfs>\n", argv[0]);
            return 1;
        }
        return run_supervisor(argv[2]);
    }
    if (strcmp(argv[1], "start") == 0) return cmd_start(argc, argv);
    if (strcmp(argv[1], "run")   == 0) return cmd_run  (argc, argv);
    if (strcmp(argv[1], "ps")    == 0) return cmd_ps   ();
    if (strcmp(argv[1], "logs")  == 0) return cmd_logs (argc, argv);
    if (strcmp(argv[1], "stop")  == 0) return cmd_stop (argc, argv);

    usage(argv[0]);
    return 1;
}