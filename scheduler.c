#include <stdio.h>
#include <stdlib.h>
#include <string.h>
#include <errno.h>
#include <unistd.h>
#include <fcntl.h>
#include <sys/stat.h>
#include <sys/mman.h>
#include <sys/neutrino.h>
#include <sys/netmgr.h>
#include <pthread.h>
#include <time.h>

#define MAX_TASKS 32
#define PULSE_CODE_TIMER _PULSE_CODE_MINAVAIL
#define MSG_TYPE_ADD_TASK 0x100
#define MSG_TYPE_REMOVE_TASK 0x101
#define SCHEDULER_NAME_GLOBAL "/scheduler_chid"

// Task structure
typedef struct {
    int task_id;
    char task_name[64];
    int period_ms;
    int active;
    timer_t timer_id;
    struct sigevent event;
} Task;

// Shared memory structure for tasks
typedef struct {
    pthread_mutex_t mutex;
    int task_count;
    Task tasks[MAX_TASKS];
} SharedTaskList;

// Shared structure for scheduler channel info
typedef struct {
    pid_t pid;
    int chid;
} SchedulerInfo;

// Message structures
typedef struct {
    struct _pulse pulse;
} PulseMsg;

typedef struct {
    uint16_t type;
    int task_id;
    char task_name[64];
    int period_ms;
} TaskMsg;

// Global variables
int chid;
SharedTaskList *shared_tasks;
SchedulerInfo *scheduler_info;
char shm_name[] = "/scheduler_tasks";

// Function prototypes
void init_shared_memory(void);
void cleanup_shared_memory(void);
void register_channel_info(void);
void unregister_channel_info(void);
int add_task(const char *name, int period_ms);
int remove_task(int task_id);
void trigger_task(int task_id);
void handle_pulse(int code, int value);
void handle_message(TaskMsg *msg, int rcvid);

// Initialize shared memory for tasks
void init_shared_memory(void) {
    int fd;

    // Reset shared memory each time scheduler starts (Option A)
    shm_unlink(shm_name);

    fd = shm_open(shm_name, O_CREAT | O_RDWR, 0666);
    if (fd == -1) {
        perror("shm_open");
        exit(EXIT_FAILURE);
    }

    if (ftruncate(fd, sizeof(SharedTaskList)) == -1) {
        perror("ftruncate");
        close(fd);
        exit(EXIT_FAILURE);
    }

    shared_tasks = mmap(NULL, sizeof(SharedTaskList),
                        PROT_READ | PROT_WRITE, MAP_SHARED, fd, 0);
    if (shared_tasks == MAP_FAILED) {
        perror("mmap");
        close(fd);
        exit(EXIT_FAILURE);
    }

    close(fd);

    // Initialize mutex with PROCESS_SHARED attribute
    pthread_mutexattr_t attr;
    pthread_mutexattr_init(&attr);
    pthread_mutexattr_setpshared(&attr, PTHREAD_PROCESS_SHARED);
    pthread_mutex_init(&shared_tasks->mutex, &attr);
    pthread_mutexattr_destroy(&attr);

    shared_tasks->task_count = 0;
    memset(shared_tasks->tasks, 0, sizeof(shared_tasks->tasks));

    msync(shared_tasks, sizeof(SharedTaskList), MS_SYNC);

    printf("Shared memory initialized at %p\n", shared_tasks);
    printf("Initial task_count: %d\n", shared_tasks->task_count);
}

// Register channel information for clients to discover
void register_channel_info(void) {
    int fd;

    shm_unlink(SCHEDULER_NAME_GLOBAL);

    fd = shm_open(SCHEDULER_NAME_GLOBAL, O_CREAT | O_RDWR, 0666);
    if (fd == -1) {
        perror("shm_open (channel info)");
        exit(EXIT_FAILURE);
    }

    if (ftruncate(fd, sizeof(SchedulerInfo)) == -1) {
        perror("ftruncate (channel info)");
        close(fd);
        exit(EXIT_FAILURE);
    }

    scheduler_info = mmap(NULL, sizeof(SchedulerInfo),
                          PROT_READ | PROT_WRITE, MAP_SHARED, fd, 0);
    if (scheduler_info == MAP_FAILED) {
        perror("mmap (channel info)");
        close(fd);
        exit(EXIT_FAILURE);
    }

    close(fd);

    scheduler_info->pid = getpid();
    scheduler_info->chid = chid;

    msync(scheduler_info, sizeof(SchedulerInfo), MS_SYNC);

    printf("Channel info registered: PID=%d, CHID=%d\n",
           scheduler_info->pid, scheduler_info->chid);
}

// Unregister channel information
void unregister_channel_info(void) {
    if (scheduler_info != NULL) {
        munmap(scheduler_info, sizeof(SchedulerInfo));
    }
    shm_unlink(SCHEDULER_NAME_GLOBAL);
    printf("Channel info unregistered\n");
}

// Cleanup shared memory
void cleanup_shared_memory(void) {
    if (shared_tasks != NULL) {
        pthread_mutex_destroy(&shared_tasks->mutex);
        munmap(shared_tasks, sizeof(SharedTaskList));
    }
    shm_unlink(shm_name);
    printf("Shared memory cleaned up\n");
}

// Add a new task
int add_task(const char *name, int period_ms) {
    pthread_mutex_lock(&shared_tasks->mutex);

    if (shared_tasks->task_count >= MAX_TASKS) {
        pthread_mutex_unlock(&shared_tasks->mutex);
        printf("Error: Maximum tasks reached\n");
        return -1;
    }

    int idx = -1;
    for (int i = 0; i < MAX_TASKS; i++) {
        if (!shared_tasks->tasks[i].active) {
            idx = i;
            break;
        }
    }

    if (idx == -1) {
        pthread_mutex_unlock(&shared_tasks->mutex);
        printf("Error: No free task slot\n");
        return -1;
    }

    Task *task = &shared_tasks->tasks[idx];
    task->task_id = idx;
    strncpy(task->task_name, name, sizeof(task->task_name) - 1);
    task->task_name[sizeof(task->task_name) - 1] = '\0';
    task->period_ms = period_ms;

    // ✅ Correct: connect timer pulses to scheduler's own channel
    int coid = ConnectAttach(ND_LOCAL_NODE, getpid(), chid, 0, 0);
    if (coid == -1) {
        perror("ConnectAttach (timer pulse)");
        pthread_mutex_unlock(&shared_tasks->mutex);
        return -1;
    }

    SIGEV_PULSE_INIT(&task->event,
                     coid,
                     SIGEV_PULSE_PRIO_INHERIT,
                     PULSE_CODE_TIMER,
                     idx);

    if (timer_create(CLOCK_REALTIME, &task->event, &task->timer_id) == -1) {
        perror("timer_create");
        ConnectDetach(coid);
        pthread_mutex_unlock(&shared_tasks->mutex);
        return -1;
    }

    struct itimerspec itime;
    itime.it_value.tv_sec = period_ms / 1000;
    itime.it_value.tv_nsec = (period_ms % 1000) * 1000000;
    itime.it_interval = itime.it_value;

    if (timer_settime(task->timer_id, 0, &itime, NULL) == -1) {
        perror("timer_settime");
        timer_delete(task->timer_id);
        ConnectDetach(coid);
        pthread_mutex_unlock(&shared_tasks->mutex);
        return -1;
    }

    // ✅ Timer now holds a reference internally – we can drop ours
    ConnectDetach(coid);

    task->active = 1;
    shared_tasks->task_count++;

    msync(shared_tasks, sizeof(SharedTaskList), MS_SYNC | MS_INVALIDATE);

    printf("Task added: ID=%d, Name=%s, Period=%dms\n",
           task->task_id, task->task_name, task->period_ms);
    printf(">>> task_count is now: %d <<<\n", shared_tasks->task_count);

    pthread_mutex_unlock(&shared_tasks->mutex);

    return task->task_id;
}

// Remove a task
int remove_task(int task_id) {
    if (task_id < 0 || task_id >= MAX_TASKS) {
        printf("Invalid task_id: %d\n", task_id);
        return -1;
    }

    pthread_mutex_lock(&shared_tasks->mutex);

    Task *task = &shared_tasks->tasks[task_id];
    if (!task->active) {
        pthread_mutex_unlock(&shared_tasks->mutex);
        printf("Task %d is not active\n", task_id);
        return -1;
    }

    // Stop the timer so it no longer sends pulses
    if (timer_delete(task->timer_id) == -1) {
        perror("timer_delete");
        // still mark inactive to avoid zombie task
    }

    printf("Task removed: ID=%d, Name=%s\n", task->task_id, task->task_name);

    task->active = 0;
    task->period_ms = 0;
    task->task_name[0] = '\0';

    if (shared_tasks->task_count > 0)
        shared_tasks->task_count--;

    msync(shared_tasks, sizeof(SharedTaskList), MS_SYNC | MS_INVALIDATE);

    printf(">>> task_count is now: %d <<<\n", shared_tasks->task_count);

    pthread_mutex_unlock(&shared_tasks->mutex);

    return 0;   // ✅ 0 = success (what client expects)
}

// Trigger task execution
void trigger_task(int task_id) {
    if (task_id < 0 || task_id >= MAX_TASKS) {
        return;
    }

    pthread_mutex_lock(&shared_tasks->mutex);

    Task *task = &shared_tasks->tasks[task_id];
    if (task->active) {
        printf("[%ld] Task triggered: ID=%d, Name=%s\n",
               time(NULL), task->task_id, task->task_name);
    }

    pthread_mutex_unlock(&shared_tasks->mutex);
}

// Handle pulse events
void handle_pulse(int code, int value) {
    if (code == PULSE_CODE_TIMER) {
        trigger_task(value);
    } else {
        printf("Unknown pulse code: %d\n", code);
    }
}

// Handle messages
void handle_message(TaskMsg *msg, int rcvid) {
    TaskMsg reply;
    reply.type = msg->type;
    reply.task_id = -1;

    switch (msg->type) {
        case MSG_TYPE_ADD_TASK:
            reply.task_id = add_task(msg->task_name, msg->period_ms);
            break;

        case MSG_TYPE_REMOVE_TASK:
            reply.task_id = remove_task(msg->task_id); // 0 = success
            break;

        default:
            printf("Unknown message type: 0x%x\n", msg->type);
            break;
    }

    MsgReply(rcvid, 0, &reply, sizeof(reply));
}

int main(void) {
    printf("QNX Scheduler Process Starting...\n");
    printf("PID: %d\n", getpid());

    init_shared_memory();

    chid = ChannelCreate(0);
    if (chid == -1) {
        perror("ChannelCreate");
        cleanup_shared_memory();
        return EXIT_FAILURE;
    }

    printf("Channel created: chid=%d\n", chid);

    register_channel_info();

    printf("Scheduler ready. Waiting for messages and pulses...\n\n");

    union {
        PulseMsg pulse;
        TaskMsg msg;
    } recv_buf;

    int rcvid;
    while (1) {
        rcvid = MsgReceive(chid, &recv_buf, sizeof(recv_buf), NULL);

        if (rcvid == -1) {
            perror("MsgReceive");
            break;
        }

        if (rcvid == 0) {
            handle_pulse(recv_buf.pulse.pulse.code,
                         recv_buf.pulse.pulse.value.sival_int);
        } else {
            handle_message(&recv_buf.msg, rcvid);
        }
    }

    ChannelDestroy(chid);
    unregister_channel_info();
    cleanup_shared_memory();

    printf("Scheduler shutting down\n");
    return EXIT_SUCCESS;
}