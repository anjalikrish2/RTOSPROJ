#include <stdio.h>
#include <stdlib.h>
#include <string.h>
#include <unistd.h>
#include <fcntl.h>
#include <sys/mman.h>
#include <sys/neutrino.h>
#include <sys/netmgr.h>
#include <pthread.h>
#include <time.h>

#define MSG_TYPE_ADD_TASK 0x100
#define MSG_TYPE_REMOVE_TASK 0x101
#define MAX_TASKS 32
#define SCHEDULER_NAME_GLOBAL "/scheduler_chid"

typedef struct {
    uint16_t type;
    int task_id;
    char task_name[64];
    int period_ms;
} TaskMsg;

// Shared memory structures (matching scheduler EXACTLY)
typedef struct {
    int task_id;
    char task_name[64];
    int period_ms;
    int active;
    timer_t timer_id;
    struct sigevent event;
} Task;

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

// Global shared memory pointer
SharedTaskList *shared_tasks = NULL;
int shm_fd = -1;

// ---------------- SHM HELPER ----------------

void open_shared_memory() {
    if (shared_tasks != NULL) {
        munmap(shared_tasks, sizeof(SharedTaskList));
        shared_tasks = NULL;
    }

    if (shm_fd != -1) {
        close(shm_fd);
        shm_fd = -1;
    }

    shm_fd = shm_open("/scheduler_tasks", O_RDWR, 0666);
    if (shm_fd == -1) {
        perror("shm_open");
        printf("ERROR: Cannot access shared memory. Make sure scheduler is running!\n");
        return;
    }

    shared_tasks = mmap(NULL, sizeof(SharedTaskList),
                        PROT_READ | PROT_WRITE, MAP_SHARED, shm_fd, 0);
    if (shared_tasks == MAP_FAILED) {
        perror("mmap");
        shared_tasks = NULL;
        close(shm_fd);
        shm_fd = -1;
        return;
    }

    printf("✓ Shared memory connected at %p\n", shared_tasks);
}

void list_tasks() {
    if (shared_tasks == NULL) {
        printf("\n!!! ERROR: Shared memory not accessible !!!\n");
        printf("Make sure the scheduler is running first.\n");
        return;
    }

    msync(shared_tasks, sizeof(SharedTaskList), MS_INVALIDATE);

    pthread_mutex_lock(&shared_tasks->mutex);

    int count = shared_tasks->task_count;

    printf("\n");
    printf("==================================================\n");
    printf("           ACTIVE TASKS STATUS\n");
    printf("==================================================\n");
    printf("Total Active Tasks: %d out of %d maximum\n", count, MAX_TASKS);
    printf("==================================================\n\n");

    if (count == 0) {
        printf("    >>> NO ACTIVE TASKS <<<\n\n");
    } else {
        printf("%-5s %-25s %-15s %-10s\n", "ID", "Task Name", "Period (ms)", "Status");
        printf("------------------------------------------------------------------\n");

        int displayed = 0;
        for (int i = 0; i < MAX_TASKS; i++) {
            if (shared_tasks->tasks[i].active == 1) {
                printf("%-5d %-25s %-15d %-10s\n",
                       shared_tasks->tasks[i].task_id,
                       shared_tasks->tasks[i].task_name,
                       shared_tasks->tasks[i].period_ms,
                       "ACTIVE");
                displayed++;
            }
        }
        printf("------------------------------------------------------------------\n");
        printf("Displayed %d active task(s)\n", displayed);
    }

    pthread_mutex_unlock(&shared_tasks->mutex);
    printf("\n");
}

// ------------- FIND / CONNECT TO SCHEDULER -------------

int find_scheduler_chid(pid_t *out_pid, int *out_chid) {
    int fd;
    SchedulerInfo *info;

    fd = shm_open(SCHEDULER_NAME_GLOBAL, O_RDONLY, 0666);
    if (fd == -1) {
        perror("shm_open: Cannot find scheduler");
        printf("ERROR: Scheduler is not running or hasn't registered.\n");
        return -1;
    }

    info = mmap(NULL, sizeof(SchedulerInfo), PROT_READ, MAP_SHARED, fd, 0);
    if (info == MAP_FAILED) {
        perror("mmap");
        close(fd);
        return -1;
    }

    *out_pid = info->pid;
    *out_chid = info->chid;

    munmap(info, sizeof(SchedulerInfo));
    close(fd);

    return 0;
}

int connect_to_scheduler() {
    int coid;
    pid_t scheduler_pid;
    int scheduler_chid;

    if (find_scheduler_chid(&scheduler_pid, &scheduler_chid) == -1) {
        printf("FAILED: Cannot find scheduler. Start the scheduler first!\n");
        return -1;
    }

    printf("✓ Found scheduler: PID=%d, CHID=%d\n", scheduler_pid, scheduler_chid);

    coid = ConnectAttach(ND_LOCAL_NODE, scheduler_pid, scheduler_chid,
                         0, 0);
    if (coid == -1) {
        perror("ConnectAttach");
        printf("FAILED: Cannot connect to scheduler (PID=%d, CHID=%d)\n",
               scheduler_pid, scheduler_chid);
        return -1;
    }

    return coid;
}

// ---------------- RPC: ADD / REMOVE ----------------

int add_task_rpc(int coid, const char *name, int period_ms) {
    TaskMsg msg, reply;

    memset(&msg, 0, sizeof(msg));
    msg.type = MSG_TYPE_ADD_TASK;
    msg.task_id = -1;
    strncpy(msg.task_name, name, sizeof(msg.task_name) - 1);
    msg.task_name[sizeof(msg.task_name) - 1] = '\0';
    msg.period_ms = period_ms;

    if (MsgSend(coid, &msg, sizeof(msg), &reply, sizeof(reply)) == -1) {
        perror("MsgSend (add_task)");
        return -1;
    }

    if (reply.task_id >= 0) {
        printf("\n✓ SUCCESS: Task '%s' added with ID=%d\n", name, reply.task_id);
    } else {
        printf("\n✗ FAILED: Could not add task\n");
    }

    return reply.task_id;
}

int remove_task_rpc(int coid, int task_id) {
    TaskMsg msg, reply;

    memset(&msg, 0, sizeof(msg));
    msg.type = MSG_TYPE_REMOVE_TASK;
    msg.task_id = task_id;

    if (MsgSend(coid, &msg, sizeof(msg), &reply, sizeof(reply)) == -1) {
        perror("MsgSend (remove_task)");
        return -1;
    }

    if (reply.task_id == 0) {
        printf("\n✓ SUCCESS: Task ID=%d removed\n", task_id);
    } else {
        printf("\n✗ FAILED: Could not remove task ID=%d\n", task_id);
    }

    return reply.task_id;
}

// ---------------- UI / TEST SCENARIO ----------------

void print_menu() {
    printf("\n");
    printf("╔═══════════════════════════════════════════╗\n");
    printf("║      QNX SCHEDULER CLIENT MENU            ║\n");
    printf("╚═══════════════════════════════════════════╝\n");
    printf("  1. Add new task\n");
    printf("  2. Remove task\n");
    printf("  3. List all active tasks\n");
    printf("  4. Run automated test scenario\n");
    printf("  5. Exit\n");
    printf("───────────────────────────────────────────\n");
    printf("Enter choice: ");
}

void run_test_scenario(int coid) {
    printf("\n");
    printf("╔═══════════════════════════════════════════╗\n");
    printf("║      RUNNING TEST SCENARIO                ║\n");
    printf("╚═══════════════════════════════════════════╝\n");

    printf("\n[STEP 1] Adding 3 tasks with different periods...\n");
    int task1 = add_task_rpc(coid, "FastTask", 1000);
    sleep(1);
    int task2 = add_task_rpc(coid, "MediumTask", 2000);
    sleep(1);
    int task3 = add_task_rpc(coid, "SlowTask", 5000);

    printf("\nTask IDs created: %d, %d, %d\n", task1, task2, task3);
    sleep(2);
    list_tasks();

    printf("\n[STEP 2] Observing tasks for 10 seconds...\n");
    sleep(10);

    printf("\n[STEP 3] Adding a 4th task dynamically...\n");
    int task4 = add_task_rpc(coid, "DynamicTask", 3000);
    printf("Task ID created: %d\n", task4);
    sleep(2);
    list_tasks();

    printf("\n[STEP 4] Observing for 8 seconds...\n");
    sleep(8);

    printf("\n[STEP 5] Removing MediumTask (ID=%d)...\n", task2);
    remove_task_rpc(coid, task2);
    sleep(2);
    list_tasks();

    printf("\n[STEP 6] Observing for 8 seconds...\n");
    sleep(8);

    printf("\n[STEP 7] Cleaning up all remaining tasks...\n");
    remove_task_rpc(coid, task1);
    sleep(1);
    remove_task_rpc(coid, task3);
    sleep(1);
    remove_task_rpc(coid, task4);
    sleep(2);

    list_tasks();

    printf("\n");
    printf("╔═══════════════════════════════════════════╗\n");
    printf("║    TEST SCENARIO COMPLETED!               ║\n");
    printf("╚═══════════════════════════════════════════╝\n");
}

// ---------------- MAIN ----------------

int main() {
    int coid;
    int choice;
    char name[64];
    int period_ms, task_id;

    printf("\n");
    printf("╔═══════════════════════════════════════════╗\n");
    printf("║    QNX SCHEDULER CLIENT                   ║\n");
    printf("╚═══════════════════════════════════════════╝\n");
    printf("\n");

    coid = connect_to_scheduler();
    if (coid == -1) {
        printf("\n!!! CRITICAL ERROR !!!\n");
        printf("Cannot connect to scheduler.\n");
        printf("Please start the scheduler first!\n");
        return EXIT_FAILURE;
    }

    printf("✓ Connected to scheduler (coid=%d)\n", coid);

    open_shared_memory();

    if (shared_tasks == NULL) {
        printf("\n!!! WARNING !!!\n");
        printf("Cannot access shared memory. List function will not work.\n");
        printf("Make sure scheduler is running properly.\n");
    } else {
        printf("✓ Initial task_count read from shared memory: %d\n",
               shared_tasks->task_count);
    }

    while (1) {
        print_menu();
        if (scanf("%d", &choice) != 1) {
            printf("Invalid input! Enter a number.\n");
            while (getchar() != '\n');
            continue;
        }
        while (getchar() != '\n'); // flush

        switch (choice) {
            case 1:
                printf("\nEnter task name: ");
                if (fgets(name, sizeof(name), stdin) != NULL) {
                    name[strcspn(name, "\n")] = 0;
                }
                printf("Enter period in milliseconds: ");
                if (scanf("%d", &period_ms) != 1) {
                    printf("Invalid input!\n");
                    while (getchar() != '\n');
                    break;
                }
                while (getchar() != '\n');

                add_task_rpc(coid, name, period_ms);
                sleep(1);
                list_tasks();
                break;

            case 2:
                printf("\nEnter task ID to remove: ");
                if (scanf("%d", &task_id) != 1) {
                    printf("Invalid input!\n");
                    while (getchar() != '\n');
                    break;
                }
                while (getchar() != '\n');

                remove_task_rpc(coid, task_id);
                sleep(1);
                list_tasks();
                break;

            case 3:
                list_tasks();
                break;

            case 4:
                run_test_scenario(coid);
                break;

            case 5:
                printf("\n╔═══════════════════════════════════════════╗\n");
                printf("║           EXITING CLIENT...               ║\n");
                printf("╚═══════════════════════════════════════════╝\n");
                if (shared_tasks != NULL) {
                    munmap(shared_tasks, sizeof(SharedTaskList));
                }
                if (shm_fd != -1) {
                    close(shm_fd);
                }
                ConnectDetach(coid);
                return EXIT_SUCCESS;

            default:
                printf("\n✗ Invalid choice! Please enter 1-5.\n");
                break;
        }
    }

    return 0;
}