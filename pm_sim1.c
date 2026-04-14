#include <stdio.h>
#include <stdlib.h>
#include <pthread.h>
#include <string.h>
#include <unistd.h>

#define MAX_PROCESSES 64
#define MAX_CHILDREN 16

// রিকোয়ারমেন্ট অনুযায়ী স্টেটসমূহ
typedef enum {
    RUNNING,  // ACTIVE
    WAITING,  // BLOCKED
    ZOMBIE,   // TERMINATED but not reaped
    TERMINATED // REAPED/REMOVED
} ProcessState;

// Process Control Block (PCB) Structure
typedef struct {
    int pid;
    int pparent_id; // PPID
    ProcessState state;
    int exit_status;
    int children[MAX_CHILDREN]; // Collection of child processes
    int child_count;
} PCB;

// গ্লোবাল ডাটা স্ট্রাকচার
PCB process_table[MAX_PROCESSES];
int next_pid = 1;
pthread_mutex_t table_mutex = PTHREAD_MUTEX_INITIALIZER;
pthread_cond_t monitor_cond = PTHREAD_COND_INITIALIZER;
int table_changed = 0;
char last_action[256];

// ফাংশন প্রোটোটাইপসমূহ
void pm_ps(FILE *fp);
int pm_fork(int parent_pid, int thread_id);
void pm_exit(int pid, int status, int thread_id);
void pm_wait(int parent_pid, int child_pid, int thread_id);
void pm_kill(int pid, int thread_id);

// ১. সিস্টেম ইনিশিয়ালাইজ (Init process PID 1 তৈরি করা)
void init_system() {
    for (int i = 0; i < MAX_PROCESSES; i++) {
        process_table[i].pid = -1;
        process_table[i].child_count = 0;
    }
    // Initial process (init)
    process_table[0].pid = 1;
    process_table[0].pparent_id = 0;
    process_table[0].state = RUNNING;
    process_table[0].exit_status = -1;
    next_pid = 2;
}

// ২. প্রসেস টেবিল ইন্সপেকশন (pm_ps)
    void pm_ps(FILE *fp) { 
        fprintf(fp, "PID\tPPID\tSTATE\t\tEXIT_STATUS\n");
        fprintf(fp, "----------------------------------------------\n");
        for (int i = 0; i < MAX_PROCESSES; i++) {
            // রিকোয়ারমেন্ট: TERMINATED প্রসেস দেখানো যাবে না
            if (process_table[i].pid != -1 && process_table[i].state != TERMINATED) {
                char *state_str = (process_table[i].state == RUNNING) ? "RUNNING" :
                                (process_table[i].state == WAITING) ? "WAITING" : "ZOMBIE";
                
                if (process_table[i].state == ZOMBIE)
                    fprintf(fp, "%d\t%d\t%s\t%d\n", process_table[i].pid, process_table[i].pparent_id, state_str, process_table[i].exit_status);
                else
                    fprintf(fp, "%d\t%d\t%s\t-\n", process_table[i].pid, process_table[i].pparent_id, state_str);
            }
        }
        fprintf(fp, "\n");
}

// ৩. মনিটর থ্রেড
void* monitor_thread_func(void* arg) {
    FILE *fp = fopen("snapshots.txt", "a");
    if (!fp) return NULL;
    
    while (1) {
        pthread_mutex_lock(&table_mutex);
        while (!table_changed) {
            pthread_cond_wait(&monitor_cond, &table_mutex);
        }
        fprintf(fp, "%s\n", last_action);
        pm_ps(fp);
        table_changed = 0;
        fflush(fp);
        pthread_mutex_unlock(&table_mutex);
    }
    fclose(fp);
    return NULL;
}

// ৪. প্রসেস অপারেশনস (pm_fork)
int pm_fork(int parent_pid, int thread_id) {
    pthread_mutex_lock(&table_mutex);
    int new_pid = -1;
    int parent_idx = -1;

    // প্যারেন্ট খুঁজে বের করা
    for(int i=0; i<MAX_PROCESSES; i++) {
        if(process_table[i].pid == parent_pid) { 
            parent_idx = i; break;
        }
    }

    if (parent_idx != -1) {
        for (int i = 0; i < MAX_PROCESSES; i++) {
            if (process_table[i].pid == -1) {
                new_pid = next_pid++;
                process_table[i].pid = new_pid;
                process_table[i].pparent_id = parent_pid;
                process_table[i].state = RUNNING;
                process_table[i].exit_status = -1;
                process_table[i].child_count = 0;
                
                // প্যারেন্টের চাইল্ড লিস্টে অ্যাড করা
                if(process_table[parent_idx].child_count < MAX_CHILDREN) {
                    process_table[parent_idx].children[process_table[parent_idx].child_count++] = new_pid;
                }
                break;
            }
        }
    }

    sprintf(last_action, "Thread %d calls pm_fork %d", thread_id, parent_pid);
    table_changed = 1;
    pthread_cond_broadcast(&monitor_cond);
    pthread_mutex_unlock(&table_mutex);
    return new_pid;
}

// ৫. প্রসেস টার্মিনেশন (pm_exit)
void pm_exit(int pid, int status, int thread_id) {
    pthread_mutex_lock(&table_mutex);
    for (int i = 0; i < MAX_PROCESSES; i++) {
        if (process_table[i].pid == pid && process_table[i].state == RUNNING) {
            process_table[i].state = ZOMBIE;
            process_table[i].exit_status = status;
            sprintf(last_action, "Thread %d calls pm_exit %d %d", thread_id, pid, status);
            table_changed = 1;
            pthread_cond_broadcast(&monitor_cond); // প্যারেন্টকে জাগানোর জন্য
            break;
        }
    }
    pthread_mutex_unlock(&table_mutex);
}

// ৬. ওয়েট লজিক (pm_wait)
void pm_wait(int parent_pid, int child_pid, int thread_id) {
    pthread_mutex_lock(&table_mutex);
    
    // প্যারেন্টকে WAITING স্টেটে নেওয়া
    int p_idx = -1;
    for(int i=0; i<MAX_PROCESSES; i++) if(process_table[i].pid == parent_pid) { p_idx = i; break; }
    if(p_idx != -1) process_table[p_idx].state = WAITING;

    while (1) {
        int target_idx = -1;
        for (int i = 0; i < MAX_PROCESSES; i++) {
            if (process_table[i].pparent_id == parent_pid && process_table[i].pid != -1) {
                if (child_pid == -1 || process_table[i].pid == child_pid) {
                    if (process_table[i].state == ZOMBIE || process_table[i].state == TERMINATED) {
                        target_idx = i;
                        break;
                    }
                }
            }
        }

        if (target_idx != -1) {
            if(p_idx != -1) process_table[p_idx].state = RUNNING;
            process_table[target_idx].state = TERMINATED;
            process_table[target_idx].pid = -1; // Reaped
            sprintf(last_action, "Thread %d calls pm_wait %d %d", thread_id, parent_pid, child_pid);
            table_changed = 1;
            pthread_cond_broadcast(&monitor_cond);
            break;
        } else {
            // যদি কোন চাইল্ডই না থাকে তবে ট্রাভিয়ালি রিটার্ন
            int has_any_child = 0;
            for(int i=0; i<MAX_PROCESSES; i++) if(process_table[i].pparent_id == parent_pid && process_table[i].pid != -1) has_any_child = 1;
            if(!has_any_child) {
                if(p_idx != -1) process_table[p_idx].state = RUNNING;
                break;
            }
            pthread_cond_wait(&monitor_cond, &table_mutex);
        }
    }
    pthread_mutex_unlock(&table_mutex);
}

// ৭. টার্মিনেশন রিকোয়েস্ট (pm_kill)
void pm_kill(int pid, int thread_id) {
    pthread_mutex_lock(&table_mutex);
    for (int i = 0; i < MAX_PROCESSES; i++) {
        if (process_table[i].pid == pid) {
            process_table[i].state = ZOMBIE; // রিকোয়েস্টের ফলে জম্বি হবে
            process_table[i].exit_status = -1;
            sprintf(last_action, "Thread %d calls pm_kill %d", thread_id, pid);
            table_changed = 1;
            pthread_cond_broadcast(&monitor_cond);
            break;
        }
    }
    pthread_mutex_unlock(&table_mutex);
}

// ৮. ওয়ার্কার থ্রেড লজিক
typedef struct {
    char filename[256];
    int thread_idx;
} ThreadArgs;

void* worker_thread_func(void* arg) {
    ThreadArgs* t_args = (ThreadArgs*)arg;
    FILE* file = fopen(t_args->filename, "r");
    if (!file) return NULL;

    char line[256];
    while (fgets(line, sizeof(line), file)) {
        int a, b;
        if (sscanf(line, "fork %d", &a) == 1) pm_fork(a, t_args->thread_idx);
        else if (sscanf(line, "exit %d %d", &a, &b) == 2) pm_exit(a, b, t_args->thread_idx);
        else if (sscanf(line, "wait %d %d", &a, &b) == 2) pm_wait(a, b, t_args->thread_idx);
        else if (sscanf(line, "kill %d", &a) == 1) pm_kill(a, t_args->thread_idx);
        else if (sscanf(line, "sleep %d", &a) == 1) usleep(a * 1000);
        else if (strstr(line, "ps")) {
            pthread_mutex_lock(&table_mutex);
            printf("\n--- Console Snapshot (Thread %d) ---\n", t_args->thread_idx);
            pm_ps(stdout);
            pthread_mutex_unlock(&table_mutex);
        }
    }
    fclose(file);
    free(t_args);
    return NULL;
}

// ৯. মেইন ফাংশন
int main(int argc, char *argv[]) {
    if (argc < 2) {
        printf("Usage: %s thread0.txt thread1.txt ...\n", argv[0]);
        return 1;
    }

    init_system();
    
    // snapshots.txt ক্লিন করা এবং ইনিশিয়াল টেবিল প্রিন্ট
    FILE *f_init = fopen("snapshots.txt", "w");
    fprintf(f_init, "Initial Process Table\n");
    pm_ps(f_init);
    fclose(f_init);

    pthread_t monitor;
    pthread_create(&monitor, NULL, monitor_thread_func, NULL);

    int num_workers = argc - 1;
    pthread_t workers[num_workers];
    for (int i = 0; i < num_workers; i++) {
        ThreadArgs* args = malloc(sizeof(ThreadArgs));
        strcpy(args->filename, argv[i+1]);
        args->thread_idx = i; // ০ থেকে নাম্বারিং
        pthread_create(&workers[i], NULL, worker_thread_func, args);
    }

    for (int i = 0; i < num_workers; i++) {
        pthread_join(workers[i], NULL);
    }

    printf("Simulation Complete. Final snapshots saved in snapshots.txt\n");
    return 0;
}