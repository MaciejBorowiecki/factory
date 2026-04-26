// place your solution here
#include "../common/plant.h"

#include "../common/err.h"
#include <limits.h>
#include <pthread.h>
#include <stdbool.h>
#include <stdio.h>
#include <stdlib.h>

static int max(int a, int b) {
    return (a > b) ? a : b;
}

typedef struct task_st task_st;
typedef struct worker_st worker_st;

// wrapper for tasks & task lists
typedef struct task_st {
    task_t* task;

    pthread_cond_t collectors; // users waiting to  collect unfinished tasks

    // state of completion
    int finished_w; // count of workers that have already finished doing this task
    int station_id; // station id
    bool impossible; // this task won't be possible to do

    // task lists
    struct task_st* next_pending; // tasks to do
    struct task_st* next_global; // all tasks (for collect task)
} task_st_t;

// wrapper for worker
typedef struct worker_st {
    worker_t* worker;
    pthread_t thread; // creating thread for every worker
    pthread_cond_t w_wait; // wait for task here

    // variables for working on a given task
    bool is_busy; // is this worker currently in work
    task_st* assigned_task;
    int res_id;
} worker_st;

// global state of the factory
typedef struct {
    // pseudo consts
    int n_stations;
    int n_workers;
    int* st_capacities;
    int maxCap;

    bool shutdown;

    // variales for task dispathcing
    bool* is_st_free; // n_statoins sized array whether given station is free
    int* candidates; // buffer array for task dispatcher
    int cnt_st_free; // number of free stations
    worker_st* workers; // n_workers sized array for workers (wrappers)
    int registered_workers; // workers that have registred for work
    int expired_workers; // workers whose end_time > time(0)

    pthread_t dispatcher_thread;
    pthread_cond_t dispatcher_cond; // wait for change (add worker, free worker, add task) or timed wake up

    time_t next_wakup_time;

    // pointers to task lists
    task_st* pending_head;
    task_st* pending_tail;
    task_st* all_tasks_head;

    // global mutex simulating monitor
    pthread_mutex_t mutex;
} plant_st;

static plant_st factory; // global variable for controlling whole factory
static pthread_mutex_t lifecycle_mutex = PTHREAD_MUTEX_INITIALIZER;
static bool plant_initialized = false;

// amount of max workers at given moment
int max_workers(time_t time) {
    int res = 0;
    for (int i = 0; i < factory.registered_workers; i++) {
        worker_st* wst = &factory.workers[i];
        worker_t* w = wst->worker;
        if (w->end < time) {
            res++;
        }
    }
    return factory.n_workers - res;
}

void dispatch_tasks() {
    if (factory.cnt_st_free == 0) // no free stations
        return;

    task_st* ptr = factory.pending_head;
    task_st* prev = NULL;

    time_t now = time(0);
    time_t min_future_time = LONG_MAX;

    for(int i = 0; i < factory.registered_workers; i++){
        time_t w_time = factory.workers[i].worker->start;
        if(w_time > now && w_time < min_future_time){
            min_future_time = w_time;
        }
    }
    while (ptr != NULL) {
        task_t* t = ptr->task;
        time_t check_time = (t->start > now) ? t->start : now;
        int max_w = max_workers(check_time);

        // there can't be enough workers in the future
        bool is_impossible = false;

        if (t->capacity > factory.n_workers)
            is_impossible = true;
        else if (t->capacity > max_w)
            is_impossible = true;
        else if (ptr->impossible)
            is_impossible = true;

        // we can determine that task is impossible
        if (is_impossible) {
            ptr->impossible = true;
            ASSERT_ZERO(pthread_cond_broadcast(&ptr->collectors));

            // deleting from list
            if (prev == NULL)
                factory.pending_head = ptr->next_pending;
            else
                prev->next_pending = ptr->next_pending;

            if (ptr == factory.pending_tail)
                factory.pending_tail = prev;

            task_st* next = ptr->next_pending;
            ptr->next_pending = NULL;
            ptr = next;
            continue;
        }

        if (t->start > now) {
            if (t->start < min_future_time) {
                min_future_time = t->start;
            }
            prev = ptr;
            ptr = ptr->next_pending;
            continue;
        }

        // find the smallest free station with room for `t->capacity` workers
        int st_id = -1;
        for (int i = 0; i < factory.n_stations; i++) {
            if (factory.is_st_free[i] && factory.st_capacities[i] >= t->capacity) {
                if (st_id == -1 || factory.st_capacities[i] < factory.st_capacities[st_id])
                    st_id = i;
            }
        }

        // there is no station capable of storing `t->capacity workers` at the moment
        if (st_id == -1) {
            prev = ptr;
            ptr = ptr->next_pending;
            continue;
        }

        int found = 0;

        // find if there is enough workers for this task
        for (int i = 0; i < factory.registered_workers; i++) {
            worker_st* wst = &factory.workers[i];
            worker_t* w = wst->worker;

            if (!wst->is_busy && w->start <= now && w->end >= now) {
                factory.candidates[found++] = i;
                if (found == t->capacity)
                    break;
            }
        }

        // start `t` on `st_id` station
        if (found == t->capacity) {
            factory.is_st_free[st_id] = false;
            factory.cnt_st_free--;
            ptr->station_id = st_id;
            ptr->finished_w = 0;

            // prepare and wake up workers
            for (int i = 0; i < t->capacity; i++) {
                worker_st* w = &factory.workers[factory.candidates[i]];
                w->is_busy = true;
                w->assigned_task = ptr;
                w->res_id = i;

                ASSERT_ZERO(pthread_cond_signal(&w->w_wait));
            }

            // handle changes in pedning tasks list
            if (prev == NULL) {
                factory.pending_head = ptr->next_pending;
            } else {
                prev->next_pending = ptr->next_pending;
            }
            if (ptr == factory.pending_tail) {
                factory.pending_tail = prev;
            }
            ptr->next_pending = NULL;

            ptr = factory.pending_head;
            prev = NULL;
        } else {
            // next taske in the list
            ptr = ptr->next_pending;
            prev = ptr;
        }
    }

    // if there is any event starting in the future set `min_future_time` to this value
    time_t wakeup = (min_future_time == LONG_MAX) ? 0 : min_future_time;
    factory.next_wakup_time = wakeup;
}

// dispatcher thread function
void* dispatcher_thread_fn(void* arg) {
    ASSERT_ZERO(pthread_mutex_lock(&factory.mutex));

    while (!factory.shutdown || factory.pending_head != NULL) {
        dispatch_tasks(); // try to dispatch tasks

        if (factory.shutdown && factory.pending_head == NULL) {
            break;
        }

        // set alarm
        if (factory.next_wakup_time > 0) {
            struct timespec ts;
            ts.tv_sec = factory.next_wakup_time;
            ts.tv_nsec = 0;

            if (ts.tv_sec <= time(NULL)) {
                continue;
            }
            pthread_cond_timedwait(&factory.dispatcher_cond, &factory.mutex, &ts);
        } else {
            // wait for changes in the factory
            ASSERT_ZERO(pthread_cond_wait(&factory.dispatcher_cond, &factory.mutex));
        }
    }
    ASSERT_ZERO(pthread_mutex_unlock(&factory.mutex));
    return NULL;
}

// plant initialization
int init_plant(int* stations, int n_stations, int n_workers) {
    ASSERT_ZERO(pthread_mutex_lock(&lifecycle_mutex));

    // already initialized
    if (plant_initialized) {
        pthread_mutex_unlock(&lifecycle_mutex);
        return ERROR;
    }

    ASSERT_ZERO(pthread_mutex_init(&factory.mutex, NULL));
    ASSERT_ZERO(pthread_mutex_lock(&factory.mutex));

    // pseudo constancts
    factory.n_stations = n_stations;
    factory.n_workers = n_workers;
    factory.st_capacities = (int*)malloc(sizeof(int) * n_stations);
    if (factory.st_capacities == NULL) {
        ASSERT_ZERO(pthread_mutex_unlock(&factory.mutex));
        return ERROR;
    }
    for (int i = 0; i < n_stations; i++)
        factory.st_capacities[i] = stations[i];

    factory.maxCap = 0;
    for (int i = 0; i < n_stations; i++)
        factory.maxCap = max(factory.maxCap, stations[i]);

    // global variables
    factory.shutdown = false;
    factory.registered_workers = 0;
    factory.expired_workers = 0;
    factory.cnt_st_free = n_stations;
    factory.next_wakup_time = 0;

    factory.is_st_free = (bool*)malloc(sizeof(bool) * n_stations);
    if (factory.is_st_free == NULL) {
        ASSERT_ZERO(pthread_mutex_unlock(&lifecycle_mutex));
        ASSERT_ZERO(pthread_mutex_unlock(&factory.mutex));
        printf("malloc is_st_free fail");
        return ERROR;
    }
    for (int i = 0; i < n_stations; i++)
        factory.is_st_free[i] = true;

    factory.workers = (worker_st*)malloc(sizeof(worker_st) * n_workers);
    if (factory.workers == NULL) {
        free(factory.st_capacities);
        ASSERT_ZERO(pthread_mutex_unlock(&lifecycle_mutex));
        ASSERT_ZERO(pthread_mutex_unlock(&factory.mutex));
        printf("malloc worksers fail");
        return ERROR;
    }

    factory.candidates = (int*)malloc(sizeof(int) * n_workers);
    if (factory.candidates == NULL) {
        free(factory.st_capacities);
        free(factory.workers);
        ASSERT_ZERO(pthread_mutex_unlock(&lifecycle_mutex));
        ASSERT_ZERO(pthread_mutex_unlock(&factory.mutex));
    }

    // lists
    factory.all_tasks_head = NULL;
    factory.pending_head = NULL;
    factory.pending_tail = NULL;

    // conditions and dispatcher thread
    ASSERT_ZERO(pthread_cond_init(&factory.dispatcher_cond, NULL));
    ASSERT_ZERO(pthread_create(&factory.dispatcher_thread, NULL, dispatcher_thread_fn, NULL));

    ASSERT_ZERO(pthread_mutex_unlock(&factory.mutex));

    plant_initialized = true;

    ASSERT_ZERO(pthread_mutex_unlock(&lifecycle_mutex));

    return PLANTOK;
}

int destroy_plant() {
    pthread_mutex_lock(&lifecycle_mutex);
    if (!plant_initialized) {
        pthread_mutex_unlock(&lifecycle_mutex);
        return ERROR;
    }

    plant_initialized = false;
    pthread_mutex_unlock(&lifecycle_mutex);
    ASSERT_ZERO(pthread_mutex_lock(&factory.mutex));

    // let all the threads know that the factory is closing
    factory.shutdown = true;

    ASSERT_ZERO(pthread_cond_signal(&factory.dispatcher_cond));

    ASSERT_ZERO(pthread_mutex_unlock(&factory.mutex));

    ASSERT_ZERO(pthread_join(factory.dispatcher_thread, NULL));

    ASSERT_ZERO(pthread_mutex_lock(&factory.mutex));
    for (int i = 0; i < factory.registered_workers; i++) {
        worker_st* wst = &factory.workers[i];
        ASSERT_ZERO(pthread_cond_signal(&wst->w_wait));
    }
    ASSERT_ZERO(pthread_mutex_unlock(&factory.mutex));
    // wait for everyone still working
    for (int i = 0; i < factory.registered_workers; i++) {
        worker_st* wst = &factory.workers[i];
        ASSERT_ZERO(pthread_join(wst->thread, NULL));
    }
    ASSERT_ZERO(pthread_mutex_lock(&factory.mutex));
    ASSERT_ZERO(pthread_cond_destroy(&factory.dispatcher_cond));
    // everyone finished their work, destroy list nodes
    task_st* ptr = factory.all_tasks_head;
    while (ptr != NULL) {
        task_st* next = ptr->next_global;
        ASSERT_ZERO(pthread_cond_destroy(&ptr->collectors));
        free(ptr);
        ptr = next;
    }
    // destroy workers conditions
    for (int i = 0; i < factory.registered_workers; i++) {
        worker_st* wst = &factory.workers[i];
        ASSERT_ZERO(pthread_cond_destroy(&wst->w_wait));
    }

    // free memmory allocated for mallocs
    free(factory.is_st_free);
    free(factory.st_capacities);
    free(factory.workers);
    free(factory.candidates);

    // destroy mutex
    ASSERT_ZERO(pthread_mutex_unlock(&factory.mutex));
    ASSERT_ZERO(pthread_mutex_destroy(&factory.mutex));

    return PLANTOK;
}

// worker thread function
void* worker_thread_fn(void* arg) {
    worker_st* self = (worker_st*)arg;

    ASSERT_ZERO(pthread_mutex_lock(&factory.mutex));

    while (true) {
        // wait for task or factory shutdown
        while (self->assigned_task == NULL) {
            if (factory.shutdown && factory.pending_head == NULL) {
                ASSERT_ZERO(pthread_mutex_unlock(&factory.mutex));
                return NULL;
            }
            ASSERT_ZERO(pthread_cond_wait(&self->w_wait, &factory.mutex));
        }

        task_st* a_task = self->assigned_task;
        task_t* task = a_task->task;

        // work
        ASSERT_ZERO(pthread_mutex_unlock(&factory.mutex));
        int result = self->worker->work(self->worker, task, self->res_id);
        ASSERT_ZERO(pthread_mutex_lock(&factory.mutex));

        // save results
        task->results[self->res_id] = result;

        // after work cleanup
        self->assigned_task = NULL;
        self->is_busy = false;

        a_task->finished_w++;

        // the last worker for this taks - task is completed
        if (a_task->finished_w == task->capacity) {
            factory.is_st_free[a_task->station_id] = true;
            factory.cnt_st_free++;

            // signal that the task's result can be collected
            ASSERT_ZERO(pthread_cond_broadcast(&a_task->collectors));
        }

        // change in factory state - wake up dispatcher
        ASSERT_ZERO(pthread_cond_signal(&factory.dispatcher_cond));
    }

    ASSERT_ZERO(pthread_mutex_unlock(&factory.mutex));
    return NULL;
}

int add_worker(worker_t* w) {
    ASSERT_ZERO(pthread_mutex_lock(&lifecycle_mutex));
    if (!plant_initialized) {
        pthread_mutex_unlock(&lifecycle_mutex);
        return ERROR;
    }

    ASSERT_ZERO(pthread_mutex_lock(&factory.mutex));
    ASSERT_ZERO(pthread_mutex_unlock(&lifecycle_mutex));

    // check wether `destroy_plant()` was signalled
    if (factory.shutdown) {
        ASSERT_ZERO(pthread_mutex_unlock(&factory.mutex));
        return ERROR;
    }

    // check if this worker (id) has not been added earlier
    for (int i = 0; i < factory.registered_workers; i++) {
        if (factory.workers[i].worker->id == w->id) {
            ASSERT_ZERO(pthread_mutex_unlock(&factory.mutex));
            return PLANTOK;
        }
    }

    // initialize worker variables
    worker_st* cw = &factory.workers[factory.registered_workers];
    cw->worker = w;
    cw->assigned_task = NULL;
    cw->res_id = -1;
    cw->is_busy = false;
    // change this to asserts?
    if (pthread_cond_init(&cw->w_wait, NULL) != 0) {
        pthread_mutex_unlock(&factory.mutex);
        return ERROR;
    }

    if (pthread_create(&cw->thread, NULL, worker_thread_fn, cw) != 0) {
        pthread_mutex_unlock(&factory.mutex);
        return ERROR;
    }

    // change in the factory - wake up the dispatcher
    ASSERT_ZERO(pthread_cond_signal(&factory.dispatcher_cond));

    factory.registered_workers++;
    ASSERT_ZERO(pthread_mutex_unlock(&factory.mutex));

    return PLANTOK;
}

int add_task(task_t* t) {
    ASSERT_ZERO(pthread_mutex_lock(&lifecycle_mutex));
    if (!plant_initialized) {
        pthread_mutex_unlock(&lifecycle_mutex);
        return ERROR;
    }

    ASSERT_ZERO(pthread_mutex_lock(&factory.mutex));
    ASSERT_ZERO(pthread_mutex_unlock(&lifecycle_mutex));

    if (factory.shutdown) {
        ASSERT_ZERO(pthread_mutex_unlock(&factory.mutex));
        return ERROR;
    }
    // check if this task has not been added earlier
    task_st* ptr = factory.all_tasks_head;
    while (ptr != NULL) {
        if (ptr->task->id == t->id) {
            ASSERT_ZERO(pthread_mutex_unlock(&factory.mutex));
            return PLANTOK;
        }
        ptr = ptr->next_global;
    }
    task_st* tst = (task_st*)malloc(sizeof(task_st));
    if (tst == NULL) {
        ASSERT_ZERO(pthread_mutex_unlock(&factory.mutex));
        return ERROR;
    }

    if (pthread_cond_init(&tst->collectors, NULL) != 0) {
        free(tst);
        return ERROR;
    }

    // initialize task variables and add t to the lists
    tst->finished_w = 0;
    tst->next_global = factory.all_tasks_head;
    factory.all_tasks_head = tst;
    if (max_workers(time(0)) < t->capacity || factory.maxCap < t->capacity)
        tst->impossible = true;
    else
        tst->impossible = false;
    if (!tst->impossible) {
        if (!factory.pending_tail) {
            factory.pending_head = tst;
            factory.pending_tail = tst;
        } else {
            factory.pending_tail->next_pending = tst;
            factory.pending_tail = tst;
        }
    }
    tst->next_pending = NULL;
    tst->station_id = -1;
    tst->task = t;

    ASSERT_ZERO(pthread_cond_signal(&factory.dispatcher_cond));

    ASSERT_ZERO(pthread_mutex_unlock(&factory.mutex));

    return PLANTOK;
}

int collect_task(task_t* t) {
    ASSERT_ZERO(pthread_mutex_lock(&lifecycle_mutex));
    if (!plant_initialized) {
        pthread_mutex_unlock(&lifecycle_mutex);
        return ERROR;
    }
    ASSERT_ZERO(pthread_mutex_lock(&factory.mutex));
    pthread_mutex_unlock(&lifecycle_mutex);

    // look for task in list
    task_st* ptr = factory.all_tasks_head;
    while (ptr != NULL && ptr->task->id != t->id)
        ptr = ptr->next_global;

    // this task was never added
    if (ptr == NULL) {
        ASSERT_ZERO(pthread_mutex_unlock(&factory.mutex));
        return ERROR;
    }

    // wait for this task to be finished
    while (ptr->finished_w != t->capacity && !ptr->impossible)
        ASSERT_ZERO(pthread_cond_wait(&ptr->collectors, &factory.mutex));

    int return_val = (ptr->impossible) ? ERROR : PLANTOK;
    ASSERT_ZERO(pthread_mutex_unlock(&factory.mutex));

    return return_val;
}
