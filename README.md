# Factory

This repository contains a solution to the **Factory** problem, implemented as part of a concurrent programming course at MIMUW (University of Warsaw).

>  **Note**  
> This project was developed as a course assignment. My task was to implement the `solution.c` file, while the rest of the project structure and supporting files were provided.

---

## Overview

The project simulates a **concurrent factory system** that schedules and executes tasks using multiple workers and limited-capacity workstations.

The system supports:
- Concurrent task submission
- Time-based scheduling
- Dynamic worker management
- Efficient parallel execution

---

## Build & Run

```bash

git clone <your-repo-url>
cd factory

cmake -S . -B build -DCMAKE_BUILD_TYPE=Release
cmake --build build

./build/demo/demo # run

rm -rf build      # clean
```

---

## Implementation Highlights

### Concurrency Model

The solution is based on:
- **POSIX Threads (pthreads)**
- A **central dispatcher thread**
- Multiple **worker threads** (one per worker)
- A **monitor-like design** using a global mutex and condition variables

---

### Architecture

#### Dispatcher Thread
- Continuously scans pending tasks
- Assigns tasks when:
  - Enough workers are available
  - A suitable workstation is free
  - Task start time has been reached
- Uses `pthread_cond_timedwait` to efficiently sleep until the next event

---

#### Worker Threads
- Each worker runs in its own thread
- Waits for task assignment via condition variable
- Executes:
  ```c
  worker->work(worker, task, index)
  ```
- Stores result and signals completion

---

#### Task Management

Two linked lists are maintained:
- **Pending tasks** (waiting for execution)
- **All tasks** (for `collect_task` lookup)

Each task tracks:
- Number of completed workers
- Assigned station
- Completion/impossibility status

---

### Scheduling Strategy

- Tasks are processed in FIFO order (with filtering)
- A task is executed only if:
  - `capacity <= available workers`
  - `capacity <= station capacity`
  - `start time <= current time`

- The dispatcher selects:
  - The **smallest sufficient station**
  - The **first available workers**

---

### Handling Impossible Tasks

A task is marked as **impossible** if:
- Required workers exceed total workers
- Not enough workers will ever be available in time
- No station can handle its capacity

Such tasks:
- Are removed from the pending queue
- Immediately wake up waiting collectors
- Return `-1` in `collect_task`

---

### Synchronization

- Single global mutex protects shared state
- Condition variables used for:
  - Dispatcher wake-up (`dispatcher_cond`)
  - Worker wake-up (`w_wait`)
  - Task completion (`collectors`)

This ensures:
- No race conditions
- Safe communication between threads

---

### Shutdown Logic

- `destroy_plant`:
  - Signals shutdown
  - Wakes dispatcher and workers
  - Waits for all threads (`join`)
  - Frees all allocated resources

---

## Implemented API

Implemented in `solution.c`:

- `init_plant` – initializes global state and dispatcher
- `destroy_plant` – gracefully shuts down system
- `add_worker` – registers worker and starts thread
- `add_task` – adds task to system
- `collect_task` – waits for task completion

---

