# RTOSPROJ – QNX-Based Real-Time Task Scheduler

This project implements a **mini real-time task scheduler** using **QNX Neutrino RTOS**, showcasing interprocess communication, shared memory synchronization, pulse-based timer events, and dynamic task management.

The project consists of two major components:

1. **scheduler.c** – The core scheduler process  
2. **client.c** – A user-space client that communicates with the scheduler to add/remove/list tasks

---

## 📌 Features

### ✅ Real-Time Scheduler (scheduler.c)
- Creates a dedicated **message channel** for IPC.
- Uses **periodic timers** that send **pulses** to the scheduler.
- Stores all task metadata in **shared memory**.
- Synchronization using **process-shared POSIX mutex**.
- Supports **dynamic task creation and deletion**.
- Each timer triggers a pulse → scheduler prints the task execution event.

---

## 📌 Client Application (client.c)
- Automatically discovers the scheduler using **shared-memory–based registration**.
- Connects via **MsgSend()** and **MsgReceive()**.
- Provides:
  - Add new task (task name + period)
  - Remove existing task (by ID)
  - List active tasks (reading from shared memory)
  - Automated test scenario demonstrating dynamic scheduling

---

## 📌 Shared Memory Layout




---

## 🧵 Interprocess Communication

- **Clients → Scheduler:**  
  `MsgSend()` with message types:
  - `MSG_TYPE_ADD_TASK`  
  - `MSG_TYPE_REMOVE_TASK`

- **Timers → Scheduler:**  
  `SIGEV_PULSE` using scheduler’s own channel

- **Scheduler → Client:**  
  Structured reply with status and assigned task ID.

---

## 🚀 How to Build

The project includes a **Makefile**.  
In QNX terminal:


This produces:

- `scheduler`
- `client`

---

## ▶️ How to Run

### 1️⃣ Start the scheduler first



You’ll see channel ID, PID, and shared memory info.

---

### 2️⃣ Then run the client (another terminal)

Menu options will appear:

Add new task
Remove task
List tasks
Run automated test scenario
Exit


---

## 🧪 Automated Test Scenario Includes:
- Adding multiple tasks with different periods  
- Observing them run  
- Adding a new dynamic task  
- Removing a task  
- Cleaning up  

This is mainly for demonstration and debugging.

---

## 📁 Folder Structure


---

## 📌 Requirements
- QNX Neutrino RTOS  
- GCC (QNX toolchain)  
- POSIX Threads  
- QNX IPC & timers  

---

## 📚 Summary
This project demonstrates:
- Real-time scheduling concepts  
- Shared memory synchronization  
- Handling periodic tasks  
- Multi-process IPC under QNX  
- A complete working scheduler-client architecture  

Use this as a base to extend into more complex RTOS-like task managers, priority schedulers, or real-time embedded experiments.

---

## ✨ Author
Created as part of a real-time systems project.

