#ifndef PROTOCOL_H
#define PROTOCOL_H

#include <arpa/inet.h>
#include <semaphore.h>
#include <stdio.h>
#include <stdlib.h>
#include <string.h>
#include <sys/ipc.h>
#include <sys/shm.h>
#include <sys/wait.h>
#include <unistd.h>

#define MAX_PROCESSES 64
#define SCHANGE 1 // Context switch cost
#define Q 2       // Time quantum

typedef enum {
  PROC_READY = 0,   // Process is ready to execute
  PROC_RUNNING = 1, // Process is currently executing
  PROC_FINISHED = 2 // Process has finished execution
} ProcessState;

typedef struct {
  int pid;       // Process ID
  int time;      // Total execution time
  int remaining; // Remaining execution time
  int batch;     // Batch number
  int client_fd; // Client socket file descriptor
  int arrival;   // Process arrival time

  ProcessState state; // Current process state
  char name[30];      // Process name
} Process;

typedef struct {
  int batches;   // Total number of batches
  int processes; // Total number of processes
  int changes;   // Number of context switches
  int time;      // Total elapsed execution time
  int total;     // Total number of processes
  int is_change; // Indicates whether a change occurred

  Process table[MAX_PROCESSES]; // Shared process table

  sem_t mutex;            // Protects shared memory access
  sem_t is_data;          // Signals that data is available
  sem_t notification_sem; // Signals the notifier process
} Memory;

#endif
