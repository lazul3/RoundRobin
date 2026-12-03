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
#define SCHANGE 1
#define Q 2

typedef enum {
  PROC_READY = 0,
  PROC_RUNNING = 1,
  PROC_FINISHED = 2
} ProcessState;

typedef struct {
  int pid, time, remaining, batch, client_fd, arrival;
  ProcessState state;
  char name[30];
} Process;

typedef struct {
  int batches, processes, changes, time, total, is_change;
  Process table[MAX_PROCESSES];
  sem_t mutex, is_data, notification_sem;
} Memory;

#endif
