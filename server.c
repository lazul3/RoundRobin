#include "protocol.h"

// Parent creates shared memory and child processes and acts as the server
// Receiver process receives processes through the socket and stores them
// in the shared memory process table.
// Notifier process detects changes in shared memory and notifies clients.
// RoundRobin process reads shared memory and executes the processes.

static int read_line_fd(int fd, char *out, size_t max_len) {
  size_t pos = 0;
  while (pos + 1 < max_len) {
    char ch;
    ssize_t r = recv(fd, &ch, 1, 0);
    if (r == 0) {
      return (pos == 0) ? 0 : 1;
    }
    if (r < 0) {
      return -1;
    }
    out[pos++] = ch;
    if (ch == '\n') {
      break;
    }
  }
  out[pos] = '\0';
  return 1;
}

static void parse_process_msg(const char *msg, Process *p, int fallback_pid) {
  char name[30] = {0};
  int pid = 0, time = 0, batch = 1;

  int parsed = sscanf(msg, "%29s %d %d %d", name, &pid, &time, &batch);
  if (parsed < 1 || name[0] == '\0') {
    snprintf(name, sizeof(name), "proc_%d", fallback_pid);
  }
  if (parsed < 2 || pid <= 0) {
    pid = fallback_pid;
  }
  if (parsed < 3 || time <= 0) {
    time = 3;
  }
  if (parsed < 4 || batch <= 0) {
    batch = 1;
  }

  strncpy(p->name, name, sizeof(p->name) - 1);
  p->name[sizeof(p->name) - 1] = '\0';
  p->pid = pid;
  p->time = time;
  p->remaining = time;
  p->batch = batch;
  p->state = PROC_READY;
}

static const char *state_name(ProcessState state) {
  switch (state) {
  case PROC_READY:
    return "READY";
  case PROC_RUNNING:
    return "RUNNING";
  case PROC_FINISHED:
    return "FINISHED";
  default:
    return "UNKNOWN";
  }
}

void print_process_table(Memory *m) {
  sem_wait(&m->mutex);

  printf("\n");
  printf("PID    NAME             TIME   LEFT   STATE\n");

  for (int i = 0; i < m->total; i++) {
    Process *p = &m->table[i];

    printf("%-6d %-16s %-6d %-6d %s\n", p->pid, p->name, p->time, p->remaining,
           state_name(p->state));
  }

  sem_post(&m->mutex);
}

void notify(Memory *m) {
  while (1) {
    sem_wait(&m->notification_sem);

    sem_wait(&m->mutex);
    if (!m->is_change) {
      sem_post(&m->mutex);
      continue;
    }

    int time = m->time;
    int changes = m->changes;
    int processes = m->processes;
    int batches = m->batches;

    m->is_change = 0;
    sem_post(&m->mutex);

    printf("[NOTIFIER] Memory updated | Batches: %d | Processes: %d | "
           "Time: %ds\n",
           batches, processes, time);

    fflush(stdout);
  }
}

void roundRobin(Memory *m) {
  int idx = 0, previous = -1;

  while (1) {
    sem_wait(&m->is_data);
    sem_wait(&m->mutex);

    int total = m->total;
    int found = -1;

    for (int offset = 0; offset < total; offset++) {
      int pos = (idx + offset) % total;

      if (m->table[pos].remaining > 0) {
        found = pos;
        break;
      }
    }

    if (found == -1) {
      sem_post(&m->mutex);
      continue;
    }

    Process *p = &m->table[found];

    if (previous != -1 && previous != p->pid) {
      m->changes++;
      m->time += SCHANGE;

      printf("\n[RR] Context switch: %d -> %d (+%ds)\n", previous, p->pid,
             SCHANGE);

      fflush(stdout);
    }

    int t = (p->remaining < Q) ? p->remaining : Q;

    p->state = PROC_RUNNING;
    p->remaining -= t;
    m->time += t;
    previous = p->pid;

    p->state = (p->remaining == 0) ? PROC_FINISHED : PROC_READY;

    idx = (found + 1) % total;
    m->is_change = 1;

    char name_copy[30];
    strncpy(name_copy, p->name, sizeof(name_copy));
    name_copy[sizeof(name_copy) - 1] = '\0';

    int pid_copy = p->pid;
    int rem_copy = p->remaining;
    int time_copy = p->time;
    int ret_copy = m->time - p->arrival;

    sem_post(&m->mutex);
    sem_post(&m->notification_sem);

    printf("\n[RR] Executing PID %d (%s)\n", pid_copy, name_copy);
    printf("     Quantum: %ds | Remaining: %ds\n", t, rem_copy);

    print_process_table(m);

    fflush(stdout);

    sleep(t);

    if (rem_copy == 0) {
      printf("\n[RR] Process %d (%s) finished\n", pid_copy, name_copy);
      printf("     Execution: %ds | Waiting: %ds | Turnaround: %ds\n",
             time_copy, ret_copy - time_copy, ret_copy);

      fflush(stdout);
    }

    sem_wait(&m->mutex);

    int has_pending = 0;

    for (int i = 0; i < m->total; i++) {
      if (m->table[i].remaining > 0) {
        has_pending = 1;
        break;
      }
    }

    int batches = m->batches;
    int processes = m->processes;
    int changes = m->changes;
    int total_time = m->time;

    sem_post(&m->mutex);

    if (has_pending) {
      sem_post(&m->is_data);
    } else {
      printf("\n[RR] All processes completed\n");
      printf("Batches: %d | Processes: %d\n", batches, processes);
      printf("Context switches: %d | Total time: %ds\n", changes, total_time);

      fflush(stdout);
    }
  }
}

int main(void) {
  int shm_id = shmget(IPC_PRIVATE, sizeof(Memory), IPC_CREAT | 0600);

  if (shm_id == -1) {
    perror("shmget");
    return 1;
  }

  Memory *m = shmat(shm_id, NULL, 0);

  if (m == (void *)-1) {
    perror("shmat");
    shmctl(shm_id, IPC_RMID, NULL);
    return 1;
  }

  memset(m, 0, sizeof(Memory));

  sem_init(&m->mutex, 1, 1);
  sem_init(&m->is_data, 1, 0);
  sem_init(&m->notification_sem, 1, 0);

  // Child process for Round Robin execution
  pid_t pid_rr = fork();

  if (pid_rr == 0) {
    roundRobin(m);
    _exit(0);
  }

  // Child process for shared memory notifications
  pid_t pid_notif = fork();

  if (pid_notif == 0) {
    notify(m);
    _exit(0);
  }

  int server_fd = socket(AF_INET, SOCK_STREAM, 0);

  int opt = 1;

  setsockopt(server_fd, SOL_SOCKET, SO_REUSEADDR, &opt, sizeof(opt));

  struct sockaddr_in addr = {.sin_family = AF_INET,
                             .sin_addr.s_addr = INADDR_ANY,
                             .sin_port = htons(8080)};

  bind(server_fd, (struct sockaddr *)&addr, sizeof(addr));

  // Server listening on port 8080
  listen(server_fd, 5);

  int auto_pid = 1;

  while (1) {
    int client_fd = accept(server_fd, NULL, NULL);

    printf("\n[SERVER] Client connected\n");

    char line[256] = {0};

    if (read_line_fd(client_fd, line, sizeof(line)) > 0) {
      int batch = 1, count = 0;

      if (sscanf(line, "BATCH %d %d", &batch, &count) == 2 && count > 0) {

        sem_wait(&m->mutex);
        m->batches++;
        sem_post(&m->mutex);

        printf("\n[SERVER] New batch received\n");
        printf("Batch: %d | Processes: %d\n\n", batch, count);

        fflush(stdout);

        for (int i = 0; i < count; i++) {
          char proc_line[256] = {0};

          if (read_line_fd(client_fd, proc_line, sizeof(proc_line)) <= 0) {
            break;
          }

          proc_line[strcspn(proc_line, "\r\n")] = '\0';

          printf("[SERVER] Process received: %s\n", proc_line);

          sem_wait(&m->mutex);

          if (m->total < MAX_PROCESSES) {
            int has_pending = 0;

            for (int j = 0; j < m->total; j++) {
              if (m->table[j].remaining > 0) {
                has_pending = 1;
                break;
              }
            }

            parse_process_msg(proc_line, &m->table[m->total], auto_pid++);

            m->table[m->total].batch = batch;
            m->table[m->total].arrival = m->time;

            m->total++;
            m->processes++;
            m->is_change = 1;

            sem_post(&m->notification_sem);

            if (!has_pending) {
              sem_post(&m->is_data);
            }
          }

          sem_post(&m->mutex);
        }
      }
    }

    send(client_fd, "received", 8, 0);
    printf("[SERVER] Batch reception completed.\n");

    close(client_fd);
  }

  close(server_fd);

  printf("\n--- FINAL RESULTS ---\n");
  printf("Batches          : %d\n", m->batches);
  printf("Processes        : %d\n", m->processes);
  printf("Context switches : %d\n", m->changes);
  printf("Total time       : %d\n", m->time);

  return 0;
}
