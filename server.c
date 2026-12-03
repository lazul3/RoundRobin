// Padre crea la memoria compartida y los hijos y es el servidor
// proceso Receptos que recibe los procesos por teclado del socket y los guarda
// en la tabla de procesos de la memoria compartida proceso notificador que
// recibe se activa cada cambio en la memoria compartida y notifica por el
// socket a las pc que los envian proceso roundrobin que lee la memoria
// compartida y va aejecutando los procesos

#include "protocol.h"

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

    printf("[Notify] Batches: %d | Time: %d | Context switches: %d | "
           "Processes: %d\n",
           batches, time, changes, processes);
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
      printf("[RR] Context switch (+%ds)\n", SCHANGE);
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

    printf("[RR] Executing PID %d (%s) for %d s. Remaining: %d s\n", pid_copy,
           name_copy, t, rem_copy);
    fflush(stdout);
    sleep(t);
    if (rem_copy == 0) {
      printf(">>> PID %d (%s) TERMINADO | Ejecucion: %d | Espera: %d | "
             "Retorno: %d\n",
             pid_copy, name_copy, time_copy, ret_copy - time_copy, ret_copy);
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
    sem_post(&m->mutex);
    if (has_pending) {
      sem_post(&m->is_data);
    } else {
      printf(
          "Todos terminaron | Cambios de contexto: %d | Tiempo total: %d s\n",
          m->changes, m->time);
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

  // process to cycle roundrobin
  pid_t pid_rr = fork();
  if (pid_rr == 0) {
    roundRobin(m);
    _exit(0);
  }

  // process to notify changes in the shared memory
  pid_t pid_notif = fork();
  if (pid_notif == 0) {
    notify(m);
    _exit(0);
  }

  int server_fd = socket(AF_INET, SOCK_STREAM, 0); // TCP socket
  int opt = 1;
  setsockopt(server_fd, SOL_SOCKET, SO_REUSEADDR, &opt,
             sizeof(opt)); // allows port reuse

  struct sockaddr_in addr = {.sin_family = AF_INET,
                             .sin_addr.s_addr = INADDR_ANY,
                             .sin_port = htons(8080)};
  bind(server_fd, (struct sockaddr *)&addr, sizeof(addr));

  // server listening on port 8080
  listen(server_fd, 5);

  int auto_pid = 1;
  while (1) {
    int client_fd = accept(server_fd, NULL, NULL); // client connected
    printf("Client connected\n");
    char line[256] = {0};
    if (read_line_fd(client_fd, line, sizeof(line)) > 0) {
      int batch = 1, count = 0;
      if (sscanf(line, "BATCH %d %d", &batch, &count) == 2 && count > 0) {
        sem_wait(&m->mutex);
        m->batches++;
        sem_post(&m->mutex);

        printf("Receiving batch %d (%d processes)\n", batch, count);
        fflush(stdout);

        for (int i = 0; i < count; i++) {
          char proc_line[256] = {0};
          if (read_line_fd(client_fd, proc_line, sizeof(proc_line)) <= 0) {
            break;
          }
          proc_line[strcspn(proc_line, "\r\n")] = '\0';
          printf("Received: %s\n", proc_line);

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
    close(client_fd);
  }

  close(server_fd);

  printf("\n--- RESULTADOS ---\n");
  printf("Lotes: %d\n", m->batches);
  printf("Procesos: %d\n", m->processes);
  printf("Cambios de contexto: %d\n", m->changes);
  printf("Tiempo total: %d\n", m->time);

  return 0;
}
