#include <arpa/inet.h>
#include <stdio.h>
#include <stdlib.h>
#include <string.h>
#include <sys/socket.h>
#include <unistd.h>

int main(void) {
  int batch, count;

  while (1) {
    printf("\nBatch (0 to exit): ");
    if (scanf("%d", &batch) != 1 || batch <= 0) break;

    printf("Processes count: ");
    if (scanf("%d", &count) != 1 || count <= 0) continue;

    int fd = socket(AF_INET, SOCK_STREAM, 0);
    struct sockaddr_in addr = {.sin_family = AF_INET,
                               .sin_port = htons(8080)};
    inet_pton(AF_INET, "127.0.0.1", &addr.sin_addr);

    if (connect(fd, (struct sockaddr *)&addr, sizeof(addr)) < 0) {
      perror("connect");
      close(fd);
      continue;
    }

    char msg[128];
    snprintf(msg, sizeof(msg), "BATCH %d %d\n", batch, count);
    send(fd, msg, strlen(msg), 0);

    for (int i = 0; i < count; i++) {
      char name[30];
      int pid, time;
      printf("Process %d (name pid time): ", i + 1);
      scanf("%29s %d %d", name, &pid, &time);

      snprintf(msg, sizeof(msg), "%s %d %d %d\n", name, pid, time, batch);
      send(fd, msg, strlen(msg), 0);
    }

    char reply[32] = {0};
    recv(fd, reply, sizeof(reply) - 1, 0);
    printf("Server: %s\n", reply);
    close(fd);
  }
  return 0;
}
