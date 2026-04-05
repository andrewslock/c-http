#include <arpa/inet.h>
#include <netinet/in.h>
#include <netinet/tcp.h>
#include <pthread.h>
#include <signal.h>
#include <stdbool.h>
#include <stdio.h>
#include <stdlib.h>
#include <string.h>
#include <sys/socket.h>
#include <sys/wait.h>
#include <time.h>
#include <unistd.h>

#ifndef SERVER_BINARY
#error "SERVER_BINARY must be defined at compile time"
#endif

#define ADDR "127.0.0.1"
#define PORT 8080

/* ── Test framework ─────────────────────────────────────────────── */

static int tests_run;
static int tests_passed;
static int cur_failed;

#define FAIL(...)                                                              \
  do {                                                                         \
    printf("FAIL\n");                                                          \
    fprintf(stderr, "    ");                                                   \
    fprintf(stderr, __VA_ARGS__);                                              \
    fprintf(stderr, "\n");                                                     \
    cur_failed = 1;                                                            \
    return;                                                                    \
  } while (0)

#define ASSERT_CONTAINS(haystack, needle)                                      \
  do {                                                                         \
    if (!strstr((haystack), (needle)))                                         \
      FAIL("expected \"%s\" in response, got: \"%s\"", (needle), (haystack));  \
  } while (0)

#define ASSERT_GE(a, b)                                                        \
  do {                                                                         \
    long _a = (long)(a), _b = (long)(b);                                       \
    if (_a < _b)                                                               \
      FAIL("expected %ld >= %ld", _a, _b);                                     \
  } while (0)

#define ASSERT_EQ(a, b)                                                        \
  do {                                                                         \
    long _a = (long)(a), _b = (long)(b);                                       \
    if (_a != _b)                                                              \
      FAIL("expected %ld == %ld", _a, _b);                                     \
  } while (0)

#define RUN(fn)                                                                \
  do {                                                                         \
    printf("  %-45s ", #fn);                                                   \
    fflush(stdout);                                                            \
    cur_failed = 0;                                                            \
    test_##fn();                                                               \
    tests_run++;                                                               \
    if (!cur_failed) {                                                         \
      tests_passed++;                                                          \
      printf("ok\n");                                                          \
    }                                                                          \
  } while (0)

/* ── Server management ──────────────────────────────────────────── */

static pid_t server_pid;

static void kill_server(void) {
  if (server_pid > 0) {
    kill(server_pid, SIGKILL);
    waitpid(server_pid, NULL, 0);
    server_pid = 0;
  }
  usleep(200000);
}

static void start_server(void) {
  fflush(stdout);
  fflush(stderr);
  pid_t pid = fork();
  if (pid == 0) {
    freopen("/dev/null", "w", stdout);
    freopen("/dev/null", "w", stderr);
    execl(SERVER_BINARY, SERVER_BINARY, (char *)NULL);
    _exit(127);
  }
  server_pid = pid;

  struct sockaddr_in sa = {.sin_family = AF_INET, .sin_port = htons(PORT)};
  inet_pton(AF_INET, ADDR, &sa.sin_addr);

  for (int i = 0; i < 100; i++) {
    int fd = socket(AF_INET, SOCK_STREAM, 0);
    if (connect(fd, (struct sockaddr *)&sa, sizeof(sa)) == 0) {
      close(fd);
      usleep(200000);
      return;
    }
    close(fd);
    usleep(50000);
  }
  fprintf(stderr, "server did not start within 5 seconds\n");
  exit(1);
}

static void restart_server(void) {
  kill_server();
  start_server();
}

/* ── Request helper ─────────────────────────────────────────────── */

static int send_request(const char *req, char *resp, size_t resp_sz) {
  struct sockaddr_in sa = {.sin_family = AF_INET, .sin_port = htons(PORT)};
  inet_pton(AF_INET, ADDR, &sa.sin_addr);

  int fd = socket(AF_INET, SOCK_STREAM, 0);
  if (fd < 0) {
    resp[0] = '\0';
    return -1;
  }

  int nd = 1;
  setsockopt(fd, IPPROTO_TCP, TCP_NODELAY, &nd, sizeof(nd));
  struct timeval tv = {.tv_sec = 3};
  setsockopt(fd, SOL_SOCKET, SO_RCVTIMEO, &tv, sizeof(tv));
  setsockopt(fd, SOL_SOCKET, SO_SNDTIMEO, &tv, sizeof(tv));

  if (connect(fd, (struct sockaddr *)&sa, sizeof(sa)) != 0) {
    close(fd);
    resp[0] = '\0';
    return -1;
  }

  usleep(100000);

  write(fd, req, strlen(req));
  ssize_t n = read(fd, resp, resp_sz - 1);
  close(fd);
  if (n < 0)
    n = 0;
  resp[n] = '\0';
  return (int)n;
}

/* ── Parallel-request thread ────────────────────────────────────── */

struct par_arg {
  int id;
  bool success;
};

static void *par_thread(void *arg) {
  struct par_arg *a = arg;
  char resp[4096];
  send_request("GET /hello HTTP/1.1\r\nHost: localhost\r\n\r\n", resp,
               sizeof(resp));
  a->success = strstr(resp, "200 OK") != NULL;
  return NULL;
}

/* ── Integration tests ──────────────────────────────────────────── */

/* 1. Valid single request */
static void test_valid_single_request(void) {
  char resp[4096];
  send_request("GET /hello HTTP/1.1\r\nHost: localhost\r\n\r\n", resp,
               sizeof(resp));
  ASSERT_CONTAINS(resp, "200 OK");
  ASSERT_CONTAINS(resp, "Hello, World!");
}

/* 2. Sequential requests on separate connections */
static void test_sequential_requests(void) {
  for (int i = 0; i < 5; i++) {
    char resp[4096];
    send_request("GET /hello HTTP/1.1\r\nHost: localhost\r\n\r\n", resp,
                 sizeof(resp));
    if (!strstr(resp, "200 OK"))
      FAIL("sequential request %d failed, got: %s", i, resp);
  }
}

/* 3. Both workers serve requests (round-robin) */
static void test_both_workers(void) {
  char r1[4096], r2[4096];
  send_request("GET /hello HTTP/1.1\r\nHost: localhost\r\n\r\n", r1,
               sizeof(r1));
  send_request("GET /hello HTTP/1.1\r\nHost: localhost\r\n\r\n", r2,
               sizeof(r2));
  ASSERT_CONTAINS(r1, "200 OK");
  ASSERT_CONTAINS(r2, "200 OK");
}

/* 4. Server closes connection when Connection: close is sent */
static void test_connection_close(void) {
  struct sockaddr_in sa = {.sin_family = AF_INET, .sin_port = htons(PORT)};
  inet_pton(AF_INET, ADDR, &sa.sin_addr);

  int fd = socket(AF_INET, SOCK_STREAM, 0);
  int nd = 1;
  setsockopt(fd, IPPROTO_TCP, TCP_NODELAY, &nd, sizeof(nd));
  struct timeval tv = {.tv_sec = 2};
  setsockopt(fd, SOL_SOCKET, SO_RCVTIMEO, &tv, sizeof(tv));
  connect(fd, (struct sockaddr *)&sa, sizeof(sa));
  usleep(100000);

  const char *req =
      "GET /hello HTTP/1.1\r\nHost: localhost\r\nConnection: close\r\n\r\n";
  write(fd, req, strlen(req));

  char buf[4096];
  ssize_t n = read(fd, buf, sizeof(buf) - 1);
  if (n < 0)
    n = 0;
  buf[n] = '\0';
  ASSERT_CONTAINS(buf, "200 OK");

  usleep(200000);
  char buf2[4096];
  ssize_t n2 = read(fd, buf2, sizeof(buf2));
  close(fd);
  if (n2 > 0)
    FAIL("expected EOF after Connection: close, got %zd bytes", n2);
}

/* 5. Parallel connections — at least some succeed */
static void test_parallel_connections(void) {
  const int n = 10;
  pthread_t threads[10];
  struct par_arg args[10];

  for (int i = 0; i < n; i++) {
    args[i] = (struct par_arg){.id = i, .success = false};
    pthread_create(&threads[i], NULL, par_thread, &args[i]);
  }

  int ok = 0;
  for (int i = 0; i < n; i++) {
    pthread_join(threads[i], NULL);
    if (args[i].success)
      ok++;
  }

  ASSERT_GE(ok, 2);
  if (ok < n)
    fprintf(stderr, "    [parallel] %d/%d succeeded\n", ok, n);
}

/* 6. Rapid burst */
static void test_rapid_burst(void) {
  const int n = 20;
  pthread_t threads[20];
  struct par_arg args[20];

  for (int i = 0; i < n; i++) {
    args[i] = (struct par_arg){.id = i, .success = false};
    pthread_create(&threads[i], NULL, par_thread, &args[i]);
  }

  int ok = 0;
  for (int i = 0; i < n; i++) {
    pthread_join(threads[i], NULL);
    if (args[i].success)
      ok++;
  }

  ASSERT_GE(ok, 1);
  if (ok < n)
    fprintf(stderr, "    [burst] %d/%d succeeded, %d failed\n", ok, n, n - ok);
}

/* 7. Parallel processing is actually concurrent */
static void test_concurrent_processing(void) {
  const int n = 4;
  pthread_t threads[4];
  struct par_arg args[4];

  struct timespec t0, t1;
  clock_gettime(CLOCK_MONOTONIC, &t0);

  for (int i = 0; i < n; i++) {
    args[i] = (struct par_arg){.id = i, .success = false};
    pthread_create(&threads[i], NULL, par_thread, &args[i]);
  }

  int ok = 0;
  for (int i = 0; i < n; i++) {
    pthread_join(threads[i], NULL);
    if (args[i].success)
      ok++;
  }

  clock_gettime(CLOCK_MONOTONIC, &t1);
  double elapsed =
      (double)(t1.tv_sec - t0.tv_sec) + (t1.tv_nsec - t0.tv_nsec) / 1e9;

  ASSERT_GE(ok, 2);
  if (elapsed >= 5.0)
    FAIL("took %.2fs, likely not parallel", elapsed);
}

/* ── Runner ─────────────────────────────────────────────────────── */

int main(void) {
  signal(SIGPIPE, SIG_IGN);
  atexit(kill_server);

  printf("Integration tests\n");
  start_server();

  RUN(valid_single_request);
  RUN(sequential_requests);
  RUN(both_workers);
  RUN(connection_close);

  restart_server();
  RUN(parallel_connections);

  restart_server();
  RUN(rapid_burst);

  restart_server();
  RUN(concurrent_processing);

  printf("\n%d/%d passed\n", tests_passed, tests_run);
  return tests_passed == tests_run ? 0 : 1;
}
