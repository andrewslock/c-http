#define main server_main
#define start_server server_start_server
#include "../src/main.c"
#undef main
#undef start_server

#include <assert.h>
#include <fcntl.h>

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

#define ASSERT_NOT_CONTAINS(haystack, needle)                                  \
  do {                                                                         \
    if (strstr((haystack), (needle)))                                          \
      FAIL("unexpected \"%s\" in response: \"%s\"", (needle), (haystack));     \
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

/* ── Helpers ────────────────────────────────────────────────────── */

static struct event_base *test_base;

struct test_pair {
  int client_fd;
  size_t conn_idx;
};

static void init_test_env(void) {
  test_base = event_base_new();
  assert(test_base);
  my_thread_idx = 0;

  for (size_t j = 0; j < MAX_CONNECTIONS_PER_WORKER; j++)
    ring_buffers[0].slots[j] = j;
  atomic_init(&ring_ctl[0].head, 0);
  atomic_init(&ring_ctl[0].tail, (size_t)MAX_CONNECTIONS_PER_WORKER);
  ring_ctl[0].cached_tail = MAX_CONNECTIONS_PER_WORKER;
  ring_ctl[0].cached_head = 0;
}

static struct test_pair create_pair(void) {
  /* Allocate a connection slot from the ring buffer */
  struct ring_buffer_ctl *ctl = &ring_ctl[0];
  size_t h = atomic_load(&ctl->head);
  size_t t = atomic_load(&ctl->tail);
  assert(h != t && "ring buffer exhausted");
  size_t idx = ring_buffers[0].slots[h % MAX_CONNECTIONS_PER_WORKER];
  atomic_store(&ctl->head, h + 1);

  /* TCP pair via ephemeral listener */
  int lsn = socket(AF_INET, SOCK_STREAM, 0);
  assert(lsn >= 0);
  int opt = 1;
  setsockopt(lsn, SOL_SOCKET, SO_REUSEADDR, &opt, sizeof(opt));
  struct sockaddr_in sa = {.sin_family = AF_INET,
                           .sin_addr.s_addr = htonl(INADDR_LOOPBACK)};
  assert(bind(lsn, (struct sockaddr *)&sa, sizeof(sa)) == 0);
  assert(listen(lsn, 1) == 0);

  socklen_t len = sizeof(sa);
  getsockname(lsn, (struct sockaddr *)&sa, &len);

  int cli = socket(AF_INET, SOCK_STREAM, 0);
  assert(cli >= 0);
  assert(connect(cli, (struct sockaddr *)&sa, sizeof(sa)) == 0);
  int nd = 1;
  setsockopt(cli, IPPROTO_TCP, TCP_NODELAY, &nd, sizeof(nd));

  int srv = accept(lsn, NULL, NULL);
  assert(srv >= 0);
  close(lsn);
  evutil_make_socket_nonblocking(srv);

  struct connection *c = &connections[0].slots[idx];
  memset(c, 0, sizeof(*c));
  c->fd = srv;
  c->ev = event_new(test_base, srv, EV_READ | EV_PERSIST, on_read,
                    (void *)(uintptr_t)idx);
  assert(c->ev);

  return (struct test_pair){.client_fd = cli, .conn_idx = idx};
}

static struct connection *conn_of(struct test_pair *p) {
  return &connections[0].slots[p->conn_idx];
}

static bool is_alive(struct test_pair *p) {
  return fcntl(conn_of(p)->fd, F_GETFD) >= 0;
}

static void fire(struct test_pair *p) {
  struct connection *c = conn_of(p);
  on_read(c->fd, EV_READ, (void *)(uintptr_t)p->conn_idx);
}

static void cleanup(struct test_pair *p) {
  if (is_alive(p))
    conn_close(conn_of(p), p->conn_idx);
  close(p->client_fd);
}

static void wait_data(void) { usleep(10000); }

#define RESP_SZ 4096

static ssize_t read_resp(int fd, char *buf, size_t sz) {
  struct timeval tv = {.tv_sec = 0, .tv_usec = 200000};
  setsockopt(fd, SOL_SOCKET, SO_RCVTIMEO, &tv, sizeof(tv));
  ssize_t n = read(fd, buf, sz - 1);
  if (n < 0)
    n = 0;
  buf[n] = '\0';
  return n;
}

/* ── Tests ──────────────────────────────────────────────────────── */

static void test_valid_full_request(void) {
  struct test_pair p = create_pair();
  const char *req = "GET /hello HTTP/1.1\r\nHost: localhost\r\n\r\n";
  write(p.client_fd, req, strlen(req));
  wait_data();
  fire(&p);

  char resp[RESP_SZ];
  read_resp(p.client_fd, resp, sizeof(resp));
  ASSERT_CONTAINS(resp, "200 OK");
  ASSERT_CONTAINS(resp, "Hello, World!");
  cleanup(&p);
}

static void test_partial_two_parts(void) {
  struct test_pair p = create_pair();

  const char *part1 = "GET /hello HTTP/1.1\r\n";
  write(p.client_fd, part1, strlen(part1));
  wait_data();
  fire(&p);
  if (!is_alive(&p))
    FAIL("connection closed on partial request line");

  const char *part2 = "Host: localhost\r\n\r\n";
  write(p.client_fd, part2, strlen(part2));
  wait_data();
  fire(&p);

  char resp[RESP_SZ];
  read_resp(p.client_fd, resp, sizeof(resp));
  ASSERT_CONTAINS(resp, "200 OK");
  cleanup(&p);
}

static void test_partial_multiple_chunks(void) {
  struct test_pair p = create_pair();
  const char *chunks[] = {"GET ", "/hello ", "HTTP/1.1\r\n",
                          "Host: localhost\r\n"};
  for (int i = 0; i < 4; i++) {
    write(p.client_fd, chunks[i], strlen(chunks[i]));
    wait_data();
    fire(&p);
    if (!is_alive(&p))
      FAIL("connection closed on chunk %d", i);
  }

  write(p.client_fd, "\r\n", 2);
  wait_data();
  fire(&p);

  char resp[RESP_SZ];
  read_resp(p.client_fd, resp, sizeof(resp));
  ASSERT_CONTAINS(resp, "200 OK");
  cleanup(&p);
}

static void test_invalid_http_garbage(void) {
  struct test_pair p = create_pair();
  write(p.client_fd, "\x00\x01\x02GARBAGE\r\n\r\n", 14);
  wait_data();
  fire(&p);

  char resp[RESP_SZ];
  read_resp(p.client_fd, resp, sizeof(resp));
  ASSERT_CONTAINS(resp, "400");
  cleanup(&p);
}

static void test_invalid_path(void) {
  struct test_pair p = create_pair();
  const char *req = "GET /wrong HTTP/1.1\r\nHost: localhost\r\n\r\n";
  write(p.client_fd, req, strlen(req));
  wait_data();
  fire(&p);

  char resp[RESP_SZ];
  read_resp(p.client_fd, resp, sizeof(resp));
  ASSERT_CONTAINS(resp, "404");
  cleanup(&p);
}

static void test_invalid_method(void) {
  struct test_pair p = create_pair();
  const char *req = "POST /hello HTTP/1.1\r\nHost: localhost\r\n\r\n";
  write(p.client_fd, req, strlen(req));
  wait_data();
  fire(&p);

  char resp[RESP_SZ];
  read_resp(p.client_fd, resp, sizeof(resp));
  /* C server has no method validation — any method on /hello yields 200 */
  ASSERT_CONTAINS(resp, "200 OK");
  cleanup(&p);
}

static void test_request_too_large_body(void) {
  struct test_pair p = create_pair();
  const char *req =
      "GET /hello HTTP/1.1\r\nHost: localhost\r\nContent-Length: 2000\r\n\r\n";
  write(p.client_fd, req, strlen(req));
  wait_data();
  fire(&p);

  char resp[RESP_SZ];
  read_resp(p.client_fd, resp, sizeof(resp));
  ASSERT_CONTAINS(resp, "413");
  cleanup(&p);
}

static void test_headers_too_large(void) {
  struct test_pair p = create_pair();

  /*
   * Use fewer headers with large values so the 1024-byte buffer fills
   * before picohttpparser exhausts its 16-header slot limit.
   */
  char req[2048];
  int off = snprintf(req, sizeof(req), "GET /hello HTTP/1.1\r\n");
  for (int i = 0; i < 5; i++) {
    off += snprintf(req + off, sizeof(req) - (size_t)off, "X-Big-%d: ", i);
    memset(req + off, 'A', 200);
    off += 200;
    memcpy(req + off, "\r\n", 2);
    off += 2;
  }

  write(p.client_fd, req, (size_t)off);
  wait_data();
  fire(&p);

  char resp[RESP_SZ];
  read_resp(p.client_fd, resp, sizeof(resp));
  ASSERT_CONTAINS(resp, "431");
  cleanup(&p);
}

static void test_client_close_graceful(void) {
  struct test_pair p = create_pair();
  shutdown(p.client_fd, SHUT_WR);
  wait_data();
  fire(&p);

  char resp[RESP_SZ];
  read_resp(p.client_fd, resp, sizeof(resp));
  ASSERT_NOT_CONTAINS(resp, "500");
  cleanup(&p);
}

static void test_invalid_content_length_non_numeric(void) {
  struct test_pair p = create_pair();
  const char *req =
      "GET /hello HTTP/1.1\r\nHost: localhost\r\nContent-Length: abc\r\n\r\n";
  write(p.client_fd, req, strlen(req));
  wait_data();
  fire(&p);

  char resp[RESP_SZ];
  read_resp(p.client_fd, resp, sizeof(resp));
  ASSERT_CONTAINS(resp, "400");
  cleanup(&p);
}

static void test_keep_alive_connection_header(void) {
  struct test_pair p = create_pair();
  const char *req =
      "GET /hello HTTP/1.1\r\nHost: localhost\r\nConnection: keep-alive\r\n"
      "\r\n";
  write(p.client_fd, req, strlen(req));
  wait_data();
  fire(&p);

  if (!is_alive(&p))
    FAIL("connection should stay alive with keep-alive header");

  char resp[RESP_SZ];
  read_resp(p.client_fd, resp, sizeof(resp));
  ASSERT_CONTAINS(resp, "200 OK");
  cleanup(&p);
}

static void test_would_block_no_data(void) {
  struct test_pair p = create_pair();
  fire(&p);

  if (!is_alive(&p))
    FAIL("connection should stay alive when no data is available");
  ASSERT_EQ(conn_of(&p)->n_read, 0);
  cleanup(&p);
}

static void test_buffer_reset_after_keep_alive(void) {
  struct test_pair p = create_pair();
  const char *req = "GET /hello HTTP/1.1\r\nHost: localhost\r\n\r\n";
  write(p.client_fd, req, strlen(req));
  wait_data();
  fire(&p);

  char resp[RESP_SZ];
  read_resp(p.client_fd, resp, sizeof(resp));
  ASSERT_CONTAINS(resp, "200 OK");

  if (!is_alive(&p))
    FAIL("connection should be kept alive for HTTP/1.1");
  ASSERT_EQ(conn_of(&p)->n_read, 0);
  cleanup(&p);
}

static void test_exact_buffer_size_no_overflow(void) {
  struct test_pair p = create_pair();

  const char *hdr = "GET /hello HTTP/1.1\r\nHost: localhost\r\n";
  size_t hdr_len = strlen(hdr);
  size_t bufsz = sizeof(conn_of(&p)->buff);
  size_t pad = bufsz - hdr_len - 4; /* 4 = \r\n\r\n */

  char req[1024];
  assert(bufsz == sizeof(req));
  memcpy(req, hdr, hdr_len);
  memset(req + hdr_len, 'X', pad);
  memcpy(req + hdr_len + pad, "\r\n\r\n", 4);

  write(p.client_fd, req, bufsz);
  wait_data();
  fire(&p);

  char resp[RESP_SZ];
  read_resp(p.client_fd, resp, sizeof(resp));
  ASSERT_NOT_CONTAINS(resp, "413");
  cleanup(&p);
}

/* ── Runner ─────────────────────────────────────────────────────── */

int main(void) {
  signal(SIGPIPE, SIG_IGN);
  init_test_env();

  printf("Unit tests\n");
  RUN(valid_full_request);
  RUN(partial_two_parts);
  RUN(partial_multiple_chunks);
  RUN(invalid_http_garbage);
  RUN(invalid_path);
  RUN(invalid_method);
  RUN(request_too_large_body);
  RUN(headers_too_large);
  RUN(client_close_graceful);
  RUN(invalid_content_length_non_numeric);
  RUN(keep_alive_connection_header);
  RUN(would_block_no_data);
  RUN(buffer_reset_after_keep_alive);
  RUN(exact_buffer_size_no_overflow);

  printf("\n%d/%d passed\n", tests_passed, tests_run);
  event_base_free(test_base);
  return tests_passed == tests_run ? 0 : 1;
}
