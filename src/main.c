#include <event2/event.h>
#include <event2/thread.h>
#include <event2/util.h>

#include <arpa/inet.h>
#include <errno.h>
#include <netinet/in.h>
#include <pthread.h>
#include <signal.h>
#include <stdalign.h>
#include <stdatomic.h>
#include <stdbool.h>
#include <stdint.h>
#include <stdio.h>
#include <stdlib.h>
#include <string.h>
#include <sys/socket.h>
#include <unistd.h>

#include <netinet/tcp.h>

#include <picohttpparser.h>

#if defined(__powerpc__) || defined(__ppc64__)
#define CACHE_LINE_SIZE 128
#else
#define CACHE_LINE_SIZE 64
#endif

constexpr const int N_THREADS = 2;
constexpr const int MAX_CONNECTIONS_PER_WORKER = 512;

struct connection {
  char buff[1024];
  size_t n_read;
  evutil_socket_t fd;
  struct event *ev;

  /** http */
  struct phr_header headers[16];
  size_t num_headers;

  const char *method;
  size_t method_len;

  const char *path;
  size_t path_len;

  int minor_version;
};

struct worker_connections {
  alignas(CACHE_LINE_SIZE) struct connection slots[MAX_CONNECTIONS_PER_WORKER];
};

struct worker_ring_data {
  alignas(CACHE_LINE_SIZE) size_t slots[MAX_CONNECTIONS_PER_WORKER];
};

struct ring_buffer_ctl {
  alignas(CACHE_LINE_SIZE) _Atomic size_t head;
  size_t cached_tail;

  alignas(CACHE_LINE_SIZE) _Atomic size_t tail;
  size_t cached_head;
};

_Static_assert(sizeof(struct ring_buffer_ctl) == 2 * CACHE_LINE_SIZE,
               "head and tail must live on separate cache lines");

static struct worker_connections connections[N_THREADS];
static struct worker_ring_data ring_buffers[N_THREADS];
static struct ring_buffer_ctl ring_ctl[N_THREADS];

static _Thread_local int my_thread_idx;

struct worker_args {
  struct event_base *base;
  int thread_idx;
};

static void conn_close(struct connection *conn, size_t conn_idx) {
  event_free(conn->ev);
  close(conn->fd);
  conn->n_read = 0;

  struct ring_buffer_ctl *ctl = &ring_ctl[my_thread_idx];
  size_t t = atomic_load_explicit(&ctl->tail, memory_order_relaxed);
  ring_buffers[my_thread_idx].slots[t % MAX_CONNECTIONS_PER_WORKER] = conn_idx;
  atomic_store_explicit(&ctl->tail, t + 1, memory_order_release);
}

void on_read(evutil_socket_t fd, short events, void *arg) {
  size_t conn_idx = (size_t)(uintptr_t)arg;
  struct connection *conn = &connections[my_thread_idx].slots[conn_idx];

  /* handle timeout */
  if (events & EV_TIMEOUT) {
#ifdef DEBUG
    fprintf(stderr, "on_read: connection timeout\n");
#endif
    conn_close(conn, conn_idx);
    return;
  }

  /* handle read */
  if (events & EV_READ) {
    ssize_t n_read = read(conn->fd, conn->buff + conn->n_read,
                          sizeof(conn->buff) - conn->n_read);

    if (n_read < 0) {
      if (errno == EAGAIN || errno == EWOULDBLOCK) {
        return;
      }
#ifdef DEBUG
      fprintf(stderr, "on_read: read error: %s\n", strerror(errno));
#endif
      conn_close(conn, conn_idx);
      return;
    }
    if (n_read == 0) {
#ifdef DEBUG
      fprintf(stderr, "on_read: peer closed (read 0)\n");
#endif
      conn_close(conn, conn_idx);
      return;
    }
    conn->n_read += n_read;

    /* phr_parse_request: *num_headers is max header slots on input, count on
     * output */
    conn->num_headers = sizeof(conn->headers) / sizeof(conn->headers[0]);

    /* parse the request */
    int pret;
    pret = phr_parse_request(conn->buff, conn->n_read, &conn->method,
                             &conn->method_len, &conn->path, &conn->path_len,
                             &conn->minor_version, conn->headers,
                             &conn->num_headers, conn->n_read - n_read);

#ifdef DEBUG
    fprintf(stderr, "on_read: phr_parse_request pret=%d n_read=%zu\n", pret,
            conn->n_read);
#endif

    if (pret == -2) {
#ifdef DEBUG
      fprintf(stderr, "on_read: incomplete headers (need more data)\n");
#endif
      if (conn->n_read == sizeof(conn->buff)) {
        const char *response_too_long =
            "HTTP/1.1 431 Request Header Fields Too Large\r\nConnection: "
            "close\r\nContent-Length: "
            "0\r\n\r\n";
        write(conn->fd, response_too_long, strlen(response_too_long));
        conn_close(conn, conn_idx);
      }
      return;
    }

    if (pret == -1) {
#ifdef DEBUG
      fprintf(stderr, "on_read: parse error\n");
#endif
      const char *response_bad = "HTTP/1.1 400 Bad Request\r\nConnection: "
                                 "close\r\nContent-Length: 0\r\n\r\n";
      write(conn->fd, response_bad, strlen(response_bad));
      conn_close(conn, conn_idx);
      return;
    }

    if (pret > 0) {
#ifdef DEBUG
      fprintf(stderr, "on_read: headers parsed, %zu header(s)\n",
              conn->num_headers);
#endif
      const struct phr_header *content_length = NULL;
      bool client_wants_close = false;
      for (size_t i = 0; i < conn->num_headers; i++) {
        if (conn->headers[i].name_len == 14 &&
            strncasecmp(conn->headers[i].name, "Content-Length", 14) == 0) {
          content_length = &conn->headers[i];
        }
        if (conn->headers[i].name_len == 10 &&
            strncasecmp(conn->headers[i].name, "Connection", 10) == 0 &&
            conn->headers[i].value_len == 5 &&
            strncasecmp(conn->headers[i].value, "close", 5) == 0) {
          client_wants_close = true;
        }
      }
      long content_length_value = 0;
      if (content_length) {
        char content_length_value_str[256];
        if (content_length->value_len >= sizeof(content_length_value_str)) {
          const char *response_bad = "HTTP/1.1 400 Bad Request\r\nConnection: "
                                     "close\r\nContent-Length: 0\r\n\r\n";
          write(conn->fd, response_bad, strlen(response_bad));
          conn_close(conn, conn_idx);
          return;
        }
        memcpy(content_length_value_str, content_length->value,
               content_length->value_len);
        content_length_value_str[content_length->value_len] = '\0';
        char *end = NULL;
        content_length_value = strtol(content_length_value_str, &end, 10);
        if (end == content_length_value_str || *end != '\0') {
          const char *response_bad = "HTTP/1.1 400 Bad Request\r\nConnection: "
                                     "close\r\nContent-Length: 0\r\n\r\n";
          write(conn->fd, response_bad, strlen(response_bad));
          conn_close(conn, conn_idx);
          return;
        }
      }

      if (content_length_value < 0) {
        const char *response_bad = "HTTP/1.1 400 Bad Request\r\nConnection: "
                                   "close\r\nContent-Length: 0\r\n\r\n";
        write(conn->fd, response_bad, strlen(response_bad));
        conn_close(conn, conn_idx);
        return;
      }

      size_t total_request_len = (size_t)pret + (size_t)content_length_value;
      if (total_request_len > conn->n_read) {
#ifdef DEBUG
        fprintf(stderr, "on_read: waiting for body (%ld bytes total)\n",
                (long)content_length_value);
#endif
        if (total_request_len > sizeof(conn->buff)) {
          const char *response_too_large =
              "HTTP/1.1 413 Payload Too Large\r\nConnection: "
              "close\r\nContent-Length: 0\r\n\r\n";
          write(conn->fd, response_too_large, strlen(response_too_large));
          conn_close(conn, conn_idx);
        }
        return;
      }

      bool is_hello = conn->path_len == 6 &&
                      memcmp(conn->path, "/hello", 6) == 0;

      const char *response;
      size_t response_len;
      if (is_hello) {
        static const char ok_close[] =
            "HTTP/1.1 200 OK\r\nConnection: close\r\nContent-Length: 13\r\n\r\nHello, World!";
        static const char ok_keep[] =
            "HTTP/1.1 200 OK\r\nContent-Length: 13\r\n\r\nHello, World!";
        if (client_wants_close || conn->minor_version == 0) {
          response = ok_close;
          response_len = sizeof(ok_close) - 1;
        } else {
          response = ok_keep;
          response_len = sizeof(ok_keep) - 1;
        }
      } else {
        static const char nf_close[] =
            "HTTP/1.1 404 Not Found\r\nConnection: close\r\nContent-Length: 9\r\n\r\nNot Found";
        static const char nf_keep[] =
            "HTTP/1.1 404 Not Found\r\nContent-Length: 9\r\n\r\nNot Found";
        if (client_wants_close || conn->minor_version == 0) {
          response = nf_close;
          response_len = sizeof(nf_close) - 1;
        } else {
          response = nf_keep;
          response_len = sizeof(nf_keep) - 1;
        }
      }

      write(conn->fd, response, response_len);

      if (client_wants_close || conn->minor_version == 0) {
        conn_close(conn, conn_idx);
      } else {
        size_t leftover = conn->n_read - total_request_len;
        if (leftover > 0) {
          memmove(conn->buff, conn->buff + total_request_len, leftover);
        }
        conn->n_read = leftover;
      }
      return;
    }

    const char *unknown_error =
        "HTTP/1.1 500 Internal Server Error\r\nConnection: "
        "close\r\nContent-Length: 0\r\n\r\n";
    write(conn->fd, unknown_error, strlen(unknown_error));
    conn_close(conn, conn_idx);

    return;
  }

  /* EV_READ | EV_TIMEOUT not set — should not happen */
#ifdef DEBUG
  fprintf(stderr, "on_read: unknown events=0x%x\n", (unsigned)events);
#endif
  conn_close(conn, conn_idx);
  return;
}

_Noreturn void *worker_main(void *arg) {
  struct worker_args *wa = arg;
  my_thread_idx = wa->thread_idx;
  struct event_base *base = wa->base;

  while (true) {
    event_base_dispatch(base);
  }

  unreachable();
}

_Noreturn void start_server(void) {
  signal(SIGPIPE, SIG_IGN);

  if (evthread_use_pthreads() != 0) {
    fprintf(stderr, "evthread_use_pthreads failed\n");
    exit(1);
  }

  /* create worker threads */
  static struct worker_args wargs[N_THREADS];
  pthread_t threads[N_THREADS];
  struct event_base *bases[N_THREADS];
  for (int i = 0; i < N_THREADS; i++) {
    auto event_base = event_base_new();
    if (!event_base) {
      fprintf(stderr, "failed to create event base for worker %d\n", i);
      exit(1);
    }
    bases[i] = event_base;
    wargs[i] = (struct worker_args){.base = event_base, .thread_idx = i};
    pthread_create(&threads[i], NULL, worker_main, &wargs[i]);
  }

  /* init ring buffers */
  for (int i = 0; i < N_THREADS; i++) {
    for (size_t j = 0; j < MAX_CONNECTIONS_PER_WORKER; j++) {
      ring_buffers[i].slots[j] = j;
    }
    atomic_init(&ring_ctl[i].head, 0);
    atomic_init(&ring_ctl[i].tail, (size_t)MAX_CONNECTIONS_PER_WORKER);
    ring_ctl[i].cached_tail = MAX_CONNECTIONS_PER_WORKER;
    ring_ctl[i].cached_head = 0;
  }

  /* create listener */
  int listener = socket(AF_INET, SOCK_STREAM, 0);
  if (listener < 0) {
    fprintf(stderr, "failed to create listener\n");
    exit(1);
  }
  int opt = 1;
  setsockopt(listener, SOL_SOCKET, SO_REUSEADDR, &opt, sizeof(opt));
  struct sockaddr_in addr = {
      .sin_family = AF_INET,
      .sin_port = htons(8080),
      .sin_addr.s_addr = htonl(INADDR_ANY),
  };
  if (bind(listener, (struct sockaddr *)&addr, sizeof(addr)) < 0) {
    fprintf(stderr, "failed to bind listener on port 8080: %s\n",
            strerror(errno));
    exit(1);
  }
  listen(listener, 512);

  /* create timeout */
  static struct timeval timeout = {.tv_sec = 30, .tv_usec = 0};

  /* accept connections and dispatch them to the workers */
  int thread_idx = 0;
  while (true) {
    int client = accept(listener, NULL, NULL);
    if (client < 0) {
#ifdef DEBUG
      fprintf(stderr, "accept: %s\n", strerror(errno));
#endif
      continue;
    }
    evutil_make_socket_nonblocking(client);
    int tcp_nodelay = 1;
    setsockopt(client, IPPROTO_TCP, TCP_NODELAY, &tcp_nodelay,
               sizeof(tcp_nodelay));

    struct ring_buffer_ctl *ctl = &ring_ctl[thread_idx];
    size_t h = atomic_load_explicit(&ctl->head, memory_order_relaxed);
    size_t t = atomic_load_explicit(&ctl->tail, memory_order_acquire);
    if (h == t) {
      close(client);
      thread_idx = (thread_idx + 1) % N_THREADS;
      continue;
    }

    size_t conn_idx =
        ring_buffers[thread_idx].slots[h % MAX_CONNECTIONS_PER_WORKER];

    auto base = bases[thread_idx];
    auto event = event_new(base, client, EV_READ | EV_PERSIST, on_read,
                           (void *)(uintptr_t)conn_idx);
    if (!event) {
      close(client);
      thread_idx = (thread_idx + 1) % N_THREADS;
      continue;
    }

    connections[thread_idx].slots[conn_idx].fd = client;
    connections[thread_idx].slots[conn_idx].ev = event;
    atomic_store_explicit(&ctl->head, h + 1, memory_order_release);
    event_add(event, &timeout);
    thread_idx = (thread_idx + 1) % N_THREADS;
  }
}

int main(void) {
#ifdef DEBUG
  fprintf(stderr, "c-http: DEBUG build, listening on :8080\n");
#endif
  start_server();

  unreachable();
  return 0;
}
