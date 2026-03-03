/*
 * kvstore - High-Performance In-Memory Key-Value Store
 *
 * Features:
 *   - epoll (Linux) / kqueue (macOS) non-blocking event loop
 *   - Sharded hash map with per-shard RW locks (16 shards)
 *   - Multi-threaded worker pool with pipe-based fd distribution
 *   - TTL expiry (lazy on access + background sweeper)
 *   - LRU eviction to bound memory usage
 *   - Fixed per-connection buffers (zero alloc on request path)
 *   - TCP_NODELAY, SO_REUSEADDR for low-latency networking
 *
 * Protocol (text, Redis-inspired):
 *   SET key value [EX ttl]\r\n  ->  +OK\r\n
 *   GET key\r\n                 ->  $<len>\r\n<value>\r\n  or  $-1\r\n
 *   DEL key\r\n                 ->  :<0|1>\r\n
 *   PING\r\n                    ->  +PONG\r\n
 *   INFO\r\n                    ->  +INFO ...\r\n
 *   QUIT\r\n                    ->  +OK\r\n  (then close)
 */

#ifndef _GNU_SOURCE
#define _GNU_SOURCE
#endif
#include <stdio.h>
#include <stdlib.h>
#include <string.h>
#include <strings.h>
#include <unistd.h>
#include <errno.h>
#include <signal.h>
#include <time.h>
#include <pthread.h>
#include <stdatomic.h>
#include <sys/socket.h>
#include <sys/types.h>
#include <netinet/in.h>
#include <netinet/tcp.h>
#include <arpa/inet.h>
#include <fcntl.h>
#include <poll.h>
#include <getopt.h>

#ifdef __linux__
  #include <sys/epoll.h>
  #define USE_EPOLL 1
#elif defined(__APPLE__) || defined(__FreeBSD__)
  #include <sys/event.h>
  #define USE_KQUEUE 1
#else
  #error "Unsupported platform: need epoll or kqueue"
#endif

/* ═══════════════════════════════════════════════════════════════════
 *  Configuration
 * ═══════════════════════════════════════════════════════════════════ */
#define DEFAULT_PORT         6380
#define DEFAULT_WORKERS      4
#define NUM_SHARDS           16        /* must be power of 2 */
#define INIT_BUCKETS         4096      /* per shard, power of 2 */
#define LOAD_FACTOR          0.75
#define MAX_EVENTS           256
#define RBUF_SIZE            4096
#define WBUF_SIZE            (64*1024) /* 64 KB write buf */
#define MAX_KEY              256
#define MAX_VAL              (1024*1024)
#define DEFAULT_MAX_MEM      (256UL*1024*1024)
#define EXPIRY_INTERVAL_SEC  1
#define BACKLOG              1024
#define MAX_FDS              65536

/* ═══════════════════════════════════════════════════════════════════
 *  Forward declarations & types
 * ═══════════════════════════════════════════════════════════════════ */
typedef struct kv_entry   kv_entry_t;
typedef struct kv_shard   kv_shard_t;
typedef struct kv_store   kv_store_t;
typedef struct connection connection_t;
typedef struct worker     worker_t;

/* ═══════════════════════════════════════════════════════════════════
 *  Data Structures
 * ═══════════════════════════════════════════════════════════════════ */
struct kv_entry {
    char            *key;
    char            *value;
    uint32_t         key_len;
    uint32_t         val_len;
    int64_t          expires_at;   /* epoch seconds, 0 = never */
    kv_entry_t      *hash_next;    /* hash chain */
    kv_entry_t      *lru_prev;
    kv_entry_t      *lru_next;
};

struct kv_shard {
    kv_entry_t     **buckets;
    size_t           num_buckets;
    size_t           count;
    kv_entry_t      *lru_head;     /* MRU end */
    kv_entry_t      *lru_tail;     /* LRU end */
    pthread_rwlock_t lock;
};

struct kv_store {
    kv_shard_t  shards[NUM_SHARDS];
    size_t      max_memory;
    _Atomic size_t          used_memory;
    _Atomic uint_fast64_t   total_gets;
    _Atomic uint_fast64_t   total_sets;
    _Atomic uint_fast64_t   total_dels;
    _Atomic uint_fast64_t   hits;
    _Atomic uint_fast64_t   misses;
    _Atomic uint_fast64_t   evictions;
    _Atomic uint_fast64_t   expired;
};

struct connection {
    int      fd;
    char     rbuf[RBUF_SIZE];
    size_t   rlen;
    char     wbuf[WBUF_SIZE];
    size_t   wlen;
    size_t   wsent;
    int      closing;          /* close after flush */
};

struct worker {
    int            id;
    pthread_t      thread;
    int            evfd;       /* epoll / kqueue fd */
    int            pipe_rd;    /* read end: receive new fds */
    int            pipe_wr;    /* write end: main thread sends fds */
    kv_store_t    *store;
    connection_t  *conns[MAX_FDS]; /* sparse, fd-indexed */
};

/* ═══════════════════════════════════════════════════════════════════
 *  Globals
 * ═══════════════════════════════════════════════════════════════════ */
static volatile sig_atomic_t g_running = 1;
static int      g_port       = DEFAULT_PORT;
static int      g_num_workers = DEFAULT_WORKERS;
static size_t   g_max_memory = DEFAULT_MAX_MEM;

static void sig_handler(int s) { (void)s; g_running = 0; }

/* ═══════════════════════════════════════════════════════════════════
 *  Hash: FNV-1a 32-bit
 * ═══════════════════════════════════════════════════════════════════ */
static inline uint32_t fnv1a(const char *data, size_t len) {
    uint32_t h = 2166136261u;
    for (size_t i = 0; i < len; i++) {
        h ^= (uint8_t)data[i];
        h *= 16777619u;
    }
    return h;
}
/*
 * Hash once, derive both shard and bucket from same hash value.
 * Low bits -> shard (16 shards = 4 bits).
 * Remaining bits -> bucket within shard.
 */
static inline void hash_key(const char *key, size_t klen,
                            size_t *shard_out, size_t *bucket_out,
                            size_t num_buckets) {
    uint32_t h = fnv1a(key, klen);
    *shard_out  = h & (NUM_SHARDS - 1);
    *bucket_out = (h >> 4) & (num_buckets - 1);  /* shift past shard bits */
}

/* ═══════════════════════════════════════════════════════════════════
 *  Platform: event loop abstraction
 * ═══════════════════════════════════════════════════════════════════ */
static int ev_create(void) {
#ifdef USE_EPOLL
    return epoll_create1(0);
#else
    return kqueue();
#endif
}

static int ev_add_read(int evfd, int fd) {
#ifdef USE_EPOLL
    struct epoll_event ev = { .events = EPOLLIN, .data.fd = fd };
    return epoll_ctl(evfd, EPOLL_CTL_ADD, fd, &ev);
#else
    struct kevent ch;
    EV_SET(&ch, fd, EVFILT_READ, EV_ADD, 0, 0, NULL);
    return kevent(evfd, &ch, 1, NULL, 0, NULL);
#endif
}

static int ev_set_rw(int evfd, int fd, int want_read __attribute__((unused)), int want_write) {
#ifdef USE_EPOLL
    struct epoll_event ev = { .data.fd = fd };
    if (want_read)  ev.events |= EPOLLIN;
    if (want_write) ev.events |= EPOLLOUT;
    return epoll_ctl(evfd, EPOLL_CTL_MOD, fd, &ev);
#else
    struct kevent ch[2];
    int n = 0;
    if (want_write)
        EV_SET(&ch[n++], fd, EVFILT_WRITE, EV_ADD, 0, 0, NULL);
    else
        EV_SET(&ch[n++], fd, EVFILT_WRITE, EV_DELETE, 0, 0, NULL);
    /* read is always registered via ev_add_read; just toggle write */
    kevent(evfd, ch, n, NULL, 0, NULL);
    return 0;
#endif
}

static int ev_remove(int evfd, int fd) {
#ifdef USE_EPOLL
    return epoll_ctl(evfd, EPOLL_CTL_DEL, fd, NULL);
#else
    struct kevent ch[2];
    EV_SET(&ch[0], fd, EVFILT_READ,  EV_DELETE, 0, 0, NULL);
    EV_SET(&ch[1], fd, EVFILT_WRITE, EV_DELETE, 0, 0, NULL);
    kevent(evfd, ch, 2, NULL, 0, NULL);
    return 0;
#endif
}

typedef struct { int fd; int readable; int writable; } ev_event_t;

static int ev_poll(int evfd, ev_event_t *out, int max, int timeout_ms) {
#ifdef USE_EPOLL
    struct epoll_event raw[MAX_EVENTS];
    int n = epoll_wait(evfd, raw, max < MAX_EVENTS ? max : MAX_EVENTS, timeout_ms);
    for (int i = 0; i < n; i++) {
        out[i].fd       = raw[i].data.fd;
        out[i].readable = !!(raw[i].events & (EPOLLIN | EPOLLHUP | EPOLLERR));
        out[i].writable = !!(raw[i].events & EPOLLOUT);
    }
    return n;
#else
    struct kevent raw[MAX_EVENTS];
    struct timespec ts = { timeout_ms / 1000, (timeout_ms % 1000) * 1000000L };
    int n = kevent(evfd, NULL, 0, raw, max < MAX_EVENTS ? max : MAX_EVENTS, &ts);
    for (int i = 0; i < n; i++) {
        out[i].fd       = (int)raw[i].ident;
        out[i].readable = (raw[i].filter == EVFILT_READ);
        out[i].writable = (raw[i].filter == EVFILT_WRITE);
    }
    return n;
#endif
}

/* ═══════════════════════════════════════════════════════════════════
 *  Socket helpers
 * ═══════════════════════════════════════════════════════════════════ */
static int set_nonblocking(int fd) {
    int fl = fcntl(fd, F_GETFL, 0);
    return (fl < 0) ? -1 : fcntl(fd, F_SETFL, fl | O_NONBLOCK);
}

static int create_listener(int port) {
    int fd = socket(AF_INET, SOCK_STREAM, 0);
    if (fd < 0) { perror("socket"); return -1; }
    int on = 1;
    setsockopt(fd, SOL_SOCKET,  SO_REUSEADDR, &on, sizeof(on));
#ifdef SO_REUSEPORT
    setsockopt(fd, SOL_SOCKET,  SO_REUSEPORT, &on, sizeof(on));
#endif
    setsockopt(fd, IPPROTO_TCP, TCP_NODELAY,   &on, sizeof(on));

    struct sockaddr_in addr = {
        .sin_family = AF_INET,
        .sin_port   = htons(port),
        .sin_addr.s_addr = INADDR_ANY
    };
    if (bind(fd, (struct sockaddr *)&addr, sizeof(addr)) < 0) {
        perror("bind"); close(fd); return -1;
    }
    if (listen(fd, BACKLOG) < 0) {
        perror("listen"); close(fd); return -1;
    }
    set_nonblocking(fd);
    return fd;
}

/* ═══════════════════════════════════════════════════════════════════
 *  LRU helpers  (caller holds shard write lock)
 * ═══════════════════════════════════════════════════════════════════ */
static void lru_detach(kv_shard_t *s, kv_entry_t *e) {
    if (e->lru_prev) e->lru_prev->lru_next = e->lru_next;
    else             s->lru_head = e->lru_next;
    if (e->lru_next) e->lru_next->lru_prev = e->lru_prev;
    else             s->lru_tail = e->lru_prev;
    e->lru_prev = e->lru_next = NULL;
}

static void lru_push_front(kv_shard_t *s, kv_entry_t *e) {
    e->lru_prev = NULL;
    e->lru_next = s->lru_head;
    if (s->lru_head) s->lru_head->lru_prev = e;
    s->lru_head = e;
    if (!s->lru_tail) s->lru_tail = e;
}

static void lru_touch(kv_shard_t *s, kv_entry_t *e) {
    if (e == s->lru_head) return;
    lru_detach(s, e);
    lru_push_front(s, e);
}

/* ═══════════════════════════════════════════════════════════════════
 *  Entry memory accounting
 * ═══════════════════════════════════════════════════════════════════ */
static inline size_t entry_mem(kv_entry_t *e) {
    return sizeof(*e) + e->key_len + 1 + e->val_len + 1;
}

static void entry_free(kv_entry_t *e) {
    free(e->key);
    free(e->value);
    free(e);
}

/* ═══════════════════════════════════════════════════════════════════
 *  Store: init / destroy
 * ═══════════════════════════════════════════════════════════════════ */
static void store_init(kv_store_t *st, size_t max_mem) {
    memset(st, 0, sizeof(*st));
    st->max_memory = max_mem;
    for (int i = 0; i < NUM_SHARDS; i++) {
        kv_shard_t *s = &st->shards[i];
        s->num_buckets = INIT_BUCKETS;
        s->buckets = calloc(INIT_BUCKETS, sizeof(kv_entry_t *));
        pthread_rwlock_init(&s->lock, NULL);
    }
}

static void store_destroy(kv_store_t *st) {
    for (int i = 0; i < NUM_SHARDS; i++) {
        kv_shard_t *s = &st->shards[i];
        for (size_t j = 0; j < s->num_buckets; j++) {
            kv_entry_t *e = s->buckets[j];
            while (e) { kv_entry_t *nx = e->hash_next; entry_free(e); e = nx; }
        }
        free(s->buckets);
        pthread_rwlock_destroy(&s->lock);
    }
}

/* ═══════════════════════════════════════════════════════════════════
 *  Store: internal helpers  (caller holds write lock on shard)
 * ═══════════════════════════════════════════════════════════════════ */
static inline int is_expired(kv_entry_t *e) {
    return e->expires_at && time(NULL) >= e->expires_at;
}

static void shard_unlink(kv_shard_t *s, kv_entry_t *e, kv_store_t *st) {
    size_t si_unused, bi;
    hash_key(e->key, e->key_len, &si_unused, &bi, s->num_buckets);
    kv_entry_t **pp = &s->buckets[bi];
    while (*pp) {
        if (*pp == e) { *pp = e->hash_next; break; }
        pp = &(*pp)->hash_next;
    }
    lru_detach(s, e);
    atomic_fetch_sub(&st->used_memory, entry_mem(e));
    s->count--;
    entry_free(e);
}

static void shard_evict(kv_shard_t *s, kv_store_t *st) {
    while (s->lru_tail && atomic_load(&st->used_memory) > st->max_memory) {
        kv_entry_t *v = s->lru_tail;
        shard_unlink(s, v, st);
        atomic_fetch_add(&st->evictions, 1);
    }
}

static void shard_maybe_resize(kv_shard_t *s) {
    if ((double)s->count / s->num_buckets < LOAD_FACTOR) return;
    size_t nsz = s->num_buckets * 2;
    kv_entry_t **nb = calloc(nsz, sizeof(kv_entry_t *));
    if (!nb) return;
    for (size_t i = 0; i < s->num_buckets; i++) {
        kv_entry_t *e = s->buckets[i];
        while (e) {
            kv_entry_t *nx = e->hash_next;
            size_t si_unused, bi;
            hash_key(e->key, e->key_len, &si_unused, &bi, nsz);
            e->hash_next = nb[bi];
            nb[bi] = e;
            e = nx;
        }
    }
    free(s->buckets);
    s->buckets = nb;
    s->num_buckets = nsz;
}

/* ═══════════════════════════════════════════════════════════════════
 *  Store: public API
 * ═══════════════════════════════════════════════════════════════════ */

/*
 * GET: copies value into caller buffer. Returns 1 if found, 0 if miss.
 *
 * Lock strategy to reduce contention:
 *   1. Take READ lock first (allows concurrent readers on same shard).
 *   2. If we find an entry that's alive, copy the value under read lock.
 *   3. Release read lock, then take WRITE lock briefly for LRU touch.
 *   4. If entry is expired, take write lock for deletion.
 * This means many concurrent GETs on the same shard don't block each other
 * during the hash lookup + value copy (the expensive part).
 */
static int store_get(kv_store_t *st, const char *key, size_t klen,
                     char *vbuf, size_t vbuf_sz, size_t *vlen_out)
{
    size_t si, bi;
    hash_key(key, klen, &si, &bi, st->shards[0].num_buckets);
    kv_shard_t *s = &st->shards[si];

    /* ---- fast path: read lock for lookup + copy ---- */
    pthread_rwlock_rdlock(&s->lock);

    /* bucket index must be recalculated with actual shard bucket count
     * because shards resize independently */
    bi = (fnv1a(key, klen) >> 4) & (s->num_buckets - 1);

    for (kv_entry_t *e = s->buckets[bi]; e; e = e->hash_next) {
        if (e->key_len == klen && memcmp(e->key, key, klen) == 0) {
            if (is_expired(e)) {
                /* need write lock to delete expired entry */
                pthread_rwlock_unlock(&s->lock);
                pthread_rwlock_wrlock(&s->lock);
                /* re-find: entry may have changed while we re-locked */
                bi = (fnv1a(key, klen) >> 4) & (s->num_buckets - 1);
                for (kv_entry_t *e2 = s->buckets[bi]; e2; e2 = e2->hash_next) {
                    if (e2->key_len == klen && memcmp(e2->key, key, klen) == 0) {
                        if (is_expired(e2)) {
                            shard_unlink(s, e2, st);
                            atomic_fetch_add(&st->expired, 1);
                        }
                        break;
                    }
                }
                pthread_rwlock_unlock(&s->lock);
                atomic_fetch_add(&st->total_gets, 1);
                atomic_fetch_add(&st->misses, 1);
                return 0;
            }
            /* copy value while holding read lock */
            size_t cp = e->val_len < vbuf_sz - 1 ? e->val_len : vbuf_sz - 1;
            memcpy(vbuf, e->value, cp);
            vbuf[cp] = '\0';
            *vlen_out = e->val_len;
            pthread_rwlock_unlock(&s->lock);

            /* LRU touch under write lock (brief) */
            pthread_rwlock_wrlock(&s->lock);
            /* e might be gone if another thread deleted it between unlock/wrlock.
             * Re-find to be safe. */
            bi = (fnv1a(key, klen) >> 4) & (s->num_buckets - 1);
            for (kv_entry_t *e2 = s->buckets[bi]; e2; e2 = e2->hash_next) {
                if (e2->key_len == klen && memcmp(e2->key, key, klen) == 0) {
                    lru_touch(s, e2);
                    break;
                }
            }
            pthread_rwlock_unlock(&s->lock);

            atomic_fetch_add(&st->total_gets, 1);
            atomic_fetch_add(&st->hits, 1);
            return 1;
        }
    }
    pthread_rwlock_unlock(&s->lock);
    atomic_fetch_add(&st->total_gets, 1);
    atomic_fetch_add(&st->misses, 1);
    return 0;
}

/* SET: returns 0 on success, -1 on alloc failure. */
static int store_set(kv_store_t *st, const char *key, size_t klen,
                     const char *val, size_t vlen, int64_t ttl_sec)
{
    size_t si, bi;
    hash_key(key, klen, &si, &bi, st->shards[0].num_buckets);
    kv_shard_t *s = &st->shards[si];

    pthread_rwlock_wrlock(&s->lock);

    /* recalculate bucket with actual shard size (may have resized) */
    bi = (fnv1a(key, klen) >> 4) & (s->num_buckets - 1);
    for (kv_entry_t *e = s->buckets[bi]; e; e = e->hash_next) {
        if (e->key_len == klen && memcmp(e->key, key, klen) == 0) {
            size_t old = entry_mem(e);
            char *nv = malloc(vlen + 1);
            if (!nv) { pthread_rwlock_unlock(&s->lock); return -1; }
            memcpy(nv, val, vlen); nv[vlen] = '\0';
            free(e->value);
            e->value = nv;
            e->val_len = (uint32_t)vlen;
            e->expires_at = ttl_sec > 0 ? time(NULL) + ttl_sec : 0;
            atomic_fetch_add(&st->used_memory, entry_mem(e) - old);
            lru_touch(s, e);
            pthread_rwlock_unlock(&s->lock);
            atomic_fetch_add(&st->total_sets, 1);
            return 0;
        }
    }

    /* evict if over budget - try current shard first, then others */
    if (atomic_load(&st->used_memory) > st->max_memory) {
        shard_evict(s, st);
        /* if still over budget, evict from other shards */
        if (atomic_load(&st->used_memory) > st->max_memory) {
            pthread_rwlock_unlock(&s->lock);
            for (int ev_i = 0; ev_i < NUM_SHARDS &&
                 atomic_load(&st->used_memory) > st->max_memory; ev_i++) {
                if ((size_t)ev_i == si) continue;  /* already tried */
                kv_shard_t *es = &st->shards[ev_i];
                pthread_rwlock_wrlock(&es->lock);
                shard_evict(es, st);
                pthread_rwlock_unlock(&es->lock);
            }
            pthread_rwlock_wrlock(&s->lock);
            /* recalculate bucket: shard may have resized while unlocked */
            bi = (fnv1a(key, klen) >> 4) & (s->num_buckets - 1);
        }
    }

    /* insert new */
    kv_entry_t *e = malloc(sizeof(*e));
    if (!e) { pthread_rwlock_unlock(&s->lock); return -1; }
    e->key   = malloc(klen + 1);
    e->value = malloc(vlen + 1);
    if (!e->key || !e->value) {
        free(e->key); free(e->value); free(e);
        pthread_rwlock_unlock(&s->lock);
        return -1;
    }
    memcpy(e->key, key, klen);   e->key[klen] = '\0';
    memcpy(e->value, val, vlen); e->value[vlen] = '\0';
    e->key_len    = (uint32_t)klen;
    e->val_len    = (uint32_t)vlen;
    e->expires_at = ttl_sec > 0 ? time(NULL) + ttl_sec : 0;
    e->lru_prev   = e->lru_next = NULL;

    e->hash_next = s->buckets[bi];
    s->buckets[bi] = e;
    s->count++;
    lru_push_front(s, e);
    atomic_fetch_add(&st->used_memory, entry_mem(e));
    shard_maybe_resize(s);

    pthread_rwlock_unlock(&s->lock);
    atomic_fetch_add(&st->total_sets, 1);
    return 0;
}

/* DEL: returns 1 if deleted, 0 if not found. */
static int store_del(kv_store_t *st, const char *key, size_t klen) {
    size_t si, bi;
    hash_key(key, klen, &si, &bi, st->shards[0].num_buckets);
    kv_shard_t *s = &st->shards[si];

    pthread_rwlock_wrlock(&s->lock);
    bi = (fnv1a(key, klen) >> 4) & (s->num_buckets - 1);
    kv_entry_t **pp = &s->buckets[bi];
    while (*pp) {
        kv_entry_t *e = *pp;
        if (e->key_len == klen && memcmp(e->key, key, klen) == 0) {
            *pp = e->hash_next;
            lru_detach(s, e);
            atomic_fetch_sub(&st->used_memory, entry_mem(e));
            s->count--;
            entry_free(e);
            pthread_rwlock_unlock(&s->lock);
            atomic_fetch_add(&st->total_dels, 1);
            return 1;
        }
        pp = &(*pp)->hash_next;
    }
    pthread_rwlock_unlock(&s->lock);
    atomic_fetch_add(&st->total_dels, 1);
    return 0;
}

/* Total key count (approximate, lock-free). */
static size_t store_count(kv_store_t *st) {
    size_t n = 0;
    for (int i = 0; i < NUM_SHARDS; i++) n += st->shards[i].count;
    return n;
}

/* ═══════════════════════════════════════════════════════════════════
 *  Background TTL expiry sweeper
 * ═══════════════════════════════════════════════════════════════════ */
static void *expiry_thread(void *arg) {
    kv_store_t *st = (kv_store_t *)arg;
    while (g_running) {
        sleep(EXPIRY_INTERVAL_SEC);
        for (int i = 0; i < NUM_SHARDS && g_running; i++) {
            kv_shard_t *s = &st->shards[i];
            pthread_rwlock_wrlock(&s->lock);
            for (size_t j = 0; j < s->num_buckets; j++) {
                kv_entry_t **pp = &s->buckets[j];
                while (*pp) {
                    if (is_expired(*pp)) {
                        kv_entry_t *dead = *pp;
                        *pp = dead->hash_next;
                        lru_detach(s, dead);
                        atomic_fetch_sub(&st->used_memory, entry_mem(dead));
                        s->count--;
                        entry_free(dead);
                        atomic_fetch_add(&st->expired, 1);
                    } else {
                        pp = &(*pp)->hash_next;
                    }
                }
            }
            pthread_rwlock_unlock(&s->lock);
        }
    }
    return NULL;
}

/* ═══════════════════════════════════════════════════════════════════
 *  Connection management
 * ═══════════════════════════════════════════════════════════════════ */
static connection_t *conn_create(int fd) {
    connection_t *c = calloc(1, sizeof(*c));
    if (!c) return NULL;
    c->fd = fd;
    return c;
}

static void conn_close(worker_t *w, connection_t *c) {
    ev_remove(w->evfd, c->fd);
    close(c->fd);
    w->conns[c->fd] = NULL;
    free(c);
}

static int conn_write_data(connection_t *c, const char *data, size_t len) {
    if (c->wlen + len > WBUF_SIZE) return -1;  /* would overflow */
    memcpy(c->wbuf + c->wlen, data, len);
    c->wlen += len;
    return 0;
}

static void conn_flush(worker_t *w, connection_t *c) {
    while (c->wsent < c->wlen) {
        ssize_t n = write(c->fd, c->wbuf + c->wsent, c->wlen - c->wsent);
        if (n > 0) { c->wsent += n; continue; }
        if (n < 0 && (errno == EAGAIN || errno == EWOULDBLOCK)) {
            ev_set_rw(w->evfd, c->fd, 1, 1);   /* want write notification */
            return;
        }
        conn_close(w, c);
        return;
    }
    /* fully flushed */
    c->wlen = c->wsent = 0;
    ev_set_rw(w->evfd, c->fd, 1, 0);  /* stop write notification */
    if (c->closing) conn_close(w, c);
}

/* ═══════════════════════════════════════════════════════════════════
 *  Protocol: parse one command, execute, write response.
 *  Returns 1 if a command was processed, 0 if incomplete.
 * ═══════════════════════════════════════════════════════════════════ */
static int process_one_cmd(kv_store_t *st, connection_t *c) {
    /* find end-of-line */
    char *nl = memchr(c->rbuf, '\n', c->rlen);
    if (!nl) return 0;

    size_t line_len = (size_t)(nl - c->rbuf);
    if (line_len > 0 && c->rbuf[line_len - 1] == '\r') line_len--;

    /* null-terminate the command line (safe: we have the buffer) */
    char line[RBUF_SIZE];
    memcpy(line, c->rbuf, line_len);
    line[line_len] = '\0';

    /* consume from read buffer */
    size_t consumed = (size_t)(nl - c->rbuf) + 1;
    c->rlen -= consumed;
    if (c->rlen > 0) memmove(c->rbuf, nl + 1, c->rlen);

    /* tokenize */
    char *argv[6];
    int argc = 0;
    char *sv = NULL;
    char *tok = strtok_r(line, " \t", &sv);
    while (tok && argc < 6) { argv[argc++] = tok; tok = strtok_r(NULL, " \t", &sv); }
    if (argc == 0) return 1;

    if (strcasecmp(argv[0], "SET") == 0 && argc >= 3) {
        int64_t ttl = 0;
        if (argc >= 5 && strcasecmp(argv[3], "EX") == 0)
            ttl = atoll(argv[4]);
        store_set(st, argv[1], strlen(argv[1]), argv[2], strlen(argv[2]), ttl);
        conn_write_data(c, "+OK\r\n", 5);

    } else if (strcasecmp(argv[0], "GET") == 0 && argc >= 2) {
        char vbuf[RBUF_SIZE];  /* values are bounded by command line size */
        size_t vlen = 0;
        if (store_get(st, argv[1], strlen(argv[1]), vbuf, sizeof(vbuf), &vlen)) {
            char hdr[32];
            int hl = snprintf(hdr, sizeof(hdr), "$%zu\r\n", vlen);
            conn_write_data(c, hdr, hl);
            conn_write_data(c, vbuf, vlen);
            conn_write_data(c, "\r\n", 2);
        } else {
            conn_write_data(c, "$-1\r\n", 5);
        }

    } else if (strcasecmp(argv[0], "DEL") == 0 && argc >= 2) {
        int d = store_del(st, argv[1], strlen(argv[1]));
        char r[16];
        int rl = snprintf(r, sizeof(r), ":%d\r\n", d);
        conn_write_data(c, r, rl);

    } else if (strcasecmp(argv[0], "PING") == 0) {
        conn_write_data(c, "+PONG\r\n", 7);

    } else if (strcasecmp(argv[0], "INFO") == 0) {
        char buf[512];
        int n = snprintf(buf, sizeof(buf),
            "+INFO keys=%zu mem=%zu max_mem=%zu gets=%llu sets=%llu "
            "dels=%llu hits=%llu misses=%llu evictions=%llu expired=%llu\r\n",
            store_count(st),
            (size_t)atomic_load(&st->used_memory),
            st->max_memory,
            (unsigned long long)atomic_load(&st->total_gets),
            (unsigned long long)atomic_load(&st->total_sets),
            (unsigned long long)atomic_load(&st->total_dels),
            (unsigned long long)atomic_load(&st->hits),
            (unsigned long long)atomic_load(&st->misses),
            (unsigned long long)atomic_load(&st->evictions),
            (unsigned long long)atomic_load(&st->expired));
        conn_write_data(c, buf, n);

    } else if (strcasecmp(argv[0], "QUIT") == 0) {
        conn_write_data(c, "+OK\r\n", 5);
        c->closing = 1;

    } else {
        conn_write_data(c, "-ERR unknown command\r\n", 21);
    }
    return 1;
}

/* ═══════════════════════════════════════════════════════════════════
 *  Worker: read / write handlers
 * ═══════════════════════════════════════════════════════════════════ */
static void handle_read(worker_t *w, connection_t *c) {
    ssize_t n = read(c->fd, c->rbuf + c->rlen, RBUF_SIZE - c->rlen);
    if (n <= 0) {
        if (n == 0 || (errno != EAGAIN && errno != EWOULDBLOCK))
            conn_close(w, c);
        return;
    }
    c->rlen += n;

    /* process as many complete commands as possible (pipelining) */
    while (process_one_cmd(w->store, c))
        ;

    /* flush responses */
    if (c->wlen > c->wsent)
        conn_flush(w, c);

    /* guard against oversized incomplete commands */
    if (c->rlen >= RBUF_SIZE) {
        conn_write_data(c, "-ERR line too long\r\n", 19);
        c->closing = 1;
        conn_flush(w, c);
    }
}

static void handle_write(worker_t *w, connection_t *c) {
    conn_flush(w, c);
}

/* ═══════════════════════════════════════════════════════════════════
 *  Worker: accept new fd from main thread via pipe
 * ═══════════════════════════════════════════════════════════════════ */
static void handle_new_fd(worker_t *w) {
    int fd;
    while (read(w->pipe_rd, &fd, sizeof(fd)) == (ssize_t)sizeof(fd)) {
        set_nonblocking(fd);
        int on = 1;
        setsockopt(fd, IPPROTO_TCP, TCP_NODELAY, &on, sizeof(on));
        connection_t *c = conn_create(fd);
        if (!c) { close(fd); continue; }
        w->conns[fd] = c;
        ev_add_read(w->evfd, fd);
    }
}

/* ═══════════════════════════════════════════════════════════════════
 *  Worker thread main loop
 * ═══════════════════════════════════════════════════════════════════ */
static void *worker_main(void *arg) {
    worker_t *w = (worker_t *)arg;
    ev_event_t events[MAX_EVENTS];

    while (g_running) {
        int n = ev_poll(w->evfd, events, MAX_EVENTS, 100);
        for (int i = 0; i < n; i++) {
            int fd = events[i].fd;

            if (fd == w->pipe_rd) {
                handle_new_fd(w);
                continue;
            }

            connection_t *c = (fd >= 0 && fd < MAX_FDS) ? w->conns[fd] : NULL;
            if (!c) continue;

            if (events[i].readable)  handle_read(w, c);
            /* re-check: handle_read may have closed conn */
            if (fd >= 0 && fd < MAX_FDS && w->conns[fd] && events[i].writable)
                handle_write(w, w->conns[fd]);
        }
    }

    /* cleanup remaining connections */
    for (int i = 0; i < MAX_FDS; i++) {
        if (w->conns[i]) conn_close(w, w->conns[i]);
    }
    return NULL;
}

/* ═══════════════════════════════════════════════════════════════════
 *  Main
 * ═══════════════════════════════════════════════════════════════════ */
static void usage(const char *prog) {
    fprintf(stderr,
        "Usage: %s [options]\n"
        "  -p <port>      Listen port       (default %d)\n"
        "  -w <workers>   Worker threads     (default %d)\n"
        "  -m <MB>        Max memory in MB   (default %zu)\n"
        "  -h             Show this help\n",
        prog, DEFAULT_PORT, DEFAULT_WORKERS,
        DEFAULT_MAX_MEM / (1024*1024));
}

int main(int argc, char **argv) {
    int opt;
    while ((opt = getopt(argc, argv, "p:w:m:h")) != -1) {
        switch (opt) {
        case 'p': g_port        = atoi(optarg);                    break;
        case 'w': g_num_workers = atoi(optarg);                    break;
        case 'm': g_max_memory  = (size_t)atol(optarg) * 1024*1024; break;
        case 'h': default: usage(argv[0]); return opt == 'h' ? 0 : 1;
        }
    }
    if (g_num_workers < 1) g_num_workers = 1;
    if (g_num_workers > 64) g_num_workers = 64;

    signal(SIGINT,  sig_handler);
    signal(SIGTERM, sig_handler);
    signal(SIGPIPE, SIG_IGN);

    /* store */
    kv_store_t store;
    store_init(&store, g_max_memory);

    /* expiry thread */
    pthread_t expiry_tid;
    pthread_create(&expiry_tid, NULL, expiry_thread, &store);

    /* workers */
    worker_t *workers = calloc(g_num_workers, sizeof(worker_t));
    for (int i = 0; i < g_num_workers; i++) {
        worker_t *w = &workers[i];
        w->id    = i;
        w->store = &store;
        w->evfd  = ev_create();
        int pfd[2];
        if (pipe(pfd) < 0) { perror("pipe"); return 1; }
        w->pipe_rd = pfd[0];
        w->pipe_wr = pfd[1];
        set_nonblocking(w->pipe_rd);
        ev_add_read(w->evfd, w->pipe_rd);
        pthread_create(&w->thread, NULL, worker_main, w);
    }

    /* listener */
    int listenfd = create_listener(g_port);
    if (listenfd < 0) return 1;

    fprintf(stderr,
        "kvstore listening on :%d  workers=%d  shards=%d  max_mem=%zuMB\n",
        g_port, g_num_workers, NUM_SHARDS, g_max_memory / (1024*1024));

    /* accept loop */
    int next_worker = 0;
    struct pollfd pfd = { .fd = listenfd, .events = POLLIN };
    while (g_running) {
        int ret = poll(&pfd, 1, 200);
        if (ret <= 0) continue;
        while (1) {
            int cfd = accept(listenfd, NULL, NULL);
            if (cfd < 0) break;
            worker_t *w = &workers[next_worker++ % g_num_workers];
            if (write(w->pipe_wr, &cfd, sizeof(cfd)) != sizeof(cfd))
                close(cfd);
        }
    }

    /* shutdown */
    fprintf(stderr, "\nShutting down...\n");
    g_running = 0;
    for (int i = 0; i < g_num_workers; i++) {
        pthread_join(workers[i].thread, NULL);
        close(workers[i].pipe_rd);
        close(workers[i].pipe_wr);
        close(workers[i].evfd);
    }
    pthread_join(expiry_tid, NULL);
    close(listenfd);
    store_destroy(&store);
    free(workers);

    fprintf(stderr, "Clean shutdown complete.\n");
    return 0;
}
