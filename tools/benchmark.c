/*
 * kv-bench - Multi-threaded benchmark for kvstore
 *
 * Supports pipelined requests, configurable SET/GET ratio,
 * and reports throughput + latency percentiles.
 */

#ifndef _GNU_SOURCE
#define _GNU_SOURCE
#endif
#include <stdio.h>
#include <stdlib.h>
#include <string.h>
#include <unistd.h>
#include <errno.h>
#include <time.h>
#include <pthread.h>
#include <sys/socket.h>
#include <netinet/in.h>
#include <netinet/tcp.h>
#include <arpa/inet.h>
#include <fcntl.h>

/* ─── Configuration ─── */
#define BUF_SIZE       (64 * 1024)
#define MAX_PIPELINE   128
#define HIST_BUCKETS   10000   /* 0..9999 microseconds */

/* ─── Histogram for latency tracking ─── */
typedef struct {
    long   buckets[HIST_BUCKETS + 1]; /* last = overflow (>=10ms) */
    long   count;
    double sum_us;
    double min_us;
    double max_us;
} histogram_t;

static void hist_init(histogram_t *h) {
    memset(h, 0, sizeof(*h));
    h->min_us = 1e18;
}

static void hist_record(histogram_t *h, double us) {
    h->count++;
    h->sum_us += us;
    if (us < h->min_us) h->min_us = us;
    if (us > h->max_us) h->max_us = us;
    int b = (int)us;
    if (b < 0) b = 0;
    if (b >= HIST_BUCKETS) b = HIST_BUCKETS;
    h->buckets[b]++;
}

static double hist_percentile(histogram_t *h, double pct) {
    long target = (long)(h->count * pct / 100.0);
    long cum = 0;
    for (int i = 0; i <= HIST_BUCKETS; i++) {
        cum += h->buckets[i];
        if (cum >= target) return (i == HIST_BUCKETS) ? 10000.0 : (double)i;
    }
    return 10000.0;
}

static void hist_merge(histogram_t *dst, const histogram_t *src) {
    for (int i = 0; i <= HIST_BUCKETS; i++) dst->buckets[i] += src->buckets[i];
    dst->count  += src->count;
    dst->sum_us += src->sum_us;
    if (src->min_us < dst->min_us) dst->min_us = src->min_us;
    if (src->max_us > dst->max_us) dst->max_us = src->max_us;
}

/* ─── Benchmark config per thread ─── */
typedef struct {
    int    thread_id;
    char  *host;
    int    port;
    int    num_requests;   /* per thread */
    int    pipeline;
    int    data_size;
    double set_ratio;      /* 0.0 – 1.0 */
    /* results */
    histogram_t hist;
    long   errors;
    double elapsed_sec;
} bench_ctx_t;

/* ─── Time helpers ─── */
static double now_us(void) {
    struct timespec ts;
    clock_gettime(CLOCK_MONOTONIC, &ts);
    return ts.tv_sec * 1e6 + ts.tv_nsec / 1e3;
}

/* ─── Simple CRLF finder ─── */
static char *find_crlf(const char *buf, size_t len) {
    for (size_t i = 0; i + 1 < len; i++)
        if (buf[i] == '\r' && buf[i+1] == '\n') return (char *)(buf + i);
    return NULL;
}

/* ─── Count complete responses in buffer.
 *  Returns count; *consumed = bytes fully parsed. ─── */
static int count_responses(const char *buf, size_t len, size_t *consumed) {
    int count = 0;
    size_t pos = 0;

    while (pos < len) {
        char type = buf[pos];

        if (type == '+' || type == '-' || type == ':') {
            char *cr = find_crlf(buf + pos, len - pos);
            if (!cr) break;
            pos = (size_t)(cr - buf) + 2;
            count++;
        } else if (type == '$') {
            char *cr = find_crlf(buf + pos, len - pos);
            if (!cr) break;
            int blen = atoi(buf + pos + 1);
            size_t after = (size_t)(cr - buf) + 2;
            if (blen < 0) {
                /* $-1\r\n */
                pos = after;
                count++;
            } else {
                size_t need = after + (size_t)blen + 2;
                if (need > len) break;
                pos = need;
                count++;
            }
        } else {
            /* unknown, try to skip to next line */
            char *cr = find_crlf(buf + pos, len - pos);
            if (!cr) break;
            pos = (size_t)(cr - buf) + 2;
            count++;
        }
    }
    *consumed = pos;
    return count;
}

/* ─── Connect to server ─── */
static int bench_connect(const char *host, int port) {
    int fd = socket(AF_INET, SOCK_STREAM, 0);
    if (fd < 0) return -1;
    int on = 1;
    setsockopt(fd, IPPROTO_TCP, TCP_NODELAY, &on, sizeof(on));
    struct sockaddr_in addr = {
        .sin_family = AF_INET,
        .sin_port   = htons(port),
    };
    inet_pton(AF_INET, host, &addr.sin_addr);
    if (connect(fd, (struct sockaddr *)&addr, sizeof(addr)) < 0) {
        close(fd);
        return -1;
    }
    return fd;
}

/* ─── Generate a SET or GET command string ─── */
static int make_set(char *buf, size_t sz, int id, int data_size) {
    /* value is just repeated digits for the data_size */
    int n = snprintf(buf, sz, "SET key:%08d ", id);
    int remain = data_size;
    if ((size_t)(n + remain + 3) > sz) remain = (int)(sz - n - 3);
    for (int i = 0; i < remain; i++) buf[n + i] = '0' + (i % 10);
    n += remain;
    buf[n++] = '\r'; buf[n++] = '\n'; buf[n] = '\0';
    return n;
}

static int make_get(char *buf, size_t sz, int id) {
    return snprintf(buf, sz, "GET key:%08d\r\n", id);
}

/* ─── Worker thread ─── */
static void *bench_worker(void *arg) {
    bench_ctx_t *ctx = (bench_ctx_t *)arg;
    hist_init(&ctx->hist);
    ctx->errors = 0;

    int fd = bench_connect(ctx->host, ctx->port);
    if (fd < 0) {
        fprintf(stderr, "[T%d] connect failed: %s\n", ctx->thread_id, strerror(errno));
        ctx->errors = ctx->num_requests;
        return NULL;
    }

    char wbuf[BUF_SIZE];
    char rbuf[BUF_SIZE];
    size_t rlen = 0;
    int done = 0;
    unsigned int seed = (unsigned int)(ctx->thread_id * 1000 + time(NULL));

    double t_start = now_us();

    while (done < ctx->num_requests) {
        /* build pipeline batch */
        int batch = ctx->pipeline;
        if (done + batch > ctx->num_requests) batch = ctx->num_requests - done;

        size_t wlen = 0;
        for (int i = 0; i < batch; i++) {
            int key_id = (done + i) % 1000000;   /* cycle key space */
            double r = (double)rand_r(&seed) / RAND_MAX;
            int n;
            if (r < ctx->set_ratio)
                n = make_set(wbuf + wlen, sizeof(wbuf) - wlen, key_id, ctx->data_size);
            else
                n = make_get(wbuf + wlen, sizeof(wbuf) - wlen, key_id);
            wlen += n;
        }

        /* send batch */
        double batch_start = now_us();
        size_t sent = 0;
        while (sent < wlen) {
            ssize_t n = write(fd, wbuf + sent, wlen - sent);
            if (n <= 0) { ctx->errors += batch; goto out; }
            sent += n;
        }

        /* read batch responses */
        int got = 0;
        while (got < batch) {
            ssize_t n = read(fd, rbuf + rlen, sizeof(rbuf) - rlen);
            if (n <= 0) { ctx->errors += (batch - got); goto out; }
            rlen += n;
            size_t consumed = 0;
            got += count_responses(rbuf, rlen, &consumed);
            if (consumed > 0) {
                rlen -= consumed;
                if (rlen > 0) memmove(rbuf, rbuf + consumed, rlen);
            }
        }

        double batch_end = now_us();
        double per_op = (batch_end - batch_start) / batch;
        for (int i = 0; i < batch; i++)
            hist_record(&ctx->hist, per_op);

        done += batch;
    }

out:
    ctx->elapsed_sec = (now_us() - t_start) / 1e6;

    /* clean disconnect */
    write(fd, "QUIT\r\n", 6);
    close(fd);
    return NULL;
}

/* ─── Main ─── */
int main(int argc, char **argv) {
    char *host       = "127.0.0.1";
    int   port       = 6380;
    int   total_reqs = 1000000;
    int   conns      = 50;
    int   pipeline   = 16;
    int   data_size  = 64;
    double set_ratio = 0.5;

    int opt;
    while ((opt = getopt(argc, argv, "h:p:n:c:P:d:r:H")) != -1) {
        switch (opt) {
        case 'h': host       = optarg;            break;
        case 'p': port       = atoi(optarg);       break;
        case 'n': total_reqs = atoi(optarg);       break;
        case 'c': conns      = atoi(optarg);       break;
        case 'P': pipeline   = atoi(optarg);       break;
        case 'd': data_size  = atoi(optarg);       break;
        case 'r': set_ratio  = atof(optarg);       break;
        case 'H': default:
            fprintf(stderr,
                "Usage: kv-bench [options]\n"
                "  -h <host>     Server host       (default 127.0.0.1)\n"
                "  -p <port>     Server port       (default 6380)\n"
                "  -n <total>    Total requests    (default 1000000)\n"
                "  -c <conns>    Connections        (default 50)\n"
                "  -P <pipe>     Pipeline depth     (default 16)\n"
                "  -d <bytes>    Value size         (default 64)\n"
                "  -r <ratio>    SET ratio 0.0-1.0  (default 0.50)\n");
            return opt == 'H' ? 0 : 1;
        }
    }
    if (pipeline > MAX_PIPELINE) pipeline = MAX_PIPELINE;
    if (pipeline < 1)           pipeline = 1;
    if (conns < 1)              conns = 1;

    int per_conn = total_reqs / conns;
    if (per_conn < 1) per_conn = 1;
    total_reqs = per_conn * conns; /* round to even split */

    fprintf(stderr,
        "\n========== KV-Store Benchmark ==========\n"
        "  Server:       %s:%d\n"
        "  Connections:  %d\n"
        "  Requests:     %d\n"
        "  Pipeline:     %d\n"
        "  Data size:    %d bytes\n"
        "  SET ratio:    %.0f%%\n"
        "========================================\n\n",
        host, port, conns, total_reqs, pipeline, data_size, set_ratio * 100);

    /* warmup: send a few PING/SET to prime connections */
    fprintf(stderr, "Running benchmark...\n");

    bench_ctx_t *ctxs = calloc(conns, sizeof(bench_ctx_t));
    pthread_t   *tids = calloc(conns, sizeof(pthread_t));

    double wall_start = now_us();

    for (int i = 0; i < conns; i++) {
        ctxs[i].thread_id    = i;
        ctxs[i].host         = host;
        ctxs[i].port         = port;
        ctxs[i].num_requests = per_conn;
        ctxs[i].pipeline     = pipeline;
        ctxs[i].data_size    = data_size;
        ctxs[i].set_ratio    = set_ratio;
        pthread_create(&tids[i], NULL, bench_worker, &ctxs[i]);
    }

    /* merge results */
    histogram_t merged;
    hist_init(&merged);
    long total_errors = 0;

    for (int i = 0; i < conns; i++) {
        pthread_join(tids[i], NULL);
        hist_merge(&merged, &ctxs[i].hist);
        total_errors += ctxs[i].errors;
    }

    double wall_sec = (now_us() - wall_start) / 1e6;
    long successful = merged.count;
    double throughput = successful / wall_sec;

    fprintf(stderr,
        "\n========== Results ==========\n"
        "  Throughput:    %.0f ops/sec\n"
        "  \n"
        "  Latency (microseconds):\n"
        "    avg:  %8.1f\n"
        "    p50:  %8.0f\n"
        "    p95:  %8.0f\n"
        "    p99:  %8.0f\n"
        "    max:  %8.0f\n"
        "  \n"
        "  Total requests: %ld\n"
        "  Total time:     %.3f sec\n"
        "  Errors:         %ld\n"
        "=============================\n\n",
        throughput,
        merged.count > 0 ? merged.sum_us / merged.count : 0,
        hist_percentile(&merged, 50),
        hist_percentile(&merged, 95),
        hist_percentile(&merged, 99),
        merged.max_us,
        successful,
        wall_sec,
        total_errors);

    /* also print machine-readable line for scripting */
    printf("%.0f,%.1f,%.0f,%.0f,%.0f,%ld,%ld,%.3f\n",
        throughput,
        merged.count > 0 ? merged.sum_us / merged.count : 0,
        hist_percentile(&merged, 50),
        hist_percentile(&merged, 95),
        hist_percentile(&merged, 99),
        successful, total_errors, wall_sec);

    free(ctxs);
    free(tids);
    return total_errors > 0 ? 1 : 0;
}
