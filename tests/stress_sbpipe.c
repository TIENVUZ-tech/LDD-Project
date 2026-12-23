/**
 * @file    stress_sbpipe.c
 * @brief   Multi-threaded self-verifying stress test (TC-16, default 6W+6R, 300s).
 * @author  Vu Van Tien (23020873)
 * @version 1.0
 * @date    2026-12-17
 */

#include "sbpipe_test_common.h"

#include <errno.h>
#include <fcntl.h>
#include <inttypes.h>
#include <pthread.h>
#include <stdatomic.h>
#include <stdbool.h>
#include <stdint.h>
#include <stdio.h>
#include <stdlib.h>
#include <string.h>
#include <unistd.h>

#define STRESS_DEFAULT_WRITERS     (6U)
#define STRESS_DEFAULT_READERS     (6U)
#define STRESS_DEFAULT_DURATION_S  (300U)
#define STRESS_MAX_WORKERS         (32U)
#define STRESS_PROGRESS_STEP_S     (10U)
#define STRESS_ABORT_ERR_LIMIT     (50U)

/* Constant-RAM sliding window per writer: 2^20 packets = 128 KiB */
#define STRESS_WIN_BITS            (UINT64_C(1048576))
#define STRESS_WIN_MASK            (STRESS_WIN_BITS - UINT64_C(1))
#define STRESS_WIN_WORDS           (STRESS_WIN_BITS / UINT64_C(64))

typedef struct writer_tracker
{
    pthread_mutex_t lock;
    uint64_t next_seq;
    uint64_t seen;
    uint64_t dup;
    uint64_t overflow;
    uint64_t *p_bits;
} writer_tracker_t;

typedef struct stress_ctx
{
    const char *p_dev;
    uint32_t n_writers;
    uint32_t n_readers;
    uint32_t duration_s;
    atomic_bool stop_writers;
    atomic_bool abort_flag;
    atomic_uint active_writers;

    atomic_uint_fast64_t written_pkts;
    atomic_uint_fast64_t read_pkts;
    atomic_uint_fast64_t written_bytes;
    atomic_uint_fast64_t read_bytes;
    atomic_uint_fast64_t err_magic;
    atomic_uint_fast64_t err_crc;
    atomic_uint_fast64_t err_partial;
    atomic_uint_fast64_t err_syscall;
    atomic_uint_fast64_t err_total;

    writer_tracker_t trackers[STRESS_MAX_WORKERS];
} stress_ctx_t;

typedef struct worker_arg
{
    stress_ctx_t *p_ctx;
    uint32_t id;
    int fd;
    uint64_t pkts;
    uint64_t bytes;
} worker_arg_t;

static stress_ctx_t s_ctx;

/** @brief Increment total error counter and trigger early abort if limit reached. */
static void stress_count_err(stress_ctx_t *p_ctx)
{
    if ((atomic_fetch_add(&p_ctx->err_total, 1U) + 1U) >= STRESS_ABORT_ERR_LIMIT)
    {
        atomic_store(&p_ctx->abort_flag, true);
        atomic_store(&p_ctx->stop_writers, true);
    }
}

/** @brief Mark (writer_id, seq) as received in constant-RAM sliding-window bitset. */
static void stress_mark_seq(stress_ctx_t *p_ctx, uint32_t writer_id, uint64_t seq)
{
    writer_tracker_t *p_trk = &p_ctx->trackers[writer_id];
    uint64_t slot, word, mask;

    (void)pthread_mutex_lock(&p_trk->lock);

    if (seq < p_trk->next_seq)
    {
        p_trk->dup += 1U;
        (void)pthread_mutex_unlock(&p_trk->lock);
        stress_count_err(p_ctx);
        return;
    }
    if ((seq - p_trk->next_seq) >= STRESS_WIN_BITS)
    {
        p_trk->overflow += 1U;
        (void)pthread_mutex_unlock(&p_trk->lock);
        stress_count_err(p_ctx);
        return;
    }

    slot = seq & STRESS_WIN_MASK;
    word = slot >> 6U;
    mask = UINT64_C(1) << (slot & UINT64_C(63));

    if ((p_trk->p_bits[word] & mask) != 0U)
    {
        p_trk->dup += 1U;
        (void)pthread_mutex_unlock(&p_trk->lock);
        stress_count_err(p_ctx);
        return;
    }

    p_trk->p_bits[word] |= mask;
    p_trk->seen += 1U;

    while (1)
    {
        uint64_t b_slot = p_trk->next_seq & STRESS_WIN_MASK;
        uint64_t b_word = b_slot >> 6U;
        uint64_t b_mask = UINT64_C(1) << (b_slot & UINT64_C(63));

        if ((p_trk->p_bits[b_word] & b_mask) == 0U)
        {
            break;
        }
        p_trk->p_bits[b_word] &= ~b_mask;
        p_trk->next_seq += 1U;
    }

    (void)pthread_mutex_unlock(&p_trk->lock);
}

/** @brief Writer thread: emit 64-byte atomic self-verifying packets until stopped. */
static void *stress_writer_entry(void *p_arg)
{
    worker_arg_t *p_w = (worker_arg_t *)p_arg;
    stress_ctx_t *p_ctx = p_w->p_ctx;
    sbpipe_packet_t pkt;
    uint64_t seq = 0U;

    while (!atomic_load(&p_ctx->stop_writers))
    {
        ssize_t n;
        sbpipe_packet_build(&pkt, p_w->id, seq);

        do
        {
            n = write(p_w->fd, &pkt, sizeof(pkt));
        } while ((n < 0) && (errno == EINTR));

        if (n != (ssize_t)sizeof(pkt))
        {
            atomic_fetch_add((n < 0) ? &p_ctx->err_syscall : &p_ctx->err_partial, 1U);
            stress_count_err(p_ctx);
            break;
        }

        seq += 1U;
        p_w->pkts += 1U;
        p_w->bytes += (uint64_t)n;
        atomic_fetch_add(&p_ctx->written_pkts, 1U);
        atomic_fetch_add(&p_ctx->written_bytes, (uint64_t)n);
    }

    (void)close(p_w->fd);
    p_w->fd = -1;
    atomic_fetch_sub(&p_ctx->active_writers, 1U);
    return NULL;
}

/** @brief Reader thread: verify CRC32/magic/payload and track every seq until EOF. */
static void *stress_reader_entry(void *p_arg)
{
    worker_arg_t *p_r = (worker_arg_t *)p_arg;
    stress_ctx_t *p_ctx = p_r->p_ctx;
    sbpipe_packet_t pkt;

    while (!atomic_load(&p_ctx->abort_flag))
    {
        ssize_t n;
        bool bad_magic = false;
        bool bad_crc = false;

        do
        {
            n = read(p_r->fd, &pkt, sizeof(pkt));
        } while ((n < 0) && (errno == EINTR));

        if (n == 0)
        {
            break;
        }
        if (n < 0)
        {
            atomic_fetch_add(&p_ctx->err_syscall, 1U);
            stress_count_err(p_ctx);
            break;
        }

        p_r->bytes += (uint64_t)n;
        atomic_fetch_add(&p_ctx->read_bytes, (uint64_t)n);

        if ((size_t)n != sizeof(pkt))
        {
            atomic_fetch_add(&p_ctx->err_partial, 1U);
            stress_count_err(p_ctx);
            continue;
        }
        if (!sbpipe_packet_verify(&pkt, p_ctx->n_writers, &bad_magic, &bad_crc))
        {
            if (bad_magic)
            {
                atomic_fetch_add(&p_ctx->err_magic, 1U);
            }
            if (bad_crc)
            {
                atomic_fetch_add(&p_ctx->err_crc, 1U);
            }
            stress_count_err(p_ctx);
            continue;
        }

        p_r->pkts += 1U;
        atomic_fetch_add(&p_ctx->read_pkts, 1U);
        stress_mark_seq(p_ctx, pkt.writer_id, pkt.seq);
    }

    (void)close(p_r->fd);
    p_r->fd = -1;
    return NULL;
}

/** @brief Drain leftover bytes from device before/after stress run. */
static bool stress_drain(const char *p_dev)
{
    uint8_t sink[512];
    int fd = open(p_dev, O_RDONLY | O_NONBLOCK);

    if (fd < 0)
    {
        return false;
    }
    while (read(fd, sink, sizeof(sink)) > 0)
    {
    }
    (void)close(fd);
    return true;
}

/** @brief Parse bounded unsigned integer CLI option. */
static bool stress_parse_u32(const char *p_str, uint32_t min_v, uint32_t max_v, uint32_t *p_out)
{
    char *p_end = NULL;
    unsigned long val;

    errno = 0;
    val = strtoul(p_str, &p_end, 10);
    if ((errno != 0) || (p_end == p_str) || (*p_end != '\0') ||
        (val < (unsigned long)min_v) || (val > (unsigned long)max_v))
    {
        return false;
    }
    *p_out = (uint32_t)val;
    return true;
}

int main(int argc, char *argv[])
{
    worker_arg_t writers[STRESS_MAX_WORKERS];
    worker_arg_t readers[STRESS_MAX_WORKERS];
    pthread_t w_tids[STRESS_MAX_WORKERS];
    pthread_t r_tids[STRESS_MAX_WORKERS];
    int arg_i;
    uint32_t idx, sec = 0U;
    uint64_t t0, sent_pkts = 0U, sent_bytes = 0U, recv_pkts = 0U, recv_bytes = 0U;
    uint64_t lost = 0U, dup = 0U, ovf = 0U;
    bool ok;

    memset(&s_ctx, 0, sizeof(s_ctx));
    s_ctx.p_dev = SBPIPE_DEV0_PATH;
    s_ctx.n_writers = STRESS_DEFAULT_WRITERS;
    s_ctx.n_readers = STRESS_DEFAULT_READERS;
    s_ctx.duration_s = STRESS_DEFAULT_DURATION_S;

    for (arg_i = 1; arg_i < argc; arg_i++)
    {
        if ((strcmp(argv[arg_i], "-d") == 0) && ((arg_i + 1) < argc))
        {
            s_ctx.p_dev = argv[++arg_i];
        }
        else if ((strcmp(argv[arg_i], "-w") == 0) && ((arg_i + 1) < argc) &&
                 stress_parse_u32(argv[arg_i + 1], 1U, STRESS_MAX_WORKERS, &s_ctx.n_writers))
        {
            arg_i += 1;
        }
        else if ((strcmp(argv[arg_i], "-r") == 0) && ((arg_i + 1) < argc) &&
                 stress_parse_u32(argv[arg_i + 1], 1U, STRESS_MAX_WORKERS, &s_ctx.n_readers))
        {
            arg_i += 1;
        }
        else if ((strcmp(argv[arg_i], "-t") == 0) && ((arg_i + 1) < argc) &&
                 stress_parse_u32(argv[arg_i + 1], 1U, 86400U, &s_ctx.duration_s))
        {
            arg_i += 1;
        }
        else
        {
            fprintf(stderr, "Usage: %s [-d dev] [-w writers] [-r readers] [-t secs]\n", argv[0]);
            return EXIT_FAILURE;
        }
    }

    if (!stress_drain(s_ctx.p_dev))
    {
        perror("stress_sbpipe: open");
        return EXIT_FAILURE;
    }

    /* Open all writer/reader FDs before spawning threads so writers > 0 at startup */
    for (idx = 0U; idx < s_ctx.n_writers; idx++)
    {
        (void)pthread_mutex_init(&s_ctx.trackers[idx].lock, NULL);
        s_ctx.trackers[idx].p_bits = (uint64_t *)calloc((size_t)STRESS_WIN_WORDS, sizeof(uint64_t));
        writers[idx] = (worker_arg_t){ &s_ctx, idx, open(s_ctx.p_dev, O_WRONLY), 0U, 0U };
        if ((s_ctx.trackers[idx].p_bits == NULL) || (writers[idx].fd < 0))
        {
            perror("stress_sbpipe: init writer");
            return EXIT_FAILURE;
        }
    }
    atomic_store(&s_ctx.active_writers, s_ctx.n_writers);
    for (idx = 0U; idx < s_ctx.n_readers; idx++)
    {
        readers[idx] = (worker_arg_t){ &s_ctx, idx, open(s_ctx.p_dev, O_RDONLY), 0U, 0U };
        if (readers[idx].fd < 0)
        {
            perror("stress_sbpipe: init reader");
            return EXIT_FAILURE;
        }
    }

    printf("TC-16 Stress: %s | %uW + %uR | %us\n",
           s_ctx.p_dev, s_ctx.n_writers, s_ctx.n_readers, s_ctx.duration_s);
    fflush(stdout);
    t0 = sbpipe_now_ms();

    atomic_store(&s_ctx.active_writers, s_ctx.n_writers);
    for (idx = 0U; idx < s_ctx.n_readers; idx++)
    {
        (void)pthread_create(&r_tids[idx], NULL, stress_reader_entry, &readers[idx]);
    }
    for (idx = 0U; idx < s_ctx.n_writers; idx++)
    {
        (void)pthread_create(&w_tids[idx], NULL, stress_writer_entry, &writers[idx]);
    }

    while (sec < s_ctx.duration_s)
    {
        sbpipe_sleep_ms(1000U);
        sec += 1U;
        if (atomic_load(&s_ctx.abort_flag))
        {
            printf("  [ABORT] error limit reached at %us\n", sec);
            break;
        }
        if (((sec % STRESS_PROGRESS_STEP_S) == 0U) || (sec == s_ctx.duration_s))
        {
            printf("  [%3us/%3us] written=%" PRIu64 " read=%" PRIu64 " err=%" PRIu64 "\n",
                   sec, s_ctx.duration_s,
                   (uint64_t)atomic_load(&s_ctx.written_pkts),
                   (uint64_t)atomic_load(&s_ctx.read_pkts),
                   (uint64_t)atomic_load(&s_ctx.err_total));
            fflush(stdout);
        }
    }

    atomic_store(&s_ctx.stop_writers, true);
    if (atomic_load(&s_ctx.abort_flag))
    {
        while (atomic_load(&s_ctx.active_writers) > 0U)
        {
            (void)stress_drain(s_ctx.p_dev);
            sbpipe_sleep_ms(10U);
        }
    }

    for (idx = 0U; idx < s_ctx.n_writers; idx++)
    {
        (void)pthread_join(w_tids[idx], NULL);
        sent_pkts += writers[idx].pkts;
        sent_bytes += writers[idx].bytes;
    }
    atomic_store(&s_ctx.active_writers, s_ctx.n_writers);
    for (idx = 0U; idx < s_ctx.n_readers; idx++)
    {
        (void)pthread_join(r_tids[idx], NULL);
        recv_pkts += readers[idx].pkts;
        recv_bytes += readers[idx].bytes;
    }

    for (idx = 0U; idx < s_ctx.n_writers; idx++)
    {
        writer_tracker_t *p_trk = &s_ctx.trackers[idx];
        uint64_t w_sent = writers[idx].pkts;

        if (p_trk->seen < w_sent)
        {
            lost += (w_sent - p_trk->seen);
        }
        else if (p_trk->next_seq != w_sent)
        {
            lost += (w_sent > p_trk->next_seq) ? (w_sent - p_trk->next_seq) : 1U;
        }
        dup += p_trk->dup;
        ovf += p_trk->overflow;
        free(p_trk->p_bits);
        (void)pthread_mutex_destroy(&p_trk->lock);
    }

    {
        double dt_s = (double)(sbpipe_now_ms() - t0) / 1000.0;
        double mib = (double)recv_bytes / (1024.0 * 1024.0);
        uint64_t e_magic = (uint64_t)atomic_load(&s_ctx.err_magic);
        uint64_t e_crc = (uint64_t)atomic_load(&s_ctx.err_crc);
        uint64_t e_part = (uint64_t)atomic_load(&s_ctx.err_partial);
        uint64_t e_sys = (uint64_t)atomic_load(&s_ctx.err_syscall);

        printf("Elapsed: %.2fs | Written: %" PRIu64 " pkts | Read: %" PRIu64 " pkts | %.2f MiB/s\n",
               dt_s, sent_pkts, recv_pkts, (dt_s > 0.0) ? (mib / dt_s) : 0.0);
        printf("Errors -> magic:%" PRIu64 " crc:%" PRIu64 " partial:%" PRIu64 " sys:%" PRIu64
               " dup:%" PRIu64 " lost:%" PRIu64 " ovf:%" PRIu64 "\n",
               e_magic, e_crc, e_part, e_sys, dup, lost, ovf);

        ok = (sent_pkts > 0U) && (sent_pkts == recv_pkts) && (sent_bytes == recv_bytes) &&
             (e_magic == 0U) && (e_crc == 0U) && (e_part == 0U) && (e_sys == 0U) &&
             (dup == 0U) && (lost == 0U) && (ovf == 0U);
        printf("[%s] TC-16 - Stress test\n", ok ? "PASS" : "FAIL");
    }

    return ok ? EXIT_SUCCESS : EXIT_FAILURE;
}
