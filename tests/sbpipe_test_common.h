/**
 * @file    sbpipe_test_common.h
 * @brief   Shared constants, timing helpers, and 64-byte self-verifying packet codec.
 * @author  Vu Van Tien (23020873)
 * @version 1.0
 * @date    2026-12-17
 */

#ifndef SBPIPE_TEST_COMMON_H
#define SBPIPE_TEST_COMMON_H

#include <stdbool.h>
#include <stddef.h>
#include <stdint.h>
#include <time.h>

#define SBPIPE_DEV0_PATH            "/dev/sbpipe0"
#define SBPIPE_DEV1_PATH            "/dev/sbpipe1"
#define SBPIPE_DEFAULT_CAP_BYTES    (4096U)
#define SBPIPE_ATOMIC_MAX_BYTES     (64U)
#define SBPIPE_PKT_MAGIC            (UINT32_C(0x53425050))
#define SBPIPE_PKT_PAYLOAD_BYTES    (44U)
#define SBPIPE_PKT_CRC_INPUT_BYTES  (60U)
#define SBPIPE_PKT_TOTAL_BYTES      (64U)
#define SBPIPE_CRC32_POLY           (UINT32_C(0xEDB88320))
#define SBPIPE_CRC32_INIT           (UINT32_C(0xFFFFFFFF))

typedef struct sbpipe_packet
{
    uint32_t magic;
    uint32_t writer_id;
    uint64_t seq;
    uint8_t payload[SBPIPE_PKT_PAYLOAD_BYTES];
    uint32_t crc32;
} sbpipe_packet_t;

typedef char sbpipe_pkt_size_check_t[(sizeof(sbpipe_packet_t) == SBPIPE_PKT_TOTAL_BYTES) ? 1 : -1];

/** @brief Return CLOCK_MONOTONIC timestamp in milliseconds. */
static inline uint64_t sbpipe_now_ms(void)
{
    struct timespec ts;

    if (clock_gettime(CLOCK_MONOTONIC, &ts) != 0)
    {
        return 0U;
    }
    return ((uint64_t)ts.tv_sec * UINT64_C(1000)) + ((uint64_t)ts.tv_nsec / UINT64_C(1000000));
}

/** @brief Sleep for @p duration_ms milliseconds using nanosleep(). */
static inline void sbpipe_sleep_ms(uint32_t duration_ms)
{
    struct timespec req = { (time_t)(duration_ms / 1000U), (long)((duration_ms % 1000U) * 1000000U) };
    struct timespec rem;

    while (nanosleep(&req, &rem) != 0)
    {
        req = rem;
    }
}

/** @brief Compute IEEE 802.3 CRC32 over @p p_data[0..len-1]. */
static inline uint32_t sbpipe_crc32(const uint8_t *p_data, size_t len)
{
    uint32_t crc = SBPIPE_CRC32_INIT;
    size_t idx;
    uint32_t bit;

    for (idx = 0U; idx < len; idx++)
    {
        crc ^= (uint32_t)p_data[idx];
        for (bit = 0U; bit < 8U; bit++)
        {
            crc = ((crc & 1U) != 0U) ? ((crc >> 1U) ^ SBPIPE_CRC32_POLY) : (crc >> 1U);
        }
    }
    return ~crc;
}

/** @brief Compute deterministic payload byte for (writer_id, seq, offset). */
static inline uint8_t sbpipe_payload_byte(uint32_t writer_id, uint64_t seq, size_t offset)
{
    uint64_t val = ((uint64_t)writer_id * UINT64_C(31)) + (seq * UINT64_C(17)) +
                   ((uint64_t)offset * UINT64_C(13)) + UINT64_C(0x5A);
    return (uint8_t)(val & UINT64_C(0xFF));
}

/** @brief Build a 64-byte self-verifying stress packet. */
static inline void sbpipe_packet_build(sbpipe_packet_t *p_pkt, uint32_t writer_id, uint64_t seq)
{
    size_t idx;

    p_pkt->magic = SBPIPE_PKT_MAGIC;
    p_pkt->writer_id = writer_id;
    p_pkt->seq = seq;
    for (idx = 0U; idx < SBPIPE_PKT_PAYLOAD_BYTES; idx++)
    {
        p_pkt->payload[idx] = sbpipe_payload_byte(writer_id, seq, idx);
    }
    p_pkt->crc32 = sbpipe_crc32((const uint8_t *)p_pkt, SBPIPE_PKT_CRC_INPUT_BYTES);
}

/** @brief Verify magic, writer_id, CRC32, and deterministic payload of a 64-byte packet. */
static inline bool sbpipe_packet_verify(
    const sbpipe_packet_t *p_pkt,
    uint32_t max_writers,
    bool *p_bad_magic,
    bool *p_bad_crc)
{
    size_t idx;

    *p_bad_magic = false;
    *p_bad_crc = false;

    if ((p_pkt->magic != SBPIPE_PKT_MAGIC) || (p_pkt->writer_id >= max_writers))
    {
        *p_bad_magic = true;
        return false;
    }
    if (sbpipe_crc32((const uint8_t *)p_pkt, SBPIPE_PKT_CRC_INPUT_BYTES) != p_pkt->crc32)
    {
        *p_bad_crc = true;
        return false;
    }
    for (idx = 0U; idx < SBPIPE_PKT_PAYLOAD_BYTES; idx++)
    {
        if (p_pkt->payload[idx] != sbpipe_payload_byte(p_pkt->writer_id, p_pkt->seq, idx))
        {
            *p_bad_crc = true;
            return false;
        }
    }
    return true;
}

#endif /* SBPIPE_TEST_COMMON_H */
