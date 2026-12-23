// SPDX-License-Identifier: GPL-2.0
/**
 * @file    sbpipe.c
 * @brief   Concurrent FIFO pipe character driver (/dev/sbpipe0, /dev/sbpipe1).
 * @author  Vu Van Tien (23020873)
 * @version 1.0
 * @date    2026-12-17
 */

#include <linux/cdev.h>
#include <linux/compiler.h>
#include <linux/device.h>
#include <linux/err.h>
#include <linux/errno.h>
#include <linux/fs.h>
#include <linux/init.h>
#include <linux/kernel.h>
#include <linux/minmax.h>
#include <linux/mm.h>
#include <linux/module.h>
#include <linux/mutex.h>
#include <linux/poll.h>
#include <linux/slab.h>
#include <linux/types.h>
#include <linux/uaccess.h>
#include <linux/version.h>
#include <linux/wait.h>
#include <asm/barrier.h>

#define SBPIPE_NAME             "sbpipe"
#define SBPIPE_DEVICE_COUNT     (2U)
#define SBPIPE_DEFAULT_CAPACITY (4096U)
#define SBPIPE_ATOMIC_WRITE_MAX (64U)
#define SBPIPE_MAX_CAPACITY     (16U * 1024U * 1024U)

/* Fault-injection toggle for TC-18 (disabled in normal builds) */
#ifdef SBPIPE_BUG_NOLOCK
#define SBPIPE_LOCK_INT(p_mtx) (0)
#define SBPIPE_UNLOCK(p_mtx)   do { (void)(p_mtx); } while (0)
#else
#define SBPIPE_LOCK_INT(p_mtx) mutex_lock_interruptible(p_mtx)
#define SBPIPE_UNLOCK(p_mtx)   mutex_unlock(p_mtx)
#endif

/**
 * @brief Independent state of one sbpipe character device.
 *
 * Ring invariants (when @c lock is not held):
 *   0 <= count <= capacity; 0 <= head, tail < capacity;
 *   (head + count) % capacity == tail.
 */
typedef struct sbpipe_device
{
    struct cdev cdev;
    dev_t devt;
    u8 *p_buf;
    size_t capacity;
    size_t head;
    size_t tail;
    size_t count;
    unsigned int writers;
    struct mutex lock;
    wait_queue_head_t read_q;
    wait_queue_head_t write_q;
} sbpipe_device_t;

static unsigned int s_capacity = SBPIPE_DEFAULT_CAPACITY;
module_param_named(capacity, s_capacity, uint, 0444);
MODULE_PARM_DESC(capacity, "Ring buffer capacity per device in bytes (default: 4096, min: 64)");

static dev_t s_base_dev;
static struct class *s_p_class = NULL;
static sbpipe_device_t s_devices[SBPIPE_DEVICE_COUNT];

/** @brief Copy @p len bytes out of ring buffer to user without mutating head/count. */
static int sbpipe_copy_to_user(const sbpipe_device_t *p_dev, char __user *p_dst, size_t len)
{
    size_t first = min_t(size_t, len, p_dev->capacity - p_dev->head);
    size_t second = len - first;

    if (copy_to_user(p_dst, p_dev->p_buf + p_dev->head, first) != 0UL)
    {
        return -EFAULT;
    }
    if ((second > 0U) && (copy_to_user(p_dst + first, p_dev->p_buf, second) != 0UL))
    {
        return -EFAULT;
    }
    return 0;
}

/** @brief Copy @p len bytes from user into ring buffer free region without mutating tail/count. */
static int sbpipe_copy_from_user(sbpipe_device_t *p_dev, const char __user *p_src, size_t len)
{
    size_t first = min_t(size_t, len, p_dev->capacity - p_dev->tail);
    size_t second = len - first;

    if (copy_from_user(p_dev->p_buf + p_dev->tail, p_src, first) != 0UL)
    {
        return -EFAULT;
    }
    if ((second > 0U) && (copy_from_user(p_dev->p_buf, p_src + first, second) != 0UL))
    {
        return -EFAULT;
    }
    return 0;
}

/** @brief Open stream device, bind per-device state, and track active writers. */
static int sbpipe_open(struct inode *p_inode, struct file *p_filp)
{
    sbpipe_device_t *p_dev = container_of(p_inode->i_cdev, sbpipe_device_t, cdev);
    int ret;

    ret = stream_open(p_inode, p_filp);
    if (ret != 0)
    {
        return ret;
    }

    p_filp->private_data = p_dev;

    if ((p_filp->f_mode & FMODE_WRITE) != 0U)
    {
        if (mutex_lock_interruptible(&p_dev->lock) != 0)
        {
            return -ERESTARTSYS;
        }
        WRITE_ONCE(p_dev->writers, p_dev->writers + 1U);
        mutex_unlock(&p_dev->lock);
    }

    return 0;
}

/** @brief Release open file; wake sleeping readers on EOF when last writer closes. */
static int sbpipe_release(struct inode *p_inode, struct file *p_filp)
{
    sbpipe_device_t *p_dev = (sbpipe_device_t *)p_filp->private_data;
    bool wake_eof = false;

    (void)p_inode;

    if ((p_dev == NULL) || ((p_filp->f_mode & FMODE_WRITE) == 0U))
    {
        return 0;
    }

    /* Uninterruptible lock so pending signals (e.g. SIGKILL) cannot leak writers count */
    mutex_lock(&p_dev->lock);
    if (p_dev->writers > 0U)
    {
        WRITE_ONCE(p_dev->writers, p_dev->writers - 1U);
    }
    if (p_dev->writers == 0U)
    {
        wake_eof = true;
    }
    mutex_unlock(&p_dev->lock);

    if (wake_eof)
    {
        smp_mb();
        wake_up_interruptible(&p_dev->read_q);
    }

    return 0;
}

/** @brief Read FIFO bytes from ring buffer (blocking/O_NONBLOCK/EOF/signal/-EFAULT). */
static ssize_t sbpipe_read(
    struct file *p_filp,
    char __user *p_user_buf,
    size_t req_count,
    loff_t *p_pos)
{
    sbpipe_device_t *p_dev = (sbpipe_device_t *)p_filp->private_data;
    size_t avail;
    size_t to_read;

    (void)p_pos;

    if (p_dev == NULL)
    {
        return -EINVAL;
    }
    if (req_count == 0U)
    {
        return 0;
    }
    if (SBPIPE_LOCK_INT(&p_dev->lock) != 0)
    {
        return -ERESTARTSYS;
    }

    while (READ_ONCE(p_dev->count) == 0U)
    {
        if (READ_ONCE(p_dev->writers) == 0U)
        {
            SBPIPE_UNLOCK(&p_dev->lock);
            return 0;
        }
        if ((p_filp->f_flags & O_NONBLOCK) != 0)
        {
            SBPIPE_UNLOCK(&p_dev->lock);
            return -EAGAIN;
        }

        /* Release lock before sleeping so writers can enter and wake us */
        SBPIPE_UNLOCK(&p_dev->lock);
        if (wait_event_interruptible(
                p_dev->read_q,
                (READ_ONCE(p_dev->count) > 0U) || (READ_ONCE(p_dev->writers) == 0U)) != 0)
        {
            return -ERESTARTSYS;
        }
        if (SBPIPE_LOCK_INT(&p_dev->lock) != 0)
        {
            return -ERESTARTSYS;
        }
    }

    avail = min_t(size_t, READ_ONCE(p_dev->count), p_dev->capacity);
    to_read = min_t(size_t, req_count, avail);

    if (sbpipe_copy_to_user(p_dev, p_user_buf, to_read) != 0)
    {
        SBPIPE_UNLOCK(&p_dev->lock);
        return -EFAULT;
    }

    p_dev->head = (p_dev->head + to_read) % p_dev->capacity;
    WRITE_ONCE(p_dev->count, (p_dev->count >= to_read) ? (p_dev->count - to_read) : 0U);
    SBPIPE_UNLOCK(&p_dev->lock);

    smp_mb();
    wake_up_interruptible(&p_dev->write_q);

    return (ssize_t)to_read;
}

/** @brief Write FIFO bytes into ring buffer (atomic for <= 64B, partial for > 64B). */
static ssize_t sbpipe_write(
    struct file *p_filp,
    const char __user *p_user_buf,
    size_t req_count,
    loff_t *p_pos)
{
    sbpipe_device_t *p_dev = (sbpipe_device_t *)p_filp->private_data;
    size_t need;
    size_t cur_count;
    size_t free_space;
    size_t to_write;

    (void)p_pos;

    if (p_dev == NULL)
    {
        return -EINVAL;
    }
    if (req_count == 0U)
    {
        return 0;
    }

    need = (req_count <= SBPIPE_ATOMIC_WRITE_MAX) ? req_count : 1U;

    if (SBPIPE_LOCK_INT(&p_dev->lock) != 0)
    {
        return -ERESTARTSYS;
    }

    while (1)
    {
        cur_count = min_t(size_t, READ_ONCE(p_dev->count), p_dev->capacity);
        free_space = p_dev->capacity - cur_count;
        if (free_space >= need)
        {
            break;
        }
        if ((p_filp->f_flags & O_NONBLOCK) != 0)
        {
            SBPIPE_UNLOCK(&p_dev->lock);
            return -EAGAIN;
        }

        /* Release lock before sleeping so readers can drain space and wake us */
        SBPIPE_UNLOCK(&p_dev->lock);
        if (wait_event_interruptible(
                p_dev->write_q,
                (p_dev->capacity - min_t(size_t, READ_ONCE(p_dev->count), p_dev->capacity)) >=
                    need) != 0)
        {
            return -ERESTARTSYS;
        }
        if (SBPIPE_LOCK_INT(&p_dev->lock) != 0)
        {
            return -ERESTARTSYS;
        }
    }

    to_write = min_t(size_t, req_count, free_space);

    if (sbpipe_copy_from_user(p_dev, p_user_buf, to_write) != 0)
    {
        SBPIPE_UNLOCK(&p_dev->lock);
        return -EFAULT;
    }

    p_dev->tail = (p_dev->tail + to_write) % p_dev->capacity;
    WRITE_ONCE(p_dev->count, min_t(size_t, p_dev->count + to_write, p_dev->capacity));
    SBPIPE_UNLOCK(&p_dev->lock);

    smp_mb();
    wake_up_interruptible(&p_dev->read_q);

    return (ssize_t)to_write;
}

/** @brief Report readability (EPOLLIN), writability (EPOLLOUT), and EOF hangup (EPOLLHUP). */
static __poll_t sbpipe_poll(struct file *p_filp, poll_table *p_wait)
{
    sbpipe_device_t *p_dev = (sbpipe_device_t *)p_filp->private_data;
    __poll_t mask = 0U;

    if (p_dev == NULL)
    {
        return EPOLLERR;
    }

    poll_wait(p_filp, &p_dev->read_q, p_wait);
    poll_wait(p_filp, &p_dev->write_q, p_wait);

    mutex_lock(&p_dev->lock);
    if (p_dev->count > 0U)
    {
        mask |= (EPOLLIN | EPOLLRDNORM);
    }
    if (p_dev->count < p_dev->capacity)
    {
        mask |= (EPOLLOUT | EPOLLWRNORM);
    }
    if ((p_dev->writers == 0U) && ((p_filp->f_mode & FMODE_READ) != 0U))
    {
        mask |= EPOLLHUP;
    }
    mutex_unlock(&p_dev->lock);

    return mask;
}

static const struct file_operations s_sbpipe_fops =
{
    .owner   = THIS_MODULE,
    .open    = sbpipe_open,
    .release = sbpipe_release,
    .read    = sbpipe_read,
    .write   = sbpipe_write,
    .poll    = sbpipe_poll,
};

/** @brief Tear down one fully registered sbpipe device. */
static void sbpipe_destroy_device(int idx)
{
    device_destroy(s_p_class, s_devices[idx].devt);
    cdev_del(&s_devices[idx].cdev);
    mutex_destroy(&s_devices[idx].lock);
    kvfree(s_devices[idx].p_buf);
    s_devices[idx].p_buf = NULL;
}

/** @brief Module init: allocate region, class, ring buffers, cdevs, and /dev nodes. */
static int __init sbpipe_init(void)
{
    struct device *p_node;
    int idx;
    int ret;

    if ((s_capacity < SBPIPE_ATOMIC_WRITE_MAX) || (s_capacity > SBPIPE_MAX_CAPACITY))
    {
        pr_err("sbpipe: invalid capacity=%u (valid: %u..%u)\n",
               s_capacity, SBPIPE_ATOMIC_WRITE_MAX, SBPIPE_MAX_CAPACITY);
        return -EINVAL;
    }

    ret = alloc_chrdev_region(&s_base_dev, 0U, SBPIPE_DEVICE_COUNT, SBPIPE_NAME);
    if (ret < 0)
    {
        return ret;
    }

#if LINUX_VERSION_CODE >= KERNEL_VERSION(6, 4, 0)
    s_p_class = class_create(SBPIPE_NAME);
#else
    s_p_class = class_create(THIS_MODULE, SBPIPE_NAME);
#endif
    if (IS_ERR(s_p_class))
    {
        ret = (int)PTR_ERR(s_p_class);
        s_p_class = NULL;
        goto err_unregister;
    }

    for (idx = 0; idx < (int)SBPIPE_DEVICE_COUNT; idx++)
    {
        s_devices[idx].p_buf = kvmalloc((size_t)s_capacity, GFP_KERNEL);
        if (s_devices[idx].p_buf == NULL)
        {
            ret = -ENOMEM;
            goto err_devices;
        }

        s_devices[idx].devt = MKDEV(MAJOR(s_base_dev), MINOR(s_base_dev) + (unsigned int)idx);
        s_devices[idx].capacity = (size_t)s_capacity;
        s_devices[idx].head = 0U;
        s_devices[idx].tail = 0U;
        s_devices[idx].count = 0U;
        s_devices[idx].writers = 0U;
        mutex_init(&s_devices[idx].lock);
        init_waitqueue_head(&s_devices[idx].read_q);
        init_waitqueue_head(&s_devices[idx].write_q);

        cdev_init(&s_devices[idx].cdev, &s_sbpipe_fops);
        s_devices[idx].cdev.owner = THIS_MODULE;
        ret = cdev_add(&s_devices[idx].cdev, s_devices[idx].devt, 1U);
        if (ret < 0)
        {
            goto err_buf;
        }

        p_node = device_create(s_p_class, NULL, s_devices[idx].devt, NULL, "sbpipe%d", idx);
        if (IS_ERR(p_node))
        {
            ret = (int)PTR_ERR(p_node);
            goto err_cdev;
        }
    }

    pr_info("sbpipe: loaded %u devices (major=%u, capacity=%u)\n",
            SBPIPE_DEVICE_COUNT, MAJOR(s_base_dev), s_capacity);
#ifdef SBPIPE_BUG_NOLOCK
    pr_info("sbpipe: FAULT INJECTION ENABLED (SBPIPE_BUG_NOLOCK)\n");
#endif
    return 0;

err_cdev:
    cdev_del(&s_devices[idx].cdev);
err_buf:
    mutex_destroy(&s_devices[idx].lock);
    kvfree(s_devices[idx].p_buf);
    s_devices[idx].p_buf = NULL;
err_devices:
    while (--idx >= 0)
    {
        sbpipe_destroy_device(idx);
    }
    class_destroy(s_p_class);
    s_p_class = NULL;
err_unregister:
    unregister_chrdev_region(s_base_dev, SBPIPE_DEVICE_COUNT);
    return ret;
}

/** @brief Module exit: release devices, class, and device numbers in reverse order. */
static void __exit sbpipe_exit(void)
{
    int idx;

    for (idx = (int)SBPIPE_DEVICE_COUNT - 1; idx >= 0; idx--)
    {
        sbpipe_destroy_device(idx);
    }
    class_destroy(s_p_class);
    s_p_class = NULL;
    unregister_chrdev_region(s_base_dev, SBPIPE_DEVICE_COUNT);
    pr_info("sbpipe: unloaded\n");
}

module_init(sbpipe_init);
module_exit(sbpipe_exit);

MODULE_LICENSE("GPL");
MODULE_AUTHOR("Vu Van Tien (23020873)");
MODULE_DESCRIPTION("Concurrent FIFO pipe character driver (sbpipe)");
MODULE_VERSION("1.0");
