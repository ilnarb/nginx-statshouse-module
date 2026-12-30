/* Copyright 2022 V Kontakte LLC
 *
 * This Source Code Form is subject to the terms of the Mozilla Public
 * License, v. 2.0. If a copy of the MPL was not distributed with this
 * file, You can obtain one at https://mozilla.org/MPL/2.0/.
 */

#include <ngx_core.h>
#include <ngx_statshouse_stat.h>

#include "ngx_statshouse_aggregate.h"


typedef struct {
    ngx_rbtree_node_t                    node;
    size_t                               size;

    ngx_msec_t                           time;
    ngx_queue_t                          queue;

    ngx_statshouse_stat_t                stat;
} ngx_statshouse_aggregate_stat_t;


static void  ngx_statshouse_aggregate_timer_handler(ngx_event_t *ev);
static void  ngx_statshouse_aggregate_timer(ngx_statshouse_aggregate_t *aggregate, ngx_msec_t now);

static void  ngx_statshouse_aggregate_insert_value(ngx_rbtree_node_t *temp, ngx_rbtree_node_t *node, ngx_rbtree_node_t *sentinel);
static ngx_statshouse_aggregate_stat_t  *ngx_statshouse_aggregate_lookup(ngx_statshouse_aggregate_t *server,
    uint32_t hash, size_t size, ngx_int_t type);
static void  *ngx_statshouse_aggregate_alloc(ngx_statshouse_aggregate_t *aggregate, size_t size);
static void  ngx_statshouse_aggregate_free(ngx_statshouse_aggregate_t *aggregate, void *ptr, size_t size);
static ngx_int_t  ngx_statshouse_aggregate_fits(ngx_statshouse_aggregate_t *aggregate, size_t size);



ngx_int_t
ngx_statshouse_aggregate_init(ngx_statshouse_aggregate_t *aggregate, ngx_pool_t *pool)
{
    aggregate->alloc.start = ngx_palloc(pool, aggregate->size);
    if (aggregate->alloc.start == NULL) {
        return NGX_ERROR;
    }

    aggregate->alloc.end = aggregate->alloc.start + aggregate->size;
    aggregate->alloc.pos = aggregate->alloc.start;
    aggregate->alloc.last = aggregate->alloc.start;

    ngx_rbtree_init(&aggregate->rbtree, &aggregate->sentinel, ngx_statshouse_aggregate_insert_value);
    ngx_queue_init(&aggregate->queue);

    aggregate->timer_event.handler = ngx_statshouse_aggregate_timer_handler;
    aggregate->timer_event.log = aggregate->log;
    aggregate->timer_event.data = &aggregate->timer_connection;
    /* keep the timer alive on graceful shutdown, so accumulated
     * values are flushed instead of waiting for the exit handler,
     * assumed that interval << worker_shutdown_timeout */
    aggregate->timer_event.cancelable = 0;

    aggregate->timer_connection.fd = -1;
    aggregate->timer_connection.data = aggregate;

    return NGX_OK;
}


ngx_int_t
ngx_statshouse_aggregate(ngx_statshouse_aggregate_t *aggregate, ngx_statshouse_stat_t *stat, ngx_msec_t now)
{
    ngx_statshouse_aggregate_stat_t  *astat;
    ngx_int_t                         i;
    uint32_t                          hash;
    size_t                            size;
    u_char                           *p;

    if (stat->type != ngx_statshouse_mt_counter && aggregate->values == 0) {
        return NGX_DECLINED;
    }

    if (ngx_terminate || ngx_exiting) {
        ngx_log_debug0(NGX_LOG_DEBUG_CORE, aggregate->log, 0,
            "statshouse decline aggregate, worker exiting");

        /* worker is going down, flush accumulated values right now
         * instead of waiting for the exit handler */
        ngx_statshouse_aggregate_process(aggregate, now, NGX_STATSHOUSE_AGGREGATE_PROCESS_FLUSH_ALL, 0);

        return NGX_DECLINED;
    }

    ngx_crc32_init(hash);
    size = sizeof(ngx_statshouse_aggregate_stat_t);

    ngx_crc32_update(&hash, stat->name.data, stat->name.len);

    for (i = 0; i < stat->keys_count; i++) {
        ngx_crc32_update(&hash, stat->keys[i].name.data, stat->keys[i].name.len);
        ngx_crc32_update(&hash, stat->keys[i].value.data, stat->keys[i].value.len);

        size += stat->keys[i].value.len;
    }

    ngx_crc32_final(hash);

    // 0 is used as mark of deleted entry, 
    //  avoid using it, coz it could lead to sigfault
    if (hash == 0) {
        hash = 1;
    }

    if (stat->type != ngx_statshouse_mt_counter) {
        size += sizeof(ngx_statshouse_stat_value_t) * (aggregate->values - 1);
    }

    astat = ngx_statshouse_aggregate_lookup(aggregate, hash, size, stat->type);
    if (astat != NULL) {
        if (stat->type == ngx_statshouse_mt_counter) {
            astat->stat.values[0].counter += stat->values[0].counter;

            ngx_log_debug1(NGX_LOG_DEBUG_CORE, aggregate->log, 0,
                "statshouse success aggregate counter, found exists node (%v)", &stat->name);

            return NGX_OK;
        }

        if (astat->stat.values_count < aggregate->values) {
            astat->stat.values[astat->stat.values_count] = stat->values[0];
            astat->stat.values_count++;

            ngx_log_debug1(NGX_LOG_DEBUG_CORE, aggregate->log, 0,
                "statshouse success aggregate value, found exists node (%v)", &stat->name);

            return NGX_OK;
        }

        ngx_rbtree_delete(&aggregate->rbtree, &astat->node);

        // marks as deleted from rbtree, 
        //  but keep the memory for dumping during process
        astat->node.key = 0;
        astat = NULL;
    }

    astat = ngx_statshouse_aggregate_alloc(aggregate, size);
    if (astat == NULL) {
        ngx_log_debug1(NGX_LOG_DEBUG_CORE, aggregate->log, 0,
            "statshouse aggregate, error allocate %uz size", size);
        
        /* may return an error while freeing up space */
        ngx_statshouse_aggregate_process(aggregate, now,
            NGX_STATSHOUSE_AGGREGATE_PROCESS_EVICT_ON_ERROR, size);

        astat = ngx_statshouse_aggregate_alloc(aggregate, size);
        if (astat == NULL) {
            ngx_log_debug1(NGX_LOG_DEBUG_CORE, aggregate->log, 0,
                "statshouse error aggregate, double error allocate %uz size", size);

            return NGX_DECLINED;
        }
    }

    ngx_log_debug1(NGX_LOG_DEBUG_CORE, aggregate->log, 0,
        "statshouse aggregate, success allocate %uz size", size);

    astat->node.key = hash;
    astat->size = size;
    astat->time = now;

    astat->stat.name = stat->name;
    astat->stat.values_count = 1;
    astat->stat.values[0] = stat->values[0];
    astat->stat.type = stat->type;
    astat->stat.keys_count = stat->keys_count;

    p = (u_char *) astat + sizeof(ngx_statshouse_aggregate_stat_t);
    if (stat->type != ngx_statshouse_mt_counter) {
        p += sizeof(ngx_statshouse_stat_value_t) * (aggregate->values - 1);
    }

    for (i = 0; i < stat->keys_count; i++) {
        astat->stat.keys[i].name = stat->keys[i].name;

        astat->stat.keys[i].value.data = p;
        astat->stat.keys[i].value.len = stat->keys[i].value.len;

        ngx_memcpy(p, stat->keys[i].value.data, stat->keys[i].value.len);
        p += stat->keys[i].value.len;
    }

    ngx_rbtree_insert(&aggregate->rbtree, &astat->node);
    ngx_queue_insert_tail(&aggregate->queue, &astat->queue);

    ngx_statshouse_aggregate_timer(aggregate, now);

    return NGX_OK;
}


ngx_int_t
ngx_statshouse_aggregate_process(ngx_statshouse_aggregate_t *aggregate, ngx_msec_t now, ngx_int_t policy, size_t need)
{
    ngx_statshouse_aggregate_stat_t  *astat;
    ngx_queue_t                      *queue;
    ngx_msec_t                        diff;
    ngx_int_t                         rc = NGX_OK;
    ngx_int_t                         count = 0, flush = 0, removed = 0;

    if (ngx_queue_empty(&aggregate->queue)) {
        ngx_log_debug0(NGX_LOG_DEBUG_CORE, aggregate->log, 0,
            "statshouse aggregate, empty queue");

        return NGX_DECLINED;
    }

    if (policy == NGX_STATSHOUSE_AGGREGATE_PROCESS_FLUSH_ALL) {
        ngx_log_debug0(NGX_LOG_DEBUG_CORE, aggregate->log, 0,
            "statshouse aggregate, flush all queue");

        flush = 1;
    }

    do {
        queue = ngx_queue_head(&aggregate->queue);
        astat = ngx_queue_data(queue, ngx_statshouse_aggregate_stat_t, queue);

        diff = now - astat->time;
        if (!flush && diff < aggregate->interval) {
            break;
        }

        rc = aggregate->handler(&astat->stat, aggregate->ctx);
        if (rc == NGX_OK) {
            ++count;

        } else if (rc == NGX_ERROR) {
            if (policy == NGX_STATSHOUSE_AGGREGATE_PROCESS_RETRY_ON_ERROR) {
                /* send failed, keep the value in queue
                 * for retry by timer or exit handler */
                ngx_log_error(NGX_LOG_WARN, aggregate->log, 0,
                    "statshouse aggregate, error flush stat, keep in queue");

                break;
            }
            if (policy == NGX_STATSHOUSE_AGGREGATE_PROCESS_EVICT_ON_ERROR
                && ngx_statshouse_aggregate_fits(aggregate, need))
            {
                /* enough space for the pending allocation,
                * stop evicting to minimize data loss */
                break;
            }
            /* EVICT_ON_ERROR/FLUSH_ALL: evict to free arena space / no retry possible */
        }

        /* NGX_DECLINED: undeliverable stat (too big or no buf), drop it */

        ++removed;

        ngx_queue_remove(queue);

        if (astat->node.key) {
            ngx_rbtree_delete(&aggregate->rbtree, &astat->node);
        }

        ngx_statshouse_aggregate_free(aggregate, astat, astat->size);

        if (rc == NGX_ERROR && policy == NGX_STATSHOUSE_AGGREGATE_PROCESS_EVICT_ON_ERROR
            && ngx_statshouse_aggregate_fits(aggregate, need))
        {
            /* enough space for the pending allocation,
             * stop evicting to minimize data loss */
            break;
        }

    } while (!ngx_queue_empty(&aggregate->queue));

    ngx_log_debug1(NGX_LOG_DEBUG_CORE, aggregate->log, 0,
        "statshouse aggregate, flush %d stats", count);
    
    if (removed > count) {
        ngx_log_error(NGX_LOG_WARN, aggregate->log, 0,
            "statshouse aggregate, drop %d stats", removed - count);
    }

    if (count == 0) {
        return rc == NGX_ERROR ? NGX_ERROR : NGX_DECLINED;
    }

    rc = aggregate->handler(NULL, aggregate->ctx);
    if (rc != NGX_OK) {
        /* values are already in the send buffer,
         * they will be sent by timer or exit handler */
        ngx_log_error(NGX_LOG_WARN, aggregate->log, 0,
            "statshouse aggregate, error flush buffer");
    }

    return rc;
}


static void
ngx_statshouse_aggregate_timer_handler(ngx_event_t *ev)
{
    ngx_statshouse_aggregate_t  *aggregate;
    ngx_connection_t            *connection = ev->data;
    ngx_msec_t                   now = ngx_current_msec, interval;
    ngx_int_t                    rc, policy;

    aggregate = connection->data;

    /* the timer is non-cancelable and keeps firing during graceful
     * shutdown, flush the whole queue instead of waiting for expiry */
    policy = (ngx_terminate || ngx_exiting)
        ? NGX_STATSHOUSE_AGGREGATE_PROCESS_FLUSH_ALL
        : NGX_STATSHOUSE_AGGREGATE_PROCESS_RETRY_ON_ERROR;

    rc = ngx_statshouse_aggregate_process(aggregate, now, policy, 0);
    if (rc == NGX_ERROR) {
        /* retry after a pause: an expired head would be posted
         * again immediately and block the event loop */
        if (!ngx_terminate && !ngx_exiting) {
            interval = aggregate->interval > 0 ? aggregate->interval : 1000;
            ngx_add_timer(&aggregate->timer_event, interval);
        }
        return;
    }

    ngx_statshouse_aggregate_timer(aggregate, now);
}


static void
ngx_statshouse_aggregate_timer(ngx_statshouse_aggregate_t *aggregate, ngx_msec_t now)
{
    ngx_statshouse_aggregate_stat_t  *astat;
    ngx_queue_t                      *queue;
    ngx_msec_t                        diff;

    if (aggregate->timer_event.timer_set || aggregate->timer_event.posted) {
        return;
    }

    if (ngx_queue_empty(&aggregate->queue)) {
        return;
    }

    queue = ngx_queue_head(&aggregate->queue);
    astat = ngx_queue_data(queue, ngx_statshouse_aggregate_stat_t, queue);

    diff = now - astat->time;
    if (diff >= aggregate->interval) {
        ngx_log_debug0(NGX_LOG_DEBUG_CORE, aggregate->log, 0,
            "statshouse aggregate, set posted");

        ngx_post_event(&aggregate->timer_event, &ngx_posted_events);
        return;
    }

    ngx_log_debug1(NGX_LOG_DEBUG_CORE, aggregate->log, 0,
        "statshouse aggregate, flush timer %M", aggregate->interval - diff);

    ngx_add_timer(&aggregate->timer_event, aggregate->interval - diff);
}


static void
ngx_statshouse_aggregate_insert_value(ngx_rbtree_node_t *temp,
    ngx_rbtree_node_t *node, ngx_rbtree_node_t *sentinel)
{
    ngx_rbtree_node_t                **p;
    ngx_statshouse_aggregate_stat_t   *sn, *sn_temp;

    for ( ;; ) {

        if (node->key < temp->key) {
            p = &temp->left;
        } else if (node->key > temp->key) {
            p = &temp->right;
        } else { /* node->key == temp->key */

            sn = ngx_rbtree_data(node, ngx_statshouse_aggregate_stat_t, node);
            sn_temp = ngx_rbtree_data(temp, ngx_statshouse_aggregate_stat_t, node);

            if (sn->size < sn_temp->size) {
                p = &temp->left;
            } else if (sn->size > sn_temp->size) {
                p = &temp->right;
            } else { // size == sn_temp->size

                p = (sn->stat.type < sn_temp->stat.type) ? &temp->left : &temp->right;

            }
        }

        if (*p == sentinel) {
            break;
        }

        temp = *p;
    }

    *p = node;
    node->parent = temp;
    node->left = sentinel;
    node->right = sentinel;
    ngx_rbt_red(node);
}


static ngx_statshouse_aggregate_stat_t *
ngx_statshouse_aggregate_lookup(ngx_statshouse_aggregate_t *aggregate, uint32_t hash, size_t size, ngx_int_t type)
{
    ngx_rbtree_node_t                *node, *sentinel;
    ngx_statshouse_aggregate_stat_t  *astat;

    node = aggregate->rbtree.root;
    sentinel = aggregate->rbtree.sentinel;

    while (node != sentinel) {

        if (hash < node->key) {
            node = node->left;
            continue;
        }
        if (hash > node->key) {
            node = node->right;
            continue;
        }

        /* hash == node->key */

        astat = ngx_rbtree_data(node, ngx_statshouse_aggregate_stat_t, node);

        if (size < astat->size) {
            node = node->left;
            continue;
        }
        if (size > astat->size) {
            node = node->right;
            continue;
        }

        /* size == astat->size */

        if (astat->stat.type == type) {
            return astat;
        }

        node = (astat->stat.type < type) ? node->left : node->right;
    }

    /* not found */

    return NULL;
}

// Allocator's invariant:
// * memory must be freed strictly in the order of allocation (FIFO).
// * a queue is used for this.
// Mirrors ngx_statshouse_aggregate_alloc: an allocation fits into a single
// contiguous region only, either the tail or the freed head after wrapping.
static ngx_int_t
ngx_statshouse_aggregate_fits(ngx_statshouse_aggregate_t *aggregate, size_t size)
{
    if (aggregate->alloc.pos >= aggregate->alloc.last) {
        if ((size_t) (aggregate->alloc.end - aggregate->alloc.pos) > size) {
            return 1;
        }

        if ((size_t) (aggregate->alloc.last - aggregate->alloc.start) > size) {
            return 1;
        }
    } else {
        if ((size_t) (aggregate->alloc.last - aggregate->alloc.pos) > size) {
            return 1;
        }
    }

    return 0;
}

static void *
ngx_statshouse_aggregate_alloc(ngx_statshouse_aggregate_t *aggregate, size_t size)
{
    u_char  *ptr = NULL;

    if (aggregate->alloc.pos >= aggregate->alloc.last)  {
        if ((aggregate->alloc.end - aggregate->alloc.pos) > (ptrdiff_t) size)  {
            ptr = aggregate->alloc.pos;
            aggregate->alloc.pos += size;
        } else if ((aggregate->alloc.last - aggregate->alloc.start) > (ptrdiff_t) size) {
            ptr = aggregate->alloc.start;
            aggregate->alloc.pos = (aggregate->alloc.start + size);
        }
    } else {
        if ((aggregate->alloc.last - aggregate->alloc.pos) > (ptrdiff_t) size)  {
            ptr = aggregate->alloc.pos;
            aggregate->alloc.pos += size;
        }
    }

    if (ptr == NULL) {
        ngx_log_debug1(NGX_LOG_DEBUG_CORE, aggregate->log, 0,
            "statshouse aggregate, error allocate %uz bytes", size);

        return NULL;
    }

    ngx_log_debug1(NGX_LOG_DEBUG_CORE, aggregate->log, 0,
        "statshouse aggregate, success allocate %uz bytes", size);

    return ptr;
}

static void
ngx_statshouse_aggregate_free(ngx_statshouse_aggregate_t *aggregate, void *ptr, size_t size)
{
    ngx_log_debug1(NGX_LOG_DEBUG_CORE, aggregate->log, 0,
        "statshouse aggregate, free %uz bytes", size);

    if (ptr == aggregate->alloc.start) {
        aggregate->alloc.last = aggregate->alloc.start;
    }

    aggregate->alloc.last += size;
}
