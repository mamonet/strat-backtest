// consumer/src/worker_pool.cpp
//
// Thread pool with partition ownership: one worker thread per owned partition.
//
// Fix: the first cut was logically correct (no shared application state) but the
// mechanics contended anyway. Profiling a 16-partition pod showed most of the cost
// in cache-line traffic, not in processing.
//
// Three separate problems, all on the busy path:
//
// 1. False sharing between workers. Worker objects were heap-allocated back to
//    back, so partition 3's `inflight` counter and partition 4's queue head could
//    land on the same 64-byte line. Every atomic increment on one invalidated the
//    line for the other core. The threads shared nothing logically and fought over
//    memory constantly. Fixed by aligning Worker to a cache line and padding it, so
//    no two workers ever touch the same line.
//
// 2. False sharing inside a Worker. `inflight` was next to the mutex and the queue.
//    The dispatcher (poll thread) writes inflight and the queue tail; the worker
//    reads inflight and the queue head. Same line, so producer and consumer
//    invalidated each other on every record. Fixed by putting the dispatcher-written
//    and worker-written fields on separate lines.
//
// 3. notify_all + notify under the lock. The worker signalled the CV after every
//    record to wake a dispatcher that was almost never waiting, and dispatch woke
//    the worker while still holding the mutex, so the worker woke straight into a
//    blocked lock acquire. Fixed: notify only on the transition that matters, and
//    always after unlocking.
//
// Also swapped the deque for a fixed ring buffer. deque allocates a block per
// growth spurt, and those allocations are the one place workers still met, in the
// allocator. The ring is sized once at startup.

#include <algorithm>
#include <atomic>
#include <chrono>
#include <condition_variable>
#include <cstdint>
#include <iostream>
#include <memory>
#include <mutex>
#include <new>
#include <thread>
#include <unordered_map>
#include <vector>

#include "record.h"

namespace dlp {

void process_record(const Record& rec, int32_t partition, int64_t offset);

namespace {

#ifdef __cpp_lib_hardware_interference_size
constexpr size_t kCacheLine = std::hardware_destructive_interference_size;
#else
constexpr size_t kCacheLine = 64;
#endif

struct Job {
    Record rec;
    int32_t partition = -1;
    int64_t offset = -1;
};

constexpr size_t kQueueCapacity = 4096;  // power of two, mask instead of modulo
static_assert((kQueueCapacity & (kQueueCapacity - 1)) == 0, "capacity must be a power of two");

// Field placement is deliberate. Read the group comments before moving anything:
// a field in the wrong block reintroduces the sharing this layout removes.
struct Worker;
void worker_main(Worker* w);

struct alignas(kCacheLine) Worker {
    // --- shared, written rarely (assign/revoke only) ---
    std::thread thread;
    std::mutex mu;
    std::condition_variable not_empty;   // dispatcher signals worker
    std::condition_variable not_full;    // worker signals dispatcher
    std::vector<Job> ring;
    int32_t partition = -1;

    // --- written by the dispatcher (poll thread) ---
    alignas(kCacheLine) size_t head = 0;  // next slot to fill
    std::atomic<uint64_t> enqueued{0};

    // --- written by the worker thread ---
    alignas(kCacheLine) size_t tail = 0;  // next slot to drain
    std::atomic<uint64_t> completed{0};

    // --- control flags, read constantly, written twice per assignment ---
    alignas(kCacheLine) std::atomic<bool> running{true};
    std::atomic<bool> accepting{true};

    // Padding so the next Worker in memory starts on a fresh line.
    char pad_[kCacheLine];

    Worker() { ring.resize(kQueueCapacity); }

    void start() { thread = std::thread(worker_main, this); }
    void join() {
        if (thread.joinable()) thread.join();
    }

    // Caller holds mu.
    size_t size_locked() const { return head - tail; }
    bool empty_locked() const { return head == tail; }
    bool full_locked() const { return size_locked() >= kQueueCapacity; }

    // inflight without touching the worker's line from the dispatcher: two counters
    // that each have exactly one writer, subtracted on read. Cheaper than a shared
    // read-modify-write counter both threads hammer.
    uint64_t inflight() const {
        return enqueued.load(std::memory_order_acquire) - completed.load(std::memory_order_acquire);
    }
};

std::mutex g_workers_mu;
std::unordered_map<int32_t, std::unique_ptr<Worker>> g_workers;

void worker_main(Worker* w) {
    // Drain in chunks: take a batch under one lock acquisition instead of locking
    // per record. At high rates the lock traffic dominated the actual work.
    constexpr size_t kDrainBatch = 64;
    std::vector<Job> local;
    local.reserve(kDrainBatch);

    for (;;) {
        bool was_full = false;
        {
            std::unique_lock<std::mutex> lk(w->mu);
            if (w->empty_locked()) {
                if (!w->running.load(std::memory_order_acquire)) break;
                w->not_empty.wait_for(lk, std::chrono::milliseconds(50), [w] {
                    return w->head != w->tail || !w->running.load(std::memory_order_acquire);
                });
                if (w->empty_locked()) {
                    if (!w->running.load(std::memory_order_acquire)) break;
                    continue;
                }
            }
            was_full = w->full_locked();
            size_t n = std::min(kDrainBatch, w->size_locked());
            for (size_t i = 0; i < n; ++i) {
                local.push_back(std::move(w->ring[w->tail & (kQueueCapacity - 1)]));
                ++w->tail;
            }
        }

        // Only signal if the dispatcher could actually have been blocked. The old
        // unconditional notify_all woke nobody 99% of the time and still took the
        // futex hit.
        if (was_full) w->not_full.notify_one();

        for (auto& job : local) {
            process_record(job.rec, job.partition, job.offset);
            // Release so the revoke path sees completion after the work is visible.
            w->completed.fetch_add(1, std::memory_order_release);
        }
        local.clear();
    }

    // Post-stop drain: anything queued before accepting went false still gets run,
    // so a revoke does not drop records that were already dispatched.
    for (;;) {
        Job job;
        {
            std::lock_guard<std::mutex> lk(w->mu);
            if (w->empty_locked()) break;
            job = std::move(w->ring[w->tail & (kQueueCapacity - 1)]);
            ++w->tail;
        }
        process_record(job.rec, job.partition, job.offset);
        w->completed.fetch_add(1, std::memory_order_release);
    }
}

Worker* find(int32_t partition) {
    std::lock_guard<std::mutex> lk(g_workers_mu);
    auto it = g_workers.find(partition);
    return it == g_workers.end() ? nullptr : it->second.get();
}

}  // namespace

void start_partition(int32_t partition) {
    std::lock_guard<std::mutex> lk(g_workers_mu);
    if (g_workers.count(partition)) return;

    auto w = std::make_unique<Worker>();
    w->partition = partition;
    Worker* raw = w.get();
    g_workers.emplace(partition, std::move(w));
    raw->start();
    std::cerr << "worker started for partition " << partition << "\n";
}

void stop_partition(int32_t partition) {
    std::unique_ptr<Worker> w;
    {
        std::lock_guard<std::mutex> lk(g_workers_mu);
        auto it = g_workers.find(partition);
        if (it == g_workers.end()) return;
        // Stop accepting first so the revoke drain has a fixed amount of work left.
        it->second->accepting.store(false, std::memory_order_release);
        w = std::move(it->second);
        g_workers.erase(it);
    }

    w->running.store(false, std::memory_order_release);
    w->not_empty.notify_one();
    w->join();
    std::cerr << "worker stopped for partition " << partition << " completed="
              << w->completed.load(std::memory_order_relaxed) << "\n";
}

// Dispatch from the poll thread. Blocking when full is intentional backpressure:
// it stalls the poll loop, consumer lag grows, and the log absorbs it.
bool dispatch(Record rec, int32_t partition, int64_t offset) {
    Worker* w = find(partition);
    if (!w || !w->accepting.load(std::memory_order_acquire)) return false;

    bool was_empty;
    {
        std::unique_lock<std::mutex> lk(w->mu);
        while (w->full_locked()) {
            if (!w->accepting.load(std::memory_order_acquire)) return false;
            w->not_full.wait_for(lk, std::chrono::milliseconds(10));
        }
        was_empty = w->empty_locked();
        Job& slot = w->ring[w->head & (kQueueCapacity - 1)];
        slot.rec = std::move(rec);
        slot.partition = partition;
        slot.offset = offset;
        ++w->head;
        w->enqueued.fetch_add(1, std::memory_order_release);
    }

    // Notify outside the lock, and only when the worker could be asleep. Notifying
    // while holding mu makes the woken thread block immediately on the same mutex.
    if (was_empty) w->not_empty.notify_one();
    return true;
}

bool await_partition_idle(int32_t partition, std::chrono::milliseconds timeout) {
    Worker* w = find(partition);
    if (!w) return true;  // already stopped and joined, which means already drained

    auto deadline = std::chrono::steady_clock::now() + timeout;
    while (w->inflight() > 0) {
        if (std::chrono::steady_clock::now() >= deadline) return false;
        std::this_thread::sleep_for(std::chrono::milliseconds(2));
    }
    return true;
}

}  // namespace dlp
