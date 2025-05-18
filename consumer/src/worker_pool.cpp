// consumer/src/worker_pool.cpp
//
// Thread pool with partition ownership: exactly one worker thread handles a given
// partition, for the life of the assignment.
//
// This is what lets processing be lock-free at the application level. Kafka already
// guarantees a partition is owned by one consumer in the group; extending that to
// one thread inside the process means per-key state (aggregates, dedup, ordering)
// is touched by a single thread and needs no synchronization. Sharing partitions
// across threads would put per-key ordering back on the floor.

#include <atomic>
#include <chrono>
#include <condition_variable>
#include <cstdint>
#include <deque>
#include <iostream>
#include <memory>
#include <mutex>
#include <thread>
#include <unordered_map>
#include <vector>

#include "record.h"

namespace dlp {

void process_record(const Record& rec, int32_t partition, int64_t offset);

namespace {

struct Job {
    Record rec;
    int32_t partition;
    int64_t offset;
};

// One of these per owned partition. The worker thread is the only consumer.
struct Worker {
    std::thread thread;
    std::mutex mu;
    std::condition_variable cv;
    std::deque<Job> queue;
    std::atomic<bool> running{true};
    std::atomic<bool> accepting{true};
    std::atomic<uint64_t> inflight{0};
    int32_t partition = -1;

    // Bound the queue so a slow sink pushes back into the poll loop instead of
    // buffering the whole partition in memory. The log is the buffer, not the heap.
    static constexpr size_t kMaxQueue = 4096;
};

std::mutex g_workers_mu;
std::unordered_map<int32_t, std::unique_ptr<Worker>> g_workers;

void worker_main(Worker* w) {
    while (w->running.load(std::memory_order_acquire)) {
        Job job;
        {
            std::unique_lock<std::mutex> lk(w->mu);
            w->cv.wait_for(lk, std::chrono::milliseconds(100), [w] {
                return !w->queue.empty() || !w->running.load(std::memory_order_acquire);
            });
            if (w->queue.empty()) continue;
            job = std::move(w->queue.front());
            w->queue.pop_front();
        }

        process_record(job.rec, job.partition, job.offset);
        w->inflight.fetch_sub(1, std::memory_order_acq_rel);
        w->cv.notify_all();
    }

    // Finish whatever is left so a stop does not drop queued records.
    for (;;) {
        Job job;
        {
            std::lock_guard<std::mutex> lk(w->mu);
            if (w->queue.empty()) break;
            job = std::move(w->queue.front());
            w->queue.pop_front();
        }
        process_record(job.rec, job.partition, job.offset);
        w->inflight.fetch_sub(1, std::memory_order_acq_rel);
    }
}

Worker* find(int32_t partition) {
    std::lock_guard<std::mutex> lk(g_workers_mu);
    auto it = g_workers.find(partition);
    return it == g_workers.end() ? nullptr : it->second.get();
}

}  // namespace

// Called from the rebalance assign path.
void start_partition(int32_t partition) {
    std::lock_guard<std::mutex> lk(g_workers_mu);
    if (g_workers.count(partition)) return;

    auto w = std::make_unique<Worker>();
    w->partition = partition;
    Worker* raw = w.get();
    g_workers.emplace(partition, std::move(w));
    raw->thread = std::thread(worker_main, raw);
    std::cerr << "worker started for partition " << partition << "\n";
}

// Called from the rebalance revoke path. Stops accepting, then joins.
void stop_partition(int32_t partition) {
    std::unique_ptr<Worker> w;
    {
        std::lock_guard<std::mutex> lk(g_workers_mu);
        auto it = g_workers.find(partition);
        if (it == g_workers.end()) return;
        it->second->accepting.store(false, std::memory_order_release);
        w = std::move(it->second);
        g_workers.erase(it);
    }

    w->running.store(false, std::memory_order_release);
    w->cv.notify_all();
    if (w->thread.joinable()) w->thread.join();
    std::cerr << "worker stopped for partition " << partition << "\n";
}

// Dispatch from the poll thread. Blocks when the partition queue is full: that
// backpressure is what keeps memory bounded under a slow downstream.
bool dispatch(Record rec, int32_t partition, int64_t offset) {
    Worker* w = find(partition);
    if (!w || !w->accepting.load(std::memory_order_acquire)) return false;

    std::unique_lock<std::mutex> lk(w->mu);
    while (w->queue.size() >= Worker::kMaxQueue) {
        if (!w->accepting.load(std::memory_order_acquire)) return false;
        w->cv.wait_for(lk, std::chrono::milliseconds(10));
    }
    w->inflight.fetch_add(1, std::memory_order_acq_rel);
    w->queue.push_back(Job{std::move(rec), partition, offset});
    lk.unlock();
    w->cv.notify_one();
    return true;
}

bool await_partition_idle(int32_t partition, std::chrono::milliseconds timeout) {
    Worker* w = find(partition);
    if (!w) return true;

    auto deadline = std::chrono::steady_clock::now() + timeout;
    while (w->inflight.load(std::memory_order_acquire) > 0) {
        if (std::chrono::steady_clock::now() >= deadline) return false;
        std::this_thread::sleep_for(std::chrono::milliseconds(5));
    }
    return true;
}

}  // namespace dlp
