#pragma once
#include "queue/bounded_queue.hpp"
#include "queue/queue.hpp"
#include "queue/unbounded_queue.hpp"
#include "types.hpp"

#include <atomic>
#include <condition_variable>
#include <limits>
#include <map>
#include <memory>
#include <mutex>
#include <optional>
#include <stdexcept>
#include <unordered_map>

namespace dispatcher::queue {

class PriorityQueue {
    std::map<TaskPriority, std::unique_ptr<IQueue>> queues_;
    std::atomic<bool> shutdown_ = false;

    std::atomic<size_t> total_items_{0};
    std::condition_variable cv_;
    std::mutex cv_mutex_;

public:
    explicit PriorityQueue(const std::unordered_map<TaskPriority, QueueOptions> &qp);

    void push(TaskPriority priority, std::function<void()> task);
    // block on pop until shutdown is called
    // after that return std::nullopt on empty queue
    std::optional<std::function<void()>> pop();

    void shutdown();

    ~PriorityQueue() {}
};

}  // namespace dispatcher::queue