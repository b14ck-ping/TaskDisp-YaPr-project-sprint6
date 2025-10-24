#include "queue/priority_queue.hpp"
#include "queue/bounded_queue.hpp"
#include "queue/queue.hpp"
#include <atomic>
#include <memory>
#include <optional>
#include <stdexcept>

namespace dispatcher::queue {

PriorityQueue::PriorityQueue(const std::unordered_map<TaskPriority, QueueOptions> &qp) {
    if (qp.empty()) {
        throw std::invalid_argument("Queue configuration cannot be empty");
    }

    for (const auto &[prior, opt] : qp) {
        if (opt.bounded && (!opt.capacity.has_value() || opt.capacity.value() == 0))
            throw std::invalid_argument("Bounded queue requires non-zero capacity");

        if (opt.bounded) {
            std::shared_ptr<IQueue> qptr = std::make_shared<BoundedQueue>(opt.capacity.value());
            queues_.emplace(prior, std::move(qptr));
        } else {
            std::shared_ptr<IQueue> qptr = std::make_shared<UnboundedQueue>();
            queues_.emplace(prior, std::move(qptr));
        }
    }
}

void PriorityQueue::push(TaskPriority priority, std::function<void()> task) {
    auto it = queues_.find(priority);
    if (it == queues_.end())
        throw std::out_of_range("priority not configured in Priority queue");

    auto &queue = it->second;
    queue->push(std::move(task));

    total_items_.fetch_add(1, std::memory_order_relaxed);
    cv_.notify_one();
}

std::optional<std::function<void()>> PriorityQueue::pop() {
    std::unique_lock lk(cv_mutex_);

    cv_.wait(lk, [this] {
        return shutdown_.load(std::memory_order_acquire) || total_items_.load(std::memory_order_acquire) > 0;
    });

    if (shutdown_.load(std::memory_order_acquire) && total_items_.load(std::memory_order_acquire) == 0)
        return std::nullopt;

    while (true) {
        for (const auto &q : queues_) {
            auto &queue = q.second;
            if (!queue)
                continue;
            auto task = queue->try_pop();
            if (task.has_value()) {
                total_items_.fetch_sub(1, std::memory_order_relaxed);
                return std::move(task.value());
            }
        }

        if (shutdown_.load(std::memory_order_acquire) && total_items_.load(std::memory_order_acquire) == 0)
            return std::nullopt;

        cv_.wait(lk);
    }
}

void PriorityQueue::shutdown() {
    shutdown_.store(true, std::memory_order_release);
    cv_.notify_all();
}

}  // namespace dispatcher::queue