#pragma once
#include <queue>
#include <semaphore>

#include "queue/queue.hpp"

namespace dispatcher::queue {

class BoundedQueue : public IQueue {
    std::queue<std::function<void()>> q_;
    std::mutex qm_;

    size_t capacity_;

    std::counting_semaphore<> items_cnt;
    std::counting_semaphore<> free_slots_cnt;

public:
    explicit BoundedQueue(size_t capacity) : capacity_(capacity), items_cnt(0), free_slots_cnt(capacity) {};

    void push(std::function<void()> task) override;

    std::optional<std::function<void()>> try_pop() override;

    ~BoundedQueue() = default;
};

}  // namespace dispatcher::queue