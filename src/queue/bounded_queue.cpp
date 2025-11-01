#include "queue/bounded_queue.hpp"
#include <mutex>

namespace dispatcher::queue {

void BoundedQueue::push(std::function<void()> task) {
    free_slots_cnt.acquire();
    {
        std::unique_lock lk(qm_);
        q_.push(std::move(task));
    }
    items_cnt.release();
}

std::optional<std::function<void()>> BoundedQueue::try_pop() {
    if (items_cnt.try_acquire()) {
        std::unique_lock lk(qm_);

        auto result = std::move(q_.front());
        q_.pop();
        free_slots_cnt.release();
        return std::move(result);
    }
    return std::nullopt;
}

}  // namespace dispatcher::queue