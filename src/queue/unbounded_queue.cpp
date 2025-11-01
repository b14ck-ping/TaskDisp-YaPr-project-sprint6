#include "queue/unbounded_queue.hpp"

#include <functional>
#include <mutex>
#include <queue>
#include <semaphore>

namespace dispatcher::queue {

void UnboundedQueue::push(std::function<void()> task) {
    std::unique_lock lk(qm_);

    q_.push(std::move(task));
}

std::optional<std::function<void()>> UnboundedQueue::try_pop() {
    std::unique_lock lk(qm_);

    if (q_.empty())
        return std::nullopt;

    auto result = std::move(q_.front());
    q_.pop();

    return result;
}

}  // namespace dispatcher::queue