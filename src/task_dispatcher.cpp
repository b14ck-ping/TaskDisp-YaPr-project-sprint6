#include "task_dispatcher.hpp"
#include <cstddef>
#include <memory>
#include <optional>

namespace dispatcher {

TaskDispatcher::TaskDispatcher(size_t thread_count, size_t normalCnt, size_t highCnt) {
    std::unordered_map<TaskPriority, dispatcher::queue::QueueOptions> qp{};

    qp[TaskPriority::High] = highCnt != 0 ? dispatcher::queue::QueueOptions{.bounded = true, .capacity = highCnt}
                                          : dispatcher::queue::QueueOptions{.bounded = false, .capacity = std::nullopt};
    qp[TaskPriority::Normal] = normalCnt != 0
                                   ? dispatcher::queue::QueueOptions{.bounded = true, .capacity = normalCnt}
                                   : dispatcher::queue::QueueOptions{.bounded = false, .capacity = std::nullopt};

    tasksQueue = std::make_shared<queue::PriorityQueue>(qp);
    pool_ = std::make_unique<thread_pool::ThreadPool>(tasksQueue, thread_count);
}

void TaskDispatcher::schedule(TaskPriority priority, std::function<void()> task) {
    tasksQueue->push(priority, std::move(task));
}

}  // namespace dispatcher