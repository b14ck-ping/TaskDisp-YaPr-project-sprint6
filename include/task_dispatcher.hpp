#pragma once

#include <memory>

#include "queue/priority_queue.hpp"
#include "thread_pool/thread_pool.hpp"
#include "types.hpp"

namespace dispatcher {

class TaskDispatcher {
    std::shared_ptr<queue::PriorityQueue> tasksQueue;
    std::unique_ptr<thread_pool::ThreadPool> pool_;

public:
    TaskDispatcher(size_t thread_count, size_t normalCnt = 0, size_t highCnt = 1000);

    void schedule(TaskPriority priority, std::function<void()> task);
};

}  // namespace dispatcher