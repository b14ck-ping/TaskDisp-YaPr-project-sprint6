#include "thread_pool/thread_pool.hpp"

#include <iostream>

namespace dispatcher::thread_pool {

ThreadPool::ThreadPool(std::shared_ptr<dispatcher::queue::PriorityQueue> tasksQueue, size_t threadNum)
    : tasksQueue_(tasksQueue) {
    pool_.reserve(threadNum);
    for (size_t i = 0; i < threadNum; ++i) {
        pool_.emplace_back(&ThreadPool::poolWorker, this);
    }
}

ThreadPool::~ThreadPool() {
    stop.store(true, std::memory_order_relaxed);
    tasksQueue_->shutdown();
}

void ThreadPool::poolWorker() {
    while (true) {
        auto task = std::move(tasksQueue_->pop());
        if (!task.has_value() && stop)
            return;

        try {
            (task.value())();
        } catch (const std::exception &e) {
            std::println(std::cerr, "Error: {}\n", e.what());
        }
    }
}

}  // namespace dispatcher::thread_pool