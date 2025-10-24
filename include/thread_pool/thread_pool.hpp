#pragma once

#include "queue/priority_queue.hpp"

#include <atomic>
#include <optional>
#include <print>
#include <thread>

namespace dispatcher::thread_pool {

class ThreadPool {

public:
    ThreadPool(std::shared_ptr<dispatcher::queue::PriorityQueue> tasksQueue, size_t threadNum);
    ~ThreadPool();

private:
    std::shared_ptr<dispatcher::queue::PriorityQueue> tasksQueue_;
    std::vector<std::jthread> pool_;
    std::atomic<bool> stop = false;

    void poolWorker();
};

}  // namespace dispatcher::thread_pool
