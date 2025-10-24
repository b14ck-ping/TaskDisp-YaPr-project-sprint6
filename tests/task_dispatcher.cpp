#include "task_dispatcher.hpp"
#include <gtest/gtest.h>

#include <atomic>
#include <chrono>
#include <thread>
#include <vector>

using namespace dispatcher;

TEST(TaskDispatcherTests, BasicTaskExecution) {
    TaskDispatcher dispatcher(2);
    std::atomic<int> counter{0};

    dispatcher.schedule(TaskPriority::Normal, [&counter]() { counter.fetch_add(1, std::memory_order_relaxed); });

    std::this_thread::sleep_for(std::chrono::milliseconds(50));
    EXPECT_EQ(counter.load(), 1);
}

TEST(TaskDispatcherTests, MultipleTasksMultipleThreads) {
    const size_t thread_count = 4;
    const size_t tasks_per_priority = 100;
    TaskDispatcher dispatcher(thread_count);

    std::atomic<int> normal_counter{0};
    std::atomic<int> high_counter{0};

    for (size_t i = 0; i < tasks_per_priority; ++i) {
        dispatcher.schedule(TaskPriority::Normal, [&normal_counter]() {
            normal_counter.fetch_add(1, std::memory_order_relaxed);
            std::this_thread::sleep_for(std::chrono::microseconds(100));
        });

        dispatcher.schedule(TaskPriority::High, [&high_counter]() {
            high_counter.fetch_add(1, std::memory_order_relaxed);
            std::this_thread::sleep_for(std::chrono::microseconds(100));
        });
    }

    auto wait_for = [](std::atomic<int> &counter, int expected, auto timeout) {
        auto start = std::chrono::steady_clock::now();
        while (counter.load() < expected) {
            if (std::chrono::steady_clock::now() - start > timeout) {
                return false;
            }
            std::this_thread::sleep_for(std::chrono::milliseconds(10));
        }
        return true;
    };

    EXPECT_TRUE(wait_for(normal_counter, tasks_per_priority, std::chrono::seconds(2)));
    EXPECT_TRUE(wait_for(high_counter, tasks_per_priority, std::chrono::seconds(2)));
}

TEST(TaskDispatcherTests, BoundedQueueBlocking) {
    const size_t queue_size = 2;
    TaskDispatcher dispatcher(1, queue_size);

    std::atomic<bool> first_task_running{false};
    std::atomic<bool> first_task_continue{false};
    std::atomic<bool> second_task_queued{false};
    std::atomic<bool> producer_blocked{false};
    std::atomic<bool> producer_done{false};

    dispatcher.schedule(TaskPriority::Normal, [&]() {
        first_task_running.store(true, std::memory_order_release);

        while (!first_task_continue.load(std::memory_order_acquire)) {
            std::this_thread::yield();
        }
    });

    std::thread producer([&]() {
        while (!first_task_running.load(std::memory_order_acquire)) {
            std::this_thread::yield();
        }

        dispatcher.schedule(TaskPriority::Normal, []() {});
        second_task_queued.store(true, std::memory_order_release);

        producer_blocked.store(true, std::memory_order_release);

        dispatcher.schedule(TaskPriority::Normal, []() {});

        producer_done.store(true, std::memory_order_release);
    });

    while (!second_task_queued.load(std::memory_order_acquire)) {
        std::this_thread::yield();
    }

    while (!producer_blocked.load(std::memory_order_acquire)) {
        std::this_thread::yield();
    }

    EXPECT_FALSE(producer_done.load(std::memory_order_acquire));

    first_task_continue.store(true, std::memory_order_release);

    producer.join();

    EXPECT_TRUE(producer_done.load(std::memory_order_acquire));
}

TEST(TaskDispatcherTests, PriorityRespected) {
    TaskDispatcher dispatcher(1);
    std::vector<int> execution_order;
    std::mutex order_mutex;

    for (int i = 0; i < 3; ++i) {
        dispatcher.schedule(TaskPriority::Normal, [&, i]() {
            std::lock_guard<std::mutex> lock(order_mutex);
            execution_order.push_back(i);
        });
    }

    dispatcher.schedule(TaskPriority::High, [&]() {
        std::lock_guard<std::mutex> lock(order_mutex);
        execution_order.push_back(100);
    });

    std::this_thread::sleep_for(std::chrono::milliseconds(100));

    std::lock_guard<std::mutex> lock(order_mutex);
    bool high_priority_first = false;
    for (size_t i = 0; i < execution_order.size(); ++i) {
        if (execution_order[i] == 100) {
            high_priority_first = true;
            break;
        }
    }
    EXPECT_TRUE(high_priority_first);
}

TEST(TaskDispatcherTests, ExceptionHandling) {
    TaskDispatcher dispatcher(2);
    std::atomic<int> task_completed{0};

    dispatcher.schedule(TaskPriority::Normal, [&]() { throw std::runtime_error("Test exception"); });

    dispatcher.schedule(TaskPriority::Normal, [&]() { task_completed.store(1); });

    std::this_thread::sleep_for(std::chrono::milliseconds(50));

    EXPECT_EQ(task_completed.load(), 1);
}