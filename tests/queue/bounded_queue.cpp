#include <gtest/gtest.h>

#include "queue/bounded_queue.hpp"

#include <atomic>
#include <chrono>
#include <future>
#include <thread>
#include <vector>

using namespace dispatcher::queue;

TEST(BoundedQueueTests, SimplePushPop) {
    BoundedQueue q(4);
    std::atomic<int> flag{0};

    q.push([&flag]() { flag.store(42, std::memory_order_relaxed); });

    auto opt = q.try_pop();
    ASSERT_TRUE(opt.has_value());
    std::move(opt.value())();
    EXPECT_EQ(flag.load(), 42);
}

TEST(BoundedQueueTests, CapacityBlockingBehavior) {
    BoundedQueue q(1);

    std::atomic<bool> producer_done{false};
    std::atomic<bool> reached_second{false};

    std::thread producer([&]() {
        q.push([]() {});
        reached_second.store(true, std::memory_order_release);
        q.push([]() {});
        producer_done.store(true, std::memory_order_relaxed);
    });

    while (!reached_second.load(std::memory_order_acquire)) {
        std::this_thread::sleep_for(std::chrono::milliseconds(1));
    }

    std::this_thread::sleep_for(std::chrono::milliseconds(50));
    EXPECT_FALSE(producer_done.load());

    auto opt = q.try_pop();
    ASSERT_TRUE(opt.has_value());
    std::move(opt.value())();

    using namespace std::chrono_literals;
    auto start = std::chrono::steady_clock::now();
    while (!producer_done.load() && std::chrono::steady_clock::now() - start < 1s) {
        std::this_thread::sleep_for(std::chrono::milliseconds(1));
    }

    EXPECT_TRUE(producer_done.load());
    producer.join();
}

TEST(BoundedQueueTests, FIFOOrder) {
    BoundedQueue q(10);
    std::vector<int> results;
    results.reserve(3);

    q.push([&results]() { results.push_back(1); });
    q.push([&results]() { results.push_back(2); });
    q.push([&results]() { results.push_back(3); });

    for (int i = 0; i < 3; ++i) {
        auto opt = q.try_pop();
        ASSERT_TRUE(opt.has_value());
        std::move(opt.value())();
    }

    ASSERT_EQ(results.size(), 3u);
    EXPECT_EQ(results[0], 1);
    EXPECT_EQ(results[1], 2);
    EXPECT_EQ(results[2], 3);
}

TEST(BoundedQueueTests, EmptyTryPopReturnsNullopt) {
    BoundedQueue q(2);
    auto opt = q.try_pop();
    EXPECT_FALSE(opt.has_value());
}

TEST(BoundedQueueTests, ConcurrentProducersConsumers) {
    const int producers = 3;
    const int consumers = 3;
    const int per_producer = 200;
    const int capacity = 10;
    const int total = producers * per_producer;

    BoundedQueue q(capacity);
    std::atomic<int> executed{0};

    std::vector<std::thread> prod_threads;
    for (int p = 0; p < producers; ++p) {
        prod_threads.emplace_back([&q, per_producer]() {
            for (int i = 0; i < per_producer; ++i)
                q.push([]() {});
        });
    }

    std::vector<std::thread> cons_threads;
    for (int c = 0; c < consumers; ++c) {
        cons_threads.emplace_back([&q, &executed, total]() {
            while (executed.load(std::memory_order_relaxed) < total) {
                auto opt = q.try_pop();
                if (opt.has_value()) {
                    std::move(opt.value())();
                    executed.fetch_add(1, std::memory_order_relaxed);
                } else {
                    std::this_thread::sleep_for(std::chrono::microseconds(500));
                }
            }
        });
    }

    for (auto &t : prod_threads)
        t.join();
    for (auto &t : cons_threads)
        t.join();

    EXPECT_EQ(executed.load(), total);
}