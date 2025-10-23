#include <gtest/gtest.h>

#include "queue/unbounded_queue.hpp"

#include <atomic>
#include <chrono>
#include <thread>
#include <vector>

using namespace dispatcher::queue;

TEST(UnboundedQueueTests, SimplePushPop) {
    UnboundedQueue q;
    std::atomic<int> flag{0};

    q.push([&flag]() { flag.store(1, std::memory_order_relaxed); });

    auto opt = q.try_pop();
    ASSERT_TRUE(opt.has_value());
    auto fn = std::move(opt.value());
    fn();
    EXPECT_EQ(flag.load(), 1);
}

TEST(UnboundedQueueTests, FIFOOrder) {
    UnboundedQueue q;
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

TEST(UnboundedQueueTests, EmptyTryPopReturnsNullopt) {
    UnboundedQueue q;
    auto opt = q.try_pop();
    EXPECT_FALSE(opt.has_value());
}

TEST(UnboundedQueueTests, ConcurrentProducersSingleConsumer) {
    UnboundedQueue q;
    const int producers = 4;
    const int per_producer = 250;
    const int total = producers * per_producer;
    std::atomic<int> executed{0};

    std::vector<std::thread> threads;
    for (int p = 0; p < producers; ++p) {
        threads.emplace_back([&q, per_producer]() {
            for (int i = 0; i < per_producer; ++i) {
                q.push([]() {});
            }
        });
    }

    std::thread consumer([&q, &executed, total]() {
        while (executed.load(std::memory_order_relaxed) < total) {
            auto opt = q.try_pop();
            if (opt.has_value()) {
                auto f = std::move(opt.value());
                f();
                executed.fetch_add(1, std::memory_order_relaxed);
            } else {
                std::this_thread::sleep_for(std::chrono::milliseconds(1));
            }
        }
    });

    for (auto &t : threads)
        t.join();

    consumer.join();

    EXPECT_EQ(executed.load(), total);
}

TEST(UnboundedQueueTests, MultipleConsumersProducers) {
    UnboundedQueue q;
    const int producers = 3;
    const int consumers = 3;
    const int per_producer = 200;
    const int total = producers * per_producer;
    std::atomic<int> executed{0};

    std::vector<std::thread> prod_threads;
    for (int p = 0; p < producers; ++p) {
        prod_threads.emplace_back([&q, per_producer]() {
            for (int i = 0; i < per_producer; ++i) {
                q.push([]() {});
            }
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