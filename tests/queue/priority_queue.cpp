#include <gtest/gtest.h>

#include "queue/priority_queue.hpp"
#include "types.hpp"

#include <atomic>
#include <chrono>
#include <future>
#include <optional>
#include <thread>
#include <unordered_map>
#include <vector>

using namespace dispatcher::queue;
using namespace dispatcher;

static QueueOptions make_unbounded() {
    QueueOptions o;
    o.bounded = false;
    o.capacity = std::nullopt;
    return o;
}

static QueueOptions make_bounded(size_t cap) {
    QueueOptions o;
    o.bounded = true;
    o.capacity = std::optional<size_t>(cap);
    return o;
}

TEST(PriorityQueueTests, PriorityOrdering) {
    std::unordered_map<TaskPriority, QueueOptions> cfg;
    cfg.emplace(TaskPriority::High, make_unbounded());
    cfg.emplace(TaskPriority::Normal, make_unbounded());

    PriorityQueue pq(cfg);

    std::vector<int> out;
    out.reserve(2);

    pq.push(TaskPriority::High, [&out]() { out.push_back(2); });
    pq.push(TaskPriority::Normal, [&out]() { out.push_back(1); });

    auto t1 = pq.pop();
    ASSERT_TRUE(t1.has_value());
    std::move(t1.value())();

    auto t2 = pq.pop();
    ASSERT_TRUE(t2.has_value());
    std::move(t2.value())();

    EXPECT_EQ(out.size(), 2u);
    EXPECT_EQ(out[0], 2);
    EXPECT_EQ(out[1], 1);
    pq.shutdown();
}

TEST(PriorityQueueTests, ShutdownWakesEmptyPop) {
    std::unordered_map<TaskPriority, QueueOptions> cfg;
    cfg.emplace(TaskPriority::High, make_unbounded());

    PriorityQueue pq(cfg);

    std::optional<std::optional<std::function<void()>>> result;
    std::promise<void> started;
    auto started_fut = started.get_future();

    std::thread consumer([&]() {
        started.set_value();
        auto r = pq.pop();
        result = r;
    });

    started_fut.wait();
    std::this_thread::sleep_for(std::chrono::milliseconds(20));

    pq.shutdown();
    consumer.join();

    ASSERT_TRUE(result.has_value());
    EXPECT_FALSE(result->has_value());
}

TEST(PriorityQueueTests, PushUnknownPriorityThrows) {
    std::unordered_map<TaskPriority, QueueOptions> cfg;
    cfg.emplace(TaskPriority::High, make_unbounded());

    PriorityQueue pq(cfg);

    EXPECT_THROW(pq.push(TaskPriority::Normal, []() {}), std::out_of_range);

    pq.shutdown();
}

TEST(PriorityQueueTests, BoundedQueueBlocksUntilPop) {
    std::unordered_map<TaskPriority, QueueOptions> cfg;
    cfg.emplace(TaskPriority::High, make_bounded(1));

    PriorityQueue pq(cfg);

    std::atomic<bool> producer_done{false};
    std::atomic<bool> reached_second{false};

    std::thread producer([&]() {
        pq.push(static_cast<TaskPriority>(0), []() {});
        reached_second.store(true, std::memory_order_release);
        pq.push(static_cast<TaskPriority>(0), []() {});
        producer_done.store(true, std::memory_order_relaxed);
    });

    while (!reached_second.load(std::memory_order_acquire)) {
        std::this_thread::sleep_for(std::chrono::milliseconds(1));
    }

    std::this_thread::sleep_for(std::chrono::milliseconds(50));
    EXPECT_FALSE(producer_done.load());

    auto opt = pq.pop();
    ASSERT_TRUE(opt.has_value());
    std::move(opt.value())();

    using namespace std::chrono_literals;
    auto start = std::chrono::steady_clock::now();
    while (!producer_done.load() && std::chrono::steady_clock::now() - start < 1s) {
        std::this_thread::sleep_for(5ms);
    }

    EXPECT_TRUE(producer_done.load());
    producer.join();

    auto opt2 = pq.pop();
    ASSERT_TRUE(opt2.has_value());
    std::move(opt2.value())();

    pq.shutdown();
}

TEST(PriorityQueueTests, ConcurrentProducersConsumers) {
    std::unordered_map<TaskPriority, QueueOptions> cfg;
    cfg.emplace(static_cast<TaskPriority>(0), make_unbounded());
    cfg.emplace(static_cast<TaskPriority>(1), make_unbounded());

    PriorityQueue pq(cfg);

    const int producers = 4;
    const int per_producer = 250;
    const int total = producers * per_producer;

    std::atomic<int> executed{0};

    std::vector<std::thread> prod_threads;
    for (int p = 0; p < producers; ++p) {
        prod_threads.emplace_back([&pq, per_producer, p]() {
            for (int i = 0; i < per_producer; ++i) {
                TaskPriority pr = static_cast<TaskPriority>(i % 2);
                pq.push(pr, []() {});
            }
        });
    }

    const int consumers = 3;
    std::vector<std::thread> cons_threads;
    for (int c = 0; c < consumers; ++c) {
        cons_threads.emplace_back([&pq, &executed, total]() {
            while (true) {
                auto opt = pq.pop();
                if (!opt)
                    break;
                std::move(opt.value())();
                executed.fetch_add(1, std::memory_order_relaxed);
            }
        });
    }

    for (auto &t : prod_threads)
        t.join();

    while (executed.load(std::memory_order_relaxed) < total) {
        std::this_thread::sleep_for(std::chrono::milliseconds(10));
    }

    pq.shutdown();

    for (auto &t : cons_threads)
        t.join();

    EXPECT_EQ(executed.load(), total);
}