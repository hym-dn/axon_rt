#include <axon/core/assert.h>
#include <axon/io/event_loop.h>
#include <axon/io/thread_pool.h>
#include <axon/osal/clock.h>
#include <axon/osal/sync.h>

#include <atomic>
#include <cstdint>
#include <iostream>
#include <vector>

namespace {

void TestEventLoopPostAndTimers() {
    using namespace axon::io;
    using namespace axon::osal;

    EventLoop loop;
    AXON_ASSERT(!loop.IsRunning());

    // 未启动时 Post 应返回 kUnavailable
    auto early = loop.Post([]() {});
    AXON_ASSERT(!early.HasValue() && early.Error().code == axon::core::StatusCode::kUnavailable);

    AXON_ASSERT(loop.Start("ut_io_loop").HasValue());
    AXON_ASSERT(loop.IsRunning());

    // 即时任务顺序执行
    Mutex mu;
    ConditionVariable cv;
    std::vector<std::int32_t> order;

    for (std::int32_t i = 1; i <= 5; ++i) {
        AXON_ASSERT(loop.Post([&, i]() {
                       {
                           LockGuard<Mutex> guard(mu);
                           order.push_back(i);
                       }
                       cv.NotifyOne();
                   })
                   .HasValue());
    }

    {
        UniqueLock lock(mu);
        AXON_ASSERT(cv.WaitFor(lock, Milliseconds(1000), [&]() { return order.size() == 5U; }));
    }
    for (std::size_t i = 0U; i < 5U; ++i) {
        AXON_ASSERT(order[i] == static_cast<std::int32_t>(i + 1U));
    }

    // 单次定时器与取消测试
    std::atomic<bool> cancelled_fired{false};
    auto cancel_h = loop.ScheduleOnce(Milliseconds(80), [&]() { cancelled_fired.store(true); });
    AXON_ASSERT(cancel_h.HasValue());
    AXON_ASSERT(loop.CancelTimer(cancel_h.Value()).HasValue());
    // 重复取消旧句柄应返回 kNotFound
    AXON_ASSERT(!loop.CancelTimer(cancel_h.Value()).HasValue());

    std::atomic<bool> once_fired{false};
    AXON_ASSERT(loop.ScheduleOnce(Milliseconds(20), [&]() {
                   once_fired.store(true);
                   cv.NotifyOne();
               })
               .HasValue());

    // 周期定时器测试
    std::atomic<std::int32_t> periodic_count{0};
    auto periodic_h = loop.SchedulePeriodic(Milliseconds(15), [&]() {
        periodic_count.fetch_add(1);
        cv.NotifyOne();
    });
    AXON_ASSERT(periodic_h.HasValue());

    {
        UniqueLock lock(mu);
        AXON_ASSERT(cv.WaitFor(lock, Milliseconds(1000), [&]() {
            return once_fired.load() && periodic_count.load() >= 3;
        }));
    }

    AXON_ASSERT(loop.CancelTimer(periodic_h.Value()).HasValue());
    SleepFor(Milliseconds(100));
    AXON_ASSERT(!cancelled_fired.load());

    loop.Stop();
    loop.Stop();  // 幂等校验
    AXON_ASSERT(!loop.IsRunning());
}

void TestThreadPoolPriorityAndBackpressure() {
    using namespace axon::io;
    using namespace axon::osal;

    ThreadPool pool;
    AXON_ASSERT(!pool.Start(ThreadPoolConfig{0U, 10U, "bad"}).HasValue());

    // 使用 1 个工作线程，通过闸门阻塞首个任务，验证后续任务按优先级顺序出队
    AXON_ASSERT(pool.Start(ThreadPoolConfig{1U, 4U, "ut_pool"}).HasValue());
    AXON_ASSERT(pool.IsRunning());

    Mutex gate_mu;
    ConditionVariable gate_cv;
    bool gate_open = false;
    bool first_started = false;

    AXON_ASSERT(pool.Submit(
                   [&]() {
                       {
                           LockGuard<Mutex> guard(gate_mu);
                           first_started = true;
                       }
                       gate_cv.NotifyAll();
                       UniqueLock lock(gate_mu);
                       gate_cv.Wait(lock, [&]() { return gate_open; });
                   },
                   TaskPriority::kNormal)
               .HasValue());

    {
        UniqueLock lock(gate_mu);
        AXON_ASSERT(gate_cv.WaitFor(lock, Milliseconds(1000), [&]() { return first_started; }));
    }

    Mutex res_mu;
    std::vector<std::int32_t> exec_order;
    auto push_val = [&](std::int32_t v) {
        return [&, v]() {
            LockGuard<Mutex> guard(res_mu);
            exec_order.push_back(v);
        };
    };

    // 此时工作线程被阻塞，最多再塞入 max_queue_size=4 个任务
    AXON_ASSERT(pool.Submit(push_val(1), TaskPriority::kLow).HasValue());
    AXON_ASSERT(pool.Submit(push_val(2), TaskPriority::kNormal).HasValue());
    AXON_ASSERT(pool.Submit(push_val(3), TaskPriority::kCritical).HasValue());
    AXON_ASSERT(pool.Submit(push_val(4), TaskPriority::kHigh).HasValue());

    // 第 5 个入队任务应触发背压返回 kBufferTooSmall
    auto overflow = pool.Submit(push_val(5), TaskPriority::kCritical);
    AXON_ASSERT(!overflow.HasValue() && overflow.Error().code == axon::core::StatusCode::kBufferTooSmall);

    // 打开闸门，放行并排空所有任务
    {
        LockGuard<Mutex> guard(gate_mu);
        gate_open = true;
    }
    gate_cv.NotifyAll();

    pool.Stop(true);
    AXON_ASSERT(!pool.IsRunning());

    AXON_ASSERT(exec_order.size() == 4U);
    AXON_ASSERT(exec_order[0] == 3);  // kCritical
    AXON_ASSERT(exec_order[1] == 4);  // kHigh
    AXON_ASSERT(exec_order[2] == 2);  // kNormal
    AXON_ASSERT(exec_order[3] == 1);  // kLow
}

}  // namespace

int main() {
    TestEventLoopPostAndTimers();
    TestThreadPoolPriorityAndBackpressure();
    std::cout << "AxonRT io tests passed.\n";
    return 0;
}
