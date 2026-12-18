#include <axon/core/assert.h>
#include <axon/osal/clock.h>
#include <axon/osal/env.h>
#include <axon/osal/file.h>
#include <axon/osal/ipc_notifier.h>
#include <axon/osal/platform.h>
#include <axon/osal/process.h>
#include <axon/osal/shared_memory.h>
#include <axon/osal/sync.h>
#include <axon/osal/thread.h>

#include <array>
#include <atomic>
#include <csignal>
#include <cstdint>
#include <cstring>
#include <iostream>
#include <string>

namespace {

void TestPlatformAndClock() {
    using namespace axon::osal;

    AXON_ASSERT(CurrentOs() != OsType::kUnknown);
    AXON_ASSERT(!CurrentOsName().empty());

    // 1. 多时钟源读取与分辨率查询
    const std::uint64_t t1 = MonotonicNowNs();
    SleepFor(Milliseconds(10));
    const std::uint64_t t2 = MonotonicNowNs();
    AXON_ASSERT(t2 > t1);

    AXON_ASSERT(SystemNowNs() > 0ULL);
    AXON_ASSERT(SystemNowMs() > 0ULL);
    AXON_ASSERT(BoottimeNowNs() > 0ULL);
    AXON_ASSERT(MonotonicRawNowNs() > 0ULL);

    const auto now_mono = NowNs(ClockId::kMonotonic);
    const auto now_rt = NowNs(ClockId::kRealtime);
    const auto now_boot = NowNs(ClockId::kBoottime);
    const auto now_raw = NowNs(ClockId::kMonotonicRaw);
    AXON_ASSERT(now_mono.HasValue() && now_mono.Value() >= t2);
    AXON_ASSERT(now_rt.HasValue() && now_rt.Value() > 0ULL);
    AXON_ASSERT(now_boot.HasValue() && now_boot.Value() > 0ULL);
    AXON_ASSERT(now_raw.HasValue() && now_raw.Value() > 0ULL);

    const auto res_mono = ClockResolutionNs(ClockId::kMonotonic);
    const auto res_rt = ClockResolutionNs(ClockId::kRealtime);
    const auto res_boot = ClockResolutionNs(ClockId::kBoottime);
    const auto res_raw = ClockResolutionNs(ClockId::kMonotonicRaw);
    AXON_ASSERT(res_mono.HasValue() && res_mono.Value() >= 1ULL);
    AXON_ASSERT(res_rt.HasValue() && res_rt.Value() >= 1ULL);
    AXON_ASSERT(res_boot.HasValue() && res_boot.Value() >= 1ULL);
    AXON_ASSERT(res_raw.HasValue() && res_raw.Value() >= 1ULL);

    // 2. SleepUntil（绝对单调休眠与过期截止点立即返回）
    const SteadyTimePoint past = MonotonicNow() - Milliseconds(5);
    SleepUntil(past);

    const SteadyTimePoint target = MonotonicNow() + Milliseconds(10);
    SleepUntil(target);
    AXON_ASSERT(MonotonicNow() >= target);

    // 3. Stopwatch 秒表测试
    Stopwatch sw;
    SleepFor(Milliseconds(10));
    AXON_ASSERT(sw.ElapsedNs() > 0ULL);
    AXON_ASSERT(sw.ElapsedUs() > 0ULL);
    AXON_ASSERT(sw.ElapsedMs() >= 1ULL);
    sw.Reset();
    AXON_ASSERT(sw.Elapsed().count() >= 0);

    // 4. 日历转换与零堆分配 ISO-8601 UTC 格式化
    constexpr std::uint64_t kSampleEpochNs = 1700000000123456789ULL;  // 2023-11-14T22:13:20.123456789Z
    const auto utc_res = ToUtcCalendar(kSampleEpochNs);
    AXON_ASSERT(utc_res.HasValue());
    const CalendarTime& utc = utc_res.Value();
    AXON_ASSERT(utc.year == 2023);
    AXON_ASSERT(utc.month == 11U);
    AXON_ASSERT(utc.day == 14U);
    AXON_ASSERT(utc.hour == 22U);
    AXON_ASSERT(utc.minute == 13U);
    AXON_ASSERT(utc.second == 20U);
    AXON_ASSERT(utc.nanosecond == 123456789U);
    AXON_ASSERT(utc.utc_offset_sec == 0);

    const auto local_res = ToLocalCalendar(kSampleEpochNs);
    AXON_ASSERT(local_res.HasValue());
    AXON_ASSERT(local_res.Value().nanosecond == 123456789U);

    std::array<char, 16U> small_buf{};
    const auto small_res = FormatIso8601Utc(kSampleEpochNs, axon::core::Span<char>(small_buf));
    AXON_ASSERT(!small_res.HasValue());
    AXON_ASSERT(small_res.Error().code == axon::core::StatusCode::kBufferTooSmall);

    std::array<char, kIso8601UtcMinBufferSize> iso_buf{};
    const auto fmt_res = FormatIso8601Utc(kSampleEpochNs, axon::core::Span<char>(iso_buf));
    AXON_ASSERT(fmt_res.HasValue() && fmt_res.Value() == 30U);
    AXON_ASSERT(std::strcmp(iso_buf.data(), "2023-11-14T22:13:20.123456789Z") == 0);
}

void TestSyncAndThread() {
    using namespace axon::osal;

    Mutex mutex;
    ConditionVariable cv;
    bool ready = false;
    std::int32_t shared_counter = 0;

    Thread worker;
    auto start_res = worker.Start(ThreadConfig{"osal_worker", 0}, [&]() {
        for (std::int32_t i = 0; i < 1000; ++i) {
            LockGuard<Mutex> guard(mutex);
            ++shared_counter;
        }
        {
            LockGuard<Mutex> guard(mutex);
            ready = true;
        }
        cv.NotifyOne();
    });
    AXON_ASSERT(start_res.HasValue());
    AXON_ASSERT(worker.Joinable());

    // 重复启动活跃线程应返回 kAlreadyExists
    auto dup_res = worker.Start(ThreadConfig{"dup", 0}, []() {});
    AXON_ASSERT(!dup_res.HasValue());
    AXON_ASSERT(dup_res.Error().code == axon::core::StatusCode::kAlreadyExists);

    for (std::int32_t i = 0; i < 1000; ++i) {
        LockGuard<Mutex> guard(mutex);
        ++shared_counter;
    }

    {
        UniqueLock lock(mutex);
        const bool ok = cv.WaitFor(lock, Milliseconds(1000), [&ready]() { return ready; });
        AXON_ASSERT(ok);
    }

    worker.Join();
    AXON_ASSERT(!worker.Joinable());
    AXON_ASSERT(shared_counter == 2000);

    // TimedMutex 超时测试
    TimedMutex timed_mutex;
    timed_mutex.Lock();
    std::atomic<bool> try_result{true};
    Thread contender;
    AXON_ASSERT(contender
               .Start(ThreadConfig{"timed_test", 0},
                      [&]() { try_result.store(timed_mutex.TryLockFor(Milliseconds(15))); })
               .HasValue());
    contender.Join();
    timed_mutex.Unlock();
    AXON_ASSERT(!try_result.load());
}

void TestSharedMemory() {
    using namespace axon::osal;

    // 非法参数校验
    auto bad_empty = SharedMemory::Open("", 64U, ShmOpenMode::kCreateOrOpen);
    AXON_ASSERT(!bad_empty.HasValue() && bad_empty.Error().code == axon::core::StatusCode::kInvalidArgument);

    auto bad_slash = SharedMemory::Open("bad/name", 64U, ShmOpenMode::kCreateOrOpen);
    AXON_ASSERT(!bad_slash.HasValue() && bad_slash.Error().code == axon::core::StatusCode::kInvalidArgument);

    auto bad_zero = SharedMemory::Open("zero_size", 0U, ShmOpenMode::kCreateOrOpen);
    AXON_ASSERT(!bad_zero.HasValue() && bad_zero.Error().code == axon::core::StatusCode::kInvalidArgument);

    const std::string_view shm_name = "ut_phase1_ring";
    (void)SharedMemory::Unlink(shm_name);

    auto creator_res = SharedMemory::Open(shm_name, 1024U, ShmOpenMode::kCreateOrOpen);
    AXON_ASSERT(creator_res.HasValue());
    SharedMemory creator = std::move(creator_res).Value();
    AXON_ASSERT(creator.IsOpen());
    AXON_ASSERT(creator.Size() == 1024U);

    const char kPayload[] = "AxonRT-SHM-OK";
    std::memcpy(creator.View().Data(), kPayload, sizeof(kPayload));

    auto reader_res = SharedMemory::Open(shm_name, 1024U, ShmOpenMode::kOpenExisting);
    AXON_ASSERT(reader_res.HasValue());
    SharedMemory reader = std::move(reader_res).Value();
    AXON_ASSERT(std::memcmp(reader.View().Data(), kPayload, sizeof(kPayload)) == 0);

    reader.Close();
    creator.Close();
    AXON_ASSERT(SharedMemory::Unlink(shm_name).HasValue());
}

void TestRwLockEnvProcessAndFile() {
    using namespace axon::osal;

    // 1. RwLock 跨线程共享读与独占写（遵循 C++17 非递归读写锁语义）
    RwLock rw;
    {
        ReadLockGuard r1(rw);
        std::atomic<bool> second_reader_ok{false};
        std::atomic<bool> writer_blocked{true};
        Thread t;
        AXON_ASSERT(t.Start(ThreadConfig{"rw_reader", 0}, [&]() {
                    if (rw.TryLockShared()) {
                        second_reader_ok.store(true);
                        rw.UnlockShared();
                    }
                    writer_blocked.store(!rw.TryLockExclusive());
                })
                   .HasValue());
        t.Join();
        AXON_ASSERT(second_reader_ok.load());
        AXON_ASSERT(writer_blocked.load());
    }
    {
        WriteLockGuard w1(rw);
        std::atomic<bool> reader_blocked{false};
        Thread t;
        AXON_ASSERT(t.Start(ThreadConfig{"rw_writer_chk", 0},
                       [&]() { reader_blocked.store(!rw.TryLockShared()); })
                   .HasValue());
        t.Join();
        AXON_ASSERT(reader_blocked.load());
    }

    // 2. 环境变量读写
    const std::string_view env_key = "AXON_UT_ENV_SAMPLE";
    AXON_ASSERT(UnsetEnv(env_key).HasValue());
    AXON_ASSERT(!GetEnv(env_key).HasValue());
    AXON_ASSERT(GetEnvOr(env_key, "fallback") == "fallback");
    AXON_ASSERT(SetEnv(env_key, "hello_axon").HasValue());
    auto env_val = GetEnv(env_key);
    AXON_ASSERT(env_val.HasValue() && env_val.Value() == "hello_axon");
    AXON_ASSERT(UnsetEnv(env_key).HasValue());

    // 3. 进程/线程 ID 与停机标志
    AXON_ASSERT(CurrentPid() > 0U);
    AXON_ASSERT(CurrentTid() > 0U);
    InstallShutdownSignalHandler();
    ResetShutdownRequest();
    AXON_ASSERT(!IsShutdownRequested());
    RequestShutdown();
    AXON_ASSERT(IsShutdownRequested());
    ResetShutdownRequest();
    AXON_ASSERT(!IsShutdownRequested());

    // 4. 文件与目录操作
    const std::string dir_path = "axon_ut_tmp_dir/sub";
    const std::string file_path = dir_path + "/sample.bin";
    AXON_ASSERT(CreateDirectories(dir_path).HasValue());
    AXON_ASSERT(RemoveFile(file_path).HasValue());
    AXON_ASSERT(!FileExists(file_path));

    auto missing = File::Open(file_path, FileOpenMode::kReadOnly);
    AXON_ASSERT(!missing.HasValue() && missing.Error().code == axon::core::StatusCode::kNotFound);

    {
        auto wf = File::Open(file_path, FileOpenMode::kWriteTruncate);
        AXON_ASSERT(wf.HasValue());
        const char kData[] = "AxonFile";
        const auto bytes = axon::core::ConstByteSpan(
            reinterpret_cast<const std::uint8_t*>(kData), sizeof(kData) - 1U);
        AXON_ASSERT(wf.Value().WriteAll(bytes).HasValue());
        AXON_ASSERT(wf.Value().Sync().HasValue());
    }
    AXON_ASSERT(FileExists(file_path));

    {
        auto af = File::Open(file_path, FileOpenMode::kWriteAppend);
        AXON_ASSERT(af.HasValue());
        const char kMore[] = "_OK";
        const auto bytes = axon::core::ConstByteSpan(
            reinterpret_cast<const std::uint8_t*>(kMore), sizeof(kMore) - 1U);
        AXON_ASSERT(af.Value().WriteAll(bytes).HasValue());
    }

    {
        auto rf = File::Open(file_path, FileOpenMode::kReadOnly);
        AXON_ASSERT(rf.HasValue());
        auto sz = rf.Value().Size();
        AXON_ASSERT(sz.HasValue() && sz.Value() == 11U);

        std::array<std::uint8_t, 16U> buf{};
        auto read_n = rf.Value().Read(axon::core::ByteSpan(buf));
        AXON_ASSERT(read_n.HasValue() && read_n.Value() == 11U);
        AXON_ASSERT(std::memcmp(buf.data(), "AxonFile_OK", 11U) == 0);

        auto pos = rf.Value().Seek(4, SeekOrigin::kBegin);
        AXON_ASSERT(pos.HasValue() && pos.Value() == 4U);
        auto tail_n = rf.Value().Read(axon::core::ByteSpan(buf).First(4U));
        AXON_ASSERT(tail_n.HasValue() && tail_n.Value() == 4U);
        AXON_ASSERT(std::memcmp(buf.data(), "File", 4U) == 0);
    }

    AXON_ASSERT(RemoveFile(file_path).HasValue());
    AXON_ASSERT(!FileExists(file_path));
}

void TestCrossProcessNotifier() {
    using namespace axon::osal;

    const std::string name = "ut_ipc_ntf_" + std::to_string(CurrentPid());
    (void)CrossProcessNotifier::Unlink(name);

    auto a_res = CrossProcessNotifier::Open(name);
    auto b_res = CrossProcessNotifier::Open(name);
    AXON_ASSERT(a_res.HasValue() && a_res.Value().IsOpen());
    AXON_ASSERT(b_res.HasValue() && b_res.Value().IsOpen());

    CrossProcessNotifier producer = std::move(a_res).Value();
    CrossProcessNotifier consumer = std::move(b_res).Value();

    // 空信号超时测试
    AXON_ASSERT(!consumer.WaitFor(Milliseconds(10)));

    // 跨线程唤醒测试（验证内核阻塞与即时唤醒）
    std::atomic<bool> woken{false};
    Thread waiter;
    AXON_ASSERT(waiter
                    .Start(ThreadConfig{"ipc_waiter", 0},
                           [&]() { woken.store(consumer.WaitFor(Milliseconds(500))); })
                    .HasValue());
    SleepFor(Milliseconds(15));
    producer.Notify();
    waiter.Join();
    AXON_ASSERT(woken.load());

    // 二值事件幂等性验证：连续触发 10 次 Notify，最多只消费 1 次，杜绝计数雪崩
    for (int i = 0; i < 10; ++i) {
        producer.Notify();
    }
    AXON_ASSERT(consumer.WaitFor(Milliseconds(50)));
    AXON_ASSERT(!consumer.WaitFor(Milliseconds(0)));

    // Drain 清空残留信号验证
    producer.Notify();
    consumer.Drain();
    AXON_ASSERT(!consumer.WaitFor(Milliseconds(0)));

    // 纯用户态自旋指令可用性验证
    for (int i = 0; i < 8; ++i) {
        CpuRelax();
    }

    consumer.Close();
    producer.Close();
    AXON_ASSERT(CrossProcessNotifier::Unlink(name).HasValue());
}

void TestShutdownEventWait() {
    using namespace axon::osal;

    InstallShutdownSignalHandler();
    ResetShutdownRequest();

    // 1. 未触发停机时，有限超时与 0ms 轮询均返回 Ok(false)
    auto r_zero = WaitForShutdown(Milliseconds(0));
    AXON_ASSERT(r_zero.HasValue() && !r_zero.Value());
    auto r_to = WaitForShutdown(Milliseconds(15));
    AXON_ASSERT(r_to.HasValue() && !r_to.Value());

    // 2. 多线程并发阻塞等待，RequestShutdown() 广播唤醒全部等待者
    std::atomic<int> woken_count{0};
    Thread w1;
    Thread w2;
    auto waiter_fn = [&woken_count]() {
        auto res = WaitForShutdown(Milliseconds(2000));
        if (res.HasValue() && res.Value()) {
            woken_count.fetch_add(1, std::memory_order_acq_rel);
        }
    };
    AXON_ASSERT(w1.Start(ThreadConfig{"sd_wait_1", 0}, waiter_fn).HasValue());
    AXON_ASSERT(w2.Start(ThreadConfig{"sd_wait_2", 0}, waiter_fn).HasValue());

    SleepFor(Milliseconds(20));
    AXON_ASSERT(woken_count.load(std::memory_order_acquire) == 0);
    RequestShutdown();
    w1.Join();
    w2.Join();
    AXON_ASSERT(woken_count.load(std::memory_order_acquire) == 2);

    // 3. 已触发态快路径立即返回 Ok(true)
    auto r_fast = WaitForShutdown(Milliseconds(0));
    AXON_ASSERT(r_fast.HasValue() && r_fast.Value());

    // 4. 重置后验证真实信号 (SIGTERM) 事件驱动唤醒
    ResetShutdownRequest();
    AXON_ASSERT(!IsShutdownRequested());
    auto r_after_reset = WaitForShutdown(Milliseconds(10));
    AXON_ASSERT(r_after_reset.HasValue() && !r_after_reset.Value());

    std::atomic<bool> sig_woken{false};
    Thread sig_waiter;
    AXON_ASSERT(sig_waiter
                    .Start(ThreadConfig{"sd_sig_wait", 0},
                           [&sig_woken]() {
                               auto res = WaitForShutdown(Milliseconds(2000));
                               sig_woken.store(res.HasValue() && res.Value(),
                                               std::memory_order_release);
                           })
                    .HasValue());
    SleepFor(Milliseconds(20));
    AXON_ASSERT(std::raise(SIGTERM) == 0);
    sig_waiter.Join();
    AXON_ASSERT(sig_woken.load(std::memory_order_acquire));
    AXON_ASSERT(IsShutdownRequested());

    ResetShutdownRequest();
}

}  // namespace

int main() {
    TestPlatformAndClock();
    TestSyncAndThread();
    TestSharedMemory();
    TestRwLockEnvProcessAndFile();
    TestCrossProcessNotifier();
    TestShutdownEventWait();
    std::cout << "AxonRT osal tests passed on " << axon::osal::CurrentOsName() << ".\n";
    return 0;
}
