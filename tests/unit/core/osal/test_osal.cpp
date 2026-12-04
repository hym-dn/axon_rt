#include <axon/core/assert.h>
#include <axon/osal/clock.h>
#include <axon/osal/env.h>
#include <axon/osal/file.h>
#include <axon/osal/platform.h>
#include <axon/osal/process.h>
#include <axon/osal/shared_memory.h>
#include <axon/osal/sync.h>
#include <axon/osal/thread.h>

#include <array>
#include <atomic>
#include <cstdint>
#include <cstring>
#include <iostream>
#include <string>

namespace {

void TestPlatformAndClock() {
    using namespace axon::osal;

    AXON_ASSERT(CurrentOs() != OsType::kUnknown);
    AXON_ASSERT(!CurrentOsName().empty());

    const std::uint64_t t1 = MonotonicNowNs();
    SleepFor(Milliseconds(10));
    const std::uint64_t t2 = MonotonicNowNs();
    AXON_ASSERT(t2 > t1);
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

}  // namespace

int main() {
    TestPlatformAndClock();
    TestSyncAndThread();
    TestSharedMemory();
    TestRwLockEnvProcessAndFile();
    std::cout << "AxonRT osal tests passed on " << axon::osal::CurrentOsName() << ".\n";
    return 0;
}
