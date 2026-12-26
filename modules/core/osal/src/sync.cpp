/**
 * @file sync.cpp
 * @brief 实现跨平台同步原语 `Mutex`、`TimedMutex` 与 `RwLock` 成员方法。
 */

#include <axon/osal/sync.h>

namespace axon::osal {

void Mutex::Lock() noexcept {
    mutex_.lock();
}

bool Mutex::TryLock() noexcept {
    return mutex_.try_lock();
}

void Mutex::Unlock() noexcept {
    mutex_.unlock();
}

void TimedMutex::Lock() noexcept {
    mutex_.lock();
}

bool TimedMutex::TryLock() noexcept {
    return mutex_.try_lock();
}

bool TimedMutex::TryLockFor(Milliseconds timeout) noexcept {
    return mutex_.try_lock_for(timeout);
}

void TimedMutex::Unlock() noexcept {
    mutex_.unlock();
}

void RwLock::LockShared() noexcept {
    mutex_.lock_shared();
}

bool RwLock::TryLockShared() noexcept {
    return mutex_.try_lock_shared();
}

void RwLock::UnlockShared() noexcept {
    mutex_.unlock_shared();
}

void RwLock::LockExclusive() noexcept {
    mutex_.lock();
}

bool RwLock::TryLockExclusive() noexcept {
    return mutex_.try_lock();
}

void RwLock::UnlockExclusive() noexcept {
    mutex_.unlock();
}

}  // namespace axon::osal
