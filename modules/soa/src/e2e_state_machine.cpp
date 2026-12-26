/**
 * @file e2e_state_machine.cpp
 * @brief `axon::soa::E2EStateMachine` 零堆定长环形滑动窗口与四态精确转移实现。
 */

#include <axon/core/assert.h>
#include <axon/soa/types.h>

namespace axon::soa {

static_assert(static_cast<std::uint8_t>(E2ESmState::kInvalid) == 3U,
              "新增 E2ESmState 枚举值时请同步更新 E2EStateMachine::OnCheck()");

namespace {

/**
 * @brief 将配置参数安全夹紧至闭区间 `[lo, hi]`，防止直接构造越界配置导致环形数组越界。
 *
 * @param val 待夹紧的原始配置值。
 * @param lo 允许的闭区间下界。
 * @param hi 允许的闭区间上界。
 * @return 位于 `[lo, hi]` 闭区间内的夹紧结果值。
 */
[[nodiscard]] constexpr std::uint8_t ClampRange(std::uint8_t val, std::uint8_t lo,
                                                std::uint8_t hi) noexcept {
    if (val < lo) {
        return lo;
    }
    if (val > hi) {
        return hi;
    }
    return val;
}

}  // namespace

E2EStateMachine::E2EStateMachine(const E2ESmConfig& cfg) noexcept {
    cfg_.window_size = ClampRange(cfg.window_size, 1U, kMaxWindowSize);
    cfg_.min_ok_state_init = ClampRange(cfg.min_ok_state_init, 1U, kMaxWindowSize);
    cfg_.min_ok_state_invalid = ClampRange(cfg.min_ok_state_invalid, 1U, kMaxWindowSize);
    cfg_.max_error_state_valid = ClampRange(cfg.max_error_state_valid, 0U, cfg_.window_size);
    Reset();
}

void E2EStateMachine::Reset() noexcept {
    state_ = E2ESmState::kNoData;
    consecutive_ok_ = 0U;
    ClearWindow();
}

/**
 * @brief 清空定长环形滑动窗口与累计错误计数（用于复位及 `kInvalid -> kValid` 恢复瞬间）。
 */
void E2EStateMachine::ClearWindow() noexcept {
    window_.fill(false);
    write_idx_ = 0U;
    filled_ = 0U;
    error_count_ = 0U;
}

/**
 * @brief 将单帧 E2E 校验结果滑入定长环形窗口，并以 O(1) 增量方式维护 `error_count_`。
 *
 * @param ok 本帧是否通过 E2E 校验（`true` 表示正常帧，`false` 表示异常帧）。
 */
void E2EStateMachine::PushWindow(bool ok) noexcept {
    // 窗口已满时，即将被覆盖的旧槽位若曾记录过异常，先把异常总数减 1（O(1) 增量维护，无需遍历窗口）
    if (filled_ == cfg_.window_size) {
        if (!window_[write_idx_] && error_count_ > 0U) {
            --error_count_;
        }
    } else {
        ++filled_;
    }

    window_[write_idx_] = ok;
    if (!ok) {
        ++error_count_;
    }

    ++write_idx_;
    if (write_idx_ >= cfg_.window_size) {
        write_idx_ = 0U;
    }
}

E2ESmState E2EStateMachine::OnCheck(axon::comm::E2ECheckStatus status) noexcept {
    // kOk（连续校验通过）与 kInitial（首帧 CRC 通过）均视为有效正常样本；其余错误码一律视为异常样本
    const bool ok = (status == axon::comm::E2ECheckStatus::kOk) ||
                    (status == axon::comm::E2ECheckStatus::kInitial);

    switch (state_) {
        case E2ESmState::kNoData:
            if (!ok) {
                // 尚未收到有效帧前遇损坏帧：保持 kNoData，且不写入窗口，防污染初始化观察期
                return state_;
            }
            PushWindow(true);
            consecutive_ok_ = 1U;
            if (consecutive_ok_ >= cfg_.min_ok_state_init) {
                state_ = E2ESmState::kValid;
            } else {
                state_ = E2ESmState::kInit;
            }
            return state_;

        case E2ESmState::kInit:
            PushWindow(ok);
            if (ok) {
                if (consecutive_ok_ < kMaxWindowSize) {
                    ++consecutive_ok_;
                }
                if (consecutive_ok_ >= cfg_.min_ok_state_init) {
                    state_ = E2ESmState::kValid;
                }
            } else {
                // 观察期内遇错：连续正常计数清零；若窗口内累计错误已超上限则直接降级为 kInvalid
                consecutive_ok_ = 0U;
                if (error_count_ > cfg_.max_error_state_valid) {
                    state_ = E2ESmState::kInvalid;
                }
            }
            return state_;

        case E2ESmState::kValid:
            PushWindow(ok);
            // 可信态仅在滑动窗口内异常帧数严格超过 max_error_state_valid 时降级至 kInvalid
            if (!ok && error_count_ > cfg_.max_error_state_valid) {
                consecutive_ok_ = 0U;
                state_ = E2ESmState::kInvalid;
            }
            return state_;

        case E2ESmState::kInvalid:
            PushWindow(ok);
            if (ok) {
                if (consecutive_ok_ < kMaxWindowSize) {
                    ++consecutive_ok_;
                }
                if (consecutive_ok_ >= cfg_.min_ok_state_invalid) {
                    // 连续正常帧达恢复门槛：清空恢复前的历史异常窗口，仅填入本次连续正常帧，
                    // 防止刚恢复 kValid 就因旧窗口残留错误导致单帧偶发异常立刻回弹 kInvalid
                    ClearWindow();
                    for (std::uint8_t i = 0U; i < consecutive_ok_ && i < cfg_.window_size; ++i) {
                        PushWindow(true);
                    }
                    state_ = E2ESmState::kValid;
                }
            } else {
                // 恢复途中再次遇错：连续正常计数清零，重新累计
                consecutive_ok_ = 0U;
            }
            return state_;

        default:
            AXON_ASSERT(false && "Unhandled E2ESmState enumerator in E2EStateMachine::OnCheck");
            state_ = E2ESmState::kInvalid;
            return state_;
    }
}

}  // namespace axon::soa
