#!/usr/bin/env bash
# ==============================================================================
# AxonRT Linux aarch64 交叉编译脚本（Conan 2 + CMake + Ninja + Yocto Sysroot）
#
# 适用环境：
#   Docker 容器（如 b50a88e7e08c / ubuntu24.04）内使用 /home/linux_8397 工具链交叉编译
#   aarch64-oe-linux 目标产物（默认启用 Eclipse iceoryx 零拷贝后端）。
#
# 使用示例：
#   ./tools/build_linux_aarch64.sh
#   ./tools/build_linux_aarch64.sh --config Debug --clean --install-deps
#   ./tools/build_linux_aarch64.sh --no-iceoryx --run-qemu-tests
#   ./tools/build_linux_aarch64.sh --toolchain-dir /home/linux_8397 --install-deps
# ==============================================================================

set -euo pipefail

SCRIPT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
REPO_ROOT="$(cd "${SCRIPT_DIR}/.." && pwd)"

# --- 默认参数 ---
CONFIG="Release"
TOOLCHAIN_DIR="${AXON_TOOLCHAIN_DIR:-/home/linux_8397}"
BUILD_DIR=""
WITH_ICEORYX="ON"
BUILD_TESTS="ON"
CLEAN=0
INSTALL_DEPS=0
SKIP_CLEANROOM=0
RUN_QEMU_TESTS=0
JOBS="$(nproc 2>/dev/null || echo 4)"

usage() {
    cat <<'EOF'
AxonRT Linux aarch64 交叉编译脚本

用法:
  ./tools/build_linux_aarch64.sh [选项]

选项:
  --config <Release|Debug|RelWithDebInfo|MinSizeRel>
                        构建类型（默认: Release）
  --toolchain-dir <dir> 交叉编译工具链根目录（默认: /home/linux_8397，亦可用 AXON_TOOLCHAIN_DIR）
  --build-dir <dir>     构建输出目录（默认: <repo>/build/linux-aarch64/<config>）
  --with-iceoryx        启用 Eclipse iceoryx 传输后端（默认启用）
  --no-iceoryx          关闭 Eclipse iceoryx 传输后端（仅编译内置 InProc）
  --install-deps        强制重新执行 Conan 2 交叉依赖安装与工具链生成
  --clean               构建前清理目标构建目录
  --skip-cleanroom      跳过洁净室标识符合规扫描
  --skip-tests          不编译测试目标（-DAXON_BUILD_TESTS=OFF）
  --run-qemu-tests      编译完成后使用 qemu-aarch64-static 运行核心进程内单元测试
  -j, --jobs <N>        并行编译任务数（默认: nproc）
  -h, --help            显示本帮助信息
EOF
}

while [[ $# -gt 0 ]]; do
    case "$1" in
        --config)
            CONFIG="${2:-}"
            shift 2
            ;;
        --toolchain-dir)
            TOOLCHAIN_DIR="${2:-}"
            shift 2
            ;;
        --build-dir)
            BUILD_DIR="${2:-}"
            shift 2
            ;;
        --with-iceoryx)
            WITH_ICEORYX="ON"
            shift
            ;;
        --no-iceoryx)
            WITH_ICEORYX="OFF"
            shift
            ;;
        --install-deps)
            INSTALL_DEPS=1
            shift
            ;;
        --clean)
            CLEAN=1
            shift
            ;;
        --skip-cleanroom)
            SKIP_CLEANROOM=1
            shift
            ;;
        --skip-tests)
            BUILD_TESTS="OFF"
            shift
            ;;
        --run-qemu-tests)
            RUN_QEMU_TESTS=1
            shift
            ;;
        -j|--jobs)
            JOBS="${2:-}"
            shift 2
            ;;
        -h|--help)
            usage
            exit 0
            ;;
        *)
            echo "[ERROR] 未知参数: $1" >&2
            usage >&2
            exit 1
            ;;
    esac
done

case "${CONFIG}" in
    Release|Debug|RelWithDebInfo|MinSizeRel) ;;
    *)
        echo "[ERROR] 不支持的 --config 值: ${CONFIG}（可选: Release/Debug/RelWithDebInfo/MinSizeRel）" >&2
        exit 1
        ;;
esac

CONFIG_LOWER="$(echo "${CONFIG}" | tr '[:upper:]' '[:lower:]')"
if [[ -z "${BUILD_DIR}" ]]; then
    BUILD_DIR="${REPO_ROOT}/build/linux-aarch64/${CONFIG_LOWER}"
fi

# --- 补全容器内常用 PATH（conan 位于 /root/.local/bin）---
export PATH="/root/.local/bin:${PATH}"

TARGET_SYSROOT="${TOOLCHAIN_DIR}/recipe-sysroot"
NATIVE_SYSROOT="${TOOLCHAIN_DIR}/recipe-sysroot-native"
CROSS_BIN_DIR="${NATIVE_SYSROOT}/usr/bin/aarch64-oe-linux"
CROSS_PREFIX="${CROSS_BIN_DIR}/aarch64-oe-linux-"

CC_BIN="${CROSS_PREFIX}gcc"
CXX_BIN="${CROSS_PREFIX}g++"
AR_BIN="${CROSS_PREFIX}ar"
RANLIB_BIN="${CROSS_PREFIX}ranlib"
LD_BIN="${CROSS_PREFIX}ld"
STRIP_BIN="${CROSS_PREFIX}strip"

if [[ ! -d "${TARGET_SYSROOT}" || ! -x "${CXX_BIN}" ]]; then
    echo "[ERROR] 未找到有效的 aarch64-oe-linux 工具链：" >&2
    echo "        TARGET_SYSROOT=${TARGET_SYSROOT}" >&2
    echo "        CXX_BIN=${CXX_BIN}" >&2
    exit 1
fi

for tool in cmake ninja conan; do
    if ! command -v "${tool}" >/dev/null 2>&1; then
        echo "[ERROR] 未找到必需工具 '${tool}'，请检查容器环境 PATH。" >&2
        exit 1
    fi
done

GCC_MAJOR="$("${CXX_BIN}" -dumpversion | cut -d. -f1)"
CONAN_OUT_DIR="${BUILD_DIR}/conan"
HOST_PROFILE="${CONAN_OUT_DIR}/conan_aarch64_host.profile"
CONAN_TOOLCHAIN="${CONAN_OUT_DIR}/build/${CONFIG}/generators/conan_toolchain.cmake"
CLEANROOM_SCRIPT="${REPO_ROOT}/.agents/skills/verifying-axon-quality/scripts/check_cleanroom.py"

if [[ "${WITH_ICEORYX}" == "ON" ]]; then
    CONAN_ICEORYX="True"
else
    CONAN_ICEORYX="False"
fi

echo "=================================================================="
echo "[AxonRT] Linux aarch64 交叉编译配置"
echo "  Repo Root      : ${REPO_ROOT}"
echo "  Build Dir      : ${BUILD_DIR}"
echo "  Build Type     : ${CONFIG}"
echo "  Toolchain Dir  : ${TOOLCHAIN_DIR}"
echo "  Cross Compiler : ${CXX_BIN} (GCC ${GCC_MAJOR})"
echo "  Sysroot        : ${TARGET_SYSROOT}"
echo "  Iceoryx        : ${WITH_ICEORYX}"
echo "  Build Tests    : ${BUILD_TESTS}"
echo "  Jobs           : ${JOBS}"
echo "=================================================================="

if [[ "${CLEAN}" -eq 1 && -d "${BUILD_DIR}" ]]; then
    echo "=== [AxonRT] 清理构建目录: ${BUILD_DIR} ==="
    rm -rf "${BUILD_DIR}"
fi
mkdir -p "${CONAN_OUT_DIR}"

# --- 1. 洁净室合规扫描 ---
if [[ "${SKIP_CLEANROOM}" -eq 0 && -f "${CLEANROOM_SCRIPT}" ]]; then
    if command -v python3 >/dev/null 2>&1; then
        echo ""
        echo "=== [AxonRT] 洁净室合规扫描 ==="
        python3 "${CLEANROOM_SCRIPT}" "${REPO_ROOT}"
    else
        echo "[WARN] 未检测到 python3，已跳过洁净室扫描。"
    fi
fi

# --- 2. 生成 Conan 2 aarch64-oe-linux Host Profile ---
cat > "${HOST_PROFILE}" <<EOF
[settings]
os=Linux
arch=armv8
compiler=gcc
compiler.version=${GCC_MAJOR}
compiler.libcxx=libstdc++11
compiler.cppstd=17
build_type=${CONFIG}

[conf]
tools.build:sysroot=${TARGET_SYSROOT}
tools.build:compiler_executables={"c": "${CC_BIN}", "cpp": "${CXX_BIN}"}
tools.build:cflags=["--sysroot=${TARGET_SYSROOT}"]
tools.build:cxxflags=["--sysroot=${TARGET_SYSROOT}"]
tools.build:sharedlinkflags=["--sysroot=${TARGET_SYSROOT}"]
tools.build:exelinkflags=["--sysroot=${TARGET_SYSROOT}"]
tools.gnu:host_triplet=aarch64-oe-linux
tools.cmake.cmaketoolchain:generator=Ninja
tools.cmake.cmaketoolchain:user_presets=

[buildenv]
PATH=+(path)${CROSS_BIN_DIR}
CC=${CC_BIN} --sysroot=${TARGET_SYSROOT}
CXX=${CXX_BIN} --sysroot=${TARGET_SYSROOT}
AR=${AR_BIN}
RANLIB=${RANLIB_BIN}
LD=${LD_BIN}
STRIP=${STRIP_BIN}
PKG_CONFIG_SYSROOT_DIR=${TARGET_SYSROOT}
PKG_CONFIG_PATH=${TARGET_SYSROOT}/usr/lib/pkgconfig:${TARGET_SYSROOT}/usr/share/pkgconfig
EOF

# 确保 build profile (x86_64 宿主机) 已存在
conan profile detect --exist-ok >/dev/null 2>&1 || true

# --- 3. Conan 2 依赖安装与工具链生成 ---
if [[ "${INSTALL_DEPS}" -eq 1 || ! -f "${CONAN_TOOLCHAIN}" ]]; then
    echo ""
    echo "=== [AxonRT] Conan 2 交叉安装依赖与生成工具链 (${CONFIG}, aarch64) ==="
    conan install "${REPO_ROOT}" \
        -of "${CONAN_OUT_DIR}" \
        -pr:h "${HOST_PROFILE}" \
        -pr:b default \
        -o "&:shared=True" \
        -o "&:with_iceoryx=${CONAN_ICEORYX}" \
        -o "&:with_tests=$([[ "${BUILD_TESTS}" == "ON" ]] && echo True || echo False)" \
        --build=missing
fi

if [[ ! -f "${CONAN_TOOLCHAIN}" ]]; then
    # 兼容平铺生成器目录布局
    ALT_TOOLCHAIN="${CONAN_OUT_DIR}/generators/conan_toolchain.cmake"
    if [[ -f "${ALT_TOOLCHAIN}" ]]; then
        CONAN_TOOLCHAIN="${ALT_TOOLCHAIN}"
    else
        echo "[ERROR] 未找到 Conan 生成的 conan_toolchain.cmake（期望路径: ${CONAN_TOOLCHAIN}）。" >&2
        exit 1
    fi
fi

# --- 4. 提取 Conan 共享库目录供交叉链接器 -rpath-link 解析传递 DT_NEEDED ---
RPATH_LINK_FLAGS=""
CONAN_RUN_SH="$(dirname "${CONAN_TOOLCHAIN}")/conanrun.sh"
if [[ -f "${CONAN_RUN_SH}" ]]; then
    CONAN_LD_PATH="$(bash -c 'export LD_LIBRARY_PATH=""; source "$1" >/dev/null 2>&1; printf "%s" "${LD_LIBRARY_PATH}"' _ "${CONAN_RUN_SH}")"
    if [[ -n "${CONAN_LD_PATH}" ]]; then
        RPATH_LINK_FLAGS="-Wl,-rpath-link,${CONAN_LD_PATH}"
    fi
fi

# --- 5. CMake 配置与并行编译 ---
echo ""
echo "=== [AxonRT] CMake 配置 (${CONFIG}, Ninja, aarch64) ==="
cmake -S "${REPO_ROOT}" -B "${BUILD_DIR}" \
    -G Ninja \
    -DCMAKE_BUILD_TYPE="${CONFIG}" \
    -DCMAKE_TOOLCHAIN_FILE="${CONAN_TOOLCHAIN}" \
    -DCMAKE_EXE_LINKER_FLAGS="${RPATH_LINK_FLAGS}" \
    -DCMAKE_SHARED_LINKER_FLAGS="${RPATH_LINK_FLAGS}" \
    -DAXON_BUILD_SHARED_LIBS=ON \
    -DAXON_WITH_ICEORYX="${WITH_ICEORYX}" \
    -DAXON_BUILD_TESTS="${BUILD_TESTS}"

echo ""
echo "=== [AxonRT] CMake 并行编译 (${CONFIG}, -j${JOBS}) ==="
cmake --build "${BUILD_DIR}" -j "${JOBS}"

# --- 6. 可选：使用 qemu-aarch64-static 运行核心单测 ---
if [[ "${RUN_QEMU_TESTS}" -eq 1 && "${BUILD_TESTS}" == "ON" ]]; then
    if command -v qemu-aarch64-static >/dev/null 2>&1; then
        echo ""
        echo "=== [AxonRT] 使用 qemu-aarch64-static 运行核心单元测试 ==="
        QEMU_LD_PATH="${BUILD_DIR}/lib:${TARGET_SYSROOT}/usr/lib:${TARGET_SYSROOT}/lib"
        CONAN_RUN_SH="$(dirname "${CONAN_TOOLCHAIN}")/conanrun.sh"
        if [[ -f "${CONAN_RUN_SH}" ]]; then
            # 提取 Conan 动态库路径供 QEMU 加载
            set +u
            # shellcheck disable=SC1090
            source "${CONAN_RUN_SH}"
            set -u
            QEMU_LD_PATH="${QEMU_LD_PATH}:${LD_LIBRARY_PATH:-}"
        fi
        for t in axon_base_test axon_osal_test axon_io_test axon_serde_test axon_comm_test; do
            if [[ -x "${BUILD_DIR}/bin/${t}" ]]; then
                echo "--- [QEMU] ${t} ---"
                qemu-aarch64-static -L "${TARGET_SYSROOT}" \
                    -E "LD_LIBRARY_PATH=${QEMU_LD_PATH}" \
                    "${BUILD_DIR}/bin/${t}"
            fi
        done
    else
        echo "[WARN] 未安装 qemu-aarch64-static，跳过仿真单测执行。"
    fi
fi

echo ""
echo "[OK] AxonRT Linux aarch64 (${CONFIG}) 交叉编译完成！"
echo "     共享库目录 : ${BUILD_DIR}/lib"
echo "     可执行目录 : ${BUILD_DIR}/bin"
if [[ -f "${BUILD_DIR}/lib/libaxon_comm.so" ]] && command -v readelf >/dev/null 2>&1; then
    ARCH_INFO="$(readelf -h "${BUILD_DIR}/lib/libaxon_comm.so" | awk '/Machine:/ {print $0}')"
    echo "     ELF 架构   : ${ARCH_INFO}"
fi
