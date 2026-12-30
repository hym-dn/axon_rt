from conan import ConanFile
from conan.errors import ConanInvalidConfiguration
from conan.tools.cmake import CMake, CMakeDeps, CMakeToolchain, cmake_layout


class AxonRtConan(ConanFile):
    name = "axon_rt"
    version = "0.1.0"
    license = "Apache-2.0"
    description = "Open-source automotive SOA middleware runtime (Linux / QNX)"
    topics = ("automotive", "soa", "middleware", "ipc", "iceoryx", "someip", "cpp17")

    settings = "os", "compiler", "build_type", "arch"
    options = {
        "shared": [True, False],
        "fPIC": [True, False],
        "with_tests": [True, False],
        "with_examples": [True, False],
        # Transport & optional third-party backends enabled progressively by phase
        "with_iceoryx": [True, False],
        "with_fmt": [True, False],
        "with_json": [True, False],
        "with_zmq": [True, False],
        "with_openssl": [True, False],
        "with_zstd": [True, False],
    }
    default_options = {
        "shared": True,
        "fPIC": True,
        "with_tests": True,
        "with_examples": True,
        # Step 1 (Phase 2.2b-1): Eclipse iceoryx enabled by default on Linux/QNX
        "with_iceoryx": True,
        "with_fmt": False,
        "with_json": False,
        "with_zmq": False,
        "with_openssl": False,
        "with_zstd": False,
    }

    exports_sources = (
        "CMakeLists.txt",
        "cmake/*",
        "modules/*",
        "runtime/*",
        "tests/*",
        "examples/*",
        "LICENSE",
    )

    def config_options(self):
        if self.settings.os == "Windows":
            self.options.rm_safe("fPIC")
            # Iceoryx 2.0.x production zero-copy IPC targets POSIX (Linux/QNX);
            # default off on Windows MSVC (explicit -o with_iceoryx=True is rejected in validate()).
            self.options.with_iceoryx = False

    def configure(self):
        if self.options.shared:
            self.options.rm_safe("fPIC")
            if self.options.with_iceoryx and self.settings.os != "Windows":
                # Keep iceoryx shared alongside libaxon_comm.so so PoshRuntime
                # singletons are not duplicated across library and test binaries.
                self.options["iceoryx"].shared = True

    def validate(self):
        if self.options.with_iceoryx and self.settings.os == "Windows":
            raise ConanInvalidConfiguration(
                "AxonRT Iceoryx transport targets POSIX (Linux/QNX); "
                "use -o with_iceoryx=False on Windows."
            )

    def layout(self):
        cmake_layout(self)

    def requirements(self):
        if self.options.with_iceoryx and self.settings.os != "Windows":
            self.requires("iceoryx/2.0.8")
        if self.options.with_fmt:
            self.requires("fmt/11.0.2")
        if self.options.with_json:
            self.requires("nlohmann_json/3.11.3")
        if self.options.with_zmq:
            self.requires("zeromq/4.3.5")
        if self.options.with_openssl:
            self.requires("openssl/3.3.2")
        if self.options.with_zstd:
            self.requires("zstd/1.5.6")

    def generate(self):
        deps = CMakeDeps(self)
        deps.generate()

        tc = CMakeToolchain(self)
        tc.cache_variables["AXON_BUILD_SHARED_LIBS"] = bool(self.options.shared)
        tc.cache_variables["AXON_BUILD_TESTS"] = bool(self.options.with_tests)
        tc.cache_variables["AXON_BUILD_EXAMPLES"] = bool(self.options.with_examples)
        tc.cache_variables["AXON_WITH_ICEORYX"] = bool(self.options.with_iceoryx)
        tc.generate()

    def build(self):
        cmake = CMake(self)
        cmake.configure()
        cmake.build()

    def package(self):
        cmake = CMake(self)
        cmake.install()

    def package_info(self):
        self.cpp_info.set_property("cmake_file_name", "axon_rt")
        self.cpp_info.set_property("cmake_target_name", "axon::rt")

        self.cpp_info.components["base"].set_property("cmake_target_name", "axon::base")
        self.cpp_info.components["base"].includedirs = ["include"]

        self.cpp_info.components["osal"].set_property("cmake_target_name", "axon::osal")
        self.cpp_info.components["osal"].libs = ["axon_osal"]
        self.cpp_info.components["osal"].requires = ["base"]

        self.cpp_info.components["io"].set_property("cmake_target_name", "axon::io")
        self.cpp_info.components["io"].libs = ["axon_io"]
        self.cpp_info.components["io"].requires = ["base", "osal"]

        self.cpp_info.components["serde"].set_property("cmake_target_name", "axon::serde")
        self.cpp_info.components["serde"].libs = ["axon_serde"]
        self.cpp_info.components["serde"].requires = ["base"]

        self.cpp_info.components["comm"].set_property("cmake_target_name", "axon::comm")
        self.cpp_info.components["comm"].libs = ["axon_comm"]
        comm_requires = ["base", "osal", "io", "serde"]
        if self.options.with_iceoryx:
            comm_requires.append("iceoryx::iceoryx_posh")
        self.cpp_info.components["comm"].requires = comm_requires

        self.cpp_info.components["soa"].set_property("cmake_target_name", "axon::soa")
        self.cpp_info.components["soa"].libs = ["axon_soa"]
        self.cpp_info.components["soa"].requires = ["base", "osal", "io", "serde", "comm"]
