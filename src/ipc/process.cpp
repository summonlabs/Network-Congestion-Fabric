// Network Congestion Fabric
// Copyright 2026 Summon Software Labs
// SPDX-License-Identifier: Apache-2.0

#include "ncf/ipc/process.hpp"

#include <algorithm>
#include <atomic>
#include <chrono>
#include <cstddef>
#include <mutex>
#include <string>
#include <thread>
#include <utility>
#include <vector>

#if defined(_WIN32)
#include <windows.h>
#else
#include <errno.h>
#include <fcntl.h>
#include <poll.h>
#include <signal.h>
#include <sys/ioctl.h>
#include <sys/wait.h>
#include <time.h>
#include <unistd.h>
#endif

namespace ncf {

#if defined(_WIN32)

namespace {

std::wstring widen(const std::string& text) {
  if (text.empty()) {
    return {};
  }
  const int needed = MultiByteToWideChar(CP_UTF8, 0, text.c_str(), static_cast<int>(text.size()), nullptr, 0);
  std::wstring out(static_cast<std::size_t>(needed), L'\0');
  MultiByteToWideChar(CP_UTF8, 0, text.c_str(), static_cast<int>(text.size()), out.data(), needed);
  return out;
}

[[nodiscard]] std::string quote_argument(const std::string& argument) {
  // The receiving program halves backslashes in front of a quote and takes all
  // others literally, so exactly those before a quote are doubled here: before
  // one inside the argument and before the closing one.
  std::string out = "\"";
  std::size_t backslashes = 0;
  for (const char c : argument) {
    if (c == '\\') {
      ++backslashes;
      continue;
    }
    out.append(c == '"' ? backslashes * 2 + 1 : backslashes, '\\');
    backslashes = 0;
    out.push_back(c);
  }
  out.append(backslashes * 2, '\\');
  out.push_back('"');
  return out;
}

/// Read the output of a child until it ends. Once \c stop is set, only what the
/// pipe already holds is still taken, so that a child that never stops writing,
/// or another process that holds the pipe open, cannot keep the reader.
void read_output(HANDLE pipe, const std::atomic<bool>& stop, std::atomic<bool>& ended, std::mutex& mutex,
                 std::string& text, std::uint64_t& dropped, std::size_t max_capture) {
  std::vector<char> buffer(16384);
  bool stopping = false;
  DWORD left = 0;
  for (;;) {
    if (!stopping && stop.load(std::memory_order_acquire)) {
      stopping = true;
      if (!PeekNamedPipe(pipe, nullptr, 0, nullptr, &left, nullptr)) {
        break;
      }
    }
    const DWORD room_now = static_cast<DWORD>(buffer.size());
    const DWORD request = stopping && left < room_now ? left : room_now;
    if (request == 0) {
      break;
    }
    DWORD read = 0;
    if (!ReadFile(pipe, buffer.data(), request, &read, nullptr)) {
      if (GetLastError() == ERROR_OPERATION_ABORTED && !stopping) {
        continue;
      }
      break;
    }
    if (read == 0) {
      break;
    }
    if (stopping) {
      left -= read;
    }
    std::lock_guard<std::mutex> guard(mutex);
    const std::size_t room = text.size() < max_capture ? max_capture - text.size() : 0;
    const std::size_t keep = read < room ? read : room;
    text.append(buffer.data(), keep);
    dropped += read - keep;
  }
  ended.store(true, std::memory_order_release);
}

/// End one capture thread. The cancellation is repeated because it only reaches
/// a read that has already begun.
void end_reader(std::thread& reader, HANDLE& pipe, const std::atomic<bool>& ended) {
  if (reader.joinable()) {
    while (!ended.load(std::memory_order_acquire)) {
      CancelIoEx(pipe, nullptr);
      Sleep(1);
    }
    reader.join();
  }
  if (pipe != nullptr) {
    CloseHandle(pipe);
    pipe = nullptr;
  }
}

}  // namespace

ChildProcess::ChildProcess() noexcept = default;

struct ChildProcess::Impl {
  HANDLE process{nullptr};
  HANDLE thread{nullptr};
  HANDLE stdout_read{nullptr};
  HANDLE stderr_read{nullptr};
  std::thread stdout_reader{};
  std::thread stderr_reader{};
  std::mutex mutex{};
  std::string stdout_text{};
  std::string stderr_text{};
  std::uint64_t dropped_stdout{0};
  std::uint64_t dropped_stderr{0};
  std::size_t max_capture{4u << 20};
  bool capture_stdout{false};
  bool capture_stderr{false};
  std::atomic<bool> stop_readers{false};
  std::atomic<bool> stdout_ended{false};
  std::atomic<bool> stderr_ended{false};
  bool reaped{false};
  int exit_code{0};
};

ChildProcess::ChildProcess(ChildProcess&& other) noexcept : impl_(std::move(other.impl_)) {}

ChildProcess& ChildProcess::operator=(ChildProcess&& other) noexcept {
  if (this != &other) {
    stop_capture();
    if (impl_ && impl_->process != nullptr) {
      TerminateProcess(impl_->process, 0xDEADu);
      WaitForSingleObject(impl_->process, INFINITE);
      CloseHandle(impl_->process);
      CloseHandle(impl_->thread);
      impl_->process = nullptr;
      impl_->thread = nullptr;
    }
    impl_ = std::move(other.impl_);
  }
  return *this;
}

ChildProcess::~ChildProcess() {
  if (!impl_) {
    return;
  }
  if (impl_->process != nullptr) {
    if (running()) {
      TerminateProcess(impl_->process, 0xDEADu);
    }
    WaitForSingleObject(impl_->process, INFINITE);
  }
  stop_capture();
  if (impl_->process != nullptr) {
    CloseHandle(impl_->process);
    impl_->process = nullptr;
  }
  if (impl_->thread != nullptr) {
    CloseHandle(impl_->thread);
    impl_->thread = nullptr;
  }
}

Result<ChildProcess> ChildProcess::spawn(const ProcessOptions& options) {
  if (options.executable.empty()) {
    return Status(ErrCode::InvalidArgument, "child process executable is empty");
  }

  auto impl = std::make_unique<Impl>();
  impl->max_capture = options.max_capture_bytes;
  impl->capture_stdout = options.capture_stdout;
  impl->capture_stderr = options.capture_stderr;

  SECURITY_ATTRIBUTES security{};
  security.nLength = sizeof(security);
  security.bInheritHandle = TRUE;

  HANDLE stdout_write = nullptr;
  HANDLE stderr_write = nullptr;
  if (options.capture_stdout) {
    if (!CreatePipe(&impl->stdout_read, &stdout_write, &security, 0)) {
      return Status(ErrCode::IoError, "cannot create the stdout pipe");
    }
    SetHandleInformation(impl->stdout_read, HANDLE_FLAG_INHERIT, 0);
  }
  if (options.capture_stderr) {
    if (!CreatePipe(&impl->stderr_read, &stderr_write, &security, 0)) {
      if (stdout_write != nullptr) {
        CloseHandle(stdout_write);
      }
      return Status(ErrCode::IoError, "cannot create the stderr pipe");
    }
    SetHandleInformation(impl->stderr_read, HANDLE_FLAG_INHERIT, 0);
  }

  std::string command = quote_argument(options.executable);
  for (const std::string& argument : options.arguments) {
    command.push_back(' ');
    command.append(quote_argument(argument));
  }
  // Build the wide command line once. Calling widen() twice would pair begin()
  // from one temporary with end() from another.
  const std::wstring wide_command = widen(command);
  std::vector<wchar_t> mutable_command(wide_command.begin(), wide_command.end());
  mutable_command.push_back(L'\0');

  STARTUPINFOEXW extended{};
  STARTUPINFOW& startup = extended.StartupInfo;
  startup.cb = sizeof(extended);
  startup.dwFlags = STARTF_USESTDHANDLES;
  startup.hStdInput = GetStdHandle(STD_INPUT_HANDLE);
  startup.hStdOutput = options.capture_stdout ? stdout_write : GetStdHandle(STD_OUTPUT_HANDLE);
  startup.hStdError = options.capture_stderr ? stderr_write : GetStdHandle(STD_ERROR_HANDLE);

  // The child receives its three standard handles and nothing else. Any other
  // inheritable handle of this process, such as an open file or the output pipe
  // of a child being started on another thread, would stay open in the child.
  std::vector<HANDLE> inherited;
  for (HANDLE handle : {startup.hStdInput, startup.hStdOutput, startup.hStdError}) {
    DWORD flags = 0;
    if (handle != nullptr && handle != INVALID_HANDLE_VALUE && GetHandleInformation(handle, &flags) &&
        (flags & HANDLE_FLAG_INHERIT) != 0u &&
        std::find(inherited.begin(), inherited.end(), handle) == inherited.end()) {
      inherited.push_back(handle);
    }
  }
  SIZE_T attribute_bytes = 0;
  InitializeProcThreadAttributeList(nullptr, 1, 0, &attribute_bytes);
  std::vector<std::max_align_t> attribute_storage(attribute_bytes / sizeof(std::max_align_t) + 1);
  const auto attributes = reinterpret_cast<LPPROC_THREAD_ATTRIBUTE_LIST>(attribute_storage.data());
  const bool listed = InitializeProcThreadAttributeList(attributes, 1, 0, &attribute_bytes) != 0;
  const bool limited =
      listed && (inherited.empty() ||
                 UpdateProcThreadAttribute(attributes, 0, PROC_THREAD_ATTRIBUTE_HANDLE_LIST, inherited.data(),
                                           inherited.size() * sizeof(HANDLE), nullptr, nullptr) != 0);
  extended.lpAttributeList = attributes;

  PROCESS_INFORMATION info{};
  const std::wstring working_directory = widen(options.working_directory);
  const BOOL created =
      limited && CreateProcessW(nullptr, mutable_command.data(), nullptr, nullptr,
                                inherited.empty() ? FALSE : TRUE,
                                CREATE_NO_WINDOW | EXTENDED_STARTUPINFO_PRESENT, nullptr,
                                working_directory.empty() ? nullptr : working_directory.c_str(), &startup, &info);
  if (listed) {
    DeleteProcThreadAttributeList(attributes);
  }
  if (stdout_write != nullptr) {
    CloseHandle(stdout_write);
  }
  if (stderr_write != nullptr) {
    CloseHandle(stderr_write);
  }
  if (!created) {
    if (impl->stdout_read != nullptr) {
      CloseHandle(impl->stdout_read);
      impl->stdout_read = nullptr;
    }
    if (impl->stderr_read != nullptr) {
      CloseHandle(impl->stderr_read);
      impl->stderr_read = nullptr;
    }
    return Status(ErrCode::IoError, "CreateProcess failed", options.executable);
  }

  impl->process = info.hProcess;
  impl->thread = info.hThread;

  ChildProcess child;
  child.impl_ = std::move(impl);

  Impl* raw = child.impl_.get();
  if (raw->stdout_read != nullptr) {
    raw->stdout_reader = std::thread([raw, pipe = raw->stdout_read]() {
      read_output(pipe, raw->stop_readers, raw->stdout_ended, raw->mutex, raw->stdout_text, raw->dropped_stdout,
                  raw->max_capture);
    });
  }
  if (raw->stderr_read != nullptr) {
    raw->stderr_reader = std::thread([raw, pipe = raw->stderr_read]() {
      read_output(pipe, raw->stop_readers, raw->stderr_ended, raw->mutex, raw->stderr_text, raw->dropped_stderr,
                  raw->max_capture);
    });
  }
  return child;
}

std::uint32_t ChildProcess::pid() const noexcept {
  if (!impl_ || impl_->process == nullptr) {
    return 0;
  }
  return static_cast<std::uint32_t>(GetProcessId(impl_->process));
}

bool ChildProcess::running() noexcept {
  if (!impl_ || impl_->process == nullptr) {
    return false;
  }
  // The exit code cannot tell: a program may well end with the value that means
  // "still active".
  return WaitForSingleObject(impl_->process, 0) == WAIT_TIMEOUT;
}

Result<int> ChildProcess::wait() {
  if (!impl_ || impl_->process == nullptr) {
    return Status(ErrCode::NotReady, "no child process is attached");
  }
  const DWORD waited = WaitForSingleObject(impl_->process, INFINITE);
  if (waited != WAIT_OBJECT_0) {
    return Status(ErrCode::IoError, "waiting for the child process failed");
  }
  DWORD code = 0;
  if (!GetExitCodeProcess(impl_->process, &code)) {
    return Status(ErrCode::IoError, "reading the child exit code failed");
  }
  impl_->reaped = true;
  impl_->exit_code = static_cast<int>(code);
  // The child has exited, so its stdout writers are closed. Joining the reader
  // threads here cannot deadlock: neither thread takes a lock the waiting thread
  // holds.
  stop_capture();
  return impl_->exit_code;
}

VoidResult ChildProcess::terminate() {
  if (!impl_ || impl_->process == nullptr) {
    return Status(ErrCode::NotReady, "no child process is attached");
  }
  if (!TerminateProcess(impl_->process, 0xDEADu)) {
    const DWORD error = GetLastError();
    if (error != ERROR_ACCESS_DENIED) {
      return Status(ErrCode::IoError, "terminating the child process failed");
    }
  }
  return VoidResult{};
}

void ChildProcess::stop_capture() noexcept {
  if (!impl_) {
    return;
  }
  impl_->stop_readers.store(true, std::memory_order_release);
  end_reader(impl_->stdout_reader, impl_->stdout_read, impl_->stdout_ended);
  end_reader(impl_->stderr_reader, impl_->stderr_read, impl_->stderr_ended);
}

std::string ChildProcess::captured_stdout() const {
  if (!impl_) {
    return {};
  }
  std::lock_guard<std::mutex> guard(impl_->mutex);
  return impl_->stdout_text;
}

std::string ChildProcess::captured_stderr() const {
  if (!impl_) {
    return {};
  }
  std::lock_guard<std::mutex> guard(impl_->mutex);
  return impl_->stderr_text;
}

std::uint64_t ChildProcess::dropped_stdout_bytes() const noexcept {
  if (!impl_) {
    return 0;
  }
  std::lock_guard<std::mutex> guard(impl_->mutex);
  return impl_->dropped_stdout;
}

std::uint64_t ChildProcess::dropped_stderr_bytes() const noexcept {
  if (!impl_) {
    return 0;
  }
  std::lock_guard<std::mutex> guard(impl_->mutex);
  return impl_->dropped_stderr;
}

Result<std::string> ChildProcess::current_executable_path() {
  std::vector<wchar_t> buffer(4096);
  const DWORD written = GetModuleFileNameW(nullptr, buffer.data(), static_cast<DWORD>(buffer.size()));
  if (written == 0 || written >= buffer.size()) {
    return Status(ErrCode::IoError, "cannot determine the current executable path");
  }
  const int needed = WideCharToMultiByte(CP_UTF8, 0, buffer.data(), static_cast<int>(written), nullptr, 0,
                                         nullptr, nullptr);
  std::string out(static_cast<std::size_t>(needed), '\0');
  WideCharToMultiByte(CP_UTF8, 0, buffer.data(), static_cast<int>(written), out.data(), needed, nullptr,
                      nullptr);
  return out;
}

void sleep_micros(Tick micros) noexcept {
  Tick millis = micros / 1000ull + (micros % 1000ull != 0 ? 1 : 0);
  do {
    // One call takes 32 bits, and the largest value would mean "for ever".
    const DWORD step = static_cast<DWORD>(millis < 0x7FFFFFFFull ? millis : 0x7FFFFFFFull);
    Sleep(step);
    millis -= step;
  } while (millis != 0);
}

#else  // POSIX

namespace {

/// A pipe no other child inherits. A copy of the write end in an unrelated child
/// would keep the output of this one open.
[[nodiscard]] bool make_pipe(int (&ends)[2]) {
#if defined(__linux__)
  return ::pipe2(ends, O_CLOEXEC) == 0;
#else
  if (::pipe(ends) != 0) {
    return false;
  }
  (void)::fcntl(ends[0], F_SETFD, FD_CLOEXEC);
  (void)::fcntl(ends[1], F_SETFD, FD_CLOEXEC);
  return true;
#endif
}

void close_end(int& fd) noexcept {
  if (fd >= 0) {
    ::close(fd);
    fd = -1;
  }
}

/// Put \c fd in the place of a standard stream of the child. dup2 clears the
/// close-on-exec mark, except when both are the same descriptor already.
[[nodiscard]] bool install_stream(int fd, int target) {
  if (fd == target) {
    return ::fcntl(fd, F_SETFD, 0) == 0;
  }
  return ::dup2(fd, target) >= 0;
}

/// Read the output of a child until it ends. Once \c stop is set, only what the
/// pipe already holds is still taken.
void read_output(int fd, const std::atomic<bool>& stop, std::mutex& mutex, std::string& text,
                 std::uint64_t& dropped, std::size_t max_capture) {
  std::vector<char> buffer(16384);
  bool stopping = false;
  std::size_t left = 0;
  for (;;) {
    if (!stopping && stop.load(std::memory_order_acquire)) {
      stopping = true;
      int available = 0;
      if (::ioctl(fd, FIONREAD, &available) != 0 || available <= 0) {
        return;
      }
      left = static_cast<std::size_t>(available);
    }
    if (stopping && left == 0) {
      return;
    }
    if (!stopping) {
      pollfd waiting{};
      waiting.fd = fd;
      waiting.events = POLLIN;
      const int ready = ::poll(&waiting, 1, 20);
      if (ready == 0 || (ready < 0 && errno == EINTR)) {
        continue;
      }
      if (ready < 0) {
        return;
      }
    }
    const std::size_t request = stopping && left < buffer.size() ? left : buffer.size();
    const ssize_t count = ::read(fd, buffer.data(), request);
    if (count < 0 && errno == EINTR) {
      continue;
    }
    if (count <= 0) {
      return;
    }
    const std::size_t read = static_cast<std::size_t>(count);
    if (stopping) {
      left -= read;
    }
    std::lock_guard<std::mutex> guard(mutex);
    const std::size_t room = text.size() < max_capture ? max_capture - text.size() : 0;
    const std::size_t keep = read < room ? read : room;
    text.append(buffer.data(), keep);
    dropped += read - keep;
  }
}

/// Wait for a child to end. False when it cannot be waited for.
[[nodiscard]] bool reap(int pid, int& exit_code) {
  int status = 0;
  pid_t result = 0;
  do {
    result = ::waitpid(pid, &status, 0);
  } while (result < 0 && errno == EINTR);
  exit_code = result > 0 && WIFEXITED(status) ? WEXITSTATUS(status) : -1;
  return result > 0;
}

}  // namespace

ChildProcess::ChildProcess() noexcept = default;

struct ChildProcess::Impl {
  int pid{-1};
  int stdout_fd{-1};
  int stderr_fd{-1};
  std::thread stdout_reader{};
  std::thread stderr_reader{};
  mutable std::mutex mutex{};
  std::string stdout_text{};
  std::string stderr_text{};
  std::uint64_t dropped_stdout{0};
  std::uint64_t dropped_stderr{0};
  std::size_t max_capture{4u << 20};
  std::atomic<bool> stop_readers{false};
  int exit_code{0};
  bool reaped{false};
};

ChildProcess::ChildProcess(ChildProcess&& other) noexcept : impl_(std::move(other.impl_)) {}

ChildProcess& ChildProcess::operator=(ChildProcess&& other) noexcept {
  if (this != &other) {
    stop_capture();
    if (impl_ && impl_->pid > 0 && !impl_->reaped) {
      ::kill(impl_->pid, SIGKILL);
      (void)reap(impl_->pid, impl_->exit_code);
    }
    impl_ = std::move(other.impl_);
  }
  return *this;
}

ChildProcess::~ChildProcess() {
  if (!impl_) {
    return;
  }
  if (impl_->pid > 0 && !impl_->reaped) {
    ::kill(impl_->pid, SIGKILL);
    (void)reap(impl_->pid, impl_->exit_code);
  }
  stop_capture();
}

Result<ChildProcess> ChildProcess::spawn(const ProcessOptions& options) {
  if (options.executable.empty()) {
    return Status(ErrCode::InvalidArgument, "child process executable is empty");
  }
  auto impl = std::make_unique<Impl>();
  impl->max_capture = options.max_capture_bytes;


  // Everything the child needs is prepared before the fork. Between fork and
  // exec a child of a threaded program may only make plain system calls: another
  // thread may have held the allocator lock at the moment of the fork.
  std::vector<char*> argv;
  argv.reserve(options.arguments.size() + 2);
  argv.push_back(const_cast<char*>(options.executable.c_str()));
  for (const std::string& argument : options.arguments) {
    argv.push_back(const_cast<char*>(argument.c_str()));
  }
  argv.push_back(nullptr);

  int stdout_pipe[2] = {-1, -1};
  int stderr_pipe[2] = {-1, -1};
  // Closed by a successful exec; otherwise the child reports that it never ran.
  int start_pipe[2] = {-1, -1};
  const auto close_all = [&stdout_pipe, &stderr_pipe, &start_pipe]() {
    for (int* ends : {stdout_pipe, stderr_pipe, start_pipe}) {
      close_end(ends[0]);
      close_end(ends[1]);
    }
  };
  if ((options.capture_stdout && !make_pipe(stdout_pipe)) || (options.capture_stderr && !make_pipe(stderr_pipe)) ||
      !make_pipe(start_pipe)) {
    close_all();
    return Status(ErrCode::IoError, "cannot create the pipes of the child process");
  }

  const pid_t pid = ::fork();
  if (pid < 0) {
    close_all();
    return Status(ErrCode::IoError, "fork failed");
  }
  if (pid == 0) {
    if ((!options.capture_stdout || install_stream(stdout_pipe[1], STDOUT_FILENO)) &&
        (!options.capture_stderr || install_stream(stderr_pipe[1], STDERR_FILENO)) &&
        (options.working_directory.empty() || ::chdir(options.working_directory.c_str()) == 0)) {
      ::execv(options.executable.c_str(), argv.data());
    }
    const char failed = 1;
    const ssize_t reported = ::write(start_pipe[1], &failed, 1);
    ::_exit(reported == 1 ? 127 : 126);
  }

  close_end(stdout_pipe[1]);
  close_end(stderr_pipe[1]);
  close_end(start_pipe[1]);
  char failed = 0;
  ssize_t reported = 0;
  do {
    reported = ::read(start_pipe[0], &failed, 1);
  } while (reported < 0 && errno == EINTR);
  if (reported > 0) {
    int ignored = 0;
    (void)reap(static_cast<int>(pid), ignored);
    close_all();
    return Status(ErrCode::IoError, "cannot start the child process", options.executable);
  }
  close_end(start_pipe[0]);
  impl->stdout_fd = stdout_pipe[0];
  impl->stderr_fd = stderr_pipe[0];
  impl->pid = static_cast<int>(pid);

  ChildProcess child;
  child.impl_ = std::move(impl);
  Impl* raw = child.impl_.get();
  if (options.capture_stdout) {
    raw->stdout_reader = std::thread([raw, fd = raw->stdout_fd]() {
      read_output(fd, raw->stop_readers, raw->mutex, raw->stdout_text, raw->dropped_stdout, raw->max_capture);
    });
  }
  if (options.capture_stderr) {
    raw->stderr_reader = std::thread([raw, fd = raw->stderr_fd]() {
      read_output(fd, raw->stop_readers, raw->mutex, raw->stderr_text, raw->dropped_stderr, raw->max_capture);
    });
  }
  return child;
}

std::uint32_t ChildProcess::pid() const noexcept {
  return impl_ ? static_cast<std::uint32_t>(impl_->pid) : 0;
}

bool ChildProcess::running() noexcept {
  if (!impl_ || impl_->pid <= 0 || impl_->reaped) {
    return false;
  }
  int status = 0;
  const pid_t result = ::waitpid(impl_->pid, &status, WNOHANG);
  if (result == 0 || (result < 0 && errno == EINTR)) {
    return true;
  }
  impl_->reaped = true;
  impl_->exit_code = result > 0 && WIFEXITED(status) ? WEXITSTATUS(status) : -1;
  return false;
}

Result<int> ChildProcess::wait() {
  if (!impl_ || impl_->pid <= 0) {
    return Status(ErrCode::NotReady, "no child process is attached");
  }
  if (!impl_->reaped) {
    if (!reap(impl_->pid, impl_->exit_code)) {
      return Status(ErrCode::IoError, "waitpid failed");
    }
    impl_->reaped = true;
  }
  stop_capture();
  return impl_->exit_code;
}

VoidResult ChildProcess::terminate() {
  if (!impl_ || impl_->pid <= 0) {
    return Status(ErrCode::NotReady, "no child process is attached");
  }
  // The number of a child that was waited for may already belong to another
  // process.
  if (!impl_->reaped) {
    ::kill(impl_->pid, SIGKILL);
  }
  return VoidResult{};
}

void ChildProcess::stop_capture() noexcept {
  if (!impl_) {
    return;
  }
  impl_->stop_readers.store(true, std::memory_order_release);
  if (impl_->stdout_reader.joinable()) {
    impl_->stdout_reader.join();
  }
  if (impl_->stderr_reader.joinable()) {
    impl_->stderr_reader.join();
  }
  if (impl_->stdout_fd >= 0) {
    ::close(impl_->stdout_fd);
    impl_->stdout_fd = -1;
  }
  if (impl_->stderr_fd >= 0) {
    ::close(impl_->stderr_fd);
    impl_->stderr_fd = -1;
  }
}

std::string ChildProcess::captured_stdout() const {
  if (!impl_) {
    return {};
  }
  std::lock_guard<std::mutex> guard(impl_->mutex);
  return impl_->stdout_text;
}

std::string ChildProcess::captured_stderr() const {
  if (!impl_) {
    return {};
  }
  std::lock_guard<std::mutex> guard(impl_->mutex);
  return impl_->stderr_text;
}

std::uint64_t ChildProcess::dropped_stdout_bytes() const noexcept {
  if (!impl_) {
    return 0;
  }
  std::lock_guard<std::mutex> guard(impl_->mutex);
  return impl_->dropped_stdout;
}
std::uint64_t ChildProcess::dropped_stderr_bytes() const noexcept {
  if (!impl_) {
    return 0;
  }
  std::lock_guard<std::mutex> guard(impl_->mutex);
  return impl_->dropped_stderr;
}

Result<std::string> ChildProcess::current_executable_path() {
  std::vector<char> buffer(4096);
  const ssize_t count = ::readlink("/proc/self/exe", buffer.data(), buffer.size() - 1);
  if (count <= 0) {
    return Status(ErrCode::IoError, "cannot determine the current executable path");
  }
  return std::string(buffer.data(), static_cast<std::size_t>(count));
}

void sleep_micros(Tick micros) noexcept {
  timespec left{};
  left.tv_sec = static_cast<time_t>(micros / 1000000ull);
  left.tv_nsec = static_cast<long>((micros % 1000000ull) * 1000ull);
  while (::nanosleep(&left, &left) != 0 && errno == EINTR) {
  }
}

#endif

}  // namespace ncf
