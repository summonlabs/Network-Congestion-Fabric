// Network Congestion Fabric
// Copyright 2026 Summon Software Labs
// SPDX-License-Identifier: Apache-2.0

#include "internal/io.hpp"

#include <cerrno>
#include <cstdio>
#include <string>
#include <system_error>
#include <vector>

#if defined(_WIN32)
#include <io.h>
#include <windows.h>
#else
#include <fcntl.h>
#include <sys/file.h>
#include <sys/stat.h>
#include <unistd.h>
#endif

namespace ncf::internal {

namespace {

#if defined(_WIN32)
/// One byte at an offset no journal can reach.
constexpr DWORD kLockOffsetHigh = 0x40000000u;

[[nodiscard]] HANDLE stream_handle(std::FILE* file) noexcept {
  return reinterpret_cast<HANDLE>(_get_osfhandle(_fileno(file)));
}
#endif

}  // namespace

std::string path_text(const std::filesystem::path& path) {
  const std::u8string text = path.u8string();
  return std::string(reinterpret_cast<const char*>(text.data()), text.size());
}

std::FILE* open_file(const std::filesystem::path& path, const char* mode) noexcept {
#if defined(_WIN32)
  wchar_t wide_mode[8]{};
  for (std::size_t index = 0; index + 1 < 8 && mode[index] != '\0'; ++index) {
    wide_mode[index] = static_cast<wchar_t>(mode[index]);
  }
  return _wfopen(path.c_str(), wide_mode);
#else
  return std::fopen(path.c_str(), mode);
#endif
}

Result<bool> file_exists(const std::filesystem::path& path) {
#if defined(_WIN32)
  if (GetFileAttributesW(path.c_str()) != INVALID_FILE_ATTRIBUTES) {
    return true;
  }
  const DWORD code = GetLastError();
  if (code == ERROR_FILE_NOT_FOUND || code == ERROR_PATH_NOT_FOUND) {
    return false;
  }
  return Status(ErrCode::IoError, "cannot examine the file", path_text(path));
#else
  std::error_code error;
  const std::filesystem::file_status status = std::filesystem::status(path, error);
  if (status.type() == std::filesystem::file_type::not_found) {
    return false;
  }
  if (error) {
    return Status(ErrCode::IoError, "cannot examine the file", path_text(path));
  }
  return true;
#endif
}

VoidResult lock_stream(std::FILE* file, bool exclusive) {
  if (file == nullptr) {
    return Status(ErrCode::InvalidArgument, "lock on a null stream");
  }
#if defined(_WIN32)
  OVERLAPPED region{};
  region.OffsetHigh = kLockOffsetHigh;
  const DWORD flags = exclusive ? static_cast<DWORD>(LOCKFILE_EXCLUSIVE_LOCK) : 0u;
  if (LockFileEx(stream_handle(file), flags, 0, 1, 0, &region) == 0) {
    return Status(ErrCode::IoError, "cannot lock the file");
  }
#else
  int result = -1;
  do {
    result = ::flock(::fileno(file), exclusive ? LOCK_EX : LOCK_SH);
  } while (result != 0 && errno == EINTR);
  if (result != 0) {
    return Status(ErrCode::IoError, "cannot lock the file");
  }
#endif
  return VoidResult{};
}

void unlock_stream(std::FILE* file) noexcept {
  if (file == nullptr) {
    return;
  }
#if defined(_WIN32)
  OVERLAPPED region{};
  region.OffsetHigh = kLockOffsetHigh;
  (void)UnlockFileEx(stream_handle(file), 0, 1, 0, &region);
#else
  (void)::flock(::fileno(file), LOCK_UN);
#endif
}

VoidResult read_start(std::FILE* file, std::span<std::byte> out) {
  if (file == nullptr) {
    return Status(ErrCode::InvalidArgument, "read on a null stream");
  }
#if defined(_WIN32)
  OVERLAPPED start{};
  DWORD received = 0;
  const bool complete = ReadFile(stream_handle(file), out.data(), static_cast<DWORD>(out.size()), &received,
                                 &start) != 0 &&
                        received == out.size();
#else
  const bool complete = ::pread(::fileno(file), out.data(), out.size(), 0) == static_cast<ssize_t>(out.size());
#endif
  if (!complete) {
    return Status(ErrCode::IoError, "cannot read the start of the file");
  }
  return VoidResult{};
}

VoidResult sync_directory(const std::filesystem::path& directory) {
#if defined(_WIN32)
  // The file system journals directory entries; replacements are written through.
  (void)directory;
#else
  const int descriptor = ::open(directory.empty() ? "." : directory.c_str(), O_RDONLY | O_DIRECTORY);
  if (descriptor < 0) {
    return Status(ErrCode::IoError, "cannot open the directory for flush", path_text(directory));
  }
  // EINVAL: the file system has no separate flush for directories.
  const bool flushed = ::fsync(descriptor) == 0 || errno == EINVAL;
  ::close(descriptor);
  if (!flushed) {
    return Status(ErrCode::IoError, "flush of the directory failed", path_text(directory));
  }
#endif
  return VoidResult{};
}

VoidResult flush_stream(std::FILE* file, bool sync) {
  if (file == nullptr) {
    return Status(ErrCode::InvalidArgument, "flush on a null stream");
  }
  if (std::fflush(file) != 0) {
    return Status(ErrCode::IoError, "fflush failed");
  }
  if (!sync) {
    return VoidResult{};
  }
#if defined(_WIN32)
  const int descriptor = _fileno(file);
  if (descriptor < 0) {
    return Status(ErrCode::IoError, "stream has no file descriptor");
  }
  if (_commit(descriptor) != 0) {
    return Status(ErrCode::IoError, "flush to stable storage failed");
  }
#else
  const int descriptor = ::fileno(file);
  if (descriptor < 0) {
    return Status(ErrCode::IoError, "stream has no file descriptor");
  }
  if (::fsync(descriptor) != 0) {
    return Status(ErrCode::IoError, "flush to stable storage failed");
  }
#endif
  return VoidResult{};
}

VoidResult flush_path(const std::filesystem::path& path, bool sync) {
  // Windows flushes only a file that is open for writing.
  std::FILE* file = open_file(path, "r+b");
  if (file == nullptr) {
    return Status(ErrCode::IoError, "cannot open file for flush", path_text(path));
  }
  const VoidResult result = flush_stream(file, sync);
  std::fclose(file);
  return result;
}

Result<std::uint64_t> stream_size(std::FILE* file) {
  if (file == nullptr) {
    return Status(ErrCode::InvalidArgument, "size on a null stream");
  }
#if defined(_WIN32)
  const long long end = _filelengthi64(_fileno(file));
  if (end < 0) {
    return Status(ErrCode::IoError, "cannot determine the file size");
  }
#else
  struct stat information {};
  if (::fstat(::fileno(file), &information) != 0) {
    return Status(ErrCode::IoError, "cannot determine the file size");
  }
  const off_t end = information.st_size;
#endif
  return static_cast<std::uint64_t>(end);
}

VoidResult seek_stream(std::FILE* file, std::uint64_t offset) {
  if (file == nullptr) {
    return Status(ErrCode::InvalidArgument, "seek on a null stream");
  }
#if defined(_WIN32)
  if (_fseeki64(file, static_cast<long long>(offset), SEEK_SET) != 0) {
    return Status(ErrCode::IoError, "seek failed");
  }
#else
  if (::fseeko(file, static_cast<off_t>(offset), SEEK_SET) != 0) {
    return Status(ErrCode::IoError, "seek failed");
  }
#endif
  return VoidResult{};
}

Result<std::vector<std::byte>> read_file(const std::filesystem::path& path, std::uint64_t max_bytes) {
  std::FILE* file = open_file(path, "rb");
  if (file == nullptr) {
    // Only a name that does not exist is "not found". A file that is there but
    // cannot be opened must never pass for a missing one.
    const bool missing = errno == ENOENT;
    return Status(missing ? ErrCode::NotFound : ErrCode::IoError, "cannot open file for reading",
                  path_text(path));
  }
  const Result<std::uint64_t> size = stream_size(file);
  if (!size.ok()) {
    std::fclose(file);
    return size.status();
  }
  if (size.value() > max_bytes) {
    std::fclose(file);
    return Status(ErrCode::Oversized, "file exceeds the permitted size", path_text(path));
  }
  std::vector<std::byte> bytes(static_cast<std::size_t>(size.value()));
  if (!bytes.empty()) {
    const std::size_t read = std::fread(bytes.data(), 1, bytes.size(), file);
    if (read != bytes.size()) {
      const bool failed = std::ferror(file) != 0;
      std::fclose(file);
      if (failed) {
        return Status(ErrCode::IoError, "reading the file failed", path_text(path));
      }
      return Status(ErrCode::Truncated, "file ended before its recorded size", path_text(path));
    }
  }
  std::fclose(file);
  return bytes;
}

VoidResult write_file(const std::filesystem::path& path, std::span<const std::byte> bytes, bool sync) {
  std::FILE* file = open_file(path, "wb");
  if (file == nullptr) {
    return Status(ErrCode::IoError, "cannot open file for writing", path_text(path));
  }
  if (!bytes.empty()) {
    const std::size_t written = std::fwrite(bytes.data(), 1, bytes.size(), file);
    if (written != bytes.size()) {
      std::fclose(file);
      return Status(ErrCode::IoError, "short write", path_text(path));
    }
  }
  const VoidResult flushed = flush_stream(file, sync);
  std::fclose(file);
  return flushed;
}

}  // namespace ncf::internal
