// Network Congestion Fabric
// Copyright 2026 Summon Software Labs
// SPDX-License-Identifier: Apache-2.0

#ifndef NCF_INTERNAL_IO_HPP
#define NCF_INTERNAL_IO_HPP

#include <cstddef>
#include <cstdint>
#include <cstdio>
#include <filesystem>
#include <span>
#include <string>
#include <vector>

#include "ncf/core/result.hpp"

namespace ncf::internal {

/// A path as UTF-8 text for messages. Works for every name, also for one the
/// system code page cannot express.
[[nodiscard]] std::string path_text(const std::filesystem::path& path);

/// fopen() for any path. On failure errno holds the reason; ENOENT is the only
/// one that means the file does not exist.
[[nodiscard]] std::FILE* open_file(const std::filesystem::path& path, const char* mode) noexcept;

/// Whether a file exists. A name that cannot be examined is an error, never "no".
[[nodiscard]] Result<bool> file_exists(const std::filesystem::path& path);

/// Wait for the lock that keeps other stores off the same file. The lock lies
/// outside the content, so it never disturbs reading or writing.
[[nodiscard]] VoidResult lock_stream(std::FILE* file, bool exclusive);
void unlock_stream(std::FILE* file) noexcept;

/// Fill \c out from the start of the file. Moves the stream position.
[[nodiscard]] VoidResult read_start(std::FILE* file, std::span<std::byte> out);

/// Make a created or replaced directory entry durable.
[[nodiscard]] VoidResult sync_directory(const std::filesystem::path& directory);

/// Flush a stdio stream. When sync is true the call does not return until the
/// bytes are on stable storage.
[[nodiscard]] VoidResult flush_stream(std::FILE* file, bool sync);

/// Flush a file by path.
[[nodiscard]] VoidResult flush_path(const std::filesystem::path& path, bool sync);

/// Size of the file behind an open stream in bytes, without disturbing the
/// stream position.
[[nodiscard]] Result<std::uint64_t> stream_size(std::FILE* file);

/// Seek an open stream to an absolute byte offset.
[[nodiscard]] VoidResult seek_stream(std::FILE* file, std::uint64_t offset);

/// Read an entire file into memory, refusing files larger than max_bytes.
[[nodiscard]] Result<std::vector<std::byte>> read_file(const std::filesystem::path& path, std::uint64_t max_bytes);

/// Write \c bytes to \c path, replacing any existing file, then flush.
[[nodiscard]] VoidResult write_file(const std::filesystem::path& path, std::span<const std::byte> bytes, bool sync);

}  // namespace ncf::internal

#endif  // NCF_INTERNAL_IO_HPP
