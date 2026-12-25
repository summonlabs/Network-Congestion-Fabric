// Network Congestion Fabric
// Copyright 2026 Summon Software Labs
// SPDX-License-Identifier: Apache-2.0

// What README.md, docs/LIMITS.md and the headers promise about durable state.

#include "framework.hpp"
#include "support.hpp"

#include <algorithm>
#include <array>
#include <cstdint>
#include <filesystem>
#include <set>
#include <string>
#include <thread>
#include <utility>
#include <vector>

#include "ncf/core/crc32c.hpp"
#include "ncf/durability/codec.hpp"
#include "ncf/durability/journal.hpp"
#include "ncf/durability/snapshot.hpp"
#include "ncf/durability/store.hpp"

#if defined(_WIN32)
#ifndef NOMINMAX
#define NOMINMAX
#endif
#include <windows.h>
#include <winioctl.h>
#else
#include <csignal>
#include <sys/resource.h>
#include <sys/stat.h>
#include <unistd.h>
#endif

using namespace ncf;
using namespace ncf::test;

namespace {

/// Size of a commit record: header, mutation kind, payload checksum.
constexpr std::size_t kCommitRecordSize = kRecordHeaderSize + 6;
/// Size of an intent record: header, mutation kind, attempt, tick.
constexpr std::size_t kIntentRecordSize = kRecordHeaderSize + 18;

[[nodiscard]] MutationStamp stamp(std::uint64_t attempt = 1, std::uint64_t epoch = 1, std::uint64_t generation = 1) {
  MutationStamp value;
  value.epoch = EpochId::from_value(epoch);
  value.generation = AuthorityGeneration::from_value(generation);
  value.attempt = AttemptId::from_value(attempt);
  value.provenance = ProvenanceId::from_value(2);
  value.tick = 1000;
  return value;
}

[[nodiscard]] DomainState domain(std::uint64_t id, CongestionState state = CongestionState::Congested) {
  DomainState value;
  value.domain = DomainId::from_value(id);
  value.state = state;
  return value;
}

[[nodiscard]] FenceRecord fence(std::uint64_t id, std::uint64_t publisher) {
  FenceRecord value;
  value.id = FenceId::from_value(id);
  value.epoch = EpochId::from_value(1);
  value.publisher = PublisherId::from_value(publisher);
  value.boot = BootId::from_value(publisher * 10);
  value.reason = FenceReason::Manual;
  return value;
}

[[nodiscard]] HistoryEntry history(std::uint64_t tick) {
  HistoryEntry value;
  value.domain = DomainId::from_value(1);
  value.from = CongestionState::Watch;
  value.to = CongestionState::Congested;
  value.tick = tick;
  value.reason = "contract";
  return value;
}

[[nodiscard]] Result<Store> open_store(const std::filesystem::path& directory, StoreReplay& report,
                                       const StoreOptions& options = {}) {
  return Store::open(directory, options, report);
}

[[nodiscard]] Result<Store> open_store(const std::filesystem::path& directory) {
  StoreReplay report;
  return open_store(directory, report);
}

[[nodiscard]] bool has_domain(const Store& store, std::uint64_t id) {
  return store.document().find_domain(DomainId::from_value(id)) != nullptr;
}

[[nodiscard]] std::size_t ambiguous_attempts(const Store& store) {
  const std::vector<AttemptRecord>& attempts = store.document().attempts;
  return static_cast<std::size_t>(std::count_if(attempts.begin(), attempts.end(), [](const AttemptRecord& record) {
    return record.state == AttemptState::Ambiguous;
  }));
}

/// What a crash between the payload and the commit record leaves behind.
void drop_last_commit(const std::filesystem::path& journal) {
  std::vector<std::byte> bytes = slurp(journal);
  if (bytes.size() > kCommitRecordSize) {
    bytes.resize(bytes.size() - kCommitRecordSize);
    spit(journal, bytes);
  }
}

[[nodiscard]] std::vector<std::byte> framed(MutationKind kind, const std::vector<std::byte>& body) {
  ByteWriter writer;
  writer.u16(static_cast<std::uint16_t>(kind));
  writer.raw(body);
  return std::move(writer).take();
}

/// Lets writes to a file fail from an offset on, as a full disk does.
class WriteBarrier {
 public:
  WriteBarrier(const std::filesystem::path& path, std::uint64_t offset) {
#if defined(_WIN32)
    handle_ = CreateFileW(path.c_str(), GENERIC_READ, FILE_SHARE_READ | FILE_SHARE_WRITE, nullptr, OPEN_EXISTING,
                          FILE_ATTRIBUTE_NORMAL, nullptr);
    OVERLAPPED start{};
    start.Offset = static_cast<DWORD>(offset & 0xFFFFFFFFu);
    start.OffsetHigh = static_cast<DWORD>(offset >> 32);
    active_ = handle_ != INVALID_HANDLE_VALUE &&
              LockFileEx(handle_, LOCKFILE_EXCLUSIVE_LOCK | LOCKFILE_FAIL_IMMEDIATELY, 0, 1u << 30, 0, &start) != 0;
#else
    (void)path;
    handler_ = std::signal(SIGXFSZ, SIG_IGN);
    struct rlimit limit {};
    active_ = ::getrlimit(RLIMIT_FSIZE, &previous_) == 0;
    limit = previous_;
    limit.rlim_cur = static_cast<rlim_t>(offset);
    active_ = active_ && ::setrlimit(RLIMIT_FSIZE, &limit) == 0;
#endif
  }
  WriteBarrier(const WriteBarrier&) = delete;
  WriteBarrier& operator=(const WriteBarrier&) = delete;
  ~WriteBarrier() {
#if defined(_WIN32)
    if (handle_ != INVALID_HANDLE_VALUE) {
      CloseHandle(handle_);
    }
#else
    (void)::setrlimit(RLIMIT_FSIZE, &previous_);
    (void)std::signal(SIGXFSZ, handler_);
#endif
  }
  [[nodiscard]] bool active() const noexcept { return active_; }

 private:
  bool active_{false};
#if defined(_WIN32)
  HANDLE handle_{INVALID_HANDLE_VALUE};
#else
  struct rlimit previous_ {};
  void (*handler_)(int){nullptr};
#endif
};

/// Keeps a file in place while nobody else can open it.
class Unreadable {
 public:
  explicit Unreadable(const std::filesystem::path& path) {
#if defined(_WIN32)
    handle_ = CreateFileW(path.c_str(), GENERIC_READ, 0, nullptr, OPEN_EXISTING, FILE_ATTRIBUTE_NORMAL, nullptr);
    active_ = handle_ != INVALID_HANDLE_VALUE;
#else
    path_ = path;
    active_ = ::geteuid() != 0 && ::chmod(path.c_str(), 0) == 0;
#endif
  }
  Unreadable(const Unreadable&) = delete;
  Unreadable& operator=(const Unreadable&) = delete;
  ~Unreadable() {
#if defined(_WIN32)
    if (handle_ != INVALID_HANDLE_VALUE) {
      CloseHandle(handle_);
    }
#else
    (void)::chmod(path_.c_str(), S_IRUSR | S_IWUSR);
#endif
  }
  [[nodiscard]] bool active() const noexcept { return active_; }

 private:
  bool active_{false};
#if defined(_WIN32)
  HANDLE handle_{INVALID_HANDLE_VALUE};
#else
  std::filesystem::path path_{};
#endif
};

/// Create a file of the given size that occupies no disk space.
[[nodiscard]] bool make_sparse_file(const std::filesystem::path& path, std::uint64_t size) {
#if defined(_WIN32)
  const HANDLE handle = CreateFileW(path.c_str(), GENERIC_READ | GENERIC_WRITE, 0, nullptr, CREATE_NEW,
                                    FILE_ATTRIBUTE_NORMAL, nullptr);
  if (handle == INVALID_HANDLE_VALUE) {
    return false;
  }
  DWORD returned = 0;
  LARGE_INTEGER end{};
  end.QuadPart = static_cast<LONGLONG>(size);
  const bool made = DeviceIoControl(handle, FSCTL_SET_SPARSE, nullptr, 0, nullptr, 0, &returned, nullptr) != 0 &&
                    SetFilePointerEx(handle, end, nullptr, FILE_BEGIN) != 0 && SetEndOfFile(handle) != 0;
  CloseHandle(handle);
  return made;
#else
  spit(path, {});
  std::error_code error;
  std::filesystem::resize_file(path, size, error);
  return !error;
#endif
}

}  // namespace

// ---------------------------------------------------------------------------
// Journal and commit protocol
// ---------------------------------------------------------------------------

NCF_TEST(contract_storage_torn_first_record_is_cut) {
  TempDir directory("first-record");
  {
    Result<Store> store = open_store(directory.path());
    NCF_REQUIRE(store.ok());
    NCF_REQUIRE(store.value().put_domain_state(domain(1), stamp()).ok());
  }
  // The process died while it wrote the very first record.
  std::vector<std::byte> bytes = slurp(directory.file("ncf.journal"));
  bytes.resize(30);
  spit(directory.file("ncf.journal"), bytes);
  {
    StoreReplay report;
    Result<Store> store = open_store(directory.path(), report);
    NCF_REQUIRE(store.ok());
    NCF_CHECK(report.journal_status == ReplayStatus::TruncatedTail);
    NCF_CHECK_EQ(report.torn_bytes, 30ull);
    NCF_CHECK(report.journal_truncated);
    NCF_REQUIRE(store.value().put_domain_state(domain(2), stamp()).ok());
  }
  StoreReplay report;
  const Result<Store> store = open_store(directory.path(), report);
  NCF_REQUIRE(store.ok());
  NCF_CHECK(has_domain(store.value(), 2));
  NCF_CHECK(!report.integrity_failure);
}

NCF_TEST(contract_storage_tail_that_never_reached_the_disk_is_torn) {
  TempDir directory("zero-tail");
  {
    Result<Store> store = open_store(directory.path());
    NCF_REQUIRE(store.ok());
    NCF_REQUIRE(store.value().put_domain_state(domain(1), stamp()).ok());
  }
  // After a power cut a file can have grown for an append without its bytes.
  std::vector<std::byte> bytes = slurp(directory.file("ncf.journal"));
  bytes.resize(bytes.size() + 200, std::byte{0});
  spit(directory.file("ncf.journal"), bytes);
  StoreReplay report;
  Result<Store> store = open_store(directory.path(), report);
  NCF_REQUIRE(store.ok());
  NCF_CHECK(report.journal_status == ReplayStatus::TruncatedTail);
  NCF_CHECK_EQ(report.torn_bytes, 200ull);
  NCF_CHECK(has_domain(store.value(), 1));
}

NCF_TEST(contract_storage_failed_write_does_not_damage_later_commits) {
  TempDir directory("failed-write");
  CongestionPolicy large = make_default_policy();
  for (std::uint64_t index = 1; index <= 2000; ++index) {
    large.contradiction.priority_order.push_back(PublisherId::from_value(index));
  }
  {
    Result<Store> store = open_store(directory.path());
    NCF_REQUIRE(store.ok());
    NCF_REQUIRE(store.value().put_domain_state(domain(1), stamp()).ok());
    {
      // The disk is full in the middle of the payload record.
      const std::uint64_t size = std::filesystem::file_size(directory.file("ncf.journal"));
      const WriteBarrier barrier(directory.file("ncf.journal"), size + kIntentRecordSize + 5000);
      NCF_REQUIRE(barrier.active());
      NCF_CHECK(!store.value().set_policy(large, stamp()).ok());
      NCF_CHECK(!store.value().document().has_policy);
    }
    NCF_REQUIRE(store.value().put_domain_state(domain(2), stamp()).ok());
  }
  StoreReplay report;
  const Result<Store> store = open_store(directory.path(), report);
  NCF_REQUIRE(store.ok());
  NCF_CHECK(has_domain(store.value(), 1));
  NCF_CHECK(has_domain(store.value(), 2));
  NCF_CHECK(!store.value().document().has_policy);
  NCF_CHECK(!report.integrity_failure);
}

NCF_TEST(contract_storage_unfinished_attempt_is_known_to_every_later_boot) {
  TempDir directory("ambiguous");
  {
    Result<Store> store = open_store(directory.path());
    NCF_REQUIRE(store.ok());
    NCF_REQUIRE(store.value().put_domain_state(domain(1), stamp()).ok());
    NCF_REQUIRE(store.value().put_domain_state(domain(9), stamp()).ok());
  }
  drop_last_commit(directory.file("ncf.journal"));
  {
    Result<Store> store = open_store(directory.path());
    NCF_REQUIRE(store.ok());
    NCF_CHECK_EQ(ambiguous_attempts(store.value()), static_cast<std::size_t>(1));
    NCF_REQUIRE(store.value().put_domain_state(domain(2), stamp()).ok());
  }
  const Result<Store> store = open_store(directory.path());
  NCF_REQUIRE(store.ok());
  NCF_CHECK_EQ(ambiguous_attempts(store.value()), static_cast<std::size_t>(1));
  NCF_CHECK(!has_domain(store.value(), 9));
  NCF_CHECK(has_domain(store.value(), 2));
}

NCF_TEST(contract_storage_unfinished_attempt_keeps_its_identity) {
  TempDir directory("ambiguous-identity");
  {
    Result<Store> store = open_store(directory.path());
    NCF_REQUIRE(store.ok());
    NCF_REQUIRE(store.value().put_domain_state(domain(1), stamp(77, 3, 4)).ok());
  }
  drop_last_commit(directory.file("ncf.journal"));
  const Result<Store> store = open_store(directory.path());
  NCF_REQUIRE(store.ok());
  NCF_REQUIRE(store.value().document().attempts.size() == 1);
  const AttemptRecord& attempt = store.value().document().attempts[0];
  NCF_CHECK_EQ(attempt.attempt.value(), 77ull);
  NCF_CHECK_EQ(attempt.epoch.value(), 3ull);
  NCF_CHECK_EQ(attempt.generation.value(), 4ull);
  NCF_CHECK_EQ(attempt.recorded_tick, 1000ull);
}

NCF_TEST(contract_storage_crash_between_snapshot_and_rebase_repeats_nothing) {
  TempDir directory("half-checkpoint");
  {
    Result<Store> store = open_store(directory.path());
    NCF_REQUIRE(store.ok());
    NCF_REQUIRE(store.value().append_history(history(5), stamp()).ok());
    NCF_REQUIRE(store.value().put_domain_state(domain(9), stamp()).ok());
  }
  drop_last_commit(directory.file("ncf.journal"));
  std::vector<std::byte> journal;
  {
    Result<Store> store = open_store(directory.path());
    NCF_REQUIRE(store.ok());
    journal = slurp(directory.file("ncf.journal"));
    NCF_REQUIRE(store.value().checkpoint().ok());
  }
  // The new snapshot is in place, the journal was not yet rebased.
  spit(directory.file("ncf.journal"), journal);
  const Result<Store> store = open_store(directory.path());
  NCF_REQUIRE(store.ok());
  NCF_CHECK_EQ(ambiguous_attempts(store.value()), static_cast<std::size_t>(1));
  NCF_CHECK_EQ(store.value().document().history.size(), static_cast<std::size_t>(1));
}

NCF_TEST(contract_storage_commit_must_carry_the_checksum_of_its_payload) {
  TempDir directory("commit-checksum");
  {
    Result<Journal> journal = Journal::open(directory.file("ncf.journal"), JournalOptions{});
    NCF_REQUIRE(journal.ok());
    const Result<std::vector<std::byte>> body = Store::encode_domain_state(domain(9));
    NCF_REQUIRE(body.ok());
    const std::vector<std::byte> payload = framed(MutationKind::DomainState, body.value());
    ByteWriter intent;
    intent.u16(static_cast<std::uint16_t>(MutationKind::DomainState));
    intent.u64(1);
    intent.u64(1000);
    ByteWriter commit;
    commit.u16(static_cast<std::uint16_t>(MutationKind::DomainState));
    commit.u32(crc32c(payload) ^ 1u);
    const EpochId epoch = EpochId::from_value(1);
    const TransactionId transaction = TransactionId::from_value(1);
    NCF_REQUIRE(journal.value().append(RecordType::Intent, epoch, 1, transaction, intent.data()).ok());
    NCF_REQUIRE(journal.value().append(RecordType::Payload, epoch, 1, transaction, payload).ok());
    NCF_REQUIRE(journal.value().append(RecordType::Commit, epoch, 1, transaction, commit.data()).ok());
  }
  StoreReplay report;
  const Result<Store> store = open_store(directory.path(), report);
  NCF_REQUIRE(store.ok());
  NCF_CHECK(!has_domain(store.value(), 9));
  NCF_CHECK(report.records_rejected > 0);
  NCF_CHECK(report.integrity_failure);
}

NCF_TEST(contract_storage_append_returns_with_the_bytes_in_the_file) {
  TempDir directory("unsynced");
  JournalOptions options;
  options.sync_on_append = false;
  Result<Journal> journal = Journal::open(directory.file("ncf.journal"), options);
  NCF_REQUIRE(journal.ok());
  NCF_REQUIRE(journal.value()
                  .append(RecordType::Payload, EpochId::from_value(1), 1, TransactionId::from_value(1),
                          std::vector<std::byte>(10, std::byte{7}))
                  .ok());
  NCF_CHECK_EQ(slurp(directory.file("ncf.journal")).size(), kRecordHeaderSize + 10);
}

NCF_TEST(contract_storage_journal_opens_beyond_two_gibibytes) {
  TempDir directory("large-journal");
  const std::uint64_t size = 3ull << 30;
  NCF_REQUIRE(size < limits::kMaxJournalBytes);
  NCF_REQUIRE(make_sparse_file(directory.file("ncf.journal"), size));
  JournalOptions options;
  options.read_only = true;
  const Result<Journal> journal = Journal::open(directory.file("ncf.journal"), options);
  NCF_REQUIRE(journal.ok());
  NCF_CHECK_EQ(journal.value().size(), size);
}

// ---------------------------------------------------------------------------
// Snapshot and checkpoint
// ---------------------------------------------------------------------------

NCF_TEST(contract_storage_damaged_snapshot_is_refused_in_full) {
  TempDir directory("partial-snapshot");
  const Result<std::vector<std::byte>> body = Store::encode_domain_state(domain(1));
  NCF_REQUIRE(body.ok());
  std::vector<JournalRecord> records(2);
  records[0].payload = framed(MutationKind::DomainState, body.value());
  records[1].payload = framed(MutationKind::DomainState, std::vector<std::byte>(body.value().size(), std::byte{0}));
  SnapshotHeader header;
  header.epoch = 4;
  header.last_sequence = 7;
  NCF_REQUIRE(write_snapshot(directory.file("ncf.snapshot"), header, records, SnapshotOptions{}).ok());

  StoreOptions strict;
  strict.tolerate_corrupt_snapshot = false;
  StoreReplay strict_report;
  NCF_CHECK(!open_store(directory.path(), strict_report, strict).ok());
  NCF_CHECK(strict_report.snapshot_corrupt);

  StoreReplay report;
  const Result<Store> store = open_store(directory.path(), report);
  NCF_REQUIRE(store.ok());
  NCF_CHECK(report.snapshot_corrupt);
  NCF_CHECK(store.value().document().domains.empty());
}

NCF_TEST(contract_storage_unreadable_snapshot_is_not_a_missing_one) {
  TempDir directory("unreadable-snapshot");
  {
    Result<Store> store = open_store(directory.path());
    NCF_REQUIRE(store.ok());
    NCF_REQUIRE(store.value().put_domain_state(domain(1), stamp()).ok());
    NCF_REQUIRE(store.value().checkpoint().ok());
  }
  {
    const Unreadable held(directory.file("ncf.snapshot"));
    if (held.active()) {
      NCF_CHECK(!open_store(directory.path()).ok());
    }
  }
  const Result<Store> store = open_store(directory.path());
  NCF_REQUIRE(store.ok());
  NCF_CHECK(has_domain(store.value(), 1));
}

NCF_TEST(contract_storage_snapshot_of_another_version_is_not_replaced) {
  TempDir directory("newer-snapshot");
  {
    Result<Store> store = open_store(directory.path());
    NCF_REQUIRE(store.ok());
    NCF_REQUIRE(store.value().put_domain_state(domain(1), stamp()).ok());
    NCF_REQUIRE(store.value().checkpoint().ok());
  }
  std::vector<std::byte> bytes = slurp(directory.file("ncf.snapshot"));
  NCF_REQUIRE(bytes.size() > kSnapshotHeaderSize);
  SnapshotHeader header = decode_snapshot_header(
      std::span<const std::byte, kSnapshotHeaderSize>(bytes.data(), kSnapshotHeaderSize));
  header.format = static_cast<std::uint16_t>(kFormatVersion + 1);
  header.header_crc = header.computed_header_crc();
  std::array<std::byte, kSnapshotHeaderSize> storage{};
  const std::span<const std::byte, kSnapshotHeaderSize> encoded = encode_snapshot_header(header, storage);
  std::copy(encoded.begin(), encoded.end(), bytes.begin());
  spit(directory.file("ncf.snapshot"), bytes);
  const Result<Store> store = open_store(directory.path());
  NCF_REQUIRE(!store.ok());
  NCF_CHECK(store.status().code() == ErrCode::Unsupported);
}

NCF_TEST(contract_storage_retention_limits_never_refuse_a_snapshot) {
  TempDir directory("retention-snapshot");
  StoreOptions options;
  options.max_history_entries = 1;
  options.max_intervention_records = 1;
  options.max_fences = 1;
  options.max_provenance = 1;
  options.max_domains = 1;
  options.max_attempts = 24;
  options.sync_on_append = false;
  {
    StoreReplay report;
    Result<Store> store = open_store(directory.path(), report, options);
    NCF_REQUIRE(store.ok());
    NCF_REQUIRE(store.value().put_domain_state(domain(1), stamp()).ok());
    for (std::uint64_t index = 1; index <= 24; ++index) {
      AttemptRecord attempt;
      attempt.attempt = AttemptId::from_value(index);
      attempt.kind = MutationKind::DomainState;
      attempt.state = AttemptState::Committed;
      NCF_REQUIRE(store.value().append_attempt(attempt, stamp()).ok());
      RevalidationRecord revalidation;
      revalidation.domain = DomainId::from_value(1);
      NCF_REQUIRE(store.value().write_revalidation(revalidation, stamp()).ok());
    }
    NCF_REQUIRE(store.value().checkpoint().ok());
  }
  {
    // The same limits: what a checkpoint wrote has to load again.
    StoreReplay report;
    const Result<Store> store = open_store(directory.path(), report, options);
    NCF_REQUIRE(store.ok());
    NCF_CHECK(report.snapshot_loaded);
    NCF_CHECK_EQ(store.value().document().attempts.size(), static_cast<std::size_t>(24));
    NCF_CHECK_EQ(store.value().document().revalidations.size(), static_cast<std::size_t>(24));
  }
  // Smaller limits keep less of it, but do not lose the state.
  options.max_attempts = 2;
  StoreReplay report;
  const Result<Store> store = open_store(directory.path(), report, options);
  NCF_REQUIRE(store.ok());
  NCF_CHECK(report.snapshot_loaded);
  NCF_CHECK(has_domain(store.value(), 1));
  NCF_REQUIRE(store.value().document().attempts.size() == 2);
  NCF_CHECK_EQ(store.value().document().attempts[1].attempt.value(), 24ull);
}

NCF_TEST(contract_storage_epoch_in_use_survives_a_lost_snapshot) {
  TempDir directory("lost-snapshot");
  {
    Result<Store> store = open_store(directory.path());
    NCF_REQUIRE(store.ok());
    NCF_REQUIRE(store.value().advance_epoch(EpochId::from_value(5), BootId::from_value(6), 5, stamp(1, 5)).ok());
    NCF_REQUIRE(store.value().checkpoint().ok());
  }
  std::vector<std::byte> bytes = slurp(directory.file("ncf.snapshot"));
  NCF_REQUIRE(bytes.size() > kSnapshotHeaderSize + kRecordHeaderSize);
  bytes[kSnapshotHeaderSize + kRecordHeaderSize] ^= std::byte{0xFF};
  spit(directory.file("ncf.snapshot"), bytes);
  {
    StoreReplay report;
    const Result<Store> store = open_store(directory.path(), report);
    NCF_REQUIRE(store.ok());
    NCF_CHECK(report.snapshot_corrupt);
    NCF_CHECK_EQ(store.value().document().epoch.value(), 5ull);
  }
  // Without the file the rebased journal still tells that there was one.
  std::error_code error;
  NCF_REQUIRE(std::filesystem::remove(directory.file("ncf.snapshot"), error));
  StoreReplay report;
  const Result<Store> store = open_store(directory.path(), report);
  NCF_REQUIRE(store.ok());
  NCF_CHECK(report.integrity_failure);
  NCF_CHECK_EQ(store.value().document().epoch.value(), 5ull);
}

// ---------------------------------------------------------------------------
// Bounds and retained records
// ---------------------------------------------------------------------------

NCF_TEST(contract_storage_history_bound_holds_after_a_restart) {
  NCF_CHECK_EQ(StoreOptions{}.max_history_entries, 65536ull);
  TempDir directory("history-bound");
  StoreOptions options;
  options.max_history_entries = 4;
  {
    StoreReplay report;
    Result<Store> store = open_store(directory.path(), report, options);
    NCF_REQUIRE(store.ok());
    for (std::uint64_t tick = 1; tick <= 10; ++tick) {
      NCF_REQUIRE(store.value().append_history(history(tick), stamp()).ok());
    }
    NCF_CHECK_EQ(store.value().document().history.size(), static_cast<std::size_t>(4));
  }
  StoreReplay report;
  const Result<Store> store = open_store(directory.path(), report, options);
  NCF_REQUIRE(store.ok());
  NCF_REQUIRE(store.value().document().history.size() == 4);
  NCF_CHECK_EQ(store.value().document().history.front().tick, 7ull);
}

NCF_TEST(contract_storage_full_domain_table_still_takes_updates) {
  TempDir directory("full-domains");
  StoreOptions options;
  options.max_domains = 2;
  StoreReplay report;
  Result<Store> store = open_store(directory.path(), report, options);
  NCF_REQUIRE(store.ok());
  NCF_REQUIRE(store.value().put_domain_state(domain(1), stamp()).ok());
  NCF_REQUIRE(store.value().put_domain_state(domain(2), stamp()).ok());
  NCF_CHECK(store.value().put_domain_state(domain(1, CongestionState::Stale), stamp()).ok());
  NCF_CHECK(store.value().put_domain_state(domain(3), stamp()).status().code() == ErrCode::LimitExceeded);
  NCF_CHECK(store.value().document().domains[0].state == CongestionState::Stale);
}

NCF_TEST(contract_storage_fence_is_never_aged_out) {
  TempDir directory("fence-bound");
  StoreOptions options;
  options.max_fences = 2;
  std::vector<FenceRecord> acknowledged;
  {
    StoreReplay report;
    Result<Store> store = open_store(directory.path(), report, options);
    NCF_REQUIRE(store.ok());
    for (std::uint64_t publisher = 1; publisher <= 3; ++publisher) {
      const FenceRecord record = fence(publisher, publisher);
      if (store.value().append_fence(record, stamp()).ok()) {
        acknowledged.push_back(record);
      }
    }
    // A later fence of the same incarnation takes the place of the earlier one.
    NCF_CHECK(store.value().append_fence(fence(9, 1), stamp()).ok());
    NCF_CHECK_EQ(store.value().document().fences.size(), static_cast<std::size_t>(2));
    NCF_REQUIRE(store.value().checkpoint().ok());
  }
  NCF_CHECK(acknowledged.size() >= 2);
  StoreReplay report;
  const Result<Store> store = open_store(directory.path(), report, options);
  NCF_REQUIRE(store.ok());
  for (const FenceRecord& record : acknowledged) {
    NCF_CHECK(store.value().document().is_fenced(record.publisher, record.boot));
  }
}

NCF_TEST(contract_storage_fence_with_a_used_id_is_not_dropped) {
  TempDir directory("fence-id");
  Result<Store> store = open_store(directory.path());
  NCF_REQUIRE(store.ok());
  NCF_REQUIRE(store.value().append_fence(fence(1, 1), stamp()).ok());
  NCF_REQUIRE(store.value().append_fence(fence(1, 2), stamp()).ok());
  NCF_CHECK(store.value().document().is_fenced(PublisherId::from_value(2), BootId::from_value(20)));
}

NCF_TEST(contract_storage_authority_generation_survives_a_restart) {
  TempDir directory("generation");
  {
    Result<Store> store = open_store(directory.path());
    NCF_REQUIRE(store.ok());
    NCF_REQUIRE(store.value().put_domain_state(domain(1), stamp(1, 1, 7)).ok());
  }
  Result<Store> store = open_store(directory.path());
  NCF_REQUIRE(store.ok());
  NCF_CHECK_EQ(store.value().document().authority_generation.value(), 7ull);
  NCF_REQUIRE(store.value().checkpoint().ok());
  const Result<Store> compacted = open_store(directory.path());
  NCF_REQUIRE(compacted.ok());
  NCF_CHECK_EQ(compacted.value().document().authority_generation.value(), 7ull);
}

NCF_TEST(contract_storage_payload_with_undefined_content_is_refused) {
  const auto extended = [](Result<std::vector<std::byte>> encoded) {
    std::vector<std::byte> bytes = encoded.ok() ? encoded.value() : std::vector<std::byte>{};
    bytes.resize(bytes.size() + 1, std::byte{0});
    return bytes;
  };
  InterventionRecord intervention;
  intervention.id = InterventionId::from_value(1);
  intervention.kind = InterventionKind::RequestPacing;
  intervention.domain = DomainId::from_value(1);
  NCF_CHECK(!Store::decode_policy(extended(Store::encode_policy(make_default_policy()))).ok());
  NCF_CHECK(!Store::decode_domain_state(extended(Store::encode_domain_state(domain(1)))).ok());
  NCF_CHECK(!Store::decode_intervention(extended(Store::encode_intervention(intervention))).ok());
  NCF_CHECK(!Store::decode_fence(extended(Store::encode_fence(fence(1, 1)))).ok());
  NCF_CHECK(!Store::decode_history(extended(Store::encode_history(history(1)))).ok());
  NCF_CHECK(!Store::decode_attempt(extended(Store::encode_attempt(AttemptRecord{}))).ok());
  NCF_CHECK(!Store::decode_provenance(extended(Store::encode_provenance(Provenance{}))).ok());
  NCF_CHECK(!Store::decode_revalidation(extended(Store::encode_revalidation(RevalidationRecord{}))).ok());
  NCF_CHECK(!Store::decode_epoch(extended(Store::encode_epoch(EpochId::from_value(1), BootId::from_value(1), 1))).ok());

  // A state this version does not define must not become durable.
  TempDir directory("undefined");
  Result<Store> store = open_store(directory.path());
  NCF_REQUIRE(store.ok());
  NCF_CHECK(!store.value().put_domain_state(domain(1, static_cast<CongestionState>(200)), stamp()).ok());
  FenceRecord record = fence(1, 1);
  record.reason = static_cast<FenceReason>(200);
  NCF_CHECK(!store.value().append_fence(record, stamp()).ok());
  intervention.kind = static_cast<InterventionKind>(200);
  NCF_CHECK(!store.value().append_intervention(intervention, stamp()).ok());
  NCF_CHECK_EQ(slurp(directory.file("ncf.journal")).size(), static_cast<std::size_t>(0));
}

// ---------------------------------------------------------------------------
// Files, paths and other stores
// ---------------------------------------------------------------------------

NCF_TEST(contract_storage_read_only_store_never_writes_a_snapshot) {
  TempDir directory("read-only-checkpoint");
  {
    Result<Store> store = open_store(directory.path());
    NCF_REQUIRE(store.ok());
    NCF_REQUIRE(store.value().put_domain_state(domain(1), stamp()).ok());
  }
  StoreOptions options;
  options.read_only = true;
  StoreReplay report;
  Result<Store> store = open_store(directory.path(), report, options);
  NCF_REQUIRE(store.ok());
  NCF_CHECK(!store.value().checkpoint().ok());
  NCF_CHECK(!std::filesystem::exists(directory.file("ncf.snapshot")));
}

NCF_TEST(contract_storage_read_only_open_creates_nothing) {
  TempDir directory("read-only-create");
  StoreOptions options;
  options.read_only = true;
  StoreReplay report;
  NCF_CHECK(!open_store(directory.file("mistyped"), report, options).ok());
  NCF_CHECK(!std::filesystem::exists(directory.file("mistyped")));
}

NCF_TEST(contract_storage_second_store_does_not_overwrite_commits) {
  TempDir directory("two-stores");
  Result<Store> first = open_store(directory.path());
  NCF_REQUIRE(first.ok());
  NCF_REQUIRE(first.value().put_domain_state(domain(1), stamp()).ok());
  Result<Store> second = open_store(directory.path());
  NCF_REQUIRE(second.ok());
  NCF_REQUIRE(second.value().put_domain_state(domain(2), stamp()).ok());
  // The first store does not know the commit of the second one.
  const bool accepted = first.value().put_domain_state(domain(3), stamp()).ok();
  const Result<Store> store = open_store(directory.path());
  NCF_REQUIRE(store.ok());
  NCF_CHECK(has_domain(store.value(), 1));
  NCF_CHECK(has_domain(store.value(), 2));
  NCF_CHECK_EQ(has_domain(store.value(), 3), accepted);
}

NCF_TEST(contract_storage_outdated_store_does_not_compact_commits_away) {
  TempDir directory("two-compactions");
  Result<Store> first = open_store(directory.path());
  NCF_REQUIRE(first.ok());
  NCF_REQUIRE(first.value().put_domain_state(domain(1), stamp()).ok());
  Result<Store> second = open_store(directory.path());
  NCF_REQUIRE(second.ok());
  NCF_REQUIRE(second.value().put_domain_state(domain(2), stamp()).ok());
  (void)first.value().checkpoint();
  const Result<Store> store = open_store(directory.path());
  NCF_REQUIRE(store.ok());
  NCF_CHECK(has_domain(store.value(), 1));
  NCF_CHECK(has_domain(store.value(), 2));
}

NCF_TEST(contract_storage_stores_in_parallel_keep_every_commit) {
  TempDir directory("parallel-stores");
  StoreOptions options;
  options.sync_on_append = false;
  constexpr std::uint64_t kWriters = 4;
  constexpr std::uint64_t kCommits = 60;
  std::array<std::vector<std::uint64_t>, kWriters> acknowledged;
  std::array<std::string, kWriters> errors;
  std::vector<std::thread> writers;
  for (std::uint64_t writer = 0; writer < kWriters; ++writer) {
    writers.emplace_back([&, writer] {
      const std::size_t slot = static_cast<std::size_t>(writer);
      for (std::uint64_t index = 0; index < kCommits; ++index) {
        // Open, commit, and open again if another writer was faster.
        for (;;) {
          StoreReplay report;
          Result<Store> store = open_store(directory.path(), report, options);
          if (!store.ok() || report.integrity_failure) {
            errors[slot] = store.ok() ? report.detail : store.status().describe();
            return;
          }
          const std::uint64_t tick = writer * kCommits + index + 1;
          const VoidResult written = store.value().append_history(history(tick), stamp());
          if (written.ok()) {
            acknowledged[slot].push_back(tick);
            break;
          }
          if (written.status().code() != ErrCode::Conflict) {
            errors[slot] = written.status().describe();
            return;
          }
        }
      }
    });
  }
  for (std::thread& writer : writers) {
    writer.join();
  }
  for (const std::string& error : errors) {
    if (!error.empty()) {
      NCF_FAIL("a writer met a damaged store: " + error);
    }
  }
  StoreReplay report;
  const Result<Store> store = open_store(directory.path(), report, options);
  NCF_REQUIRE(store.ok());
  std::multiset<std::uint64_t> found;
  for (const HistoryEntry& entry : store.value().document().history) {
    found.insert(entry.tick);
  }
  std::size_t expected = 0;
  for (const std::vector<std::uint64_t>& ticks : acknowledged) {
    expected += ticks.size();
    for (const std::uint64_t tick : ticks) {
      NCF_CHECK_EQ(found.count(tick), static_cast<std::size_t>(1));
    }
  }
  NCF_CHECK_EQ(found.size(), expected);
}

NCF_TEST(contract_storage_directory_may_have_any_name) {
  TempDir directory("any-name");
  // Characters no single Windows code page holds together.
  const std::filesystem::path named = directory.path() / std::filesystem::path(u"\u65E5\u0436\u05D0\u0E01");
  {
    Result<Store> store = open_store(named);
    NCF_REQUIRE(store.ok());
    NCF_REQUIRE(store.value().put_domain_state(domain(1), stamp()).ok());
    NCF_REQUIRE(store.value().checkpoint().ok());
    NCF_REQUIRE(store.value().put_domain_state(domain(2), stamp()).ok());
  }
  const Result<Store> store = open_store(named);
  NCF_REQUIRE(store.ok());
  NCF_CHECK(has_domain(store.value(), 1));
  NCF_CHECK(has_domain(store.value(), 2));
}

NCF_TEST(contract_storage_file_can_be_flushed_by_name) {
  TempDir directory("flush-by-name");
  spit(directory.file("data"), std::vector<std::byte>(16, std::byte{1}));
  NCF_CHECK(sync_file(directory.file("data")).ok());
  NCF_CHECK_EQ(slurp(directory.file("data")).size(), static_cast<std::size_t>(16));
}
