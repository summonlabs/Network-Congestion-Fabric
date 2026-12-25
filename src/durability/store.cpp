// Network Congestion Fabric
// Copyright 2026 Summon Software Labs
// SPDX-License-Identifier: Apache-2.0

#include "ncf/durability/store.hpp"

#include <array>
#include <algorithm>
#include <map>
#include <set>
#include <string>
#include <utility>

#include "internal/io.hpp"
#include "ncf/core/crc32c.hpp"
#include "ncf/durability/codec.hpp"

namespace ncf {

namespace {

constexpr std::size_t kMutationPrefix = 2;

[[nodiscard]] std::vector<std::byte> frame_body(MutationKind kind, std::span<const std::byte> body) {
  const auto raw = static_cast<std::uint16_t>(kind);
  const std::array<std::byte, kMutationPrefix> prefix{static_cast<std::byte>(raw & 0xFFu),
                                                      static_cast<std::byte>((raw >> 8) & 0xFFu)};
  std::vector<std::byte> framed;
  framed.reserve(body.size() + kMutationPrefix);
  framed.insert(framed.end(), prefix.begin(), prefix.end());
  framed.insert(framed.end(), body.begin(), body.end());
  return framed;
}

[[nodiscard]] Result<std::pair<MutationKind, std::span<const std::byte>>> unframe_body(
    std::span<const std::byte> framed) {
  if (framed.size() < kMutationPrefix) {
    return Status(ErrCode::Truncated, "durable payload has no mutation kind prefix");
  }
  const auto raw = static_cast<std::uint16_t>(static_cast<std::uint8_t>(framed[0]) |
                                              (static_cast<std::uint16_t>(static_cast<std::uint8_t>(framed[1])) << 8));
  const auto kind = static_cast<MutationKind>(raw);
  if (kind == MutationKind::Unknown || kind == MutationKind::Count) {
    return Status(ErrCode::Malformed, "durable payload names an unknown mutation kind");
  }
  return std::make_pair(kind, framed.subspan(kMutationPrefix));
}

struct PendingTransaction {
  MutationKind kind{MutationKind::Unknown};
  std::vector<std::byte> payload{};
  bool has_payload{false};
  AttemptId attempt{};
  Tick tick{kNoTick};
  EpochId epoch{};
  AuthorityGeneration generation{};
};

/// Holds the journal's lock against other stores for one scope.
class ExclusiveJournal {
 public:
  explicit ExclusiveJournal(Journal& journal) noexcept : journal_(journal) {}
  ExclusiveJournal(const ExclusiveJournal&) = delete;
  ExclusiveJournal& operator=(const ExclusiveJournal&) = delete;
  ~ExclusiveJournal() { journal_.end_exclusive(); }

 private:
  Journal& journal_;
};

/// The commit record names the mutation kind and carries the CRC of the payload
/// it commits. Anything else does not commit that payload.
[[nodiscard]] bool commit_matches(std::span<const std::byte> commit, std::span<const std::byte> payload) {
  ByteReader reader(commit);
  const std::uint16_t kind = reader.u16();
  const std::uint32_t crc = reader.u32();
  if (!reader.ok() || !reader.exhausted() || crc != crc32c(payload)) {
    return false;
  }
  ByteReader prefix(payload);
  return prefix.u16() == kind && prefix.ok();
}

[[nodiscard]] bool decode_intent_kind(std::span<const std::byte> payload, MutationKind& out) {
  if (payload.size() < kMutationPrefix) {
    return false;
  }
  const auto raw = static_cast<std::uint16_t>(static_cast<std::uint8_t>(payload[0]) |
                                              (static_cast<std::uint16_t>(static_cast<std::uint8_t>(payload[1])) << 8));
  const auto kind = static_cast<MutationKind>(raw);
  if (kind == MutationKind::Unknown || kind == MutationKind::Count) {
    return false;
  }
  out = kind;
  return true;
}

/// Decode-only validation. Nothing is mutated, so a body that fails here can
/// never become durable and can never leave the in-memory document ahead of the
/// journal.
[[nodiscard]] VoidResult validate_body(MutationKind kind, std::span<const std::byte> payload) {
  switch (kind) {
    case MutationKind::PolicySet: {
      const Result<CongestionPolicy> decoded = Store::decode_policy(payload);
      return decoded.ok() ? VoidResult{} : VoidResult(decoded.status());
    }
    case MutationKind::TopologySet: {
      const Result<TopologySnapshot> decoded = Store::decode_topology(payload);
      return decoded.ok() ? VoidResult{} : VoidResult(decoded.status());
    }
    case MutationKind::CapacitySet: {
      const Result<CapacitySnapshot> decoded = Store::decode_capacity(payload);
      return decoded.ok() ? VoidResult{} : VoidResult(decoded.status());
    }
    case MutationKind::DomainState: {
      const Result<DomainState> decoded = Store::decode_domain_state(payload);
      return decoded.ok() ? VoidResult{} : VoidResult(decoded.status());
    }
    case MutationKind::Intervention: {
      const Result<InterventionRecord> decoded = Store::decode_intervention(payload);
      return decoded.ok() ? VoidResult{} : VoidResult(decoded.status());
    }
    case MutationKind::Fence: {
      const Result<FenceRecord> decoded = Store::decode_fence(payload);
      return decoded.ok() ? VoidResult{} : VoidResult(decoded.status());
    }
    case MutationKind::EpochAdvance: {
      const Result<std::tuple<EpochId, BootId, std::uint64_t>> decoded = Store::decode_epoch(payload);
      return decoded.ok() ? VoidResult{} : VoidResult(decoded.status());
    }
    case MutationKind::Revalidation: {
      const Result<RevalidationRecord> decoded = Store::decode_revalidation(payload);
      return decoded.ok() ? VoidResult{} : VoidResult(decoded.status());
    }
    case MutationKind::HistoryAppend: {
      const Result<HistoryEntry> decoded = Store::decode_history(payload);
      return decoded.ok() ? VoidResult{} : VoidResult(decoded.status());
    }
    case MutationKind::AttemptRecord: {
      const Result<AttemptRecord> decoded = Store::decode_attempt(payload);
      return decoded.ok() ? VoidResult{} : VoidResult(decoded.status());
    }
    case MutationKind::ProvenanceAppend: {
      const Result<Provenance> decoded = Store::decode_provenance(payload);
      return decoded.ok() ? VoidResult{} : VoidResult(decoded.status());
    }
    case MutationKind::Unknown:
    case MutationKind::Count:
      break;
  }
  return Status(ErrCode::Malformed, "unknown durable mutation kind");
}

/// Which fences are repeated by a later record for the same incarnation. Only
/// those may be aged out: without a fence that stands alone the fenced
/// incarnation could come back after a restart.
[[nodiscard]] std::vector<bool> superseded_fences(const std::vector<FenceRecord>& fences) {
  std::vector<bool> superseded(fences.size(), false);
  std::set<std::pair<PublisherId, BootId>> later;
  for (std::size_t index = fences.size(); index > 0; --index) {
    const FenceRecord& fence = fences[index - 1];
    superseded[index - 1] = !later.emplace(fence.publisher, fence.boot).second;
  }
  return superseded;
}

}  // namespace

Store::~Store() = default;

void Store::prune_document() {
  const auto trim = [this](auto& container, std::uint64_t limit) {
    if (limit == 0 || container.size() <= limit) {
      return;
    }
    const std::uint64_t excess = static_cast<std::uint64_t>(container.size()) - limit;
    container.erase(container.begin(), container.begin() + static_cast<std::ptrdiff_t>(excess));
    pruned_records_ += excess;
  };
  trim(document_.history, options_.max_history_entries);
  trim(document_.interventions, options_.max_intervention_records);
  if (options_.max_fences != 0 && document_.fences.size() > options_.max_fences) {
    const std::vector<bool> superseded = superseded_fences(document_.fences);
    std::uint64_t excess = static_cast<std::uint64_t>(document_.fences.size()) - options_.max_fences;
    std::vector<FenceRecord> kept;
    kept.reserve(document_.fences.size());
    for (std::size_t index = 0; index < document_.fences.size(); ++index) {
      if (excess > 0 && superseded[index]) {
        --excess;
        ++pruned_records_;
      } else {
        kept.push_back(std::move(document_.fences[index]));
      }
    }
    document_.fences = std::move(kept);
  }
  trim(document_.attempts, options_.max_attempts);
  trim(document_.provenance, options_.max_provenance);
  trim(document_.revalidations, options_.max_attempts);
}

VoidResult Store::apply(MutationKind kind, std::span<const std::byte> payload) {
  switch (kind) {
    case MutationKind::PolicySet: {
      const Result<CongestionPolicy> decoded = decode_policy(payload);
      if (!decoded.ok()) {
        return decoded.status();
      }
      document_.policy = decoded.value();
      document_.has_policy = true;
      return VoidResult{};
    }
    case MutationKind::TopologySet: {
      const Result<TopologySnapshot> decoded = decode_topology(payload);
      if (!decoded.ok()) {
        return decoded.status();
      }
      document_.topology = decoded.value();
      document_.has_topology = true;
      return VoidResult{};
    }
    case MutationKind::CapacitySet: {
      const Result<CapacitySnapshot> decoded = decode_capacity(payload);
      if (!decoded.ok()) {
        return decoded.status();
      }
      document_.capacity = decoded.value();
      document_.has_capacity = true;
      return VoidResult{};
    }
    case MutationKind::DomainState: {
      const Result<DomainState> decoded = decode_domain_state(payload);
      if (!decoded.ok()) {
        return decoded.status();
      }
      DomainState& slot = document_.upsert_domain(decoded.value().domain);
      slot = decoded.value();
      return VoidResult{};
    }
    case MutationKind::Intervention: {
      const Result<InterventionRecord> decoded = decode_intervention(payload);
      if (!decoded.ok()) {
        return decoded.status();
      }
      const InterventionRecord& record = decoded.value();
      const bool duplicate = std::any_of(document_.interventions.begin(), document_.interventions.end(),
                                         [&record](const InterventionRecord& existing) {
                                           return existing.id == record.id;
                                         });
      if (duplicate) {
        return VoidResult{};
      }
      document_.interventions.push_back(record);
      return VoidResult{};
    }
    case MutationKind::Fence: {
      const Result<FenceRecord> decoded = decode_fence(payload);
      if (!decoded.ok()) {
        return decoded.status();
      }
      const FenceRecord& record = decoded.value();
      const bool duplicate = std::any_of(document_.fences.begin(), document_.fences.end(),
                                         [&record](const FenceRecord& existing) {
                                           return existing.id == record.id &&
                                                  existing.publisher == record.publisher &&
                                                  existing.boot == record.boot;
                                         });
      if (!duplicate) {
        document_.fences.push_back(record);
      }
      return VoidResult{};
    }
    case MutationKind::EpochAdvance: {
      const Result<std::tuple<EpochId, BootId, std::uint64_t>> decoded = decode_epoch(payload);
      if (!decoded.ok()) {
        return decoded.status();
      }
      document_.epoch = std::get<0>(decoded.value());
      document_.coordinator_boot = std::get<1>(decoded.value());
      document_.coordinator_boot_counter = std::get<2>(decoded.value());
      return VoidResult{};
    }
    case MutationKind::Revalidation: {
      const Result<RevalidationRecord> decoded = decode_revalidation(payload);
      if (!decoded.ok()) {
        return decoded.status();
      }
      document_.revalidations.push_back(decoded.value());
      return VoidResult{};
    }
    case MutationKind::HistoryAppend: {
      const Result<HistoryEntry> decoded = decode_history(payload);
      if (!decoded.ok()) {
        return decoded.status();
      }
      document_.history.push_back(decoded.value());
      return VoidResult{};
    }
    case MutationKind::AttemptRecord: {
      const Result<AttemptRecord> decoded = decode_attempt(payload);
      if (!decoded.ok()) {
        return decoded.status();
      }
      document_.attempts.push_back(decoded.value());
      return VoidResult{};
    }
    case MutationKind::ProvenanceAppend: {
      const Result<Provenance> decoded = decode_provenance(payload);
      if (!decoded.ok()) {
        return decoded.status();
      }
      const Provenance& record = decoded.value();
      const bool duplicate = std::any_of(document_.provenance.begin(), document_.provenance.end(),
                                         [&record](const Provenance& existing) {
                                           return existing.id == record.id;
                                         });
      if (!duplicate) {
        document_.provenance.push_back(record);
      }
      return VoidResult{};
    }
    case MutationKind::Unknown:
    case MutationKind::Count:
      break;
  }
  return Status(ErrCode::Malformed, "unknown durable mutation kind");
}

VoidResult Store::commit(MutationKind kind, std::span<const std::byte> payload, const MutationStamp& stamp) {
  if (!open_) {
    return Status(ErrCode::Closed, "store is not open");
  }
  if (kind == MutationKind::Unknown || kind == MutationKind::Count) {
    return Status(ErrCode::InvalidArgument, "durable mutation has no kind");
  }
  if (payload.size() + kMutationPrefix > limits::kMaxJournalRecordBytes) {
    return Status(ErrCode::Oversized, "durable mutation body exceeds the permitted size");
  }

  // Validate before writing anything: a body that cannot be decoded must never
  // become durable, and the in-memory document must never run ahead of the
  // journal. The document is therefore untouched until the commit record is on
  // stable storage.
  const VoidResult decodable = validate_body(kind, payload);
  if (!decodable.ok()) {
    return decodable.status();
  }
  const VoidResult exclusive = journal_.begin_transaction();
  if (!exclusive.ok()) {
    return exclusive;
  }
  const ExclusiveJournal guard(journal_);
  const VoidResult written = write_transaction(kind, payload, stamp);
  if (!written.ok()) {
    return written;
  }

  // The commit record is durable. Only now is the mutation applied and only now
  // does the caller see success.
  const VoidResult applied = apply(kind, payload);
  if (!applied.ok()) {
    return applied.status();
  }
  document_.last_sequence = journal_.next_sequence() - 1;
  document_.authority_generation = stamp.generation;
  ++document_.mutation_count;
  prune_document();
  return VoidResult{};
}

VoidResult Store::write_transaction(MutationKind kind, std::span<const std::byte> payload,
                                    const MutationStamp& stamp) {
  const std::vector<std::byte> framed = frame_body(kind, payload);
  const TransactionId transaction = TransactionId::from_value(journal_.next_sequence());
  const std::uint64_t start = journal_.size();

  ByteWriter intent;
  intent.u16(static_cast<std::uint16_t>(kind));
  intent.u64(stamp.attempt.value());
  intent.u64(stamp.tick);
  ByteWriter commit_body;
  commit_body.u16(static_cast<std::uint16_t>(kind));
  commit_body.u32(crc32c(framed));

  VoidResult status = journal_.append(RecordType::Intent, stamp.epoch, stamp.generation.value(), transaction,
                                      intent.data());
  if (status.ok()) {
    status = journal_.append(RecordType::Payload, stamp.epoch, stamp.generation.value(), transaction, framed);
  }
  if (status.ok()) {
    status = journal_.append(RecordType::Commit, stamp.epoch, stamp.generation.value(), transaction,
                             commit_body.data());
  }
  if (!status.ok() && journal_.open_for_write() && journal_.size() > start) {
    // The caller learns that nothing was committed, so the part that was
    // written is taken back. An attempt is ambiguous only after a crash.
    if (!journal_.truncate_to(start).ok()) {
      journal_.close();
    }
  }
  return status;
}

VoidResult Store::set_policy(const CongestionPolicy& policy, const MutationStamp& stamp) {
  const Result<std::vector<std::byte>> encoded = encode_policy(policy);
  if (!encoded.ok()) {
    return encoded.status();
  }
  return commit(MutationKind::PolicySet, encoded.value(), stamp);
}

VoidResult Store::set_topology(const TopologySnapshot& topology, const MutationStamp& stamp) {
  const Result<std::vector<std::byte>> encoded = encode_topology(topology);
  if (!encoded.ok()) {
    return encoded.status();
  }
  return commit(MutationKind::TopologySet, encoded.value(), stamp);
}

VoidResult Store::set_capacity(const CapacitySnapshot& capacity, const MutationStamp& stamp) {
  const Result<std::vector<std::byte>> encoded = encode_capacity(capacity);
  if (!encoded.ok()) {
    return encoded.status();
  }
  return commit(MutationKind::CapacitySet, encoded.value(), stamp);
}

VoidResult Store::put_domain_state(const DomainState& state, const MutationStamp& stamp) {
  const Result<std::vector<std::byte>> encoded = encode_domain_state(state);
  if (!encoded.ok()) {
    return encoded.status();
  }
  if (document_.find_domain(state.domain) == nullptr && document_.domains.size() >= options_.max_domains) {
    return Status(ErrCode::LimitExceeded, "durable domain count is at its bound");
  }
  return commit(MutationKind::DomainState, encoded.value(), stamp);
}

VoidResult Store::append_intervention(const InterventionRecord& record, const MutationStamp& stamp) {
  const Result<std::vector<std::byte>> encoded = encode_intervention(record);
  if (!encoded.ok()) {
    return encoded.status();
  }
  return commit(MutationKind::Intervention, encoded.value(), stamp);
}

VoidResult Store::append_fence(const FenceRecord& record, const MutationStamp& stamp) {
  const Result<std::vector<std::byte>> encoded = encode_fence(record);
  if (!encoded.ok()) {
    return encoded.status();
  }
  if (options_.max_fences != 0 && document_.fences.size() >= options_.max_fences &&
      !document_.is_fenced(record.publisher, record.boot)) {
    const std::vector<bool> superseded = superseded_fences(document_.fences);
    if (std::find(superseded.begin(), superseded.end(), true) == superseded.end()) {
      return Status(ErrCode::LimitExceeded, "durable fence count is at its bound");
    }
  }
  return commit(MutationKind::Fence, encoded.value(), stamp);
}

VoidResult Store::append_history(const HistoryEntry& entry, const MutationStamp& stamp) {
  const Result<std::vector<std::byte>> encoded = encode_history(entry);
  if (!encoded.ok()) {
    return encoded.status();
  }
  return commit(MutationKind::HistoryAppend, encoded.value(), stamp);
}

VoidResult Store::append_attempt(const AttemptRecord& record, const MutationStamp& stamp) {
  const Result<std::vector<std::byte>> encoded = encode_attempt(record);
  if (!encoded.ok()) {
    return encoded.status();
  }
  return commit(MutationKind::AttemptRecord, encoded.value(), stamp);
}

VoidResult Store::append_provenance(const Provenance& provenance, const MutationStamp& stamp) {
  const Result<std::vector<std::byte>> encoded = encode_provenance(provenance);
  if (!encoded.ok()) {
    return encoded.status();
  }
  return commit(MutationKind::ProvenanceAppend, encoded.value(), stamp);
}

VoidResult Store::advance_epoch(EpochId epoch, BootId boot, std::uint64_t boot_counter,
                                const MutationStamp& stamp) {
  const Result<std::vector<std::byte>> encoded = encode_epoch(epoch, boot, boot_counter);
  if (!encoded.ok()) {
    return encoded.status();
  }
  MutationStamp local = stamp;
  local.epoch = epoch;
  return commit(MutationKind::EpochAdvance, encoded.value(), local);
}

VoidResult Store::write_revalidation(const RevalidationRecord& record, const MutationStamp& stamp) {
  const Result<std::vector<std::byte>> encoded = encode_revalidation(record);
  if (!encoded.ok()) {
    return encoded.status();
  }
  return commit(MutationKind::Revalidation, encoded.value(), stamp);
}

VoidResult Store::sync() { return journal_.sync(); }

Result<Store> Store::open(const std::filesystem::path& directory, const StoreOptions& options,
                          StoreReplay& report) {
  if (directory.empty()) {
    return Status(ErrCode::InvalidArgument, "store directory is empty");
  }
  if (!options.read_only) {
    std::error_code error;
    std::filesystem::create_directories(directory, error);
    if (error) {
      return Status(ErrCode::IoError, "cannot create the store directory", error.message());
    }
  }

  Store store;
  store.directory_ = directory;
  store.options_ = options;
  store.journal_path_ = directory / "ncf.journal";
  store.snapshot_path_ = directory / "ncf.snapshot";

  JournalOptions journal_options;
  journal_options.max_record_bytes = limits::kMaxJournalRecordBytes;
  journal_options.max_journal_bytes = limits::kMaxJournalBytes;
  journal_options.sync_on_append = options.sync_on_append;
  journal_options.read_only = options.read_only;

  Result<Journal> journal = Journal::open(store.journal_path_, journal_options);
  if (!journal.ok()) {
    return journal.status();
  }
  store.journal_ = std::move(journal.value());

  // Both files are read under one lock, so that neither a commit nor a
  // checkpoint of another store changes them in between.
  const VoidResult locked = store.journal_.begin_recovery();
  if (!locked.ok()) {
    return locked.status();
  }
  const VoidResult recovered = recover(store);
  store.journal_.end_exclusive();
  report = store.report_;
  if (!recovered.ok()) {
    return recovered.status();
  }
  store.open_ = true;
  return store;
}

VoidResult Store::recover(Store& store) {
  const StoreOptions& options = store.options_;
  SnapshotOptions snapshot_options;
  snapshot_options.max_bytes = limits::kMaxSnapshotBytes;
  // The file size is the bound. Retention limits decide what is kept, never
  // whether an intact snapshot can be read.
  snapshot_options.max_records = limits::kMaxSnapshotBytes / kRecordHeaderSize;

  const Result<bool> examined = internal::file_exists(store.snapshot_path_);
  if (!examined.ok()) {
    return examined.status();
  }
  const bool snapshot_exists = examined.value();
  store.report_.snapshot_present = snapshot_exists;
  if (snapshot_exists) {
    const Result<SnapshotContents> contents = read_snapshot(store.snapshot_path_, snapshot_options);
    if (!contents.ok()) {
      const ErrCode code = contents.status().code();
      if (code != ErrCode::Truncated && code != ErrCode::IntegrityFailure && code != ErrCode::Malformed) {
        // Not damaged: it could not be read, or another version wrote it.
        // Going on without it would let the next checkpoint replace it.
        store.report_.detail = std::string("snapshot not readable: ") + contents.status().describe();
        return contents.status();
      }
      store.report_.snapshot_corrupt = true;
      store.report_.integrity_failure = true;
      store.report_.detail = std::string("snapshot refused: ") + contents.status().describe();
      if (!options.tolerate_corrupt_snapshot) {
        return contents.status();
      }
    } else {
      store.document_.last_sequence = contents.value().header.last_sequence;
      store.document_.epoch = EpochId::from_value(contents.value().header.epoch);
      store.document_.coordinator_boot = BootId::from_value(contents.value().header.coordinator_boot);
      store.document_.coordinator_boot_counter = contents.value().header.coordinator_boot_counter;
      VoidResult loaded;
      for (const JournalRecord& record : contents.value().records) {
        const Result<std::pair<MutationKind, std::span<const std::byte>>> unframed =
            unframe_body(record.payload);
        if (!unframed.ok()) {
          store.report_.snapshot_corrupt = true;
          store.report_.integrity_failure = true;
          store.report_.detail = std::string("snapshot record refused: ") + unframed.status().describe();
          loaded = unframed.status();
          break;
        }
        const VoidResult applied = store.apply(unframed.value().first, unframed.value().second);
        if (!applied.ok()) {
          store.report_.snapshot_corrupt = true;
          store.report_.integrity_failure = true;
          store.report_.detail = std::string("snapshot record rejected: ") + applied.status().describe();
          loaded = applied;
          break;
        }
        if (record.header.generation != 0) {
          store.document_.authority_generation = AuthorityGeneration::from_value(record.header.generation);
        }
      }
      if (!loaded.ok()) {
        // Refused in full, not used up to the record that failed.
        store.document_ = DurableDocument{};
        if (!options.tolerate_corrupt_snapshot) {
          return loaded;
        }
      }
      store.report_.snapshot_loaded = store.report_.snapshot_corrupt == false;
    }
  }

  const Result<JournalReplay> replay = store.journal_.replay();
  if (!replay.ok()) {
    return replay.status();
  }
  const std::vector<JournalRecord>& journaled = replay.value().records;
  store.report_.journal_present = true;
  store.report_.journal_status = replay.value().status;
  if (replay.value().status == ReplayStatus::Corrupt) {
    store.report_.integrity_failure = true;
    store.report_.detail = replay.value().detail;
    return Status(ErrCode::Corrupt, "durable journal failed its integrity check", replay.value().detail);
  }

  if (!snapshot_exists && !journaled.empty() &&
      static_cast<RecordType>(journaled.front().header.type) == RecordType::Rebase) {
    store.report_.integrity_failure = true;
    store.report_.detail = "the journal continues a snapshot that is missing";
    if (!options.tolerate_corrupt_snapshot) {
      return Status(ErrCode::Corrupt, "durable journal continues a snapshot that is missing",
                    internal::path_text(store.snapshot_path_));
    }
  }
  const auto refuse = [&store](std::string_view reason) {
    ++store.report_.records_rejected;
    store.report_.integrity_failure = true;
    store.report_.detail = std::string("journal record refused: ").append(reason);
  };

  std::map<std::uint64_t, PendingTransaction> pending;
  std::uint64_t newest_sequence = store.document_.last_sequence;
  std::uint64_t newest_epoch = 0;
  for (const JournalRecord& record : journaled) {
    ++store.report_.records_read;
    newest_sequence = std::max(newest_sequence, record.header.sequence);
    newest_epoch = std::max(newest_epoch, record.header.epoch);
    if (record.header.sequence <= store.document_.last_sequence) {
      ++store.report_.records_skipped;
      continue;
    }
    const auto type = static_cast<RecordType>(record.header.type);
    const std::uint64_t transaction_id = record.header.transaction;
    switch (type) {
      case RecordType::Intent: {
        MutationKind kind = MutationKind::Unknown;
        if (!decode_intent_kind(record.payload, kind)) {
          refuse("an intent names no mutation");
          break;
        }
        PendingTransaction& slot = pending[transaction_id];
        slot = PendingTransaction{};
        slot.kind = kind;
        slot.epoch = EpochId::from_value(record.header.epoch);
        slot.generation = AuthorityGeneration::from_value(record.header.generation);
        ByteReader intent(record.payload);
        (void)intent.u16();
        const std::uint64_t attempt = intent.u64();
        const std::uint64_t tick = intent.u64();
        if (intent.ok()) {
          slot.attempt = AttemptId::from_value(attempt);
          slot.tick = tick;
        }
        break;
      }
      case RecordType::Payload: {
        PendingTransaction& slot = pending[transaction_id];
        slot.payload = record.payload;
        slot.has_payload = true;
        break;
      }
      case RecordType::Commit: {
        const auto found = pending.find(transaction_id);
        if (found == pending.end() || !found->second.has_payload) {
          refuse("a commit has no payload");
          break;
        }
        if (!commit_matches(record.payload, found->second.payload)) {
          refuse("a commit does not carry the checksum of its payload");
          pending.erase(found);
          break;
        }
        const Result<std::pair<MutationKind, std::span<const std::byte>>> unframed =
            unframe_body(found->second.payload);
        if (!unframed.ok()) {
          refuse(unframed.status().message());
          pending.erase(found);
          break;
        }
        const VoidResult applied = store.apply(unframed.value().first, unframed.value().second);
        if (!applied.ok()) {
          refuse(applied.status().message());
          pending.erase(found);
          break;
        }
        ++store.report_.records_applied;
        pending.erase(found);
        store.document_.authority_generation = AuthorityGeneration::from_value(record.header.generation);
        break;
      }
      case RecordType::Abort: {
        pending.erase(transaction_id);
        break;
      }
      case RecordType::Rebase:
        store.document_.authority_generation = AuthorityGeneration::from_value(record.header.generation);
        break;
      case RecordType::Unknown:
      case RecordType::Count:
      default:
        refuse("unknown record type");
        break;
    }
  }
  // Everything in the journal counts, unfinished attempts included: a sequence
  // used again would let a new transaction take the place of an old one.
  store.document_.last_sequence = newest_sequence;
  if (store.report_.integrity_failure && newest_epoch > store.document_.epoch.value()) {
    // With the snapshot or a commit lost, the record headers still tell which
    // epoch was in use. It must not be handed out again.
    store.document_.epoch = EpochId::from_value(newest_epoch);
  }

  // A payload without a matching commit is an unfinished, ambiguous attempt. It
  // is reported, never applied, and its ambiguity is retained in the recovered
  // document so the next boot still knows about it.
  for (const auto& entry : pending) {
    if (!entry.second.has_payload) {
      continue;
    }
    ++store.report_.unfinished_attempts;
    ++store.report_.ambiguous_attempts;
    AttemptRecord record;
    record.attempt = entry.second.attempt.valid() ? entry.second.attempt : AttemptId::from_value(entry.first);
    record.transaction = TransactionId::from_value(entry.first);
    record.kind = entry.second.kind;
    record.state = AttemptState::Ambiguous;
    record.epoch = entry.second.epoch;
    record.generation = entry.second.generation;
    record.recorded_tick = entry.second.tick;
    record.detail = "unfinished attempt recovered from the journal";
    store.document_.attempts.push_back(record);
    store.report_.records_rejected += 1;
  }

  store.journal_.resume_sequence(store.document_.last_sequence + 1);

  if (replay.value().status == ReplayStatus::TruncatedTail && !options.read_only) {
    const VoidResult cut = store.journal_.truncate_to(replay.value().valid_bytes);
    if (!cut.ok()) {
      return cut.status();
    }
    store.report_.journal_truncated = true;
    store.report_.torn_bytes = replay.value().dropped_bytes;
    store.report_.integrity_failure = true;
    store.report_.detail = replay.value().detail;
  } else if (replay.value().status == ReplayStatus::TruncatedTail) {
    store.report_.torn_bytes = replay.value().dropped_bytes;
    store.report_.integrity_failure = true;
    store.report_.detail = replay.value().detail;
  }

  store.prune_document();
  store.report_.last_epoch = store.document_.epoch;
  store.report_.last_sequence = store.document_.last_sequence;
  return VoidResult{};
}

VoidResult Store::verify_candidate(const std::filesystem::path& candidate, std::size_t record_count,
                                   const SnapshotOptions& snapshot_options) const {
  // Verify by reading back before the journal is discarded. A compaction that
  // cannot be read is worse than no compaction at all.
  const Result<SnapshotContents> verified = read_snapshot(candidate, snapshot_options);
  if (!verified.ok()) {
    return verified.status();
  }
  if (verified.value().records.size() != record_count) {
    return Status(ErrCode::IntegrityFailure, "compacted snapshot does not read back intact");
  }
  // Apply the read-back records into a scratch document. This is what proves the
  // snapshot is not merely well framed but actually recoverable, before the
  // journal that still holds the same information is discarded.
  Store scratch;
  scratch.options_ = options_;
  for (const JournalRecord& record : verified.value().records) {
    const Result<std::pair<MutationKind, std::span<const std::byte>>> unframed = unframe_body(record.payload);
    if (!unframed.ok()) {
      return unframed.status();
    }
    const VoidResult applied = scratch.apply(unframed.value().first, unframed.value().second);
    if (!applied.ok()) {
      return Status(ErrCode::IntegrityFailure,
                    "compacted snapshot cannot be recovered", applied.status().describe());
    }
  }
  if (scratch.document_.has_policy != document_.has_policy ||
      scratch.document_.domains.size() != document_.domains.size() ||
      scratch.document_.fences.size() != document_.fences.size()) {
    return Status(ErrCode::IntegrityFailure, "compacted snapshot recovers a different document");
  }
  return VoidResult{};
}

VoidResult Store::checkpoint() {
  if (!open_) {
    return Status(ErrCode::Closed, "store is not open");
  }
  const VoidResult exclusive = journal_.begin_transaction();
  if (!exclusive.ok()) {
    return exclusive;
  }
  const ExclusiveJournal guard(journal_);
  std::vector<JournalRecord> records;
  std::uint64_t sequence = 1;

  const std::uint64_t generation = document_.authority_generation.value();
  const auto push = [&records, &sequence, generation](MutationKind kind, const std::vector<std::byte>& body,
                                                      std::uint64_t epoch) {
    JournalRecord record;
    record.header.magic = kRecordMagic;
    record.header.format = kFormatVersion;
    record.header.type = static_cast<std::uint16_t>(RecordType::Payload);
    record.header.sequence = sequence++;
    record.header.epoch = epoch;
    record.header.generation = generation;
    record.payload = frame_body(kind, body);
    records.push_back(std::move(record));
  };

  const std::uint64_t epoch_value = document_.epoch.value();

  if (document_.has_policy) {
    const Result<std::vector<std::byte>> encoded = encode_policy(document_.policy);
    if (!encoded.ok()) {
      return encoded.status();
    }
    push(MutationKind::PolicySet, encoded.value(), epoch_value);
  }
  if (document_.has_topology) {
    const Result<std::vector<std::byte>> encoded = encode_topology(document_.topology);
    if (!encoded.ok()) {
      return encoded.status();
    }
    push(MutationKind::TopologySet, encoded.value(), epoch_value);
  }
  if (document_.has_capacity) {
    const Result<std::vector<std::byte>> encoded = encode_capacity(document_.capacity);
    if (!encoded.ok()) {
      return encoded.status();
    }
    push(MutationKind::CapacitySet, encoded.value(), epoch_value);
  }
  if (document_.epoch.valid() && document_.coordinator_boot.valid()) {
    const Result<std::vector<std::byte>> encoded =
        encode_epoch(document_.epoch, document_.coordinator_boot, document_.coordinator_boot_counter);
    if (!encoded.ok()) {
      return encoded.status();
    }
    push(MutationKind::EpochAdvance, encoded.value(), epoch_value);
  }
  for (const DomainState& state : document_.domains) {
    const Result<std::vector<std::byte>> encoded = encode_domain_state(state);
    if (!encoded.ok()) {
      return encoded.status();
    }
    push(MutationKind::DomainState, encoded.value(), epoch_value);
  }
  for (const InterventionRecord& record : document_.interventions) {
    const Result<std::vector<std::byte>> encoded = encode_intervention(record);
    if (!encoded.ok()) {
      return encoded.status();
    }
    push(MutationKind::Intervention, encoded.value(), epoch_value);
  }
  for (const FenceRecord& record : document_.fences) {
    const Result<std::vector<std::byte>> encoded = encode_fence(record);
    if (!encoded.ok()) {
      return encoded.status();
    }
    push(MutationKind::Fence, encoded.value(), epoch_value);
  }
  for (const HistoryEntry& entry : document_.history) {
    const Result<std::vector<std::byte>> encoded = encode_history(entry);
    if (!encoded.ok()) {
      return encoded.status();
    }
    push(MutationKind::HistoryAppend, encoded.value(), epoch_value);
  }
  for (const AttemptRecord& record : document_.attempts) {
    const Result<std::vector<std::byte>> encoded = encode_attempt(record);
    if (!encoded.ok()) {
      return encoded.status();
    }
    push(MutationKind::AttemptRecord, encoded.value(), epoch_value);
  }
  for (const Provenance& record : document_.provenance) {
    const Result<std::vector<std::byte>> encoded = encode_provenance(record);
    if (!encoded.ok()) {
      return encoded.status();
    }
    push(MutationKind::ProvenanceAppend, encoded.value(), epoch_value);
  }
  for (const RevalidationRecord& record : document_.revalidations) {
    const Result<std::vector<std::byte>> encoded = encode_revalidation(record);
    if (!encoded.ok()) {
      return encoded.status();
    }
    push(MutationKind::Revalidation, encoded.value(), epoch_value);
  }

  // Every record must decode before it is allowed into a snapshot. Writing a
  // container that cannot be read back is worse than not compacting at all.
  for (const JournalRecord& record : records) {
    const Result<std::pair<MutationKind, std::span<const std::byte>>> unframed = unframe_body(record.payload);
    if (!unframed.ok()) {
      return unframed.status();
    }
    const VoidResult decodable = validate_body(unframed.value().first, unframed.value().second);
    if (!decodable.ok()) {
      return decodable.status();
    }
  }

  SnapshotHeader header;
  header.epoch = document_.epoch.value();
  header.coordinator_boot = document_.coordinator_boot.value();
  header.coordinator_boot_counter = document_.coordinator_boot_counter;
  header.last_sequence = document_.last_sequence;

  SnapshotOptions snapshot_options;
  snapshot_options.max_bytes = limits::kMaxSnapshotBytes;
  snapshot_options.max_records = records.size() + 1;
  snapshot_options.sync = options_.sync_on_append;

  // The new snapshot takes the place of the old one only after it has been
  // verified: until then the old one and the journal are the whole state.
  std::filesystem::path candidate = snapshot_path_;
  candidate += ".candidate";
  VoidResult prepared = write_snapshot(candidate, header, records, snapshot_options);
  if (prepared.ok()) {
    prepared = verify_candidate(candidate, records.size(), snapshot_options);
  }
  if (prepared.ok()) {
    prepared = atomic_replace(candidate, snapshot_path_);
  }
  if (!prepared.ok()) {
    (void)remove_if_exists(candidate);
    return prepared;
  }
  return journal_.rebase(document_.epoch, document_.authority_generation.value());
}

}  // namespace ncf
