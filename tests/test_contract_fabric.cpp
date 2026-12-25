// Network Congestion Fabric
// Copyright 2026 Summon Software Labs
// SPDX-License-Identifier: Apache-2.0

#include "framework.hpp"
#include "support.hpp"

#include <algorithm>
#include <atomic>
#include <cstddef>
#include <cstdint>
#include <cstdio>
#include <cstdlib>
#include <filesystem>
#include <memory>
#include <string>
#include <system_error>
#include <thread>
#include <utility>
#include <vector>

#include "ncf/cli/args.hpp"
#include "ncf/durability/journal.hpp"
#include "ncf/durability/store.hpp"
#include "ncf/fabric/fabric.hpp"
#include "ncf/ipc/process.hpp"

#if defined(_WIN32)
#ifndef NOMINMAX
#define NOMINMAX
#endif
#ifndef WIN32_LEAN_AND_MEAN
#define WIN32_LEAN_AND_MEAN
#endif
#include <windows.h>
#endif

using namespace ncf;
using namespace ncf::test;

namespace {

const DomainId kDomain = DomainId::from_value(1);
const DomainId kOther = DomainId::from_value(2);
const PublisherId kPublisher = PublisherId::from_value(1);
const BootId kBoot = BootId::from_value(17);  // the boot make_sample() gives publisher 1

struct Opened {
  std::shared_ptr<ManualClock> clock{};
  std::unique_ptr<Fabric> fabric{};
};

[[nodiscard]] Opened open_fabric(FabricOptions options, Tick start = 1000000) {
  Opened opened;
  opened.clock = std::make_shared<ManualClock>(start);
  FabricOpenReport report;
  Result<std::unique_ptr<Fabric>> fabric = Fabric::open(options, opened.clock, report);
  if (fabric.ok()) {
    opened.fabric = std::move(fabric.value());
  }
  return opened;
}

[[nodiscard]] FabricOptions in_memory() {
  FabricOptions options;
  options.persist = false;
  return options;
}

[[nodiscard]] FabricOptions durable(const std::filesystem::path& directory) {
  FabricOptions options;
  options.persist = true;
  options.state_directory = directory;
  return options;
}

/// Resources 1..first belong to domain 1, the following ones to domain 2.
[[nodiscard]] TopologySnapshot topology_of(std::uint64_t first, std::uint64_t second = 0) {
  TopologyBuilder builder;
  for (std::uint64_t index = 0; index < first; ++index) {
    (void)builder.add_resource(kDomain);
  }
  for (std::uint64_t index = 0; index < second; ++index) {
    (void)builder.add_resource(kOther);
  }
  return builder.finish();
}

[[nodiscard]] EvidenceSample severe_sample(const Fabric& fabric, std::uint64_t resource, BootId boot,
                                           std::uint64_t sequence, Tick tick,
                                           PublisherId publisher = kPublisher) {
  EvidenceSample sample = make_sample(ResourceId::from_value(resource), publisher, tick,
                                      {{MetricKind::UtilizationPpm, 990000},
                                       {MetricKind::QueueOccupancyPpm, 900000},
                                       {MetricKind::LossRatePpm, 300000},
                                       {MetricKind::LatencyMicros, 60000}},
                                      fabric.epoch(), sequence);
  sample.publisher_boot = boot;
  sample.snapshot = compute_snapshot_id(sample);
  return sample;
}

[[nodiscard]] IngestReport feed(Fabric& fabric, const std::vector<EvidenceSample>& samples) {
  const Result<IngestReport> report = fabric.ingest(make_batch(samples, fabric.epoch(), fabric.now()));
  return report.ok() ? report.value() : IngestReport{};
}

/// A registered publisher, one severe sample and a committed SEVERE state.
[[nodiscard]] bool make_severe(Fabric& fabric, BootId boot = kBoot) {
  if (!fabric.register_publisher(kPublisher, boot, AuthoritySet::all()).ok() ||
      feed(fabric, {severe_sample(fabric, 1, boot, 1, fabric.now())}).accepted != 1) {
    return false;
  }
  const Result<EvaluationOutcome> outcome = fabric.evaluate(kDomain);
  return outcome.ok() && outcome.value().state == CongestionState::Severe && outcome.value().authoritative;
}

[[nodiscard]] CongestionPolicy policy_version(std::uint32_t version) {
  CongestionPolicy policy = make_default_policy();
  policy.version = version;
  policy.id = PolicyId::from_value(1000 + version);
  policy.fingerprint = fingerprint_policy(policy);
  return policy;
}

struct ToolRun {
  int exit_code{-1};
  std::string output{};
};

[[maybe_unused]] [[nodiscard]] ToolRun run_tool(const std::string& executable, const std::vector<std::string>& arguments) {
  ToolRun run;
  ProcessOptions options;
  options.executable = executable;
  options.arguments = arguments;
  options.capture_stdout = true;
  options.capture_stderr = true;
  Result<ChildProcess> child = ChildProcess::spawn(options);
  if (!child.ok()) {
    record_failure("cannot start " + executable);
    return run;
  }
  const Result<int> code = child.value().wait();
  child.value().stop_capture();
  run.exit_code = code.ok() ? code.value() : -1;
  run.output = child.value().captured_stdout() + child.value().captured_stderr();
  return run;
}

/// Exit code of a tool whose standard output refuses every byte.
[[maybe_unused]] [[nodiscard]] int run_without_output(const std::string& executable, const std::string& arguments) {
#if defined(_WIN32)
  SECURITY_ATTRIBUTES inherit{};
  inherit.nLength = sizeof(inherit);
  inherit.bInheritHandle = TRUE;
  // Open for reading only: every write to it is denied.
  const HANDLE nul = CreateFileA("NUL", GENERIC_READ, FILE_SHARE_READ | FILE_SHARE_WRITE, &inherit, OPEN_EXISTING, 0,
                                 nullptr);
  STARTUPINFOA startup{};
  startup.cb = sizeof(startup);
  startup.dwFlags = STARTF_USESTDHANDLES;
  startup.hStdInput = nul;
  startup.hStdOutput = nul;
  startup.hStdError = nul;
  PROCESS_INFORMATION process{};
  std::string line = "\"" + executable + "\" " + arguments;
  DWORD code = 0xFFFFFFFFu;
  if (CreateProcessA(nullptr, line.data(), nullptr, nullptr, TRUE, CREATE_NO_WINDOW, nullptr, nullptr, &startup,
                     &process) != 0) {
    (void)WaitForSingleObject(process.hProcess, INFINITE);
    (void)GetExitCodeProcess(process.hProcess, &code);
    (void)CloseHandle(process.hThread);
    (void)CloseHandle(process.hProcess);
  } else {
    record_failure("cannot start " + executable);
  }
  (void)CloseHandle(nul);
  return static_cast<int>(code);
#else
  return std::system(("'" + executable + "' " + arguments + " > /dev/full 2>/dev/null").c_str());
#endif
}

#if defined(_WIN32)
/// Refuses every write to a file for as long as it lives, as a full or failing
/// device would: a byte range lock over the first GiB. The store keeps its own
/// lock far behind that.
class WriteBlock {
 public:
  explicit WriteBlock(const std::filesystem::path& path)
      : file_(CreateFileW(path.c_str(), GENERIC_READ, FILE_SHARE_READ | FILE_SHARE_WRITE | FILE_SHARE_DELETE, nullptr,
                          OPEN_ALWAYS, 0, nullptr)) {
    OVERLAPPED start{};
    held_ = file_ != INVALID_HANDLE_VALUE &&
            LockFileEx(file_, LOCKFILE_EXCLUSIVE_LOCK, 0, 1u << 30, 0, &start) != 0;
  }
  WriteBlock(const WriteBlock&) = delete;
  WriteBlock& operator=(const WriteBlock&) = delete;
  ~WriteBlock() {
    if (file_ != INVALID_HANDLE_VALUE) {
      (void)CloseHandle(file_);
    }
  }
  [[nodiscard]] bool held() const noexcept { return held_; }

 private:
  HANDLE file_;
  bool held_{false};
};
#endif

/// The installed topology with whatever lifetime the fabric offers a caller
/// that runs beside a topology change.
template <class F>
[[nodiscard]] std::shared_ptr<const TopologyIndex> hold_topology(const F& fabric) {
  if constexpr (requires { fabric.shared_topology(); }) {
    return fabric.shared_topology();
  } else {
    return std::shared_ptr<const TopologyIndex>(fabric.topology(), [](const TopologyIndex*) {});
  }
}

[[maybe_unused]] [[nodiscard]] std::vector<std::string> fields_of(const std::string& line) {
  std::vector<std::string> fields(1);
  for (const char c : line) {
    if (c == ',') {
      fields.emplace_back();
    } else if (c != '\r') {
      fields.back() += c;
    }
  }
  return fields;
}

}  // namespace

// ---- restart ----------------------------------------------------------------

NCF_TEST(contract_fabric_restart_with_a_lower_clock_accepts_new_evidence) {
  TempDir directory("contract-clock");
  {
    Opened first = open_fabric(durable(directory.path()), 9000000);
    NCF_REQUIRE(first.fabric != nullptr);
    NCF_REQUIRE(first.fabric->set_topology(topology_of(1)).ok());
    NCF_REQUIRE(make_severe(*first.fabric));
    NCF_REQUIRE(first.fabric->close().ok());
  }
  // Every process counts its ticks from its own start.
  Opened second = open_fabric(durable(directory.path()), 1000);
  NCF_REQUIRE(second.fabric != nullptr);
  const Result<DomainState> restored = second.fabric->domain_state(kDomain);
  NCF_REQUIRE(restored.ok());
  NCF_CHECK(restored.value().state == CongestionState::Stale);
  NCF_CHECK(restored.value().requires_revalidation);

  NCF_REQUIRE(second.fabric->register_publisher(kPublisher, BootId::from_value(18), AuthoritySet::all()).ok());
  NCF_REQUIRE(feed(*second.fabric, {severe_sample(*second.fabric, 1, BootId::from_value(18), 1, 1000)}).accepted == 1);
  const Result<EvaluationOutcome> outcome = second.fabric->evaluate(kDomain);
  NCF_REQUIRE(outcome.ok());
  NCF_CHECK_NE(outcome.value().reason_code, std::string("tick-regression"));
  NCF_CHECK(outcome.value().state == CongestionState::Severe);
  NCF_CHECK(outcome.value().authoritative);
}

NCF_TEST(contract_fabric_mutations_leave_durable_provenance) {
  TempDir directory("contract-provenance");
  {
    Opened opened = open_fabric(durable(directory.path()));
    NCF_REQUIRE(opened.fabric != nullptr);
    NCF_REQUIRE(opened.fabric->set_topology(topology_of(1)).ok());
    NCF_REQUIRE(make_severe(*opened.fabric));
    const Result<InterventionPlan> plan = opened.fabric->plan_last(kDomain);
    NCF_REQUIRE(plan.ok());
    NCF_REQUIRE(!plan.value().authorized.empty());
    NCF_REQUIRE(opened.fabric->fence_publisher(kPublisher, kBoot, FenceReason::Manual, "test").ok());
    NCF_REQUIRE(opened.fabric->close().ok());
  }
  StoreOptions options;
  options.read_only = true;
  StoreReplay replay;
  const Result<Store> store = Store::open(directory.path(), options, replay);
  NCF_REQUIRE(store.ok());
  const DurableDocument& document = store.value().document();
  const auto origin = [&document](ProvenanceId id) {
    return std::find_if(document.provenance.begin(), document.provenance.end(),
                        [id](const Provenance& entry) { return entry.id == id && entry.wall.valid(); }) !=
           document.provenance.end();
  };
  NCF_REQUIRE(!document.interventions.empty());
  NCF_REQUIRE(!document.fences.empty());
  NCF_CHECK(document.interventions.front().provenance.valid());
  NCF_CHECK(origin(document.interventions.front().provenance));
  NCF_CHECK(origin(document.fences.front().provenance));
  NCF_CHECK(std::any_of(document.provenance.begin(), document.provenance.end(), [](const Provenance& entry) {
    return entry.kind == ProvenanceKind::CoordinatorBoot;
  }));
}

// ---- authority changes --------------------------------------------------------

NCF_TEST(contract_fabric_no_intent_from_an_evaluation_under_an_earlier_policy) {
  Opened opened = open_fabric(in_memory());
  NCF_REQUIRE(opened.fabric != nullptr);
  NCF_REQUIRE(opened.fabric->set_topology(topology_of(1)).ok());
  NCF_REQUIRE(make_severe(*opened.fabric));
  NCF_REQUIRE(opened.fabric->set_policy(policy_version(2)).ok());
  const Result<InterventionPlan> plan = opened.fabric->plan_last(kDomain);
  NCF_REQUIRE(plan.ok());
  NCF_CHECK(plan.value().authorized.empty());
  NCF_REQUIRE(!plan.value().suppressed.empty());
  NCF_CHECK(plan.value().suppressed.front().reason == SuppressionReason::GenerationInvalidated);
  NCF_CHECK(opened.fabric->active_intents(kDomain).value().empty());
}

NCF_TEST(contract_fabric_no_intent_from_an_evaluation_under_an_earlier_topology) {
  Opened opened = open_fabric(in_memory());
  NCF_REQUIRE(opened.fabric != nullptr);
  NCF_REQUIRE(opened.fabric->set_topology(topology_of(1)).ok());
  NCF_REQUIRE(make_severe(*opened.fabric));
  NCF_REQUIRE(opened.fabric->set_topology(topology_of(1, 1)).ok());
  const Result<InterventionPlan> plan = opened.fabric->plan_last(kDomain);
  NCF_REQUIRE(plan.ok());
  NCF_CHECK(plan.value().authorized.empty());
  NCF_CHECK(!plan.value().suppressed.empty());
}

NCF_TEST(contract_fabric_no_intent_from_an_evaluation_of_an_earlier_epoch) {
  Opened opened = open_fabric(in_memory());
  NCF_REQUIRE(opened.fabric != nullptr);
  NCF_REQUIRE(opened.fabric->set_topology(topology_of(1)).ok());
  NCF_REQUIRE(make_severe(*opened.fabric));
  NCF_REQUIRE(opened.fabric->advance_epoch(FenceReason::Manual).ok());
  const Result<InterventionPlan> plan = opened.fabric->plan_last(kDomain);
  NCF_REQUIRE(plan.ok());
  NCF_CHECK(plan.value().authorized.empty());
  NCF_REQUIRE(!plan.value().suppressed.empty());
  NCF_CHECK(plan.value().suppressed.front().reason == SuppressionReason::EpochFenced);
}

NCF_TEST(contract_fabric_no_intent_from_evidence_of_a_fenced_publisher) {
  Opened opened = open_fabric(in_memory());
  NCF_REQUIRE(opened.fabric != nullptr);
  NCF_REQUIRE(opened.fabric->set_topology(topology_of(1)).ok());
  NCF_REQUIRE(make_severe(*opened.fabric));
  NCF_REQUIRE(opened.fabric->fence_publisher(kPublisher, kBoot, FenceReason::IntegrityFailure, "bad data").ok());
  const Result<InterventionPlan> plan = opened.fabric->plan_last(kDomain);
  NCF_REQUIRE(plan.ok());
  NCF_CHECK(plan.value().authorized.empty());
}

NCF_TEST(contract_fabric_an_unchanged_state_is_revalidated_after_a_policy_change) {
  Opened opened = open_fabric(in_memory());
  NCF_REQUIRE(opened.fabric != nullptr);
  NCF_REQUIRE(opened.fabric->set_topology(topology_of(1)).ok());
  NCF_REQUIRE(make_severe(*opened.fabric));
  NCF_REQUIRE(opened.fabric->set_policy(policy_version(2)).ok());
  NCF_CHECK(opened.fabric->domain_state(kDomain).value().requires_revalidation);
  NCF_REQUIRE(feed(*opened.fabric, {severe_sample(*opened.fabric, 1, kBoot, 2, opened.fabric->now())}).accepted == 1);
  const Result<EvaluationOutcome> outcome = opened.fabric->evaluate(kDomain);
  NCF_REQUIRE(outcome.ok());
  NCF_CHECK(outcome.value().state == CongestionState::Severe);
  NCF_CHECK(outcome.value().authoritative);
  NCF_CHECK(!opened.fabric->domain_state(kDomain).value().requires_revalidation);
  const Result<InterventionPlan> plan = opened.fabric->plan_last(kDomain);
  NCF_REQUIRE(plan.ok());
  NCF_CHECK(!plan.value().authorized.empty());
}

NCF_TEST(contract_fabric_the_explanation_names_no_withheld_capability) {
  FabricOptions options = in_memory();
  options.local_denied = AuthoritySet::of(Authority::RequestReroute);
  Opened opened = open_fabric(options);
  NCF_REQUIRE(opened.fabric != nullptr);
  NCF_REQUIRE(opened.fabric->set_topology(topology_of(1)).ok());
  NCF_REQUIRE(make_severe(*opened.fabric));
  const Result<Explanation> explanation = opened.fabric->explain_last(kDomain);
  NCF_REQUIRE(explanation.ok());
  NCF_CHECK(!explanation.value().authority.grants(Authority::RequestReroute));
  NCF_CHECK(explanation.value().authority.grants(Authority::ReduceAdmissibleBudget));
}

NCF_TEST(contract_fabric_plan_and_evaluation_share_one_policy) {
  Opened opened = open_fabric(in_memory());
  NCF_REQUIRE(opened.fabric != nullptr);
  NCF_REQUIRE(opened.fabric->set_topology(topology_of(1)).ok());
  NCF_REQUIRE(make_severe(*opened.fabric));
  // Under every even version the recorded evidence is healthy at once, so an
  // intent that names an even version rests on an evaluation under another one.
  const auto lenient = [](std::uint32_t version) {
    CongestionPolicy policy = policy_version(version);
    for (ThresholdRule& rule : policy.rules) {
      const std::uint64_t top = rule.metric == MetricKind::LatencyMicros ? 90000 : 999999;
      rule.watch = top;
      rule.congested = top;
      rule.severe = top;
    }
    policy.hysteresis.deescalate_samples = 1;
    policy.hysteresis.downgrade_margin_ppm = 0;
    policy.recovery.enabled = false;
    policy.fingerprint = fingerprint_policy(policy);
    return policy;
  };
  CongestionPolicy sample = lenient(2);
  NCF_REQUIRE(validate_policy(sample).ok());

  std::atomic<bool> stop{false};
  std::atomic<bool> refused{false};
  std::thread setter([&]() {
    for (std::uint32_t version = 2; !stop.load(); ++version) {
      if (!opened.fabric->set_policy(version % 2 == 0 ? lenient(version) : policy_version(version)).ok()) {
        refused.store(true);
        return;
      }
    }
  });
  std::uint64_t mixed = 0;
  std::uint64_t planned = 0;
  for (int round = 0; round < 60000 && mixed == 0; ++round) {
    const Result<InterventionPlan> plan = opened.fabric->plan(kDomain);
    if (!plan.ok()) {
      continue;
    }
    for (const InterventionIntent& intent : plan.value().authorized) {
      ++planned;
      if (intent.policy.value() % 2 == 0) {
        ++mixed;
      }
    }
  }
  stop.store(true);
  setter.join();
  NCF_CHECK(!refused.load());
  NCF_CHECK(planned > 0);
  NCF_CHECK_EQ(mixed, 0ull);
}

NCF_TEST(contract_fabric_topology_outlives_its_replacement) {
  Opened opened = open_fabric(in_memory());
  NCF_REQUIRE(opened.fabric != nullptr);
  NCF_REQUIRE(opened.fabric->set_topology(topology_of(3)).ok());
  const std::shared_ptr<const TopologyIndex> held = hold_topology(*opened.fabric);
  NCF_REQUIRE(held != nullptr);
  bool intact = true;
  for (std::uint64_t generation = 2; generation < 400 && intact; ++generation) {
    TopologySnapshot next = topology_of(3);
    next.generation = TopologyGeneration::from_value(generation);
    next.fingerprint = fingerprint_topology(next);
    NCF_REQUIRE(opened.fabric->set_topology(next).ok());
    intact = held->snapshot().generation == TopologyGeneration::from_value(1);
  }
  NCF_CHECK(intact);
}

// ---- failed commits -----------------------------------------------------------

NCF_TEST(contract_fabric_a_failed_evaluation_changes_nothing) {
  TempDir directory("contract-failed-evaluation");
  FabricOptions options = durable(directory.path());
  options.store.max_domains = 1;
  Opened opened = open_fabric(options);
  NCF_REQUIRE(opened.fabric != nullptr);
  NCF_REQUIRE(opened.fabric->set_topology(topology_of(1, 1)).ok());
  NCF_REQUIRE(make_severe(*opened.fabric));
  NCF_REQUIRE(feed(*opened.fabric, {severe_sample(*opened.fabric, 2, kBoot, 2, opened.fabric->now())}).accepted == 1);
  const Result<EvaluationOutcome> outcome = opened.fabric->evaluate(kOther);
  NCF_CHECK(outcome.status().code() == ErrCode::LimitExceeded);
  NCF_CHECK(opened.fabric->domain_state(kOther).status().code() == ErrCode::NotFound);
  NCF_CHECK_EQ(opened.fabric->stats().evaluations, 1ull);
  NCF_CHECK_EQ(opened.fabric->stats().transitions, 1ull);
}

NCF_TEST(contract_fabric_a_topology_the_store_refuses_is_not_installed) {
  TempDir directory("contract-failed-topology");
  Opened opened = open_fabric(durable(directory.path()));
  NCF_REQUIRE(opened.fabric != nullptr);
  NCF_REQUIRE(opened.fabric->set_topology(topology_of(1)).ok());
  NCF_REQUIRE(make_severe(*opened.fabric));
  const AuthorityGeneration generation = opened.fabric->authority_generation();
  // Larger than one durable record may be.
  NCF_REQUIRE(!opened.fabric->set_topology(topology_of(100000)).ok());
  NCF_CHECK_EQ(opened.fabric->topology()->snapshot().resources.size(), static_cast<std::size_t>(1));
  NCF_CHECK(opened.fabric->authority_generation() == generation);
  NCF_CHECK(!opened.fabric->domain_state(kDomain).value().requires_revalidation);
}

NCF_TEST(contract_fabric_a_capacity_view_the_store_refuses_is_not_used) {
  TempDir directory("contract-failed-capacity");
  Opened opened = open_fabric(durable(directory.path()));
  NCF_REQUIRE(opened.fabric != nullptr);
  NCF_REQUIRE(opened.fabric->set_topology(topology_of(1)).ok());
  const auto capacity_of = [](std::uint64_t generation, std::uint64_t entries) {
    CapacitySnapshot capacity;
    capacity.id = CapacitySnapshotId::from_value(generation);
    capacity.generation = CapacityGeneration::from_value(generation);
    capacity.epoch = EpochId::from_value(1);
    for (std::uint64_t index = 1; index <= entries; ++index) {
      CapacityEntry entry;
      entry.resource = ResourceId::from_value(index);
      entry.capacity_bps = 100000000000ull;
      capacity.entries.push_back(entry);
    }
    capacity.fingerprint = fingerprint_capacity(capacity);
    return capacity;
  };
  NCF_REQUIRE(opened.fabric->set_capacity(capacity_of(1, 1)).ok());
  NCF_REQUIRE(make_severe(*opened.fabric));
  // Larger than one durable record may be.
  NCF_REQUIRE(!opened.fabric->set_capacity(capacity_of(2, 200000)).ok());
  const Result<EvaluationOutcome> outcome = opened.fabric->evaluate(kDomain);
  NCF_REQUIRE(outcome.ok());
  NCF_CHECK(outcome.value().capacity_generation == CapacityGeneration::from_value(1));
}

NCF_TEST(contract_fabric_a_fence_the_store_refuses_is_not_in_force) {
  TempDir directory("contract-failed-fence");
  Opened opened = open_fabric(durable(directory.path()));
  NCF_REQUIRE(opened.fabric != nullptr);
  NCF_REQUIRE(opened.fabric->set_topology(topology_of(1)).ok());
  NCF_REQUIRE(make_severe(*opened.fabric));
  // The text is longer than a durable record allows.
  NCF_REQUIRE(
      !opened.fabric->fence_publisher(kPublisher, kBoot, FenceReason::Manual, std::string(1000000, 'x')).ok());
  NCF_CHECK(!opened.fabric->is_fenced(kPublisher, kBoot));
  NCF_CHECK(opened.fabric->lookup_publisher(kPublisher, kBoot).ok());
  NCF_CHECK_EQ(opened.fabric->evidence_entry_count(), static_cast<std::size_t>(1));
  NCF_CHECK_EQ(opened.fabric->stats().fences_issued, 0ull);
  NCF_REQUIRE(opened.fabric->fence_publisher(kPublisher, kBoot, FenceReason::Manual, "short").ok());
  NCF_CHECK(opened.fabric->is_fenced(kPublisher, kBoot));
  NCF_CHECK_EQ(opened.fabric->evidence_entry_count(), static_cast<std::size_t>(0));
}

#if defined(_WIN32)
NCF_TEST(contract_fabric_nothing_takes_effect_while_the_journal_refuses_writes) {
  TempDir directory("contract-refused-writes");
  Opened opened = open_fabric(durable(directory.path()));
  NCF_REQUIRE(opened.fabric != nullptr);
  NCF_REQUIRE(opened.fabric->set_topology(topology_of(1)).ok());
  NCF_REQUIRE(make_severe(*opened.fabric));
  const EpochId epoch = opened.fabric->epoch();
  const AuthorityGeneration generation = opened.fabric->authority_generation();
  {
    const WriteBlock block(directory.file("ncf.journal"));
    NCF_REQUIRE(block.held());
    NCF_CHECK(!opened.fabric->plan_last(kDomain).ok());
    NCF_CHECK(opened.fabric->active_intents(kDomain).value().empty());
    NCF_CHECK_EQ(opened.fabric->stats().interventions_authorized, 0ull);
    NCF_CHECK(!opened.fabric->set_policy(policy_version(2)).ok());
    NCF_CHECK_EQ(opened.fabric->policy().version, 1u);
    NCF_CHECK(!opened.fabric->advance_epoch(FenceReason::Manual).ok());
    NCF_CHECK(opened.fabric->epoch() == epoch);
    NCF_CHECK(opened.fabric->authority_generation() == generation);
    NCF_CHECK_EQ(opened.fabric->stats().epoch_advances, 0ull);
    NCF_CHECK(opened.fabric->domain_state(kDomain).value().state == CongestionState::Severe);
    NCF_CHECK(opened.fabric->lookup_publisher(kPublisher, kBoot).ok());
  }
}
#endif

// ---- publishers and evidence ----------------------------------------------------

NCF_TEST(contract_fabric_a_restarted_publisher_is_heard) {
  Opened opened = open_fabric(in_memory());
  NCF_REQUIRE(opened.fabric != nullptr);
  NCF_REQUIRE(opened.fabric->set_topology(topology_of(1)).ok());
  NCF_REQUIRE(opened.fabric->register_publisher(kPublisher, kBoot, AuthoritySet::all()).ok());
  NCF_REQUIRE(feed(*opened.fabric, {severe_sample(*opened.fabric, 1, kBoot, 500, opened.fabric->now())}).accepted == 1);
  NCF_REQUIRE(opened.fabric->unregister_publisher(kPublisher, kBoot, FenceReason::None, {}).ok());

  // The next process of the same publisher counts from one again.
  const BootId next = BootId::from_value(18);
  NCF_REQUIRE(opened.fabric->register_publisher(kPublisher, next, AuthoritySet::all()).ok());
  opened.clock->advance(10);
  const IngestReport report = feed(*opened.fabric, {severe_sample(*opened.fabric, 1, next, 1, opened.fabric->now())});
  NCF_CHECK_EQ(report.accepted, 1ull);
  NCF_CHECK_EQ(report.duplicate, 0ull);
  NCF_CHECK_EQ(opened.fabric->evidence_entry_count(), static_cast<std::size_t>(1));
}

NCF_TEST(contract_fabric_registering_again_keeps_the_generation) {
  Opened opened = open_fabric(in_memory());
  NCF_REQUIRE(opened.fabric != nullptr);
  NCF_REQUIRE(opened.fabric->set_topology(topology_of(2)).ok());
  NCF_REQUIRE(opened.fabric->register_publisher(kPublisher, kBoot, AuthoritySet::all()).ok());
  NCF_REQUIRE(feed(*opened.fabric, {severe_sample(*opened.fabric, 1, kBoot, 9, opened.fabric->now())}).accepted == 1);
  NCF_REQUIRE(opened.fabric->register_publisher(kPublisher, kBoot, AuthoritySet::all()).ok());
  const IngestReport report = feed(*opened.fabric, {severe_sample(*opened.fabric, 2, kBoot, 3, opened.fabric->now())});
  NCF_CHECK_EQ(report.regressed, 1ull);
  NCF_CHECK_EQ(report.accepted, 0ull);
}

NCF_TEST(contract_fabric_expired_evidence_leaves_room_for_current_evidence) {
  FabricOptions options = in_memory();
  options.max_evidence_entries = 2;
  Opened opened = open_fabric(options);
  NCF_REQUIRE(opened.fabric != nullptr);
  NCF_REQUIRE(opened.fabric->set_topology(topology_of(3)).ok());
  NCF_REQUIRE(opened.fabric->register_publisher(kPublisher, kBoot, AuthoritySet::all()).ok());
  const Tick start = opened.fabric->now();
  NCF_REQUIRE(feed(*opened.fabric, {severe_sample(*opened.fabric, 1, kBoot, 1, start),
                                    severe_sample(*opened.fabric, 2, kBoot, 2, start)})
                  .accepted == 2);
  // Still current: the window is full and says so.
  IngestReport report = feed(*opened.fabric, {severe_sample(*opened.fabric, 3, kBoot, 3, start)});
  NCF_CHECK_EQ(report.capacity_rejected, 1ull);
  opened.clock->advance(5000000);
  report = feed(*opened.fabric, {severe_sample(*opened.fabric, 3, kBoot, 4, opened.fabric->now())});
  NCF_CHECK_EQ(report.accepted, 1ull);
  NCF_CHECK_EQ(report.capacity_rejected, 0ull);
}

NCF_TEST(contract_fabric_evidence_of_a_removed_resource_leaves_the_window) {
  FabricOptions options = in_memory();
  options.max_evidence_entries = 1;
  Opened opened = open_fabric(options);
  NCF_REQUIRE(opened.fabric != nullptr);
  NCF_REQUIRE(opened.fabric->set_topology(topology_of(2)).ok());
  NCF_REQUIRE(opened.fabric->register_publisher(kPublisher, kBoot, AuthoritySet::all()).ok());
  NCF_REQUIRE(feed(*opened.fabric, {severe_sample(*opened.fabric, 2, kBoot, 1, opened.fabric->now())}).accepted == 1);
  NCF_REQUIRE(opened.fabric->set_topology(topology_of(1)).ok());
  NCF_CHECK_EQ(feed(*opened.fabric, {severe_sample(*opened.fabric, 1, kBoot, 2, opened.fabric->now())}).accepted, 1ull);
}

NCF_TEST(contract_fabric_a_supplied_request_passes_the_same_gate) {
  Opened opened = open_fabric(in_memory());
  NCF_REQUIRE(opened.fabric != nullptr);
  NCF_REQUIRE(opened.fabric->set_topology(topology_of(2)).ok());
  EvaluationRequest request;
  request.domain = kDomain;
  request.evidence = make_batch({severe_sample(*opened.fabric, 1, kBoot, 1, opened.fabric->now())},
                                opened.fabric->epoch(), opened.fabric->now());
  // Nobody registered this incarnation.
  Result<EvaluationOutcome> outcome = opened.fabric->evaluate(request);
  NCF_REQUIRE(outcome.ok());
  NCF_CHECK(!outcome.value().authoritative);
  NCF_CHECK(outcome.value().state == CongestionState::Unknown);

  NCF_REQUIRE(opened.fabric->register_publisher(kPublisher, kBoot, AuthoritySet::all()).ok());
  request.epoch = EpochId::from_value(99);
  NCF_CHECK(opened.fabric->evaluate(request).status().code() == ErrCode::EpochMismatch);
  request.epoch = opened.fabric->epoch();
  request.authority.generation = AuthorityGeneration::from_value(99);
  NCF_CHECK(opened.fabric->evaluate(request).status().code() == ErrCode::GenerationMismatch);
  request.authority = AuthorityVector{};
  request.only_resource = ResourceId::from_value(1);
  outcome = opened.fabric->evaluate(request);
  NCF_REQUIRE(outcome.ok());
  NCF_CHECK(outcome.value().state == CongestionState::Severe);
  NCF_CHECK_EQ(outcome.value().evidence.resources.size(), static_cast<std::size_t>(1));
}

// ---- bounds ---------------------------------------------------------------------

NCF_TEST(contract_fabric_the_domain_count_is_bounded) {
  Opened opened = open_fabric(in_memory());
  NCF_REQUIRE(opened.fabric != nullptr);
  NCF_REQUIRE(opened.fabric->register_publisher(kPublisher, kBoot, AuthoritySet::all()).ok());
  NCF_REQUIRE(feed(*opened.fabric, {severe_sample(*opened.fabric, 1, kBoot, 1, opened.fabric->now())}).accepted == 1);
  for (std::uint64_t domain = 1; domain <= limits::kMaxDomains; ++domain) {
    NCF_REQUIRE(opened.fabric->evaluate(DomainId::from_value(domain)).ok());
  }
  NCF_CHECK(opened.fabric->evaluate(DomainId::from_value(limits::kMaxDomains + 1)).status().code() ==
            ErrCode::LimitExceeded);
  NCF_CHECK_EQ(opened.fabric->domains().size(), limits::kMaxDomains);
  // A domain that is already known keeps being evaluated.
  NCF_CHECK(opened.fabric->evaluate(kDomain).ok());
}

NCF_TEST(contract_fabric_evidence_beyond_one_evaluation_is_an_error) {
  constexpr std::uint64_t kEntries = limits::kMaxEvidencePerBatch + 8;
  FabricOptions options = in_memory();
  options.max_evidence_entries = kEntries;
  Opened opened = open_fabric(options);
  NCF_REQUIRE(opened.fabric != nullptr);
  NCF_REQUIRE(opened.fabric->set_topology(topology_of(1)).ok());
  NCF_REQUIRE(opened.fabric->register_publisher(kPublisher, kBoot, AuthoritySet::all()).ok());
  std::uint64_t accepted = 0;
  std::vector<EvidenceSample> samples;
  for (std::uint64_t index = 1; index <= kEntries; ++index) {
    samples.push_back(make_sample(ResourceId::from_value(1), kPublisher, opened.fabric->now(),
                                  {{MetricKind::UtilizationPpm, 100000}}, opened.fabric->epoch(), index,
                                  QueueId::from_value(index)));
    if (samples.size() == 30000 || index == kEntries) {
      accepted += feed(*opened.fabric, samples).accepted;
      samples.clear();
    }
  }
  NCF_REQUIRE(accepted == kEntries);
  NCF_CHECK(opened.fabric->evaluate(kDomain).status().code() == ErrCode::LimitExceeded);
}

NCF_TEST(contract_fabric_the_active_intents_stay_within_their_bound) {
  FabricOptions options = in_memory();
  options.max_active_interventions = 2;
  Opened opened = open_fabric(options);
  NCF_REQUIRE(opened.fabric != nullptr);
  NCF_REQUIRE(opened.fabric->set_topology(topology_of(1)).ok());
  NCF_REQUIRE(make_severe(*opened.fabric));
  const Result<InterventionPlan> plan = opened.fabric->plan_last(kDomain);
  NCF_REQUIRE(plan.ok());
  NCF_REQUIRE(plan.value().authorized.size() > 2);
  NCF_CHECK_EQ(opened.fabric->active_intents(kDomain).value().size(), static_cast<std::size_t>(2));
}

// ---- cancellation and close -------------------------------------------------------

NCF_TEST(contract_fabric_every_cancellation_is_counted) {
  Opened opened = open_fabric(in_memory());
  NCF_REQUIRE(opened.fabric != nullptr);
  const CancellationTokenPtr token = make_cancellation_token();
  token->cancel();
  constexpr std::uint64_t kThreads = 8;
  constexpr std::uint64_t kCalls = 100000;
  std::atomic<std::uint64_t> ready{0};
  std::vector<std::thread> workers;
  for (std::uint64_t index = 0; index < kThreads; ++index) {
    workers.emplace_back([&]() {
      ready.fetch_add(1);
      while (ready.load() < kThreads) {
        std::this_thread::yield();
      }
      for (std::uint64_t call = 0; call < kCalls; ++call) {
        (void)opened.fabric->plan_cancellable(kDomain, token).ok();
      }
    });
  }
  for (std::thread& worker : workers) {
    worker.join();
  }
  NCF_CHECK_EQ(opened.fabric->stats().cancellations, kThreads * kCalls);
}

NCF_TEST(contract_fabric_close_answers_closed_and_frees_the_store) {
  TempDir directory("contract-close");
  Opened opened = open_fabric(durable(directory.path()));
  NCF_REQUIRE(opened.fabric != nullptr);
  NCF_REQUIRE(opened.fabric->close().ok());
  NCF_REQUIRE(opened.fabric->close().ok());
  const CancellationTokenPtr token = make_cancellation_token();
  token->cancel();
  NCF_CHECK(opened.fabric->plan_cancellable(kDomain, token).status().code() == ErrCode::Closed);
  NCF_CHECK(opened.fabric->evaluate_cancellable(kDomain, token).status().code() == ErrCode::Closed);
  // Nothing of the closed fabric holds on to the state directory.
  std::error_code error;
  std::filesystem::rename(directory.file("ncf.journal"), directory.file("moved.journal"), error);
  NCF_CHECK(!error);
}

// ---- command line -----------------------------------------------------------------

NCF_TEST(contract_fabric_numbers_on_the_command_line_are_strict) {
  const auto parse = [](std::vector<std::string> words, bool& ok) {
    words.insert(words.begin(), "program");
    std::vector<char*> raw;
    for (std::string& word : words) {
      raw.push_back(word.data());
    }
    ok = true;
    return cli::Args(static_cast<int>(raw.size()), raw.data()).u64_or("n", 7, ok);
  };
  bool ok = false;
  NCF_CHECK_EQ(parse({"--n", "12"}, ok), 12ull);
  NCF_CHECK(ok);
  NCF_CHECK_EQ(parse({"--n=18446744073709551615"}, ok), limits::kMaxU64);
  NCF_CHECK(ok);
  NCF_CHECK_EQ(parse({"--n", "0x1f"}, ok), 31ull);
  NCF_CHECK(ok);
  NCF_CHECK_EQ(parse({}, ok), 7ull);
  NCF_CHECK(ok);
  for (const char* wrong : {"-1", "+1", " 1", "1 ", "1x", "", "0x", "18446744073709551616"}) {
    (void)parse({std::string("--n=") + wrong}, ok);
    if (ok) {
      NCF_FAIL(std::string("accepted as a number: '") + wrong + "'");
    }
  }
  (void)parse({"--n"}, ok);
  NCF_CHECK(!ok);
  (void)parse({"--n", "1", "--n", "2"}, ok);
  NCF_CHECK(!ok);

  const auto list = [](std::string text, bool& valid) {
    std::string program = "program";
    std::string option = "--ids=" + text;
    char* raw[] = {program.data(), option.data()};
    valid = true;
    return cli::Args(2, raw).id_list("ids", valid);
  };
  NCF_CHECK(list("1,0x10,010", ok) == (std::vector<std::uint64_t>{1, 16, 10}));
  NCF_CHECK(ok);
  for (const char* wrong : {"1,,2", "1,", "-1", "1,99999999999999999999"}) {
    (void)list(wrong, ok);
    if (ok) {
      NCF_FAIL(std::string("accepted as a list: '") + wrong + "'");
    }
  }
}

#if defined(NCF_CTL_BINARY)
NCF_TEST(contract_fabric_ctl_refuses_what_it_does_not_know) {
  TempDir directory("contract-ctl-options");
  {
    Opened opened = open_fabric(durable(directory.path()));
    NCF_REQUIRE(opened.fabric != nullptr);
    NCF_REQUIRE(opened.fabric->close().ok());
  }
  const std::string state = directory.path().string();
  NCF_REQUIRE(run_tool(NCF_CTL_BINARY, {"verify", "--state-dir", state}).exit_code == 0);
  NCF_REQUIRE(run_tool(NCF_CTL_BINARY, {"inspect", "--state-dir", state}).exit_code == 0);
  NCF_CHECK_EQ(run_tool(NCF_CTL_BINARY, {"verify", "--state-dir", state, "--strict"}).exit_code, 2);
  NCF_CHECK_EQ(run_tool(NCF_CTL_BINARY, {"verify", "--state-dir", state, "extra"}).exit_code, 2);
  NCF_CHECK_EQ(run_tool(NCF_CTL_BINARY, {"inspect", "--state-dir", state, "--state-dir", "other"}).exit_code, 2);
  NCF_CHECK_EQ(run_tool(NCF_CTL_BINARY, {"version", "--short"}).exit_code, 2);
}

NCF_TEST(contract_fabric_ctl_creates_no_state_directory) {
  TempDir directory("contract-ctl-missing");
  const std::filesystem::path missing = directory.file("mistyped");
  NCF_CHECK_EQ(run_tool(NCF_CTL_BINARY, {"verify", "--state-dir", missing.string()}).exit_code, 1);
  NCF_CHECK_EQ(run_tool(NCF_CTL_BINARY, {"inspect", "--state-dir", missing.string()}).exit_code, 1);
  NCF_CHECK(!std::filesystem::exists(missing));
}

NCF_TEST(contract_fabric_ctl_verify_reports_a_record_that_cannot_be_applied) {
  TempDir directory("contract-ctl-rejected");
  {
    Opened opened = open_fabric(durable(directory.path()));
    NCF_REQUIRE(opened.fabric != nullptr);
    NCF_REQUIRE(opened.fabric->close().ok());
  }
  {
    Result<Journal> journal = Journal::open(directory.file("ncf.journal"), JournalOptions{});
    NCF_REQUIRE(journal.ok());
    const Result<JournalReplay> replay = journal.value().replay();
    NCF_REQUIRE(replay.ok() && replay.value().has_last);
    journal.value().resume_sequence(replay.value().last_header.sequence + 1);
    // A commit whose mutation is missing: well framed, and impossible to apply.
    const std::vector<std::byte> body(6);
    NCF_REQUIRE(journal.value()
                    .append(RecordType::Commit, EpochId::from_value(1), 1, TransactionId::from_value(999999), body)
                    .ok());
  }
  const ToolRun verify = run_tool(NCF_CTL_BINARY, {"verify", "--state-dir", directory.path().string()});
  NCF_CHECK_EQ(verify.exit_code, 1);
  NCF_CHECK(verify.output.find("verify=clean") == std::string::npos);
}

NCF_TEST(contract_fabric_ctl_keeps_stored_text_on_its_line) {
  TempDir directory("contract-ctl-text");
  {
    StoreReplay replay;
    Result<Store> store = Store::open(directory.path(), StoreOptions{}, replay);
    NCF_REQUIRE(store.ok());
    HistoryEntry entry;
    entry.domain = kDomain;
    entry.from = CongestionState::Clear;
    entry.to = CongestionState::Severe;
    entry.tick = 5;
    entry.epoch = EpochId::from_value(1);
    entry.reason = "first\nfence=forged";
    MutationStamp stamp;
    stamp.epoch = EpochId::from_value(1);
    stamp.generation = AuthorityGeneration::from_value(1);
    NCF_REQUIRE(store.value().append_history(entry, stamp).ok());
  }
  const ToolRun inspect = run_tool(NCF_CTL_BINARY, {"inspect", "--state-dir", directory.path().string()});
  NCF_CHECK_EQ(inspect.exit_code, 0);
  NCF_CHECK(inspect.output.find("reason=first") != std::string::npos);
  NCF_CHECK(inspect.output.find("\nfence=forged") == std::string::npos);
}

NCF_TEST(contract_fabric_ctl_reports_output_it_could_not_write) {
  TempDir directory("contract-ctl-output");
  {
    Opened opened = open_fabric(durable(directory.path()));
    NCF_REQUIRE(opened.fabric != nullptr);
    NCF_REQUIRE(opened.fabric->close().ok());
  }
  const std::string state = " --state-dir \"" + directory.path().string() + "\"";
  NCF_CHECK_NE(run_without_output(NCF_CTL_BINARY, "inspect" + state), 0);
  NCF_CHECK_NE(run_without_output(NCF_CTL_BINARY, "verify" + state), 0);
  NCF_CHECK_NE(run_without_output(NCF_CTL_BINARY, "version"), 0);
}
#endif

#if defined(NCF_BENCH_BINARY)
NCF_TEST(contract_fabric_bench_refuses_wrong_options) {
  NCF_CHECK_EQ(run_tool(NCF_BENCH_BINARY, {"--evaluations", "0"}).exit_code, 2);
  NCF_CHECK_EQ(run_tool(NCF_BENCH_BINARY, {"--evaluations", "1", "--output", "x.csv"}).exit_code, 2);
  NCF_CHECK_EQ(run_tool(NCF_BENCH_BINARY, {"--evaluations", "1", "extra"}).exit_code, 2);
  NCF_CHECK_EQ(run_tool(NCF_BENCH_BINARY, {"--evaluations", "1", "--evaluations", "2"}).exit_code, 2);
  NCF_CHECK_EQ(run_tool(NCF_BENCH_BINARY, {"--evaluations", "1", "--out"}).exit_code, 2);
}

NCF_TEST(contract_fabric_bench_keeps_one_state_per_domain) {
  TempDir directory("contract-bench-domains");
  const std::filesystem::path file = directory.file("results.csv");
  NCF_REQUIRE(run_tool(NCF_BENCH_BINARY, {"--evaluations", "64", "--out", file.string()}).exit_code == 0);
  const std::vector<std::byte> bytes = slurp(file);
  const std::string text(reinterpret_cast<const char*>(bytes.data()), bytes.size());
  std::vector<std::pair<std::uint64_t, std::uint64_t>> rows;  // domains, transitions
  std::string line;
  for (const char c : text) {
    if (c != '\n') {
      line += c;
      continue;
    }
    const std::vector<std::string> fields = fields_of(line);
    line.clear();
    if (fields.size() == 13 && fields[0] == "domain-count") {
      rows.emplace_back(std::strtoull(fields[4].c_str(), nullptr, 10), std::strtoull(fields[10].c_str(), nullptr, 10));
    }
  }
  NCF_REQUIRE(rows.size() == 3);
  NCF_CHECK(rows[0].second > 0);
  // Every domain sees the same evidence, so every domain makes the same moves.
  for (const auto& row : rows) {
    NCF_CHECK_EQ(row.second, rows[0].second * row.first);
  }
}

NCF_TEST(contract_fabric_bench_reports_results_it_could_not_write) {
#if defined(_WIN32)
  TempDir directory("contract-bench-output");
  const std::filesystem::path file = directory.file("results.csv");
  const WriteBlock block(file);
  NCF_REQUIRE(block.held());
  const ToolRun run = run_tool(NCF_BENCH_BINARY, {"--evaluations", "1", "--out", file.string()});
#else
  const ToolRun run = run_tool(NCF_BENCH_BINARY, {"--evaluations", "1", "--out", "/dev/full"});
#endif
  NCF_CHECK_EQ(run.exit_code, 1);
  NCF_CHECK_NE(run_without_output(NCF_BENCH_BINARY, "--evaluations 1"), 0);
}
#endif
