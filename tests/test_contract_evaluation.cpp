// Network Congestion Fabric
// Copyright 2026 Summon Software Labs
// SPDX-License-Identifier: Apache-2.0
//
// Documented promises of evaluation, hysteresis, planning and explanation.
#include <algorithm>
#include <cstdint>
#include <memory>
#include <string>
#include <utility>
#include <vector>

#include "framework.hpp"
#include "ncf/eval/evaluator.hpp"
#include "ncf/eval/propagation.hpp"
#include "ncf/fabric/fabric.hpp"
#include "ncf/model/explanation.hpp"
#include "support.hpp"

using namespace ncf;
using namespace ncf::test;

namespace {

const DomainId kDomain = DomainId::from_value(1);
const PublisherId kPublisher = PublisherId::from_value(1);

[[nodiscard]] std::vector<ResourceId> install(EvaluationHarness& harness, std::size_t count) {
  TopologyBuilder builder;
  std::vector<ResourceId> resources;
  for (std::size_t index = 0; index < count; ++index) {
    resources.push_back(builder.add_resource(kDomain));
  }
  harness.set_topology(builder.finish());
  return resources;
}

[[nodiscard]] PlanningContext planning(const EvaluationHarness& harness) {
  const EvaluationContext evaluation = harness.context();
  PlanningContext context;
  context.policy = evaluation.policy;
  context.topology = evaluation.topology;
  context.now = evaluation.now;
  context.epoch = evaluation.epoch;
  context.authority = evaluation.authority;
  return context;
}

[[nodiscard]] std::size_t count_reason(const InterventionPlan& plan, SuppressionReason reason) {
  return static_cast<std::size_t>(
      std::count_if(plan.suppressed.begin(), plan.suppressed.end(),
                    [reason](const SuppressedIntervention& entry) { return entry.reason == reason; }));
}

[[nodiscard]] Explanation explain(const EvaluationOutcome& outcome) {
  Explanation explanation;
  explanation.domain = outcome.domain;
  explanation.state = outcome.state;
  explanation.severity = outcome.severity;
  explanation.reason_code = outcome.reason_code;
  explanation.resources = outcome.evidence.resources;
  explanation.bindings = outcome.evidence.bindings;
  explanation.conflicts = outcome.evidence.conflicts;
  explanation.stale = outcome.evidence.stale;
  return explanation;
}

[[nodiscard]] bool contains(const std::string& text, const std::string& part) {
  return text.find(part) != std::string::npos;
}

/// One live fabric with one resource and one registered publisher.
struct LiveFabric {
  std::shared_ptr<ManualClock> clock;
  std::unique_ptr<Fabric> fabric;
  std::vector<ResourceId> resources;
  std::uint64_t sequence{1};

  [[nodiscard]] bool open(const FabricOptions& options, Tick start) {
    clock = std::make_shared<ManualClock>(start);
    FabricOpenReport report;
    Result<std::unique_ptr<Fabric>> opened = Fabric::open(options, clock, report);
    if (!opened.ok()) {
      return false;
    }
    fabric = std::move(opened.value());
    if (!fabric->has_topology()) {
      TopologyBuilder builder;
      (void)builder.add_resource(kDomain);
      if (!fabric->set_topology(builder.finish()).ok()) {
        return false;
      }
    }
    resources = {ResourceId::from_value(1)};
    return fabric->register_publisher(kPublisher, BootId::from_value(17), AuthoritySet::all()).ok();
  }

  [[nodiscard]] bool ingest_saturated() {
    std::vector<EvidenceSample> samples = saturated_resources(resources, kPublisher, clock->now());
    for (EvidenceSample& sample : samples) {
      sample.epoch = fabric->epoch();
      sample.sequence = ++sequence;
      sample.generation = EvidenceGeneration::from_value(sequence);
      sample.snapshot = compute_snapshot_id(sample);
    }
    const Result<IngestReport> report = fabric->ingest(make_batch(samples, fabric->epoch(), clock->now()));
    return report.ok() && report.value().accepted == samples.size();
  }
};

[[nodiscard]] FabricOptions in_memory() {
  FabricOptions options;
  options.persist = false;
  return options;
}

}  // namespace

// ---- Hysteresis and recovery ------------------------------------------------

NCF_TEST(contract_evaluation_fresh_evidence_revalidates_a_steady_state) {
  LiveFabric live;
  NCF_REQUIRE(live.open(in_memory(), 1000000));
  NCF_REQUIRE(live.ingest_saturated());
  Result<EvaluationOutcome> outcome = live.fabric->evaluate(kDomain);
  NCF_REQUIRE(outcome.ok());
  NCF_CHECK(outcome.value().state == CongestionState::Severe);

  CongestionPolicy policy = make_default_policy();
  policy.version = 2;
  NCF_REQUIRE(live.fabric->set_policy(policy).ok());
  NCF_CHECK(live.fabric->domain_state(kDomain).value().requires_revalidation);

  // The same level, read from new evidence under the new policy.
  live.clock->advance(1000);
  NCF_REQUIRE(live.ingest_saturated());
  outcome = live.fabric->evaluate(kDomain);
  NCF_REQUIRE(outcome.ok());
  NCF_CHECK(outcome.value().state == CongestionState::Severe);
  NCF_CHECK(!outcome.value().requires_revalidation);
  NCF_CHECK(outcome.value().authoritative);
  const Result<InterventionPlan> plan = live.fabric->plan_last(kDomain);
  NCF_REQUIRE(plan.ok());
  NCF_CHECK(!plan.value().authorized.empty());
}

NCF_TEST(contract_evaluation_recovery_hold_never_delays_new_congestion) {
  CongestionPolicy policy = make_default_policy();
  policy.recovery.recovering_hold_ticks = 500000;
  EvaluationHarness harness(policy);
  const std::vector<ResourceId> resources = install(harness, 1);
  NCF_REQUIRE(harness.step(kDomain, saturated_resources(resources, kPublisher, harness.clock().now())).ok());
  harness.advance(1000);
  Result<EvaluationOutcome> outcome =
      harness.repeat(kDomain, idle_resources(resources, kPublisher, harness.clock().now()), 2);
  NCF_REQUIRE(outcome.ok());
  NCF_CHECK(outcome.value().state == CongestionState::Recovering);

  harness.advance(1000);
  outcome = harness.step(kDomain, saturated_resources(resources, kPublisher, harness.clock().now()));
  NCF_REQUIRE(outcome.ok());
  NCF_CHECK(outcome.value().state == CongestionState::Severe);
}

NCF_TEST(contract_evaluation_blackout_never_shortens_a_recovery) {
  EvaluationHarness harness;
  const std::vector<ResourceId> resources = install(harness, 1);
  NCF_REQUIRE(harness.step(kDomain, saturated_resources(resources, kPublisher, harness.clock().now())).ok());
  harness.advance(1000);
  Result<EvaluationOutcome> outcome =
      harness.repeat(kDomain, idle_resources(resources, kPublisher, harness.clock().now()), 2);
  NCF_REQUIRE(outcome.ok());
  NCF_CHECK(outcome.value().state == CongestionState::Recovering);

  outcome = harness.step(kDomain, {});
  NCF_REQUIRE(outcome.ok());
  NCF_CHECK(outcome.value().state == CongestionState::Stale);
  harness.advance(1000);
  outcome = harness.step(kDomain, idle_resources(resources, kPublisher, harness.clock().now()));
  NCF_REQUIRE(outcome.ok());
  // One improved sample after the blackout must not declare the domain healthy.
  NCF_CHECK(outcome.value().state != CongestionState::Clear);
}

NCF_TEST(contract_evaluation_blackout_obeys_the_deescalation_count_without_recovery_phase) {
  CongestionPolicy policy = make_default_policy();
  policy.recovery.enabled = false;
  policy.hysteresis.deescalate_samples = 3;
  EvaluationHarness harness(policy);
  const std::vector<ResourceId> resources = install(harness, 1);
  NCF_REQUIRE(harness.step(kDomain, saturated_resources(resources, kPublisher, harness.clock().now())).ok());
  NCF_REQUIRE(harness.step(kDomain, {}).ok());
  harness.advance(1000);
  const std::vector<EvidenceSample> idle = idle_resources(resources, kPublisher, harness.clock().now());
  Result<EvaluationOutcome> outcome = harness.step(kDomain, idle);
  NCF_REQUIRE(outcome.ok());
  NCF_CHECK(outcome.value().state != CongestionState::Clear);
  outcome = harness.repeat(kDomain, idle, 2);
  NCF_REQUIRE(outcome.ok());
  NCF_CHECK(outcome.value().state == CongestionState::Clear);
}

NCF_TEST(contract_evaluation_regressed_tick_is_refused_every_time) {
  EvaluationHarness harness;
  const std::vector<ResourceId> resources = install(harness, 1);
  NCF_REQUIRE(harness.step(kDomain, saturated_resources(resources, kPublisher, harness.clock().now())).ok());
  harness.advance(5000);
  NCF_REQUIRE(harness.step(kDomain, saturated_resources(resources, kPublisher, harness.clock().now())).ok());

  harness.clock().set(1003000);
  for (int attempt = 0; attempt < 2; ++attempt) {
    const Result<EvaluationOutcome> outcome =
        harness.step(kDomain, saturated_resources(resources, kPublisher, harness.clock().now()));
    NCF_REQUIRE(outcome.ok());
    NCF_CHECK_EQ(outcome.value().reason_code, std::string("tick-regression"));
  }
  NCF_CHECK_EQ(harness.prior().last_evaluated_tick, 1005000ull);
}

NCF_TEST(contract_evaluation_restart_with_a_younger_clock_keeps_evaluating) {
  TempDir directory("contract-restart-clock");
  FabricOptions options;
  options.persist = true;
  options.state_directory = directory.path();
  {
    LiveFabric live;
    NCF_REQUIRE(live.open(options, 900000000));
    NCF_REQUIRE(live.ingest_saturated());
    NCF_REQUIRE(live.fabric->evaluate(kDomain).ok());
    NCF_REQUIRE(live.fabric->close().ok());
  }
  // A steady clock starts near zero in every process.
  LiveFabric live;
  NCF_REQUIRE(live.open(options, 5000));
  NCF_REQUIRE(live.ingest_saturated());
  const Result<EvaluationOutcome> outcome = live.fabric->evaluate(kDomain);
  NCF_REQUIRE(outcome.ok());
  NCF_CHECK_NE(outcome.value().reason_code, std::string("tick-regression"));
  NCF_CHECK(outcome.value().state == CongestionState::Severe);
  NCF_REQUIRE(live.fabric->close().ok());
}

// ---- Coverage and evidence --------------------------------------------------

NCF_TEST(contract_evaluation_silent_resource_is_never_healthy) {
  EvaluationHarness harness;
  const std::vector<ResourceId> resources = install(harness, 2);
  const Result<EvaluationOutcome> outcome =
      harness.repeat(kDomain, idle_resources({resources[0]}, kPublisher, harness.clock().now()), 4);
  NCF_REQUIRE(outcome.ok());
  NCF_CHECK(outcome.value().state == CongestionState::Watch);
}

NCF_TEST(contract_evaluation_silence_of_the_congested_resource_is_no_improvement) {
  EvaluationHarness harness;
  const std::vector<ResourceId> resources = install(harness, 2);
  std::vector<EvidenceSample> samples = saturated_resources({resources[0]}, kPublisher, harness.clock().now());
  const std::vector<EvidenceSample> idle = idle_resources({resources[1]}, kPublisher, harness.clock().now());
  samples.insert(samples.end(), idle.begin(), idle.end());
  Result<EvaluationOutcome> outcome = harness.step(kDomain, samples);
  NCF_REQUIRE(outcome.ok());
  NCF_CHECK(outcome.value().state == CongestionState::Severe);
  outcome = harness.repeat(kDomain, idle, 6);
  NCF_REQUIRE(outcome.ok());
  NCF_CHECK(outcome.value().state != CongestionState::Clear);
  NCF_CHECK(outcome.value().state != CongestionState::Recovering);
}

NCF_TEST(contract_evaluation_repeated_samples_never_hide_a_contradiction) {
  EvaluationHarness harness;
  const std::vector<ResourceId> resources = install(harness, 1);
  const Tick now = harness.clock().now();
  std::vector<EvidenceSample> samples;
  for (std::uint64_t index = 0; index < 64; ++index) {
    samples.push_back(make_sample(resources[0], kPublisher, now - 64 + index,
                                  {{MetricKind::UtilizationPpm, 990000}, {MetricKind::QueueOccupancyPpm, 900000}},
                                  EpochId::from_value(1), index + 1));
  }
  const std::vector<EvidenceSample> calm = idle_resources(resources, PublisherId::from_value(2), now);
  samples.insert(samples.end(), calm.begin(), calm.end());
  const Result<EvaluationOutcome> outcome = harness.step(kDomain, samples);
  NCF_REQUIRE(outcome.ok());
  NCF_CHECK(outcome.value().state == CongestionState::Conflict);
  NCF_CHECK(!outcome.value().evidence.conflicts.empty());
}

NCF_TEST(contract_evaluation_disagreement_beyond_the_publisher_bound_is_a_conflict) {
  EvaluationHarness harness;
  const std::vector<ResourceId> resources = install(harness, 1);
  const Tick now = harness.clock().now();
  std::vector<EvidenceSample> samples;
  for (std::uint64_t publisher = 1; publisher <= 65; ++publisher) {
    const std::uint64_t value = publisher == 65 ? 100000 : 990000;
    samples.push_back(make_sample(resources[0], PublisherId::from_value(publisher), now,
                                  {{MetricKind::UtilizationPpm, value}, {MetricKind::QueueOccupancyPpm, value}}));
  }
  const Result<EvaluationOutcome> outcome = harness.step(kDomain, samples);
  NCF_REQUIRE(outcome.ok());
  NCF_CHECK(outcome.value().state == CongestionState::Conflict);
  NCF_CHECK(outcome.value().evidence.truncated_sections > 0);
}

NCF_TEST(contract_evaluation_sample_order_never_decides) {
  std::vector<CongestionState> states;
  for (int pass = 0; pass < 2; ++pass) {
    EvaluationHarness harness;
    const std::vector<ResourceId> resources = install(harness, 1);
    const Tick now = harness.clock().now();
    EvidenceSample first = saturated_resources(resources, kPublisher, now).front();
    EvidenceSample second = idle_resources(resources, kPublisher, now).front();
    // One generation of one publisher: only the sequence says which is newer.
    second.sequence = 2;
    second.snapshot = compute_snapshot_id(second);
    std::vector<EvidenceSample> samples = {first, second};
    if (pass == 1) {
      std::reverse(samples.begin(), samples.end());
    }
    const Result<EvaluationOutcome> outcome = harness.step(kDomain, samples);
    NCF_REQUIRE(outcome.ok());
    states.push_back(outcome.value().state);
    NCF_CHECK_EQ(outcome.value().evidence.bindings.front().value, 100000ull);
  }
  NCF_CHECK(states[0] == states[1]);
}

NCF_TEST(contract_evaluation_undated_observation_is_no_evidence) {
  EvaluationHarness harness;
  const std::vector<ResourceId> resources = install(harness, 1);
  harness.clock().set(1000);
  const Result<EvaluationOutcome> outcome =
      harness.step(kDomain, saturated_resources(resources, kPublisher, kNoTick));
  NCF_REQUIRE(outcome.ok());
  NCF_CHECK_EQ(outcome.value().evidence.samples_accepted, static_cast<std::size_t>(0));
  NCF_CHECK(!outcome.value().authoritative);
}

NCF_TEST(contract_evaluation_metrics_per_sample_limit_is_enforced) {
  EvaluationHarness harness;
  harness.policy().limits.max_metrics_per_sample = 2;
  const std::vector<ResourceId> resources = install(harness, 1);
  const Result<EvaluationOutcome> outcome =
      harness.step(kDomain, saturated_resources(resources, kPublisher, harness.clock().now()));
  NCF_REQUIRE(outcome.ok());
  NCF_CHECK_EQ(outcome.value().evidence.samples_rejected, static_cast<std::size_t>(1));
  NCF_CHECK_EQ(outcome.value().evidence.samples_accepted, static_cast<std::size_t>(0));
}

NCF_TEST(contract_evaluation_state_names_its_evaluation_and_evidence) {
  EvaluationHarness harness;
  const std::vector<ResourceId> resources = install(harness, 1);
  const std::vector<EvidenceSample> samples =
      saturated_resources(resources, kPublisher, harness.clock().now());
  const Result<EvaluationOutcome> outcome = harness.step(kDomain, samples);
  NCF_REQUIRE(outcome.ok());
  NCF_CHECK(outcome.value().updated.last_evaluation == outcome.value().id);
  NCF_CHECK(outcome.value().updated.last_evidence == samples.front().snapshot);
}

// ---- Planning ---------------------------------------------------------------

NCF_TEST(contract_evaluation_planning_applies_the_freshness_bound_of_each_metric) {
  EvaluationHarness harness;
  for (ThresholdRule& rule : harness.policy().rules) {
    rule.max_age_ticks = 100;
  }
  const std::vector<ResourceId> resources = install(harness, 1);
  const Result<EvaluationOutcome> outcome =
      harness.step(kDomain, saturated_resources(resources, kPublisher, harness.clock().now()));
  NCF_REQUIRE(outcome.ok());
  PlanningContext context = planning(harness);
  context.now += 100;
  Result<InterventionPlan> plan = InterventionPlanner::plan(outcome.value(), context, {});
  NCF_REQUIRE(plan.ok());
  NCF_CHECK(!plan.value().authorized.empty());
  context.now += 1;
  plan = InterventionPlanner::plan(outcome.value(), context, {});
  NCF_REQUIRE(plan.ok());
  NCF_CHECK(plan.value().authorized.empty());
  NCF_CHECK(count_reason(plan.value(), SuppressionReason::StaleEvidence) > 0);
}

NCF_TEST(contract_evaluation_planning_needs_every_reading_fresh) {
  EvaluationHarness harness;
  harness.clock().set(5000000);
  const std::vector<ResourceId> resources = install(harness, 2);
  const Tick now = harness.clock().now();
  // The congested resource was observed long ago, the idle one just now.
  std::vector<EvidenceSample> samples = saturated_resources({resources[0]}, kPublisher, now - 900000);
  const std::vector<EvidenceSample> idle = idle_resources({resources[1]}, kPublisher, now);
  samples.insert(samples.end(), idle.begin(), idle.end());
  const Result<EvaluationOutcome> outcome = harness.step(kDomain, samples);
  NCF_REQUIRE(outcome.ok());
  NCF_CHECK(outcome.value().state == CongestionState::Severe);
  PlanningContext context = planning(harness);
  context.now += 200000;
  const Result<InterventionPlan> plan = InterventionPlanner::plan(outcome.value(), context, {});
  NCF_REQUIRE(plan.ok());
  NCF_CHECK(plan.value().authorized.empty());
}

NCF_TEST(contract_evaluation_intent_carries_the_evidence_of_its_target) {
  EvaluationHarness harness;
  const std::vector<ResourceId> resources = install(harness, 3);
  const std::vector<EvidenceSample> samples =
      saturated_resources(resources, kPublisher, harness.clock().now());
  const Result<EvaluationOutcome> outcome = harness.step(kDomain, samples);
  NCF_REQUIRE(outcome.ok());
  const Result<InterventionPlan> plan = InterventionPlanner::plan(outcome.value(), planning(harness), {});
  NCF_REQUIRE(plan.ok());
  NCF_CHECK(plan.value().authorized.size() >= resources.size());
  for (const InterventionIntent& intent : plan.value().authorized) {
    for (const EvidenceSample& sample : samples) {
      if (sample.resource == intent.resource) {
        NCF_CHECK(intent.evidence == sample.snapshot);
      }
    }
  }
}

NCF_TEST(contract_evaluation_plan_bound_holds_inside_one_rule) {
  EvaluationHarness harness;
  harness.policy().limits.max_interventions_per_plan = 2;
  const std::vector<ResourceId> resources = install(harness, 5);
  const Result<EvaluationOutcome> outcome =
      harness.step(kDomain, saturated_resources(resources, kPublisher, harness.clock().now()));
  NCF_REQUIRE(outcome.ok());
  const Result<InterventionPlan> plan = InterventionPlanner::plan(outcome.value(), planning(harness), {});
  NCF_REQUIRE(plan.ok());
  NCF_CHECK_EQ(plan.value().authorized.size(), static_cast<std::size_t>(2));
  NCF_CHECK(count_reason(plan.value(), SuppressionReason::LimitExceeded) > 0);
}

NCF_TEST(contract_evaluation_unlisted_suppressions_are_reported) {
  EvaluationHarness harness;
  harness.policy().limits.max_interventions_per_plan = 1;
  const std::vector<ResourceId> resources = install(harness, 10);
  const Result<EvaluationOutcome> outcome =
      harness.step(kDomain, saturated_resources(resources, kPublisher, harness.clock().now()));
  NCF_REQUIRE(outcome.ok());
  PlanningContext context = planning(harness);
  context.authority.denied = AuthoritySet::all();
  const Result<InterventionPlan> plan = InterventionPlanner::plan(outcome.value(), context, {});
  NCF_REQUIRE(plan.ok());
  NCF_CHECK(plan.value().authorized.empty());
  NCF_REQUIRE(!plan.value().suppressed.empty());
  // Five rules for ten resources, four of the fifty refusals are listed.
  NCF_CHECK(plan.value().suppressed.size() < 10);
  NCF_CHECK(plan.value().suppressed.back().reason == SuppressionReason::LimitExceeded);
  NCF_CHECK(contains(plan.value().suppressed.back().detail, "46 further"));
}

NCF_TEST(contract_evaluation_older_evaluation_authorizes_nothing_after_an_authority_change) {
  LiveFabric policy_change;
  NCF_REQUIRE(policy_change.open(in_memory(), 1000000));
  NCF_REQUIRE(policy_change.ingest_saturated());
  NCF_REQUIRE(policy_change.fabric->evaluate(kDomain).ok());
  CongestionPolicy policy = make_default_policy();
  policy.version = 2;
  NCF_REQUIRE(policy_change.fabric->set_policy(policy).ok());
  const Result<InterventionPlan> after_policy = policy_change.fabric->plan_last(kDomain);
  NCF_CHECK(!after_policy.ok() || after_policy.value().authorized.empty());

  LiveFabric epoch_change;
  NCF_REQUIRE(epoch_change.open(in_memory(), 1000000));
  NCF_REQUIRE(epoch_change.ingest_saturated());
  NCF_REQUIRE(epoch_change.fabric->evaluate(kDomain).ok());
  NCF_REQUIRE(epoch_change.fabric->advance_epoch(FenceReason::Manual).ok());
  const Result<InterventionPlan> after_epoch = epoch_change.fabric->plan_last(kDomain);
  NCF_CHECK(!after_epoch.ok() || after_epoch.value().authorized.empty());
}

NCF_TEST(contract_evaluation_planner_names_why_an_older_evaluation_is_refused) {
  EvaluationHarness harness;
  const std::vector<ResourceId> resources = install(harness, 1);
  const Result<EvaluationOutcome> outcome =
      harness.step(kDomain, saturated_resources(resources, kPublisher, harness.clock().now()));
  NCF_REQUIRE(outcome.ok());
  PlanningContext generation = planning(harness);
  generation.authority.generation = AuthorityGeneration::from_value(2);
  Result<InterventionPlan> plan = InterventionPlanner::plan(outcome.value(), generation, {});
  NCF_REQUIRE(plan.ok());
  NCF_CHECK(plan.value().authorized.empty());
  NCF_CHECK(count_reason(plan.value(), SuppressionReason::GenerationInvalidated) > 0);
  PlanningContext epoch = planning(harness);
  epoch.epoch = EpochId::from_value(2);
  epoch.authority.epoch = epoch.epoch;
  plan = InterventionPlanner::plan(outcome.value(), epoch, {});
  NCF_REQUIRE(plan.ok());
  NCF_CHECK(plan.value().authorized.empty());
  NCF_CHECK(count_reason(plan.value(), SuppressionReason::EpochFenced) > 0);
}

NCF_TEST(contract_evaluation_policy_cannot_switch_off_the_evidence_gates) {
  EvaluationHarness harness;
  for (InterventionRule& rule : harness.policy().interventions) {
    rule.require_authoritative_state = false;
    rule.require_fresh_evidence = false;
  }
  const std::vector<ResourceId> resources = install(harness, 1);
  // UNKNOWN: every intent is suppressed, and the reason is named.
  Result<EvaluationOutcome> outcome = harness.step(kDomain, {});
  NCF_REQUIRE(outcome.ok());
  NCF_CHECK(outcome.value().state == CongestionState::Unknown);
  Result<InterventionPlan> plan = InterventionPlanner::plan(outcome.value(), planning(harness), {});
  NCF_REQUIRE(plan.ok());
  NCF_CHECK(plan.value().authorized.empty());
  NCF_CHECK_EQ(count_reason(plan.value(), SuppressionReason::NonAuthoritativeState),
               harness.policy().interventions.size());
  // Evidence that went stale before the planning tick.
  outcome = harness.step(kDomain, saturated_resources(resources, kPublisher, harness.clock().now()));
  NCF_REQUIRE(outcome.ok());
  NCF_CHECK(outcome.value().state == CongestionState::Severe);
  PlanningContext late = planning(harness);
  late.now += harness.policy().freshness.default_max_age_ticks + 1;
  plan = InterventionPlanner::plan(outcome.value(), late, {});
  NCF_REQUIRE(plan.ok());
  NCF_CHECK(plan.value().authorized.empty());
}

NCF_TEST(contract_evaluation_explanation_bound_never_decides_about_intents) {
  EvaluationHarness harness;
  harness.policy().limits.max_explanation_entries = 1;
  const std::vector<ResourceId> resources = install(harness, 3);
  const Result<EvaluationOutcome> outcome =
      harness.step(kDomain, saturated_resources(resources, kPublisher, harness.clock().now()));
  NCF_REQUIRE(outcome.ok());
  const Result<InterventionPlan> plan = InterventionPlanner::plan(outcome.value(), planning(harness), {});
  NCF_REQUIRE(plan.ok());
  NCF_CHECK_EQ(count_reason(plan.value(), SuppressionReason::MissingEvidence), static_cast<std::size_t>(0));
  for (const ResourceId resource : resources) {
    NCF_CHECK(std::any_of(plan.value().authorized.begin(), plan.value().authorized.end(),
                          [resource](const InterventionIntent& intent) { return intent.resource == resource; }));
  }
}

NCF_TEST(contract_evaluation_target_without_evidence_gets_no_intent_without_topology) {
  EvaluationHarness harness;
  harness.clock().set(9000000);
  const Tick now = harness.clock().now();
  const ResourceId fresh = ResourceId::from_value(1);
  const ResourceId silent = ResourceId::from_value(2);
  std::vector<EvidenceSample> samples = saturated_resources({fresh}, kPublisher, now);
  const std::vector<EvidenceSample> old = saturated_resources({silent}, kPublisher, now - 5000000);
  samples.insert(samples.end(), old.begin(), old.end());
  const Result<EvaluationOutcome> outcome = harness.step(kDomain, samples);
  NCF_REQUIRE(outcome.ok());
  NCF_CHECK(outcome.value().state == CongestionState::Severe);
  const Result<InterventionPlan> plan = InterventionPlanner::plan(outcome.value(), planning(harness), {});
  NCF_REQUIRE(plan.ok());
  NCF_CHECK(!plan.value().authorized.empty());
  for (const InterventionIntent& intent : plan.value().authorized) {
    NCF_CHECK(intent.resource == fresh);
  }
  NCF_CHECK(count_reason(plan.value(), SuppressionReason::MissingEvidence) > 0);
}

NCF_TEST(contract_evaluation_class_rule_needs_a_known_serving_class) {
  EvaluationHarness harness;
  for (InterventionRule& rule : harness.policy().interventions) {
    rule.target_class = ClassId::from_value(7);
  }
  const Result<EvaluationOutcome> outcome = harness.step(
      kDomain, saturated_resources({ResourceId::from_value(1)}, kPublisher, harness.clock().now()));
  NCF_REQUIRE(outcome.ok());
  const Result<InterventionPlan> plan = InterventionPlanner::plan(outcome.value(), planning(harness), {});
  NCF_REQUIRE(plan.ok());
  NCF_CHECK(plan.value().authorized.empty());
  NCF_CHECK(count_reason(plan.value(), SuppressionReason::TargetNotPresent) > 0);
}

// ---- Propagation, topology and policy ---------------------------------------

NCF_TEST(contract_evaluation_path_that_returns_to_a_node_carries_every_next_hop) {
  TopologyBuilder builder;
  const ResourceId first = builder.add_resource(kDomain);
  const ResourceId second = builder.add_resource(kDomain);
  const ResourceId third = builder.add_resource(kDomain);
  (void)builder.add_path({first, second, first, third});
  Result<TopologyIndex> index = TopologyIndex::build(builder.finish());
  NCF_REQUIRE(index.ok());
  PropagationPolicy policy;
  policy.max_depth = 1;
  const Result<PropagationResult> result =
      PropagationEngine::propagate(index.value(), {{first, Severity::Severe}}, policy, 64);
  NCF_REQUIRE(result.ok());
  NCF_CHECK_EQ(result.value().induced.size(), static_cast<std::size_t>(2));
}

NCF_TEST(contract_evaluation_considered_paths_are_bounded_and_the_cut_is_reported) {
  TopologyBuilder builder;
  const ResourceId source = builder.add_resource(kDomain);
  const ResourceId second = builder.add_resource(kDomain);
  const ResourceId third = builder.add_resource(kDomain);
  (void)builder.add_path({source, second});
  (void)builder.add_path({source, third});
  EvaluationHarness harness;
  harness.policy().limits.max_paths_considered = 1;
  harness.set_topology(builder.finish());
  const Result<EvaluationOutcome> outcome =
      harness.step(kDomain, saturated_resources({source}, kPublisher, harness.clock().now()));
  NCF_REQUIRE(outcome.ok());
  NCF_CHECK_EQ(outcome.value().evidence.propagation.size(), static_cast<std::size_t>(1));
  NCF_CHECK(outcome.value().evidence.truncated_sections > 0);
}

NCF_TEST(contract_evaluation_explanation_bound_never_cuts_propagation) {
  TopologyBuilder builder;
  const DomainId other = DomainId::from_value(2);
  const ResourceId foreign_first = builder.add_resource(other);
  const ResourceId foreign_second = builder.add_resource(other);
  const ResourceId source = builder.add_resource(kDomain);
  const ResourceId neighbour = builder.add_resource(kDomain);
  builder.link(source, foreign_first);
  builder.link(source, foreign_second);
  builder.link(source, neighbour);
  EvaluationHarness harness;
  harness.policy().limits.max_explanation_entries = 2;
  harness.set_topology(builder.finish());
  const Result<EvaluationOutcome> outcome =
      harness.step(kDomain, saturated_resources({source}, kPublisher, harness.clock().now()));
  NCF_REQUIRE(outcome.ok());
  NCF_REQUIRE(outcome.value().evidence.resources.size() == 2);
  NCF_CHECK(outcome.value().evidence.resources[1].resource == neighbour);
  NCF_CHECK(outcome.value().evidence.resources[1].raw_severity == Severity::Watch);
}

NCF_TEST(contract_evaluation_domain_bound_of_a_topology_is_enforced) {
  TopologyBuilder builder;
  for (std::uint64_t domain = 1; domain <= limits::kMaxDomains; ++domain) {
    (void)builder.add_resource(DomainId::from_value(domain));
  }
  NCF_CHECK(TopologyIndex::build(builder.finish()).ok());
  (void)builder.add_resource(DomainId::from_value(limits::kMaxDomains + 1));
  NCF_CHECK(TopologyIndex::build(builder.finish()).status().code() == ErrCode::LimitExceeded);
}

NCF_TEST(contract_evaluation_undefined_values_are_refused) {
  NCF_CHECK(!validate_metric_value(static_cast<MetricKind>(200), 0).ok);
  CongestionPolicy metric = make_default_policy();
  metric.rules[0].metric = static_cast<MetricKind>(200);
  metric.rules[0].watch = 0;
  metric.rules[0].congested = 0;
  metric.rules[0].severe = 0;
  NCF_CHECK(!validate_policy(metric).ok());
  CongestionPolicy comparison = make_default_policy();
  comparison.rules[0].op = static_cast<ThresholdOp>(9);
  comparison.rules[0].watch = 3;
  comparison.rules[0].congested = 2;
  comparison.rules[0].severe = 1;
  NCF_CHECK(!validate_policy(comparison).ok());
  CongestionPolicy mode = make_default_policy();
  mode.contradiction.mode = static_cast<ContradictionPolicy::Mode>(9);
  NCF_CHECK(!validate_policy(mode).ok());
  CongestionPolicy severity = make_default_policy();
  severity.interventions[0].at_least = static_cast<Severity>(9);
  NCF_CHECK(!validate_policy(severity).ok());
}

// ---- Explanation ------------------------------------------------------------

NCF_TEST(contract_evaluation_explanation_names_stale_and_future_readings) {
  EvaluationHarness harness;
  harness.clock().set(9000000);
  const std::vector<ResourceId> resources = install(harness, 2);
  const Tick now = harness.clock().now();
  std::vector<EvidenceSample> samples = saturated_resources({resources[0]}, kPublisher, now - 5000000);
  const std::vector<EvidenceSample> ahead = saturated_resources({resources[1]}, kPublisher, now + 500);
  samples.insert(samples.end(), ahead.begin(), ahead.end());
  const Result<EvaluationOutcome> outcome = harness.step(kDomain, samples);
  NCF_REQUIRE(outcome.ok());
  const std::string text = explain(outcome.value()).render();
  NCF_CHECK(contains(text, "coverage=none stale=yes"));
  NCF_CHECK(contains(text, "stale_samples=4"));
  NCF_CHECK(contains(text, " future=yes publisher="));
}

NCF_TEST(contract_evaluation_undecided_state_has_no_severity) {
  EvaluationHarness harness;
  (void)install(harness, 1);
  const Result<EvaluationOutcome> outcome = harness.step(kDomain, {});
  NCF_REQUIRE(outcome.ok());
  const Explanation explanation = explain(outcome.value());
  NCF_CHECK(!contains(explanation.render(), "severity=clear"));
  NCF_CHECK(!contains(explanation.summary(), "severity=clear"));
}

NCF_TEST(contract_evaluation_resolved_contradiction_names_the_selection) {
  EvaluationHarness harness;
  harness.policy().contradiction.mode = ContradictionPolicy::Mode::PreferNewest;
  const std::vector<ResourceId> resources = install(harness, 1);
  const Tick now = harness.clock().now();
  std::vector<EvidenceSample> samples = saturated_resources(resources, kPublisher, now - 1000);
  const std::vector<EvidenceSample> calm = idle_resources(resources, PublisherId::from_value(2), now);
  samples.insert(samples.end(), calm.begin(), calm.end());
  const Result<EvaluationOutcome> outcome = harness.step(kDomain, samples);
  NCF_REQUIRE(outcome.ok());
  NCF_CHECK(contains(explain(outcome.value()).render(),
                     "resolved=yes selected_publisher=" + to_string(PublisherId::from_value(2))));
}

NCF_TEST(contract_evaluation_cut_header_is_marked) {
  Explanation explanation;
  explanation.domain = kDomain;
  explanation.reason_code = "steady";
  for (std::size_t bound = 60; bound < explanation.render().size(); ++bound) {
    const std::string text = explanation.render(bound);
    NCF_CHECK(text.size() <= bound);
    NCF_CHECK(contains(text, "truncated-sections="));
  }
}

NCF_TEST(contract_evaluation_first_clear_state_is_no_recovery) {
  EvaluationHarness harness;
  const std::vector<ResourceId> resources = install(harness, 1);
  const Result<EvaluationOutcome> outcome =
      harness.step(kDomain, idle_resources(resources, kPublisher, harness.clock().now()));
  NCF_REQUIRE(outcome.ok());
  NCF_CHECK(outcome.value().state == CongestionState::Clear);
  NCF_CHECK_NE(outcome.value().reason_code, std::string("recovery-complete"));
}
