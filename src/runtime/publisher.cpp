// Network Congestion Fabric
// Copyright 2026 Summon Software Labs
// SPDX-License-Identifier: Apache-2.0

#include "ncf/runtime/publisher.hpp"

#include <algorithm>
#include <chrono>
#include <optional>
#include <span>
#include <string>
#include <string_view>
#include <utility>
#include <vector>

#include "ncf/core/checked.hpp"
#include "ncf/ipc/channel.hpp"
#include "ncf/ipc/process.hpp"
#include "ncf/transport/frame.hpp"

namespace ncf {

namespace {

constexpr std::size_t kReadBufferBytes = 8192;

[[nodiscard]] Tick local_now() noexcept {
  const auto now = std::chrono::steady_clock::now().time_since_epoch();
  return static_cast<Tick>(std::chrono::duration_cast<std::chrono::microseconds>(now).count());
}

/// The publisher stamps observations in the coordinator's tick domain. The two
/// processes are separate, so the publisher derives an offset from the
/// coordinator's own clock reading in the handshake. This is an approximation
/// and is labelled as one.
struct TickBridge {
  /// The same moment on both clocks. Their origins are independent, so either
  /// one can read lower; only the time passed since then is carried over.
  Tick local_origin{0};
  Tick remote_origin{0};
  bool aligned{false};

  [[nodiscard]] Tick stamp(Tick local) const noexcept {
    return aligned ? saturating_add(remote_origin, saturating_sub(local, local_origin)) : local;
  }
};

/// The value of a ramped metric for one sample. A ramp ends at zero, which means
/// "omit the metric", and at the largest representable value.
[[nodiscard]] std::uint64_t metric_value(std::uint64_t base, std::int64_t step, std::size_t index) {
  const std::uint64_t size = step < 0 ? 0u - static_cast<std::uint64_t>(step) : static_cast<std::uint64_t>(step);
  const std::uint64_t distance = saturating_mul(size, static_cast<std::uint64_t>(index));
  return step < 0 ? saturating_sub(base, distance) : saturating_add(base, distance);
}

/// A value the metric cannot have is an error of the script. Leaving the metric
/// out instead would send different evidence than the script describes.
[[nodiscard]] VoidResult apply_sample_metrics(EvidenceSample& sample, const PublisherScript& script,
                                              std::size_t index) {
  const std::pair<MetricKind, std::uint64_t> values[] = {
      {MetricKind::UtilizationPpm, metric_value(script.utilization_ppm, script.utilization_step_ppm, index)},
      {MetricKind::QueueOccupancyPpm, metric_value(script.queue_ppm, script.queue_step_ppm, index)},
      {MetricKind::BufferUtilizationPpm, script.buffer_ppm},
      {MetricKind::LossRatePpm, metric_value(script.loss_ppm, script.loss_step_ppm, index)},
      {MetricKind::LatencyMicros, script.latency_micros},
      {MetricKind::JitterMicros, script.jitter_micros},
      {MetricKind::ResidualCapacityBps, script.residual_bps},
      {MetricKind::EgressRateBps, script.egress_bps},
  };
  for (const auto& [kind, value] : values) {
    if (value == 0) {
      continue;
    }
    const VoidResult inserted = sample.metrics.set(kind, value);
    if (!inserted.ok()) {
      return Status(inserted.status().code(), inserted.status().message(),
                    std::string(to_string(kind)) + "=" + std::to_string(value));
    }
  }
  return VoidResult{};
}

/// Send one request and wait for the frame that answers it. An error or fence
/// notice is returned in place of the answer.
[[nodiscard]] Result<Frame> exchange(IByteChannel& channel, FrameDecoder& decoder, const Frame& request,
                                     FrameType wanted, std::string_view failure) {
  std::vector<std::byte> encoded;
  const VoidResult built = FrameCodec::encode(request, encoded);
  if (!built.ok()) {
    return built.status();
  }
  // A coordinator that refuses says why and closes. Its reason can still be read
  // when this write comes too late to be delivered.
  const VoidResult written = channel.write(encoded);
  std::vector<std::byte> buffer(kReadBufferBytes);
  for (;;) {
    Result<std::optional<Frame>> next = decoder.next();
    if (!next.ok()) {
      return next.status();
    }
    if (next.value().has_value()) {
      Frame frame = std::move(next.value().value());
      if (frame.type() == FrameType::ErrorNotice || frame.type() == FrameType::FenceNotice) {
        return frame;
      }
      if (frame.type() != wanted) {
        continue;
      }
      if (frame.header.nonce != request.header.nonce || frame.header.sequence != request.header.sequence ||
          frame.header.publisher != request.header.publisher || frame.header.boot != request.header.boot) {
        return Status(ErrCode::AttemptMismatch, failure, "the reply answers another request");
      }
      return frame;
    }
    const Result<std::size_t> read = channel.read(buffer);
    if (!read.ok() || read.value() == 0) {
      if (!written.ok()) {
        return written.status();
      }
      return Status(ErrCode::Unavailable, failure,
                    read.ok() ? "connection closed before the reply" : read.status().describe());
    }
    const VoidResult pushed = decoder.push(std::span<const std::byte>(buffer.data(), read.value()));
    if (!pushed.ok()) {
      return pushed.status();
    }
  }
}

/// Record a notice that ended the session. False when the frame is no notice.
[[nodiscard]] bool take_notice(const Frame& frame, PublisherReport& report) {
  if (frame.type() == FrameType::FenceNotice) {
    ++report.fences_received;
    const Result<FenceMessage> notice = decode_fence_notice(frame.payload);
    report.detail = notice.ok() ? notice.value().detail : "fenced";
    return true;
  }
  if (frame.type() == FrameType::ErrorNotice) {
    ++report.errors;
    const Result<ErrorMessage> error = decode_error(frame.payload);
    report.detail = error.ok() ? error.value().message : "protocol error";
    return true;
  }
  return false;
}

}  // namespace

Result<PublisherReport> run_publisher(const PublisherClientOptions& options, const PublisherScript& script) {
  PublisherReport report;
  if (options.endpoint.empty()) {
    return Status(ErrCode::InvalidArgument, "publisher endpoint is empty");
  }
  if (!options.publisher.valid() || !options.boot.valid()) {
    return Status(ErrCode::InvalidArgument, "publisher needs both publisher and boot identities");
  }
  if (script.resources.empty()) {
    return Status(ErrCode::InvalidArgument, "publisher script names no resources");
  }
  if (!script.domain.valid()) {
    return Status(ErrCode::InvalidArgument, "publisher script names no domain");
  }
  const Result<std::uint64_t> total = checked_mul(static_cast<std::uint64_t>(script.samples),
                                                  static_cast<std::uint64_t>(script.repeats));
  if (!total.ok()) {
    return Status(ErrCode::InvalidArgument, "publisher script repeats more samples than can be counted");
  }

  Result<ChannelPtr> connected = connect_endpoint(options.endpoint, options.connect_timeout_micros);
  if (!connected.ok()) {
    return connected.status();
  }
  ChannelPtr channel = std::move(connected.value());
  report.connected = true;

  FrameDecoder decoder;
  std::uint64_t sequence = 1;
  std::uint64_t connection = 0;
  TickBridge bridge;

  // ---- Handshake ---------------------------------------------------------
  if (script.send_hello && !script.skip_handshake) {
    HelloMessage hello;
    hello.publisher = options.publisher;
    hello.boot = options.boot;
    hello.generation = EvidenceGeneration::from_value(script.generation_start);
    hello.start_sequence = sequence;
    hello.requested = script.request_full_authority ? AuthoritySet::all() : AuthoritySet::none();
    hello.agent = options.agent;
    const Result<std::vector<std::byte>> payload = encode_hello(hello);
    if (!payload.ok()) {
      return payload.status();
    }
    Frame frame;
    frame.header.type = static_cast<std::uint16_t>(FrameType::Hello);
    frame.header.boot = options.boot.value();
    frame.header.publisher = options.publisher.value();
    frame.header.sequence = sequence;
    frame.header.nonce = make_nonce(options.publisher.value(), sequence);
    frame.payload = payload.value();
    const Result<Frame> response =
        exchange(*channel, decoder, frame, FrameType::HelloAck, "handshake failed");
    if (!response.ok()) {
      return response.status();
    }
    ++report.frames_sent;
    if (take_notice(response.value(), report)) {
      channel->close();
      return report;
    }
    const Result<HelloAckMessage> ack = decode_hello_ack(response.value().payload);
    if (!ack.ok()) {
      return ack.status();
    }
    const Tick after = local_now();
    report.hello_accepted = ack.value().accepted;
    report.hello_reason = ack.value().reason;
    report.epoch = ack.value().epoch;
    report.authority_generation = ack.value().authority_generation;
    report.granted = ack.value().granted;
    connection = response.value().header.connection;
    if (ack.value().coordinator_tick != kNoTick) {
      // Align to the arrival of the acknowledgement. The coordinator read its
      // clock before it sent the acknowledgement, so this alignment can only
      // place a stamp behind the coordinator clock (by at most the
      // acknowledgement's one-way latency), never ahead of it. A midpoint
      // alignment put every stamp ahead by half of any delay the coordinator
      // spent before reading its clock (a hello waiting for the fabric lock
      // behind a durable write), and the coordinator refuses a stamp more than
      // its skew bound ahead, so all of the publisher's evidence was discarded.
      bridge.local_origin = after;
      bridge.remote_origin = ack.value().coordinator_tick;
      bridge.aligned = true;
    }
    if (!ack.value().accepted) {
      report.errors += 1;
      report.detail = ack.value().reason;
      channel->close();
      return report;
    }
  }

  // ---- Evidence ----------------------------------------------------------
  for (std::uint64_t index = 0; index < total.value(); ++index) {
    const Tick observed = bridge.stamp(local_now());
    EvidenceBatch batch;
    batch.epoch = report.epoch;
    batch.submitted_tick = observed;
    batch.provenance = compute_provenance_id(ProvenanceKind::RemotePublisher, options.publisher,
                                             options.boot, report.epoch, batch.submitted_tick);
    for (const ResourceId resource : script.resources) {
      EvidenceSample sample;
      sample.resource = resource;
      sample.publisher = options.publisher;
      sample.publisher_boot = options.boot;
      sample.epoch = report.epoch;
      sample.generation = EvidenceGeneration::from_value(script.generation_start + index);
      sample.sequence = sequence;
      sample.observed_tick = observed;
      sample.provenance = batch.provenance;
      // Each repetition is the whole script again, ramps included.
      const VoidResult applied =
          apply_sample_metrics(sample, script, static_cast<std::size_t>(index % script.samples));
      if (!applied.ok()) {
        channel->close();
        return applied.status();
      }
      sample.snapshot = compute_snapshot_id(sample);
      if (sample.metrics.empty()) {
        channel->close();
        return Status(ErrCode::InvalidArgument, "publisher script produced a sample with no metrics");
      }
      batch.samples.push_back(std::move(sample));
    }
    batch.id = compute_batch_id(batch);

    const Result<std::vector<std::byte>> payload = encode_evidence(batch);
    if (!payload.ok()) {
      return payload.status();
    }
    Frame frame;
    frame.header.type = static_cast<std::uint16_t>(FrameType::Evidence);
    frame.header.epoch = report.epoch.value();
    frame.header.boot = options.boot.value();
    frame.header.publisher = options.publisher.value();
    frame.header.connection = connection;
    frame.header.sequence = sequence;
    frame.header.nonce = make_nonce(options.publisher.value(), sequence);
    frame.payload = payload.value();
    const Result<Frame> response =
        exchange(*channel, decoder, frame, FrameType::EvidenceAck, "evidence acknowledgement failed");
    if (!response.ok()) {
      return response.status();
    }
    ++report.frames_sent;
    report.samples_sent += batch.samples.size();
    ++sequence;
    if (take_notice(response.value(), report)) {
      channel->close();
      return report;
    }
    const Result<EvidenceAckMessage> ack = decode_evidence_ack(response.value().payload);
    if (!ack.ok()) {
      return ack.status();
    }
    ++report.frames_acked;
    const std::uint64_t accepted = std::min<std::uint64_t>(ack.value().accepted, batch.samples.size());
    const std::uint64_t refused = batch.samples.size() - accepted;
    report.samples_accepted += accepted;
    report.samples_refused += refused;
    if (refused != 0) {
      ++report.errors;
      report.detail = "the coordinator did not take " + std::to_string(report.samples_refused) + " of " +
                      std::to_string(report.samples_sent) + " samples";
    }

    if (script.interval_ms != 0 && index + 1 < total.value()) {
      sleep_micros(saturating_mul(script.interval_ms, 1000ull));
    }
  }

  if (script.send_goodbye) {
    Frame frame;
    frame.header.type = static_cast<std::uint16_t>(FrameType::Goodbye);
    frame.header.epoch = report.epoch.value();
    frame.header.boot = options.boot.value();
    frame.header.publisher = options.publisher.value();
    frame.header.connection = connection;
    frame.header.sequence = sequence;
    std::vector<std::byte> encoded;
    const VoidResult written = FrameCodec::encode(frame, encoded);
    if (written.ok() && channel->write(encoded).ok()) {
      ++report.frames_sent;
    }
  }
  channel->close();
  return report;
}

}  // namespace ncf
