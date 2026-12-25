// Network Congestion Fabric
// Copyright 2026 Summon Software Labs
// SPDX-License-Identifier: Apache-2.0

#include "ncf/runtime/coordinator.hpp"

#include <algorithm>
#include <chrono>
#include <cstdio>
#include <set>
#include <string>
#include <string_view>
#include <system_error>
#include <utility>
#include <vector>

#include "ncf/ipc/process.hpp"
#include "ncf/transport/frame.hpp"

namespace ncf {

namespace {

constexpr std::size_t kReadBufferBytes = 16384;

[[nodiscard]] Frame make_reply(const Frame& request, FrameType type, std::vector<std::byte> payload,
                               ConnectionId connection) {
  Frame reply;
  reply.header.type = static_cast<std::uint16_t>(type);
  reply.header.flags = static_cast<std::uint16_t>(kFrameFlagReply) | static_cast<std::uint16_t>(kFrameFlagFinal);
  reply.header.epoch = request.header.epoch;
  reply.header.boot = request.header.boot;
  reply.header.publisher = request.header.publisher;
  reply.header.connection = connection.value();
  reply.header.sequence = request.header.sequence;
  reply.header.nonce = request.header.nonce;
  reply.payload = std::move(payload);
  return reply;
}

/// The identity one connection proved with its handshake.
struct Session {
  PublisherId publisher{};
  BootId boot{};
  EpochId epoch{};
  std::uint64_t start_sequence{0};
};

/// Compare the identity in a frame header with the handshake of its connection.
/// A connection number of zero means that the sender does not state one.
[[nodiscard]] Status check_session(const FrameHeader& header, const Session& session, ConnectionId id) {
  if (header.publisher != session.publisher.value()) {
    return Status(ErrCode::Unauthorized, "frame names another publisher than the handshake");
  }
  if (header.boot != session.boot.value()) {
    return Status(ErrCode::BootMismatch, "frame names another boot than the handshake");
  }
  if (header.epoch != session.epoch.value()) {
    return Status(ErrCode::EpochMismatch, "frame names another epoch than the handshake");
  }
  if (header.connection != 0 && header.connection != id.value()) {
    return Status(ErrCode::Unauthorized, "frame belongs to another connection");
  }
  return Status{};
}

[[nodiscard]] SequenceWindow::Verdict observe_sequence(SequenceWindow& window, const Session& session,
                                                       std::uint64_t sequence) {
  if (!window.started()) {
    // The handshake states where the sequence starts.
    if (sequence < session.start_sequence) {
      return SequenceWindow::Verdict::Regressed;
    }
    if (sequence - session.start_sequence > limits::kMaxSequenceGap) {
      return SequenceWindow::Verdict::TooFarAhead;
    }
  }
  return window.observe(sequence);
}

[[nodiscard]] Result<std::vector<std::byte>> error_payload(ErrCode code, std::string_view message) {
  ErrorMessage error;
  error.code = code;
  error.message = std::string(message);
  return encode_error(error);
}

}  // namespace

CoordinatorNode::~CoordinatorNode() { (void)stop(); }

Result<std::unique_ptr<CoordinatorNode>> CoordinatorNode::start(const CoordinatorOptions& options) {
  if (options.max_connections > limits::kMaxConnections) {
    return Status(ErrCode::LimitExceeded, "connection limit exceeds the hard bound");
  }
  auto node = std::unique_ptr<CoordinatorNode>(new CoordinatorNode());
  node->options_ = options;
  node->endpoint_ = options.endpoint.empty() ? make_endpoint_name("ncf-coordinator") : options.endpoint;

  ListenerOptions listener_options;
  listener_options.name = node->endpoint_;
  // The coordinator bounds its connections itself. The endpoint needs room for
  // more than those, so that a surplus client can be told why it is refused.
  listener_options.max_instances = limits::kMaxConnections;
  listener_options.buffer_bytes = 1u << 16;
  Result<PipeListener> listener = PipeListener::create(listener_options);
  if (!listener.ok()) {
    return listener.status();
  }
  node->listener_ = std::move(listener.value());

  // An unusable report file must refuse the start before opening the fabric
  // spends a durable epoch on it. An earlier report is only replaced afterwards.
  if (!options.report_path.empty()) {
    node->report_ = std::fopen(options.report_path.c_str(), "ab");
    if (node->report_ == nullptr) {
      return Status(ErrCode::IoError, "cannot open the evaluation report file", options.report_path);
    }
  }

  FabricOpenReport report;
  Result<std::unique_ptr<Fabric>> fabric = Fabric::open(options.fabric, nullptr, report);
  if (!fabric.ok()) {
    return fabric.status();
  }
  node->fabric_ = std::move(fabric.value());

  if (!options.report_path.empty()) {
    node->report_ = std::freopen(options.report_path.c_str(), "wb", node->report_);
    if (node->report_ == nullptr) {
      return Status(ErrCode::IoError, "cannot open the evaluation report file", options.report_path);
    }
  }
  return node;
}

void CoordinatorNode::request_stop() noexcept { stop_.store(true, std::memory_order_release); }

std::string CoordinatorNode::last_accept_error() const {
  std::lock_guard<std::mutex> guard(registry_mutex_);
  return last_accept_error_;
}

void CoordinatorNode::add_connection(ConnectionId id, std::shared_ptr<IByteChannel> channel) {
  std::lock_guard<std::mutex> guard(registry_mutex_);
  connections_.emplace_back(id, std::move(channel));
}

void CoordinatorNode::remove_connection(ConnectionId id) {
  std::lock_guard<std::mutex> guard(registry_mutex_);
  connections_.erase(std::remove_if(connections_.begin(), connections_.end(),
                                    [id](const auto& entry) { return entry.first == id; }),
                     connections_.end());
}

void CoordinatorNode::cancel_all_connections() {
  std::vector<std::shared_ptr<IByteChannel>> channels;
  {
    std::lock_guard<std::mutex> guard(registry_mutex_);
    channels.reserve(connections_.size());
    for (const auto& entry : connections_) {
      channels.push_back(entry.second);
    }
  }
  // Cancellation happens outside the registry lock: a channel's cancel path can
  // wake a connection thread that immediately tries to take the same lock. The
  // shared ownership keeps a channel alive whose thread ends in between.
  for (const std::shared_ptr<IByteChannel>& channel : channels) {
    channel->cancel_pending();
  }
}

void CoordinatorNode::claim_incarnation(PublisherId publisher, BootId boot, ConnectionId id) {
  const auto key = std::make_pair(publisher, boot);
  std::unique_lock<std::mutex> lock(registry_mutex_);
  // An earlier connection of this incarnation that is just being deregistered
  // finishes first. Otherwise its end would take the new registration along.
  registry_changed_.wait(lock, [this, &key]() {
    const auto found = incarnations_.find(key);
    return found == incarnations_.end() || !found->second.leaving;
  });
  incarnations_[key] = Incarnation{id, false};
}

bool CoordinatorNode::speaks_for(PublisherId publisher, BootId boot, ConnectionId id) {
  std::lock_guard<std::mutex> guard(registry_mutex_);
  const auto found = incarnations_.find(std::make_pair(publisher, boot));
  return found != incarnations_.end() && found->second.owner == id;
}

void CoordinatorNode::release_incarnation(PublisherId publisher, BootId boot, ConnectionId id,
                                          FenceReason reason, const std::string& detail) {
  const auto key = std::make_pair(publisher, boot);
  {
    std::lock_guard<std::mutex> guard(registry_mutex_);
    const auto found = incarnations_.find(key);
    if (found == incarnations_.end() || !(found->second.owner == id)) {
      return;  // the incarnation continues on a newer connection
    }
    found->second.leaving = true;
  }
  (void)fabric_->unregister_publisher(publisher, boot, reason, detail);
  {
    std::lock_guard<std::mutex> guard(registry_mutex_);
    incarnations_.erase(key);
  }
  registry_changed_.notify_all();
}

void CoordinatorNode::reap_finished_threads() {
  std::vector<std::thread> finished;
  {
    std::lock_guard<std::mutex> guard(registry_mutex_);
    auto iterator = connection_threads_.begin();
    while (iterator != connection_threads_.end()) {
      if (iterator->second != nullptr && iterator->second->load(std::memory_order_acquire)) {
        finished.push_back(std::move(iterator->first));
        iterator = connection_threads_.erase(iterator);
      } else {
        ++iterator;
      }
    }
  }
  // Joining happens with no lock held. The flag is set only after the worker has
  // finished every other action, so these joins cannot block on the registry.
  for (std::thread& thread : finished) {
    if (thread.joinable()) {
      thread.join();
    }
  }
}

VoidResult CoordinatorNode::accept_loop() {
  while (!stop_.load(std::memory_order_acquire)) {
    Result<ChannelPtr> accepted = listener_.accept(stop_);
    if (!accepted.ok()) {
      const ErrCode code = accepted.status().code();
      if (code == ErrCode::Cancelled) {
        break;
      }
      if (code == ErrCode::Unavailable) {
        // A peer connected and disappeared before the connection completed. The
        // listener has already replaced the spent instance; this is benign.
        accept_abandoned_.fetch_add(1, std::memory_order_relaxed);
        continue;
      }
      accept_failures_.fetch_add(1, std::memory_order_relaxed);
      {
        std::lock_guard<std::mutex> guard(registry_mutex_);
        last_accept_error_ = accepted.status().describe();
      }
      if (code == ErrCode::Closed) {
        return accepted.status();
      }
      // A transient accept failure must not take the whole endpoint down for the
      // rest of the process lifetime. It is counted and the loop goes on after a
      // pause, so that a lasting shortage does not keep a processor busy.
      sleep_micros(25000);
      continue;
    }
    reap_finished_threads();

    std::size_t active = 0;
    {
      std::lock_guard<std::mutex> guard(registry_mutex_);
      active = connection_threads_.size();
    }

    const ConnectionId id = ConnectionId::from_value(next_connection_.fetch_add(1));
    const std::shared_ptr<IByteChannel> channel = std::move(accepted.value());
    // The peer is told why. This cannot block: nothing was written to the new
    // connection yet, so the short notice fits into its buffer.
    const auto turn_away = [&channel, id](std::string_view reason) {
      Frame unasked;
      const Result<std::vector<std::byte>> payload = error_payload(ErrCode::LimitExceeded, reason);
      std::vector<std::byte> encoded;
      if (payload.ok() &&
          FrameCodec::encode(make_reply(unasked, FrameType::ErrorNotice, payload.value(), id), encoded).ok()) {
        (void)channel->write(encoded);
      }
      channel->close();
    };
    if (active >= options_.max_connections) {
      // Bound the number of worker threads. The connection is closed rather than
      // queued, so the peer learns immediately.
      turn_away("coordinator serves its maximum number of connections");
      continue;
    }

    add_connection(id, channel);
    auto done = std::make_shared<std::atomic<bool>>(false);
    try {
      std::thread worker([this, id, done, channel]() {
        connection_loop(channel, id);
        done->store(true, std::memory_order_release);
      });
      std::lock_guard<std::mutex> guard(registry_mutex_);
      connection_threads_.emplace_back(std::move(worker), done);
    } catch (const std::system_error&) {
      // No thread for this peer; the connections already served go on.
      remove_connection(id);
      accept_failures_.fetch_add(1, std::memory_order_relaxed);
      turn_away("coordinator cannot start another connection thread");
      continue;
    }
    connections_accepted_.fetch_add(1, std::memory_order_relaxed);
  }
  return VoidResult{};
}

void CoordinatorNode::connection_loop(const std::shared_ptr<IByteChannel>& channel, ConnectionId id) {
  FrameDecoder decoder;
  SequenceWindow window;
  Session session;
  bool registered = false;
  bool healthy = true;
  // Set when the incarnation leaves without having died.
  bool departed = false;
  std::uint64_t frames = 0;
  std::vector<std::byte> buffer(kReadBufferBytes);

  const auto reply = [&channel, id](const Frame& request, FrameType type,
                                    const Result<std::vector<std::byte>>& payload) {
    std::vector<std::byte> encoded;
    return payload.ok() && FrameCodec::encode(make_reply(request, type, payload.value(), id), encoded).ok() &&
           channel->write(encoded).ok();
  };
  // Refuse one frame and name the reason. The caller decides whether the
  // connection goes on.
  const auto refuse = [this, &reply](const Frame& request, ErrCode code, std::string_view reason) {
    frames_rejected_.fetch_add(1, std::memory_order_relaxed);
    return reply(request, FrameType::ErrorNotice, error_payload(code, reason));
  };

  while (healthy && !stop_.load(std::memory_order_acquire)) {
    const Result<std::size_t> read = channel->read(buffer);
    if (!read.ok() || read.value() == 0) {
      break;
    }
    if (!decoder.push(std::span<const std::byte>(buffer.data(), read.value())).ok()) {
      ++malformed_streams_;
      ++frames_rejected_;
      healthy = false;
      break;
    }
    while (healthy) {
      Result<std::optional<Frame>> frame = decoder.next();
      if (!frame.ok()) {
        ++malformed_streams_;
        ++frames_rejected_;
        healthy = false;
        break;
      }
      if (!frame.value().has_value()) {
        break;
      }
      const Frame request = std::move(frame.value().value());
      ++frames;
      frames_processed_.fetch_add(1, std::memory_order_relaxed);
      if (frames > options_.max_frames_per_connection) {
        // The incarnation did nothing wrong: it may introduce itself again.
        (void)refuse(request, ErrCode::LimitExceeded,
                     "the frame bound of this connection is reached; a fresh hello is required");
        departed = true;
        healthy = false;
        break;
      }

      const FrameType type = request.type();
      if (type == FrameType::Hello) {
        const Result<HelloMessage> hello = decode_hello(request.payload);
        if (!hello.ok()) {
          (void)refuse(request, hello.status().code(), hello.status().message());
          healthy = false;
          break;
        }
        if (registered) {
          // One connection speaks for one incarnation. A second hello would leave
          // the first registration behind with nobody to end it.
          (void)refuse(request, ErrCode::AlreadyExists, "this connection has already introduced itself");
          healthy = false;
          break;
        }
        if (request.header.publisher != hello.value().publisher.value() ||
            request.header.boot != hello.value().boot.value()) {
          (void)refuse(request, ErrCode::Unauthorized, "hello frame and payload name different incarnations");
          healthy = false;
          break;
        }
        session.publisher = hello.value().publisher;
        session.boot = hello.value().boot;
        session.start_sequence = hello.value().start_sequence;
        claim_incarnation(session.publisher, session.boot, id);
        const Result<PublisherRegistration> registration =
            fabric_->register_publisher(session.publisher, session.boot, hello.value().requested);
        HelloAckMessage ack;
        ack.coordinator_boot = fabric_->boot();
        ack.coordinator_tick = fabric_->now();
        if (registration.ok()) {
          registered = true;
          session.epoch = registration.value().epoch;
          ack.accepted = true;
          ack.epoch = registration.value().epoch;
          ack.authority_generation = fabric_->authority_generation();
          ack.granted = registration.value().granted;
        } else {
          release_incarnation(session.publisher, session.boot, id, FenceReason::None, {});
          ack.accepted = false;
          ack.reason = registration.status().describe();
          healthy = false;
        }
        if (!reply(request, FrameType::HelloAck, encode_hello_ack(ack))) {
          healthy = false;
        }
        continue;
      }

      if (!registered) {
        (void)refuse(request, ErrCode::NotReady, "no publisher has introduced itself on this connection");
        healthy = false;
        break;
      }
      if (type != FrameType::Evidence && type != FrameType::Heartbeat && type != FrameType::Goodbye) {
        healthy = refuse(request, ErrCode::InvalidArgument, "frame type is not accepted from a publisher");
        continue;
      }
      if (const Status identity = check_session(request.header, session, id); !identity.ok()) {
        (void)refuse(request, identity.code(), identity.message());
        healthy = false;
        break;
      }
      if (type == FrameType::Goodbye) {
        // A clean goodbye is a voluntary departure, not a death: the incarnation
        // is deregistered below but NOT fenced. An abrupt disconnect is treated
        // as a death and is fenced.
        departed = true;
        healthy = false;
        break;
      }
      if (!speaks_for(session.publisher, session.boot, id)) {
        (void)refuse(request, ErrCode::Conflict, "the incarnation has continued on another connection");
        healthy = false;
        break;
      }

      EvidenceBatch batch;
      if (type == FrameType::Evidence) {
        Result<EvidenceBatch> decoded = decode_evidence(request.payload);
        if (!decoded.ok()) {
          (void)refuse(request, decoded.status().code(), decoded.status().message());
          healthy = false;
          break;
        }
        batch = std::move(decoded.value());
        const bool own = std::all_of(batch.samples.begin(), batch.samples.end(),
                                     [&session](const EvidenceSample& sample) {
                                       return sample.publisher == session.publisher &&
                                              sample.publisher_boot == session.boot;
                                     });
        if (!own) {
          (void)refuse(request, ErrCode::Unauthorized, "evidence is stated in the name of another incarnation");
          healthy = false;
          break;
        }
      }
      const SequenceWindow::Verdict verdict = observe_sequence(window, session, request.header.sequence);
      if (verdict == SequenceWindow::Verdict::TooFarAhead) {
        (void)refuse(request, ErrCode::OutOfRange, "frame sequence is beyond the permitted gap");
        healthy = false;
        break;
      }
      if (verdict == SequenceWindow::Verdict::Regressed ||
          (verdict == SequenceWindow::Verdict::Duplicate && type == FrameType::Heartbeat)) {
        healthy = refuse(request, ErrCode::Duplicate, "frame repeats or precedes an earlier sequence");
        continue;
      }

      if (type == FrameType::Heartbeat) {
        const VoidResult alive = fabric_->heartbeat(session.publisher, session.boot);
        if (!alive.ok()) {
          FenceMessage notice;
          notice.epoch = fabric_->epoch();
          notice.reason =
              notice.epoch == session.epoch ? FenceReason::AuthorityChange : FenceReason::EpochAdvance;
          notice.detail = alive.status().describe();
          (void)reply(request, FrameType::FenceNotice, encode_fence_notice(notice));
          healthy = false;
          break;
        }
        healthy = reply(request, FrameType::HeartbeatAck, std::vector<std::byte>{});
        continue;
      }

      EvidenceAckMessage ack;
      ack.epoch = fabric_->epoch();
      bool ingested = false;
      if (verdict == SequenceWindow::Verdict::Duplicate) {
        // A repeated frame is acknowledged as such and changes nothing.
        ack.duplicate = batch.samples.size();
      } else {
        const Result<IngestReport> report = fabric_->ingest(batch);
        ingested = report.ok();
        if (report.ok()) {
          ack.accepted = report.value().accepted;
          ack.rejected = report.value().rejected;
          ack.duplicate = report.value().duplicate;
          ack.fenced = report.value().fenced;
        } else {
          ack.rejected = batch.samples.size();
          ++frames_rejected_;
        }
      }
      if (!reply(request, FrameType::EvidenceAck, encode_evidence_ack(ack))) {
        healthy = false;
      }
      if (ingested) {
        evaluate_touched_domains(batch);
      }
    }
  }

  if (registered) {
    // A coordinator that stops ends its connections itself. That is no death of
    // the publisher, which may introduce itself again after the restart.
    if (healthy && stop_.load(std::memory_order_acquire)) {
      departed = true;
    }
    if (departed) {
      release_incarnation(session.publisher, session.boot, id, FenceReason::None, {});
    } else {
      release_incarnation(session.publisher, session.boot, id, FenceReason::PublisherDeath,
                          "connection ended without a goodbye");
    }
  }
  // The registry gives up its share here, so the channel closes as soon as this
  // thread, and a cancellation that may be using it right now, let go of it.
  remove_connection(id);
}

void CoordinatorNode::evaluate_touched_domains(const EvidenceBatch& batch) {
  if (fabric_ == nullptr) {
    return;
  }
  std::set<DomainId> touched;
  const std::shared_ptr<const TopologyIndex> topology = fabric_->shared_topology();
  for (const EvidenceSample& sample : batch.samples) {
    if (topology == nullptr) {
      continue;
    }
    const ResourceRecord* record = topology->resource(sample.resource);
    if (record == nullptr) {
      continue;
    }
    touched.insert(record->domain);
  }
  for (const DomainId domain : touched) {
    const Result<EvaluationOutcome> outcome = fabric_->evaluate(domain);
    if (!outcome.ok()) {
      continue;
    }
    const Result<InterventionPlan> plan = fabric_->plan_last(domain);
    // The line describes this very evaluation. Another thread may already have
    // committed a newer one, which gets its own line.
    const bool planned = plan.ok() && plan.value().evaluation == outcome.value().id;
    write_report_line(outcome.value(), planned ? plan.value().authorized.size() : 0,
                      planned ? plan.value().suppressed.size() : 0);
  }
}

void CoordinatorNode::write_report_line(const EvaluationOutcome& outcome, std::size_t authorized,
                                        std::size_t suppressed) {
  std::lock_guard<std::mutex> guard(report_mutex_);
  if (report_ == nullptr) {
    return;
  }
  const std::string line =
      std::string("{\"event\":\"evaluation\",\"domain\":\"") + to_string(outcome.domain) +
      "\",\"state\":\"" + std::string(to_string(outcome.state)) + "\",\"previous\":\"" +
      std::string(to_string(outcome.previous_state)) + "\",\"severity\":\"" +
      std::string(to_string(outcome.severity)) + "\",\"transitioned\":" +
      (outcome.transitioned ? "true" : "false") + ",\"authoritative\":" +
      (outcome.authoritative ? "true" : "false") + ",\"requires_revalidation\":" +
      (outcome.requires_revalidation ? "true" : "false") + ",\"reason\":\"" +
      outcome.reason_code + "\",\"tick\":" + std::to_string(outcome.evaluated_tick) +
      ",\"epoch\":\"" + to_string(outcome.authority.epoch) + "\",\"evaluation\":\"" +
      to_string(outcome.id) + "\",\"authorized\":" + std::to_string(authorized) +
      ",\"suppressed\":" + std::to_string(suppressed) + "}\n";
  if (std::fwrite(line.data(), 1, line.size(), report_) != line.size() || std::fflush(report_) != 0) {
    report_failed_ = true;
  }
}

void CoordinatorNode::evaluation_loop() {
  if (options_.evaluation_period_ms == 0) {
    return;
  }
  auto last = std::chrono::steady_clock::now();
  while (!stop_.load(std::memory_order_acquire)) {
    // Short steps whatever the period is: a stop waits for this thread.
    const auto elapsed =
        std::chrono::duration_cast<std::chrono::milliseconds>(std::chrono::steady_clock::now() - last);
    const std::uint64_t waited = static_cast<std::uint64_t>(elapsed.count());
    if (waited < options_.evaluation_period_ms) {
      const std::uint64_t left = options_.evaluation_period_ms - waited;
      std::this_thread::sleep_for(std::chrono::milliseconds(left < 10u ? left : 10u));
      continue;
    }
    // Periodic re-evaluation exists so that staleness transitions are committed
    // even when no new evidence arrives. Evidence freshness is a function of
    // time, so a fabric that only evaluated on ingest could never report STALE.
    const std::vector<DomainId> domains = fabric_->domains();
    for (const DomainId domain : domains) {
      if (stop_.load(std::memory_order_acquire)) {
        return;
      }
      const Result<EvaluationOutcome> outcome = fabric_->evaluate(domain);
      if (outcome.ok()) {
        write_report_line(outcome.value(), 0, 0);
      }
    }
    last = std::chrono::steady_clock::now();
  }
}

void CoordinatorNode::join_workers() {
  for (;;) {
    // Repeated, because a cancellation only reaches an operation that has begun.
    cancel_all_connections();
    reap_finished_threads();
    {
      std::lock_guard<std::mutex> guard(registry_mutex_);
      if (connection_threads_.empty()) {
        return;
      }
    }
    sleep_micros(1000);
  }
}

VoidResult CoordinatorNode::run() {
  if (fabric_ == nullptr) {
    return Status(ErrCode::NotReady, "coordinator has no fabric");
  }
  {
    std::lock_guard<std::mutex> guard(registry_mutex_);
    if (running_) {
      return Status(ErrCode::AlreadyExists, "coordinator is already serving");
    }
    if (stop_.load(std::memory_order_acquire)) {
      return VoidResult{};
    }
    running_ = true;
  }
  VoidResult served;
  std::thread evaluation;
  try {
    evaluation = std::thread([this]() { evaluation_loop(); });
    served = accept_loop();
  } catch (const std::system_error&) {
    served = Status(ErrCode::IoError, "cannot start the evaluation thread");
  }

  request_stop();
  if (evaluation.joinable()) {
    evaluation.join();
  }
  join_workers();
  {
    std::lock_guard<std::mutex> guard(registry_mutex_);
    running_ = false;
  }
  registry_changed_.notify_all();
  return served;
}

VoidResult CoordinatorNode::stop() {
  request_stop();
  {
    // run() may be serving on another thread. It joins every worker before it
    // reports itself finished, and only then may the listener go away.
    std::unique_lock<std::mutex> lock(registry_mutex_);
    registry_changed_.wait(lock, [this]() { return !running_ && !stopping_; });
    stopping_ = true;
  }
  listener_.close();
  VoidResult result;
  {
    std::lock_guard<std::mutex> guard(report_mutex_);
    if (report_ != nullptr) {
      if (std::fclose(report_) != 0) {
        report_failed_ = true;
      }
      report_ = nullptr;
    }
    if (report_failed_) {
      result = Status(ErrCode::IoError, "the evaluation report is incomplete", options_.report_path);
    }
  }
  if (fabric_ != nullptr) {
    const VoidResult closed = fabric_->close();
    if (!closed.ok()) {
      result = closed;
    }
  }
  {
    std::lock_guard<std::mutex> guard(registry_mutex_);
    stopping_ = false;
  }
  registry_changed_.notify_all();
  return result;
}

FabricStats CoordinatorNode::stats() const {
  return fabric_ != nullptr ? fabric_->stats() : FabricStats{};
}

}  // namespace ncf
