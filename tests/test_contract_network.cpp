// Network Congestion Fabric
// Copyright 2026 Summon Software Labs
// SPDX-License-Identifier: Apache-2.0

// One case for each documented promise of the transport, the endpoints, the
// child processes, the coordinator node and ncf_node that was once broken.

#include <algorithm>
#include <atomic>
#include <chrono>
#include <cstdint>
#include <cstdio>
#include <cstdlib>
#include <fstream>
#include <functional>
#include <memory>
#include <optional>
#include <set>
#include <span>
#include <string>
#include <thread>
#include <utility>
#include <vector>

#include "framework.hpp"
#include "support.hpp"

#include "ncf/fabric/fabric.hpp"
#include "ncf/ipc/channel.hpp"
#include "ncf/ipc/process.hpp"
#include "ncf/runtime/coordinator.hpp"
#include "ncf/runtime/publisher.hpp"
#include "ncf/transport/frame.hpp"

#if defined(_WIN32)
#if !defined(NOMINMAX)
#define NOMINMAX
#endif
#include <windows.h>
#endif

using namespace ncf;
using namespace ncf::test;

namespace {

// ---------------------------------------------------------------------------
// This program as a child process
// ---------------------------------------------------------------------------

constexpr const char* kRoleVariable = "NCF_CONTRACT_ROLE";

[[nodiscard]] std::vector<std::string> own_arguments() {
#if defined(_WIN32)
  return std::vector<std::string>(__argv, __argv + __argc);
#else
  std::ifstream file("/proc/self/cmdline", std::ios::binary);
  std::vector<std::string> out;
  std::string argument;
  while (std::getline(file, argument, '\0')) {
    out.push_back(argument);
  }
  return out;
#endif
}

[[nodiscard]] int perform_role(const std::string& role) {
  if (role == "arguments") {
    for (const std::string& argument : own_arguments()) {
      std::printf("[%s]\n", argument.c_str());
    }
    std::fflush(stdout);
    return 0;
  }
  if (role == "code-259") {
    return 259;
  }
  if (role == "chatty") {
    const std::vector<char> block(1u << 20, 'x');
    while (std::fwrite(block.data(), 1, block.size(), stdout) == block.size()) {
    }
    return 0;
  }
  if (role == "idle") {
    std::printf("up\n");
    std::fflush(stdout);
    for (;;) {
      sleep_micros(50000);
    }
  }
  return 1;
}

// Runs before main, so a child never starts the suite.
[[maybe_unused]] const bool g_not_a_child = []() {
  if (const char* role = std::getenv(kRoleVariable)) {
    std::_Exit(perform_role(role));
  }
  return true;
}();

void set_role(const char* role) {
#if defined(_WIN32)
  SetEnvironmentVariableA(kRoleVariable, role);
#else
  if (role != nullptr) {
    ::setenv(kRoleVariable, role, 1);
  } else {
    ::unsetenv(kRoleVariable);
  }
#endif
}

/// A child must not outlive this program, not even when this program is ended
/// from outside while a broken build keeps the child running.
void bind_to_this_process(const ChildProcess& child) {
#if defined(_WIN32)
  static const HANDLE job = []() {
    HANDLE created = CreateJobObjectW(nullptr, nullptr);
    JOBOBJECT_EXTENDED_LIMIT_INFORMATION limits_of_job{};
    limits_of_job.BasicLimitInformation.LimitFlags = JOB_OBJECT_LIMIT_KILL_ON_JOB_CLOSE;
    SetInformationJobObject(created, JobObjectExtendedLimitInformation, &limits_of_job, sizeof(limits_of_job));
    return created;
  }();
  HANDLE process = OpenProcess(PROCESS_SET_QUOTA | PROCESS_TERMINATE, FALSE, child.pid());
  if (process != nullptr) {
    AssignProcessToJobObject(job, process);
    CloseHandle(process);
  }
#else
  (void)child;
#endif
}

[[nodiscard]] Result<ChildProcess> spawn_role(const char* role, const std::vector<std::string>& arguments) {
  const Result<std::string> self = ChildProcess::current_executable_path();
  if (!self.ok()) {
    return self.status();
  }
  ProcessOptions options;
  options.executable = self.value();
  options.arguments = arguments;
  options.capture_stdout = true;
  set_role(role);
  Result<ChildProcess> child = ChildProcess::spawn(options);
  set_role(nullptr);
  if (child.ok()) {
    bind_to_this_process(child.value());
  }
  return child;
}

#if defined(NCF_NODE_BINARY)
struct ToolRun {
  int exit_code{-1};
  std::string output{};
};

[[nodiscard]] ToolRun run_node(const std::vector<std::string>& arguments) {
  ToolRun run;
  ProcessOptions options;
  options.executable = NCF_NODE_BINARY;
  options.arguments = arguments;
  options.capture_stdout = true;
  options.capture_stderr = true;
  Result<ChildProcess> child = ChildProcess::spawn(options);
  if (!child.ok()) {
    run.output = child.status().describe();
    return run;
  }
  bind_to_this_process(child.value());
  const Result<int> code = child.value().wait();
  run.exit_code = code.ok() ? code.value() : -1;
  run.output = child.value().captured_stdout() + child.value().captured_stderr();
  return run;
}
#endif

[[nodiscard]] bool contains(const std::string& text, const std::string& part) {
  return text.find(part) != std::string::npos;
}

// ---------------------------------------------------------------------------
// A coordinator node in this process and hand-written peers
// ---------------------------------------------------------------------------

class Server {
 public:
  explicit Server(CoordinatorOptions options = CoordinatorOptions{}) {
    options.endpoint = make_endpoint_name("ncf-contract");
    options.fabric.persist = !options.fabric.state_directory.empty();
    Result<std::unique_ptr<CoordinatorNode>> started = CoordinatorNode::start(options);
    if (started.ok()) {
      node_ = std::move(started.value());
      thread_ = std::thread([this]() { served_ = node_->run(); });
    }
  }
  Server(const Server&) = delete;
  Server& operator=(const Server&) = delete;
  ~Server() { finish(); }

  void finish() {
    if (thread_.joinable()) {
      node_->request_stop();
      thread_.join();
      (void)node_->stop();
    }
  }

  [[nodiscard]] bool started() const { return node_ != nullptr; }
  [[nodiscard]] CoordinatorNode& node() { return *node_; }

 private:
  std::unique_ptr<CoordinatorNode> node_{};
  VoidResult served_{};
  std::thread thread_{};
};

class Peer {
 public:
  Peer(std::uint64_t publisher, std::uint64_t boot) : publisher_(publisher), boot_(boot) {}

  [[nodiscard]] bool connect(CoordinatorNode& node) {
    Result<ChannelPtr> connected = connect_endpoint(node.endpoint(), 3000000);
    if (!connected.ok()) {
      return false;
    }
    channel_ = std::move(connected.value());
    return true;
  }

  [[nodiscard]] Frame frame(FrameType type, std::uint64_t sequence, std::vector<std::byte> payload = {}) const {
    Frame out;
    out.header.type = static_cast<std::uint16_t>(type);
    out.header.epoch = epoch_;
    out.header.boot = boot_;
    out.header.publisher = publisher_;
    out.header.connection = connection_;
    out.header.sequence = sequence;
    out.header.nonce = make_nonce(publisher_, sequence);
    out.payload = std::move(payload);
    return out;
  }

  [[nodiscard]] bool send(const Frame& out) {
    std::vector<std::byte> encoded;
    return FrameCodec::encode(out, encoded).ok() && channel_->write(encoded).ok();
  }

  [[nodiscard]] bool send_raw(std::span<const std::byte> bytes) { return channel_->write(bytes).ok(); }

  /// The next frame, or nothing once the coordinator has closed the connection.
  [[nodiscard]] std::optional<Frame> receive() {
    std::vector<std::byte> buffer(8192);
    for (;;) {
      Result<std::optional<Frame>> next = decoder_.next();
      if (!next.ok()) {
        return std::nullopt;
      }
      if (next.value().has_value()) {
        return std::move(next.value());
      }
      const Result<std::size_t> read = channel_->read(buffer);
      if (!read.ok() || read.value() == 0 ||
          !decoder_.push(std::span<const std::byte>(buffer.data(), read.value())).ok()) {
        return std::nullopt;
      }
    }
  }

  [[nodiscard]] FrameType receive_type() {
    const std::optional<Frame> next = receive();
    return next.has_value() ? next->type() : FrameType::Invalid;
  }

  [[nodiscard]] bool send_hello() {
    HelloMessage hello;
    hello.publisher = PublisherId::from_value(publisher_);
    hello.boot = BootId::from_value(boot_);
    hello.start_sequence = 1;
    hello.requested = AuthoritySet::all();
    hello.agent = "contract";
    const Result<std::vector<std::byte>> payload = encode_hello(hello);
    return payload.ok() && send(frame(FrameType::Hello, 1, payload.value()));
  }

  /// Introduce this peer. True when the coordinator accepted it.
  [[nodiscard]] bool introduce() {
    if (!send_hello()) {
      return false;
    }
    const std::optional<Frame> answer = receive();
    if (!answer.has_value() || answer->type() != FrameType::HelloAck) {
      return false;
    }
    const Result<HelloAckMessage> ack = decode_hello_ack(answer->payload);
    if (!ack.ok() || !ack.value().accepted) {
      return false;
    }
    epoch_ = ack.value().epoch.value();
    connection_ = answer->header.connection;
    return true;
  }

  [[nodiscard]] EvidenceSample sample(std::uint64_t resource, std::uint64_t generation) const {
    EvidenceSample out = make_sample(ResourceId::from_value(resource), PublisherId::from_value(publisher_), 1,
                                     {{MetricKind::UtilizationPpm, 400000}}, EpochId::from_value(epoch_), generation);
    out.publisher_boot = BootId::from_value(boot_);
    return out;
  }

  [[nodiscard]] Frame evidence(const std::vector<EvidenceSample>& samples, std::uint64_t sequence) const {
    const Result<std::vector<std::byte>> payload =
        encode_evidence(make_batch(samples, EpochId::from_value(epoch_), 1));
    return frame(FrameType::Evidence, sequence, payload.ok() ? payload.value() : std::vector<std::byte>{});
  }

  [[nodiscard]] std::optional<EvidenceAckMessage> exchange(const Frame& request) {
    if (!send(request)) {
      return std::nullopt;
    }
    const std::optional<Frame> answer = receive();
    if (!answer.has_value() || answer->type() != FrameType::EvidenceAck) {
      return std::nullopt;
    }
    const Result<EvidenceAckMessage> ack = decode_evidence_ack(answer->payload);
    return ack.ok() ? std::optional<EvidenceAckMessage>(ack.value()) : std::nullopt;
  }

  void close() { channel_->close(); }

 private:
  std::uint64_t publisher_{0};
  std::uint64_t boot_{0};
  std::uint64_t epoch_{0};
  std::uint64_t connection_{0};
  ChannelPtr channel_{};
  FrameDecoder decoder_{};
};

[[nodiscard]] bool install_domains(CoordinatorNode& node, std::size_t domains) {
  TopologyBuilder builder;
  for (std::size_t index = 1; index <= domains; ++index) {
    (void)builder.add_resource(DomainId::from_value(index));
  }
  return node.fabric().set_topology(builder.finish()).ok();
}

/// Play the coordinator for one run of the publisher client. \c answer changes
/// each acknowledgement before it is sent; \c hello and \c batches receive what
/// the publisher sent.
struct Rehearsal {
  std::optional<HelloMessage> hello{};
  std::vector<EvidenceBatch> batches{};
  Result<PublisherReport> report{Status(ErrCode::Internal, "not run")};
};

void rehearse(const PublisherScript& script, Tick coordinator_tick, const std::function<void(Frame&)>& answer,
              Rehearsal& out) {
  ListenerOptions listener_options;
  listener_options.name = make_endpoint_name("ncf-contract-stage");
  listener_options.max_instances = 4;
  Result<PipeListener> listener = PipeListener::create(listener_options);
  if (!listener.ok()) {
    return;
  }
  PublisherClientOptions options;
  options.endpoint = listener_options.name;
  options.publisher = PublisherId::from_value(3);
  options.boot = BootId::from_value(9);
  std::thread publisher([&options, &script, &out]() { out.report = run_publisher(options, script); });
  const std::atomic<bool> cancel{false};
  Result<ChannelPtr> server = listener.value().accept(cancel);
  if (server.ok()) {
    FrameDecoder decoder;
    std::vector<std::byte> buffer(8192);
    bool open = true;
    while (open) {
      const Result<std::size_t> read = server.value()->read(buffer);
      if (!read.ok() || read.value() == 0 ||
          !decoder.push(std::span<const std::byte>(buffer.data(), read.value())).ok()) {
        break;
      }
      for (;;) {
        Result<std::optional<Frame>> next = decoder.next();
        if (!next.ok()) {
          open = false;
          break;
        }
        if (!next.value().has_value()) {
          break;
        }
        const Frame request = std::move(next.value().value());
        Frame reply = request;
        reply.header.flags = static_cast<std::uint16_t>(kFrameFlagReply);
        if (request.type() == FrameType::Hello) {
          const Result<HelloMessage> hello = decode_hello(request.payload);
          if (hello.ok()) {
            out.hello = hello.value();
          }
          HelloAckMessage ack;
          ack.epoch = EpochId::from_value(1);
          ack.accepted = true;
          ack.coordinator_tick = coordinator_tick;
          reply.header.type = static_cast<std::uint16_t>(FrameType::HelloAck);
          reply.payload = encode_hello_ack(ack).value();
        } else if (request.type() == FrameType::Evidence) {
          const Result<EvidenceBatch> batch = decode_evidence(request.payload);
          EvidenceAckMessage ack;
          ack.epoch = EpochId::from_value(1);
          if (batch.ok()) {
            out.batches.push_back(batch.value());
            ack.accepted = batch.value().samples.size();
          }
          reply.header.type = static_cast<std::uint16_t>(FrameType::EvidenceAck);
          reply.payload = encode_evidence_ack(ack).value();
          answer(reply);
        } else {
          continue;
        }
        std::vector<std::byte> encoded;
        if (!FrameCodec::encode(reply, encoded).ok() || !server.value()->write(encoded).ok()) {
          open = false;
          break;
        }
      }
    }
    server.value()->close();
  }
  publisher.join();
  listener.value().close();
}

[[nodiscard]] PublisherScript short_script(std::size_t samples) {
  PublisherScript script;
  script.domain = DomainId::from_value(1);
  script.resources = {ResourceId::from_value(1)};
  script.samples = samples;
  script.utilization_ppm = 100000;
  return script;
}

void unchanged(Frame&) {}

}  // namespace

// ---------------------------------------------------------------------------
// Frames and payloads
// ---------------------------------------------------------------------------

NCF_TEST(contract_network_undefined_header_bits_are_refused) {
  Frame frame;
  frame.header.type = static_cast<std::uint16_t>(FrameType::Heartbeat);
  for (const unsigned shift : {2u, 3u, 4u, 9u, 15u}) {
    frame.header.flags = static_cast<std::uint16_t>(1u << shift);
    std::vector<std::byte> out;
    NCF_CHECK(!FrameCodec::encode(frame, out).ok());
    // The same header made by a sender that does not check.
    FrameHeader header = frame.header;
    header.format = kFormatVersion;
    header.header_crc = header.computed_header_crc();
    const auto bytes = encode_frame_header(header);
    NCF_CHECK(FrameCodec::decode(bytes).status().code() == ErrCode::Unsupported);
  }
  for (int field = 0; field < 3; ++field) {
    FrameHeader header;
    header.type = static_cast<std::uint16_t>(FrameType::Heartbeat);
    header.format = kFormatVersion;
    header.reserved = field == 0 ? std::uint16_t{1} : std::uint16_t{0};
    header.reserved2 = field == 1 ? 1u : 0u;
    header.reserved3 = field == 2 ? 1u : 0u;
    header.header_crc = header.computed_header_crc();
    NCF_CHECK(!FrameCodec::decode(encode_frame_header(header)).ok());
  }
}

NCF_TEST(contract_network_payload_is_exactly_its_fields) {
  const auto longer = [](const Result<std::vector<std::byte>>& encoded) {
    std::vector<std::byte> bytes = encoded.ok() ? encoded.value() : std::vector<std::byte>{};
    bytes.push_back(std::byte{0});
    return bytes;
  };
  HelloMessage hello;
  hello.publisher = PublisherId::from_value(1);
  hello.boot = BootId::from_value(1);
  NCF_CHECK(decode_hello(encode_hello(hello).value()).ok());
  NCF_CHECK(!decode_hello(longer(encode_hello(hello))).ok());
  NCF_CHECK(!decode_hello_ack(longer(encode_hello_ack(HelloAckMessage{}))).ok());
  NCF_CHECK(!decode_evidence_ack(longer(encode_evidence_ack(EvidenceAckMessage{}))).ok());
  NCF_CHECK(!decode_error(longer(encode_error(ErrorMessage{}))).ok());
  NCF_CHECK(!decode_fence_notice(longer(encode_fence_notice(FenceMessage{}))).ok());
  NCF_CHECK(!decode_policy_notice(longer(encode_policy_notice(PolicyMessage{}))).ok());
  const EvidenceBatch batch = make_batch(
      {make_sample(ResourceId::from_value(1), PublisherId::from_value(1), 1, {{MetricKind::LossRatePpm, 1}})});
  NCF_CHECK(decode_evidence(encode_evidence(batch).value()).ok());
  NCF_CHECK(!decode_evidence(longer(encode_evidence(batch))).ok());
}

NCF_TEST(contract_network_undefined_payload_values_are_refused) {
  std::vector<std::byte> error = encode_error(ErrorMessage{}).value();
  error[1] = std::byte{0x7F};
  NCF_CHECK(!decode_error(error).ok());
  std::vector<std::byte> fence = encode_fence_notice(FenceMessage{}).value();
  fence[8] = std::byte{0x7F};
  NCF_CHECK(!decode_fence_notice(fence).ok());
  // Neither "accepted" nor "refused", and capabilities nobody defined.
  std::vector<std::byte> ack = encode_hello_ack(HelloAckMessage{}).value();
  ack[36] = std::byte{2};
  NCF_CHECK(!decode_hello_ack(ack).ok());
  ack = encode_hello_ack(HelloAckMessage{}).value();
  ack[27] = std::byte{0x80};
  NCF_CHECK(!decode_hello_ack(ack).ok());
  EvidenceSample sample =
      make_sample(ResourceId::from_value(1), PublisherId::from_value(1), 1, {{MetricKind::LossRatePpm, 1}});
  sample.flags = 1u << 20;
  NCF_CHECK(!decode_evidence(encode_evidence(make_batch({sample})).value()).ok());
}

NCF_TEST(contract_network_steady_stream_never_fills_the_decoder) {
  Frame frame;
  frame.header.type = static_cast<std::uint16_t>(FrameType::Evidence);
  frame.payload = std::vector<std::byte>(1000, std::byte{0x55});
  std::vector<std::byte> one;
  NCF_REQUIRE(FrameCodec::encode(frame, one).ok());
  // Every read ends in the middle of a frame, as it does when a publisher sends
  // without waiting. More than the decoder's bound passes through it in total,
  // but never more than two frames are waiting.
  FrameDecoder decoder;
  std::vector<std::byte> shifted(one.begin() + 500, one.end());
  shifted.insert(shifted.end(), one.begin(), one.begin() + 500);
  NCF_REQUIRE(decoder.push(std::span<const std::byte>(one.data(), 500)).ok());
  std::size_t frames = 0;
  for (std::size_t round = 0; round < 8000; ++round) {
    NCF_REQUIRE(decoder.push(shifted).ok());
    Result<std::optional<Frame>> next = decoder.next();
    NCF_REQUIRE(next.ok() && next.value().has_value());
    ++frames;
  }
  NCF_CHECK_EQ(frames, static_cast<std::size_t>(8000));
}

NCF_TEST(contract_network_sequence_window_at_the_end_of_the_range) {
  SequenceWindow window(8);
  NCF_CHECK(window.observe(limits::kMaxU64 - 1) == SequenceWindow::Verdict::Accept);
  NCF_CHECK(window.observe(limits::kMaxU64) == SequenceWindow::Verdict::Accept);
  NCF_CHECK(window.observe(limits::kMaxU64) == SequenceWindow::Verdict::Duplicate);
  NCF_CHECK(window.observe(limits::kMaxU64 - 1) == SequenceWindow::Verdict::Duplicate);
}

// ---------------------------------------------------------------------------
// Endpoints
// ---------------------------------------------------------------------------

NCF_TEST(contract_network_listener_survives_its_last_instance) {
  ListenerOptions options;
  options.name = make_endpoint_name("ncf-contract-single");
  options.max_instances = 1;
  Result<PipeListener> listener = PipeListener::create(options);
  NCF_REQUIRE(listener.ok());
  const std::atomic<bool> cancel{false};
  for (int round = 0; round < 3; ++round) {
    std::thread connector;
    ChannelPtr client;
    connector = std::thread([&options, &client]() {
      Result<ChannelPtr> connected = connect_endpoint(options.name, 3000000);
      if (connected.ok()) {
        client = std::move(connected.value());
      }
    });
    Result<ChannelPtr> server = listener.value().accept(cancel);
    connector.join();
    NCF_REQUIRE(server.ok());
    NCF_REQUIRE(client != nullptr);
    const std::byte token{0x2A};
    NCF_CHECK(client->write(std::span<const std::byte>(&token, 1)).ok());
    std::byte received{0};
    const Result<std::size_t> read = server.value()->read(std::span<std::byte>(&received, 1));
    NCF_CHECK(read.ok() && read.value() == 1 && received == token);
  }
}

#if defined(_WIN32)
NCF_TEST(contract_network_vanished_peer_does_not_end_the_listener) {
  ListenerOptions options;
  options.name = make_endpoint_name("ncf-contract-vanished");
  options.max_instances = 1;
  Result<PipeListener> listener = PipeListener::create(options);
  NCF_REQUIRE(listener.ok());
  const std::atomic<bool> cancel{false};
  Result<ChannelPtr> gone = connect_endpoint(options.name, 3000000);
  NCF_REQUIRE(gone.ok());
  gone.value()->close();
  NCF_REQUIRE(listener.value().accept(cancel).status().code() == ErrCode::Unavailable);
  bool served = false;
  std::thread connector([&options, &served]() { served = connect_endpoint(options.name, 3000000).ok(); });
  const Result<ChannelPtr> next = listener.value().accept(cancel);
  connector.join();
  NCF_CHECK(served);
  // The second client may be gone again already; the listener is not.
  NCF_CHECK(next.ok() || next.status().code() == ErrCode::Unavailable);
}
#endif

NCF_TEST(contract_network_many_publishers_at_once) {
  Server server;
  NCF_REQUIRE(server.started());
  std::vector<std::unique_ptr<Peer>> peers;
  for (std::uint64_t index = 1; index <= 20; ++index) {
    peers.push_back(std::make_unique<Peer>(index, 1));
    NCF_REQUIRE(peers.back()->connect(server.node()));
    NCF_REQUIRE(peers.back()->introduce());
  }
  // All of them are still served.
  for (const std::unique_ptr<Peer>& peer : peers) {
    const std::optional<EvidenceAckMessage> ack = peer->exchange(peer->evidence({peer->sample(1, 1)}, 1));
    NCF_CHECK(ack.has_value() && ack->accepted == 1);
  }
}

NCF_TEST(contract_network_full_coordinator_says_why) {
  CoordinatorOptions options;
  options.max_connections = 1;
  Server server(options);
  NCF_REQUIRE(server.started());
  Peer first(1, 1);
  NCF_REQUIRE(first.connect(server.node()));
  NCF_REQUIRE(first.introduce());

  PublisherClientOptions client;
  client.endpoint = server.node().endpoint();
  client.publisher = PublisherId::from_value(2);
  client.boot = BootId::from_value(2);
  const Result<PublisherReport> refused = run_publisher(client, short_script(1));
  NCF_REQUIRE(refused.ok());
  NCF_CHECK(refused.value().connected);
  NCF_CHECK(!refused.value().hello_accepted);
  NCF_CHECK(refused.value().errors != 0);
  NCF_CHECK(contains(refused.value().detail, "maximum number of connections"));
}

NCF_TEST(contract_network_connection_limit_has_its_documented_bound) {
  CoordinatorOptions options;
  options.fabric.persist = false;
  options.max_connections = limits::kMaxConnections + 1;
  NCF_CHECK(!CoordinatorNode::start(options).ok());
}

// ---------------------------------------------------------------------------
// Identity of a stream
// ---------------------------------------------------------------------------

NCF_TEST(contract_network_frames_match_their_handshake) {
  Server server;
  NCF_REQUIRE(server.started());
  for (int field = 0; field < 4; ++field) {
    Peer peer(10 + static_cast<std::uint64_t>(field), 5);
    NCF_REQUIRE(peer.connect(server.node()));
    NCF_REQUIRE(peer.introduce());
    Frame foreign = peer.evidence({peer.sample(1, 1)}, 1);
    foreign.header.publisher += field == 0 ? 1u : 0u;
    foreign.header.boot += field == 1 ? 1u : 0u;
    foreign.header.epoch += field == 2 ? 1u : 0u;
    foreign.header.connection += field == 3 ? 1000u : 0u;
    NCF_REQUIRE(peer.send(foreign));
    NCF_CHECK(peer.receive_type() == FrameType::ErrorNotice);
    NCF_CHECK(!peer.receive().has_value());
  }
  // A hello whose header and payload name different incarnations.
  Peer torn(50, 5);
  NCF_REQUIRE(torn.connect(server.node()));
  HelloMessage hello;
  hello.publisher = PublisherId::from_value(51);
  hello.boot = BootId::from_value(5);
  NCF_REQUIRE(torn.send(torn.frame(FrameType::Hello, 1, encode_hello(hello).value())));
  NCF_CHECK(torn.receive_type() == FrameType::ErrorNotice);
  NCF_CHECK_EQ(server.node().stats().samples_ingested, 0ull);
}

NCF_TEST(contract_network_evidence_only_in_its_own_name) {
  Server server;
  NCF_REQUIRE(server.started());
  Peer honest(1, 1);
  Peer forger(2, 2);
  NCF_REQUIRE(honest.connect(server.node()) && honest.introduce());
  NCF_REQUIRE(forger.connect(server.node()) && forger.introduce());
  // One genuine sample beside a forged one does not carry the batch.
  NCF_REQUIRE(forger.send(forger.evidence({forger.sample(1, 1), honest.sample(1, 1)}, 1)));
  NCF_CHECK(forger.receive_type() == FrameType::ErrorNotice);
  NCF_CHECK_EQ(server.node().stats().samples_ingested, 0ull);
  const std::optional<EvidenceAckMessage> ack = honest.exchange(honest.evidence({honest.sample(1, 1)}, 1));
  NCF_CHECK(ack.has_value() && ack->accepted == 1);
}

NCF_TEST(contract_network_replayed_frames_change_nothing) {
  Server server;
  NCF_REQUIRE(server.started());
  Peer peer(1, 1);
  NCF_REQUIRE(peer.connect(server.node()) && peer.introduce());
  std::optional<EvidenceAckMessage> ack = peer.exchange(peer.evidence({peer.sample(1, 1)}, 5));
  NCF_CHECK(ack.has_value() && ack->accepted == 1);
  // The same sequence again, whatever it carries now.
  ack = peer.exchange(peer.evidence({peer.sample(1, 2)}, 5));
  NCF_CHECK(ack.has_value() && ack->accepted == 0 && ack->duplicate == 1);
  // An older one.
  NCF_REQUIRE(peer.send(peer.evidence({peer.sample(1, 3)}, 4)));
  NCF_CHECK(peer.receive_type() == FrameType::ErrorNotice);
  // The connection went on so far; a jump beyond the documented gap ends it.
  ack = peer.exchange(peer.evidence({peer.sample(1, 4)}, 5 + limits::kMaxSequenceGap));
  NCF_CHECK(ack.has_value() && ack->accepted == 1);
  NCF_REQUIRE(peer.send(peer.evidence({peer.sample(1, 5)}, 6 + 2 * limits::kMaxSequenceGap)));
  NCF_CHECK(peer.receive_type() == FrameType::ErrorNotice);
  NCF_CHECK(!peer.receive().has_value());
  NCF_CHECK_EQ(server.node().stats().samples_ingested, 2ull);
}

NCF_TEST(contract_network_stream_without_a_handshake_is_refused) {
  Server server;
  NCF_REQUIRE(server.started());
  for (const FrameType type : {FrameType::Heartbeat, FrameType::Resync, FrameType::Evidence}) {
    Peer peer(1, 1);
    NCF_REQUIRE(peer.connect(server.node()));
    NCF_REQUIRE(peer.send(type == FrameType::Evidence ? peer.evidence({peer.sample(1, 1)}, 1) : peer.frame(type, 1)));
    NCF_CHECK(peer.receive_type() == FrameType::ErrorNotice);
    NCF_CHECK(!peer.receive().has_value());
  }
  NCF_CHECK_EQ(server.node().frames_rejected(), 3ull);
}

NCF_TEST(contract_network_heartbeat_tells_a_fenced_publisher) {
  Server server;
  NCF_REQUIRE(server.started());
  Peer peer(4, 4);
  NCF_REQUIRE(peer.connect(server.node()) && peer.introduce());
  NCF_REQUIRE(peer.send(peer.frame(FrameType::Heartbeat, 1)));
  NCF_CHECK(peer.receive_type() == FrameType::HeartbeatAck);
  NCF_REQUIRE(server.node()
                  .fabric()
                  .fence_publisher(PublisherId::from_value(4), BootId::from_value(4), FenceReason::Manual, "operator")
                  .ok());
  NCF_REQUIRE(peer.send(peer.frame(FrameType::Heartbeat, 2)));
  NCF_CHECK(peer.receive_type() == FrameType::FenceNotice);
}

NCF_TEST(contract_network_connection_speaks_for_one_incarnation) {
  Server server;
  NCF_REQUIRE(server.started());
  Peer peer(1, 1);
  NCF_REQUIRE(peer.connect(server.node()) && peer.introduce());
  HelloMessage other;
  other.publisher = PublisherId::from_value(2);
  other.boot = BootId::from_value(2);
  Frame second = peer.frame(FrameType::Hello, 2, encode_hello(other).value());
  second.header.publisher = 2;
  second.header.boot = 2;
  NCF_REQUIRE(peer.send(second));
  NCF_CHECK(peer.receive_type() == FrameType::ErrorNotice);
  NCF_REQUIRE(!peer.receive().has_value());
  // The connection has ended, and with it the only incarnation it spoke for.
  NCF_CHECK(server.node().fabric().is_fenced(PublisherId::from_value(1), BootId::from_value(1)));
  NCF_CHECK(!server.node().fabric().lookup_publisher(PublisherId::from_value(2), BootId::from_value(2)).ok());
}

NCF_TEST(contract_network_old_connection_leaves_the_newer_one_alone) {
  Server server;
  NCF_REQUIRE(server.started());
  for (std::uint64_t round = 1; round <= 2; ++round) {
    Peer old_peer(round, 7);
    Peer new_peer(round, 7);
    NCF_REQUIRE(old_peer.connect(server.node()) && old_peer.introduce());
    NCF_REQUIRE(new_peer.connect(server.node()) && new_peer.introduce());
    // The old connection ends late: once with a goodbye, once broken.
    if (round == 1) {
      NCF_REQUIRE(old_peer.send(old_peer.frame(FrameType::Goodbye, 1)));
    } else {
      NCF_REQUIRE(old_peer.send_raw(std::vector<std::byte>(kFrameHeaderSize, std::byte{0x5A})));
    }
    NCF_CHECK(!old_peer.receive().has_value());
    const std::optional<EvidenceAckMessage> ack = new_peer.exchange(new_peer.evidence({new_peer.sample(1, 1)}, 1));
    NCF_CHECK(ack.has_value() && ack->accepted == 1);
    NCF_CHECK(!server.node().fabric().is_fenced(PublisherId::from_value(round), BootId::from_value(7)));
  }
}

NCF_TEST(contract_network_frame_bound_asks_for_a_fresh_hello) {
  CoordinatorOptions options;
  options.max_frames_per_connection = 2;
  Server server(options);
  NCF_REQUIRE(server.started());
  Peer peer(1, 1);
  NCF_REQUIRE(peer.connect(server.node()) && peer.introduce());
  NCF_CHECK(peer.exchange(peer.evidence({peer.sample(1, 1)}, 1)).has_value());
  NCF_REQUIRE(peer.send(peer.evidence({peer.sample(1, 2)}, 2)));
  while (peer.receive().has_value()) {
  }
  // The same incarnation says hello again, as the bound demands.
  Peer again(1, 1);
  NCF_REQUIRE(again.connect(server.node()));
  NCF_CHECK(again.introduce());
}

// ---------------------------------------------------------------------------
// Life of the coordinator node
// ---------------------------------------------------------------------------

NCF_TEST(contract_network_planned_stop_is_no_publisher_death) {
  TempDir directory("contract-stop");
  {
    CoordinatorOptions options;
    options.fabric.state_directory = directory.path();
    Server server(options);
    NCF_REQUIRE(server.started());
    Peer peer(6, 6);
    NCF_REQUIRE(peer.connect(server.node()) && peer.introduce());
    server.finish();
  }
  FabricOptions options;
  options.state_directory = directory.path();
  FabricOpenReport report;
  Result<std::unique_ptr<Fabric>> reopened = Fabric::open(options, nullptr, report);
  NCF_REQUIRE(reopened.ok());
  NCF_CHECK_EQ(report.fences_restored, static_cast<std::size_t>(0));
  NCF_CHECK(reopened.value()
                ->register_publisher(PublisherId::from_value(6), BootId::from_value(6), AuthoritySet::all())
                .ok());
}

NCF_TEST(contract_network_stop_does_not_wait_for_the_sweep_interval) {
  CoordinatorOptions options;
  options.evaluation_period_ms = 400000000000ull;  // more than twelve years
  for (int round = 0; round < 3; ++round) {
    Server server(options);
    NCF_REQUIRE(server.started());
    Peer peer(1, 1);
    NCF_REQUIRE(peer.connect(server.node()) && peer.introduce());
    // The sweep shows no sign when it begins to wait: give it time to get there.
    std::this_thread::sleep_for(std::chrono::milliseconds(300));
    server.finish();
  }
}

NCF_TEST(contract_network_stop_while_another_thread_serves) {
  CoordinatorOptions options;
  options.endpoint = make_endpoint_name("ncf-contract-serving");
  options.fabric.persist = false;
  options.evaluation_period_ms = 2000;
  Result<std::unique_ptr<CoordinatorNode>> started = CoordinatorNode::start(options);
  NCF_REQUIRE(started.ok());
  CoordinatorNode& node = *started.value();
  VoidResult served = Status(ErrCode::Internal, "not run");
  std::thread server([&node, &served]() { served = node.run(); });
  Peer silent(1, 1);
  const bool introduced = silent.connect(node) && silent.introduce();
  // Both calls join the same workers, and the listener is still in use.
  const VoidResult stopped = node.stop();
  server.join();
  NCF_CHECK(introduced);
  NCF_CHECK(stopped.ok());
  NCF_CHECK(served.ok());
  NCF_CHECK(node.fabric().closed());
  NCF_CHECK(node.stop().ok());
}

NCF_TEST(contract_network_refused_start_spends_no_epoch) {
  TempDir directory("contract-start");
  CoordinatorOptions options;
  options.fabric.state_directory = directory.path();
  options.report_path = (directory.path() / "missing" / "report.jsonl").string();
  NCF_CHECK(!CoordinatorNode::start(options).ok());
  options.report_path = directory.file("report.jsonl").string();
  Result<std::unique_ptr<CoordinatorNode>> started = CoordinatorNode::start(options);
  NCF_REQUIRE(started.ok());
  NCF_CHECK_EQ(started.value()->fabric().epoch().value(), 1ull);
}

NCF_TEST(contract_network_every_touched_domain_is_evaluated) {
  CoordinatorOptions options;
  options.evaluation_period_ms = 0;
  Server server(options);
  NCF_REQUIRE(server.started());
  NCF_REQUIRE(install_domains(server.node(), 300));
  Peer peer(1, 1);
  NCF_REQUIRE(peer.connect(server.node()) && peer.introduce());
  std::vector<EvidenceSample> samples;
  for (std::uint64_t resource = 1; resource <= 300; ++resource) {
    samples.push_back(peer.sample(resource, 1));
  }
  const std::optional<EvidenceAckMessage> ack = peer.exchange(peer.evidence(samples, 1));
  NCF_CHECK(ack.has_value() && ack->accepted == 300);
  // The answer to the next frame comes after the evaluations of this one.
  NCF_REQUIRE(peer.send(peer.frame(FrameType::Heartbeat, 2)));
  NCF_CHECK(peer.receive_type() == FrameType::HeartbeatAck);
  NCF_CHECK_EQ(server.node().fabric().domains().size(), static_cast<std::size_t>(300));
}

NCF_TEST(contract_network_report_has_one_line_per_evaluation) {
  TempDir directory("contract-report");
  CoordinatorOptions options;
  options.report_path = directory.file("report.jsonl").string();
  options.evaluation_period_ms = 1;
  Server server(options);
  NCF_REQUIRE(server.started());
  NCF_REQUIRE(install_domains(server.node(), 1));
  std::atomic<int> failures{0};
  std::vector<std::thread> publishers;
  for (std::uint64_t id = 1; id <= 6; ++id) {
    publishers.emplace_back([&server, &failures, id]() {
      Peer peer(id, 1);
      if (!peer.connect(server.node()) || !peer.introduce()) {
        ++failures;
        return;
      }
      for (std::uint64_t round = 1; round <= 200; ++round) {
        if (!peer.exchange(peer.evidence({peer.sample(1, round)}, round)).has_value()) {
          ++failures;
          return;
        }
      }
    });
  }
  for (std::thread& publisher : publishers) {
    publisher.join();
  }
  NCF_CHECK_EQ(failures.load(), 0);
  server.finish();
  std::ifstream report(options.report_path);
  std::set<std::string> evaluations;
  std::uint64_t lines = 0;
  std::string line;
  while (std::getline(report, line)) {
    ++lines;
    const std::size_t begin = line.find("\"evaluation\":\"");
    NCF_REQUIRE(begin != std::string::npos);
    evaluations.insert(line.substr(begin, line.find(',', begin) - begin));
  }
  NCF_CHECK_EQ(lines, server.node().stats().evaluations);
  NCF_CHECK_EQ(static_cast<std::uint64_t>(evaluations.size()), server.node().stats().evaluations);
}

// ---------------------------------------------------------------------------
// The publisher client
// ---------------------------------------------------------------------------

NCF_TEST(contract_network_publisher_reports_refused_samples) {
  Server server;
  NCF_REQUIRE(server.started());
  PublisherClientOptions client;
  client.endpoint = server.node().endpoint();
  client.publisher = PublisherId::from_value(1);
  client.boot = BootId::from_value(1);
  PublisherScript script = short_script(1);
  // The second observation of the same resource in one batch is a duplicate.
  script.resources = {ResourceId::from_value(1), ResourceId::from_value(1)};
  const Result<PublisherReport> report = run_publisher(client, script);
  NCF_REQUIRE(report.ok());
  NCF_CHECK(report.value().errors != 0);
#if defined(NCF_NODE_BINARY)
  const ToolRun run = run_node({"publisher", "--endpoint", client.endpoint, "--publisher", "2", "--boot", "2",
                                "--domain", "1", "--resources", "1,1", "--samples", "1", "--utilization-ppm", "1000"});
  NCF_CHECK_EQ(run.exit_code, 3);
#endif
}

NCF_TEST(contract_network_reply_belongs_to_its_request) {
  Rehearsal honest;
  rehearse(short_script(2), 1, unchanged, honest);
  NCF_CHECK(honest.report.ok());
  Rehearsal confused;
  rehearse(short_script(2), 1, [](Frame& reply) { reply.header.nonce ^= 1u; }, confused);
  NCF_CHECK(!confused.report.ok());
}

NCF_TEST(contract_network_repetition_repeats_the_ramp) {
  PublisherScript script = short_script(2);
  script.repeats = 2;
  script.utilization_step_ppm = 50000;
  Rehearsal run;
  rehearse(script, 1, unchanged, run);
  NCF_REQUIRE(run.report.ok());
  NCF_REQUIRE(run.batches.size() == 4);
  const std::uint64_t expected[] = {100000, 150000, 100000, 150000};
  for (std::size_t index = 0; index < 4; ++index) {
    NCF_REQUIRE(run.batches[index].samples.size() == 1);
    NCF_CHECK(run.batches[index].samples[0].metrics.get(MetricKind::UtilizationPpm) == expected[index]);
  }
}

NCF_TEST(contract_network_publisher_asks_for_what_the_script_says) {
  PublisherScript script = short_script(1);
  script.request_full_authority = false;
  Rehearsal run;
  rehearse(script, 1, unchanged, run);
  NCF_REQUIRE(run.hello.has_value());
  NCF_CHECK(run.hello->requested.empty());
}

NCF_TEST(contract_network_stamps_follow_any_coordinator_clock) {
  const Tick high = Tick{1} << 63;
  Rehearsal run;
  rehearse(short_script(1), high, unchanged, run);
  NCF_REQUIRE(run.batches.size() == 1);
  NCF_CHECK(run.batches[0].submitted_tick >= high);
  NCF_REQUIRE(run.batches[0].samples.size() == 1);
  NCF_CHECK(run.batches[0].samples[0].observed_tick >= high);
}

NCF_TEST(contract_network_impossible_metric_is_no_silent_gap) {
  PublisherScript script = short_script(1);
  script.queue_ppm = 2000000;  // twice as much as there is
  Rehearsal run;
  rehearse(script, 1, unchanged, run);
  NCF_CHECK(!run.report.ok());
  NCF_CHECK(run.batches.empty());
}

// ---------------------------------------------------------------------------
// Child processes
// ---------------------------------------------------------------------------

NCF_TEST(contract_network_child_arguments_arrive_unchanged) {
  const std::vector<std::string> arguments = {
      "plain", "two words", "", "say \"hi\"", "C:\\folder\\", "C:\\two words\\", "a\\\\\"b", "\\\\server\\share", "end\\\\"};
  Result<ChildProcess> child = spawn_role("arguments", arguments);
  NCF_REQUIRE(child.ok());
  const Result<int> code = child.value().wait();
  NCF_CHECK(code.ok() && code.value() == 0);
  std::string output = child.value().captured_stdout();
  output.erase(std::remove(output.begin(), output.end(), '\r'), output.end());
  std::string expected;
  for (const std::string& argument : arguments) {
    expected += "[" + argument + "]\n";
  }
  const std::size_t first = output.find('\n');
  NCF_REQUIRE(first != std::string::npos);
  NCF_CHECK_EQ(output.substr(first + 1), expected);
}

#if defined(_WIN32)
NCF_TEST(contract_network_child_that_ended_is_not_running) {
  Result<ChildProcess> child = spawn_role("code-259", {});
  NCF_REQUIRE(child.ok());
  const Result<int> code = child.value().wait();
  NCF_CHECK(code.ok() && code.value() == 259);
  NCF_CHECK(!child.value().running());
}

NCF_TEST(contract_network_child_receives_only_its_streams) {
  TempDir directory("contract-inherit");
  const std::string path = directory.file("held.bin").string();
  SECURITY_ATTRIBUTES security{};
  security.nLength = sizeof(security);
  security.bInheritHandle = TRUE;
  HANDLE file = CreateFileA(path.c_str(), GENERIC_WRITE, 0, &security, CREATE_ALWAYS, FILE_ATTRIBUTE_NORMAL, nullptr);
  NCF_REQUIRE(file != INVALID_HANDLE_VALUE);
  Result<ChildProcess> child = spawn_role("idle", {});
  CloseHandle(file);
  NCF_REQUIRE(child.ok());
  while (child.value().running() && !contains(child.value().captured_stdout(), "up")) {
    sleep_micros(1000);
  }
  NCF_CHECK(child.value().running());
  // Nobody holds the file any more, the child least of all.
  HANDLE again = CreateFileA(path.c_str(), GENERIC_WRITE, 0, nullptr, OPEN_EXISTING, FILE_ATTRIBUTE_NORMAL, nullptr);
  NCF_CHECK(again != INVALID_HANDLE_VALUE);
  if (again != INVALID_HANDLE_VALUE) {
    CloseHandle(again);
  }
  NCF_CHECK(child.value().terminate().ok());
  NCF_CHECK(child.value().wait().ok());
}
#endif

NCF_TEST(contract_network_capture_stops_while_the_child_writes) {
  for (int round = 0; round < 8; ++round) {
    Result<ChildProcess> child = spawn_role("chatty", {});
    NCF_REQUIRE(child.ok());
    while (child.value().captured_stdout().size() < (1u << 20)) {
      NCF_REQUIRE(child.value().running());
      sleep_micros(1000);
    }
    child.value().stop_capture();
    NCF_CHECK(child.value().terminate().ok());
    NCF_CHECK(child.value().wait().ok());
  }
}

// ---------------------------------------------------------------------------
// ncf_node
// ---------------------------------------------------------------------------

#if defined(NCF_NODE_BINARY)
NCF_TEST(contract_network_node_policy_options_take_effect) {
  TempDir directory("contract-policy");
  const std::string endpoint = make_endpoint_name("ncf-contract-policy");
  const ToolRun run =
      run_node({"coordinator", "--endpoint", endpoint, "--state-dir", directory.path().string(), "--run-ms", "1",
                "--no-propagation", "--freshness-us", "123456"});
  NCF_CHECK_EQ(run.exit_code, 0);
  {
    FabricOptions options;
    options.state_directory = directory.path();
    FabricOpenReport report;
    Result<std::unique_ptr<Fabric>> reopened = Fabric::open(options, nullptr, report);
    NCF_REQUIRE(reopened.ok());
    NCF_CHECK(!reopened.value()->policy().propagation.enabled);
    NCF_CHECK_EQ(reopened.value()->policy().freshness.default_max_age_ticks, 123456ull);
  }
  // A value the policy cannot hold is refused, not cut to 32 bits.
  NCF_CHECK_EQ(run_node({"coordinator", "--endpoint", endpoint, "--no-durability", "--run-ms", "1",
                         "--escalate-samples", "4294967297"})
                   .exit_code,
               2);
}

NCF_TEST(contract_network_node_checks_before_it_starts) {
  TempDir directory("contract-early");
  const ToolRun run = run_node({"coordinator", "--endpoint", make_endpoint_name("ncf-contract-early"), "--state-dir",
                                directory.path().string(), "--run-ms", "1", "--resources", "0"});
  NCF_CHECK_NE(run.exit_code, 0);
  FabricOptions options;
  options.state_directory = directory.path();
  FabricOpenReport report;
  Result<std::unique_ptr<Fabric>> opened = Fabric::open(options, nullptr, report);
  NCF_REQUIRE(opened.ok());
  NCF_CHECK_EQ(opened.value()->epoch().value(), 1ull);
}

NCF_TEST(contract_network_node_run_time_and_stop_file_together) {
  TempDir directory("contract-both");
  const ToolRun run = run_node({"coordinator", "--endpoint", make_endpoint_name("ncf-contract-both"),
                                "--no-durability", "--run-ms", "20", "--stop-file", directory.file("never").string()});
  NCF_CHECK_EQ(run.exit_code, 0);
  NCF_CHECK(contains(run.output, "stopped=1"));
}

NCF_TEST(contract_network_node_identities_are_hexadecimal) {
  TempDir directory("contract-hex");
  const ToolRun run = run_node({"coordinator", "--endpoint", make_endpoint_name("ncf-contract-hex"), "--state-dir",
                                directory.path().string(), "--run-ms", "1", "--domain", "2a"});
  NCF_CHECK_EQ(run.exit_code, 0);
  FabricOptions options;
  options.state_directory = directory.path();
  FabricOpenReport report;
  Result<std::unique_ptr<Fabric>> opened = Fabric::open(options, nullptr, report);
  NCF_REQUIRE(opened.ok());
  NCF_REQUIRE(opened.value()->has_topology());
  const ResourceRecord* record = opened.value()->topology()->resource(ResourceId::from_value(1));
  NCF_REQUIRE(record != nullptr);
  NCF_CHECK_EQ(record->domain.value(), 0x2Aull);
}

NCF_TEST(contract_network_node_refuses_wrong_command_lines) {
  // Every line below is complete apart from its one mistake, and none of them
  // can reach a coordinator or run on.
  const std::vector<std::string> coordinator = {"coordinator", "--endpoint", make_endpoint_name("ncf-contract-line"),
                                                "--no-durability", "--run-ms", "1"};
  const std::vector<std::string> publisher = {"publisher", "--endpoint", make_endpoint_name("ncf-contract-nobody"),
                                              "--connect-timeout-us", "1000", "--publisher", "1", "--boot", "1",
                                              "--domain", "1", "--resources", "1", "--utilization-ppm", "1000"};
  const auto code = [](std::vector<std::string> line, const std::vector<std::string>& more) {
    line.insert(line.end(), more.begin(), more.end());
    return run_node(line).exit_code;
  };
  NCF_CHECK_EQ(code(coordinator, {}), 0);
  NCF_CHECK_EQ(code(coordinator, {"--reprot", "x"}), 2);
  NCF_CHECK_EQ(code(coordinator, {"--paths", "1", "--paths", "2"}), 2);
  NCF_CHECK_EQ(code(coordinator, {"--paths"}), 2);
  NCF_CHECK_EQ(code(coordinator, {"--paths", "1048577"}), 2);
  NCF_CHECK_EQ(code(coordinator, {"--no-propagation", "extra"}), 2);
  NCF_CHECK_EQ(code({"coordinator", "--endpoint", make_endpoint_name("ncf-contract-line"), "--run-ms", "1"}, {}), 2);
  NCF_CHECK_EQ(code(coordinator, {"--deny", "request-rebalance"}), 0);
  NCF_CHECK_EQ(code(publisher, {"--samples", "1"}), 1);
  NCF_CHECK_EQ(code(publisher, {}), 2);
  NCF_CHECK_EQ(code(publisher, {"--samples", "-1"}), 2);
  NCF_CHECK_EQ(code(publisher, {"--samples", "18446744073709551616"}), 2);
  NCF_CHECK_EQ(code(publisher, {"--samples", "1", "surplus"}), 2);
  NCF_CHECK_EQ(code({"selfcheck"}, {}), 0);
  NCF_CHECK_EQ(code({"selfcheck"}, {"surplus"}), 2);
}
#endif
