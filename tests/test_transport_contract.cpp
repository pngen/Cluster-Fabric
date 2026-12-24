// Copyright 2026 Summon Software Labs.
// Licensed under the Apache License, Version 2.0.
//
// Contract cases across a real connection: the session rules of the coordinator,
// the rack agent and the three programs. One case runs alone when its name is the
// program argument.

#ifndef NOMINMAX
#define NOMINMAX
#endif
#include <winsock2.h>
#include <ws2tcpip.h>

#include "test_process.hpp"

#include <cstdint>
#include <functional>
#include <memory>
#include <optional>
#include <string>
#include <thread>
#include <vector>

#include "cluster_fabric/cluster_fabric.hpp"

using namespace cluster_fabric;

namespace {

template <class Id>
[[nodiscard]] Id id(const std::string& text) {
  return Id::parse(text).value();
}

/// Waits for something another thread or process does. There is no deadline: a
/// condition that never holds leaves the test hanging, and that is the finding.
void until(const std::function<bool()>& condition) {
  while (!condition()) {
    std::this_thread::sleep_for(std::chrono::milliseconds(5));
  }
}

/// A coordinator on an ephemeral loopback port.
class Server {
 public:
  Server() {
    config.cluster = id<ClusterId>("cluster-1");
    config.readiness_contract = ReadinessContract::permissive();
  }

  void open() {
    coordinator = std::make_unique<ClusterCoordinator>(config, store, clock);
    const CoordinatorStartOutcome started = coordinator->start();
    if (!started.ok) {
      CF_FAIL("start failed: " + started.error.describe());
    }
  }

  void declare(const std::string& cluster = "cluster-1") {
    MutationRequest request;
    request.kind = MutationKind::DeclareCluster;
    request.cluster = id<ClusterId>(cluster);
    request.authority.cluster_epoch = ClusterEpoch::from_raw(1);
    request.readiness_contract = config.readiness_contract;
    accept(request);
  }

  [[nodiscard]] MutationRequest base(MutationKind kind) {
    const ClusterState state = coordinator->state_copy();
    MutationRequest request;
    request.kind = kind;
    request.cluster = state.id;
    request.authority.cluster_epoch = state.epoch;
    request.authority.coordinator_epoch = state.coordinator_epoch;
    request.authority.topology_epoch = state.topology_epoch;
    request.evidence = EvidenceStamp::make(EvidenceProvenance::Reported, default_clock().now(), 0);
    return request;
  }

  void accept(const MutationRequest& request) {
    const MutationResult result = coordinator->submit(request);
    if (!result.accepted()) {
      CF_FAIL("refused: " + result.error.describe());
    }
  }

  /// A rack declared in process, without any incarnation.
  void add_rack(const std::string& name) {
    MutationRequest request = base(MutationKind::AddRack);
    request.authority.publisher = id<RackPublisherId>("operator");
    request.authority.publication = PublicationGeneration::from_raw(1);
    request.rack_reference.rack = id<RackId>(name);
    request.rack_reference.generation = RackGeneration::from_raw(1);
    request.rack_reference.publisher = request.authority.publisher;
    request.rack_reference.evidence = request.evidence;
    accept(request);
  }

  [[nodiscard]] ClusterState state() { return coordinator->state_copy(); }
  [[nodiscard]] std::optional<RackRecord> rack(const std::string& name) {
    const ClusterState current = state();
    const auto it = current.racks.find(id<RackId>(name));
    return it == current.racks.end() ? std::nullopt : std::optional<RackRecord>(it->second);
  }
  void wait_until_current(const std::string& name) {
    until([&]() {
      const std::optional<RackRecord> record = rack(name);
      return record.has_value() && record->authoritative_current;
    });
  }
  [[nodiscard]] std::string endpoint() const {
    return "127.0.0.1:" + std::to_string(coordinator->port());
  }

  [[nodiscard]] RackAgentConfig agent(const std::string& rack_name) const {
    RackAgentConfig agent;
    agent.cluster = id<ClusterId>("cluster-1");
    agent.rack = id<RackId>(rack_name);
    agent.generation = RackGeneration::from_raw(1);
    agent.publisher = id<RackPublisherId>("publisher-" + rack_name);
    agent.coordinator_port = coordinator->port();
    return agent;
  }

  CoordinatorConfig config;
  PersistenceStore* store = nullptr;
  const Clock* clock = nullptr;
  std::unique_ptr<ClusterCoordinator> coordinator;
};

/// A peer that sends exactly the frames a test wants.
class Peer {
 public:
  explicit Peer(std::uint16_t port) {
    static const bool ready = []() {
      WSADATA data;
      return ::WSAStartup(MAKEWORD(2, 2), &data) == 0;
    }();
    CF_EXPECT(ready);
    handle_ = ::socket(AF_INET, SOCK_STREAM, 0);
    sockaddr_in address{};
    address.sin_family = AF_INET;
    address.sin_port = ::htons(port);
    address.sin_addr.s_addr = ::htonl(INADDR_LOOPBACK);
    if (::connect(handle_, reinterpret_cast<const sockaddr*>(&address),
                  static_cast<int>(sizeof(address))) != 0) {
      CF_FAIL("connect failed: " + std::to_string(::WSAGetLastError()));
    }
  }
  Peer(const Peer&) = delete;
  Peer& operator=(const Peer&) = delete;
  ~Peer() { close(); }

  void close() {
    if (handle_ != INVALID_SOCKET) {
      ::closesocket(handle_);
      handle_ = INVALID_SOCKET;
    }
  }

  void send(MessageType type, const std::string& payload) {
    const std::string frame = encode_frame(type, ++sequence_, payload);
    CF_EXPECT(!frame.empty());
    CF_EXPECT_EQ(::send(handle_, frame.data(), static_cast<int>(frame.size()), 0),
                 static_cast<int>(frame.size()));
  }

  /// The next frame, or nothing once the coordinator has ended the session.
  std::optional<FrameOutcome> receive() {
    std::string buffer;
    if (!fill(buffer, kFrameHeaderSize)) {
      return std::nullopt;
    }
    const FrameOutcome header = decode_frame(buffer);
    if (!fill(buffer, kFrameHeaderSize + header.header.payload_length)) {
      return std::nullopt;
    }
    return decode_frame(buffer);
  }

  HelloAckMessage hello(const std::string& boot, const std::string& cluster = "cluster-1") {
    HelloMessage message;
    message.cluster = id<ClusterId>(cluster);
    message.boot = id<RackAgentBootId>(boot);
    message.role = "test";
    message.build = "test";
    send(MessageType::Hello, encode_hello(message));
    HelloAckMessage ack;
    const std::optional<FrameOutcome> frame = receive();
    if (!frame.has_value() || frame->header.type != MessageType::HelloAck ||
        !decode_hello_ack(frame->payload, ack).ok()) {
      CF_FAIL("no HELLO acknowledgement arrived");
    }
    epoch = ack;
    return ack;
  }

  [[nodiscard]] MutationAuthority authority() const {
    MutationAuthority out;
    out.cluster_epoch = epoch.cluster_epoch;
    out.coordinator_epoch = epoch.coordinator_epoch;
    out.topology_epoch = epoch.topology_epoch;
    return out;
  }

  RegisterAckMessage enlist(const std::string& rack) {
    RegisterPublisherMessage message;
    message.cluster = epoch.cluster;
    message.authority = authority();
    message.authority.publication = PublicationGeneration::from_raw(1);
    message.publisher = id<RackPublisherId>("publisher-" + rack);
    message.rack = id<RackId>(rack);
    message.generation = RackGeneration::from_raw(1);
    send(MessageType::RegisterPublisher, encode_register_publisher(message));
    RegisterAckMessage ack;
    const std::optional<FrameOutcome> frame = receive();
    if (!frame.has_value() || frame->header.type != MessageType::RegisterAck ||
        !decode_register_ack(frame->payload, ack).ok()) {
      CF_FAIL("no registration acknowledgement arrived");
    }
    return ack;
  }

  MutationResult publish(const std::string& rack, const std::string& boot,
                         std::uint64_t publication) {
    PublishRequestMessage message;
    MutationRequest& request = message.request;
    request.kind = MutationKind::AddRack;
    request.cluster = epoch.cluster;
    request.authority = authority();
    request.authority.rack = id<RackId>(rack);
    request.authority.publisher = id<RackPublisherId>("publisher-" + rack);
    request.authority.publication = PublicationGeneration::from_raw(publication);
    request.evidence =
        EvidenceStamp::make(EvidenceProvenance::Reported, default_clock().now(), 60'000);
    RackReference& reference = request.rack_reference;
    reference.rack = id<RackId>(rack);
    reference.generation = RackGeneration::from_raw(1);
    reference.publisher = request.authority.publisher;
    reference.publication = request.authority.publication;
    reference.boot = id<RackAgentBootId>(boot);
    reference.evidence = request.evidence;
    send(MessageType::PublishRequest, encode_publish_request(message));
    PublishResultMessage response;
    const std::optional<FrameOutcome> frame = receive();
    if (!frame.has_value() || frame->header.type != MessageType::PublishResult ||
        !decode_publish_result(frame->payload, response).ok()) {
      CF_FAIL("no publication result arrived");
    }
    return response.result;
  }

  void ask_for_snapshot() {
    SnapshotRequestMessage message;
    message.cluster = epoch.cluster;
    send(MessageType::SnapshotRequest, encode_snapshot_request(message));
  }

  HelloAckMessage epoch;

 private:
  bool fill(std::string& buffer, std::size_t size) {
    while (buffer.size() < size) {
      char chunk[4096];
      const std::size_t wanted = (std::min)(sizeof(chunk), size - buffer.size());
      const int count = ::recv(handle_, chunk, static_cast<int>(wanted), 0);
      if (count <= 0) {
        return false;
      }
      buffer.append(chunk, static_cast<std::size_t>(count));
    }
    return true;
  }

  SOCKET handle_ = INVALID_SOCKET;
  std::uint64_t sequence_ = 0;
};

}  // namespace

// ---------------------------------------------------------------------------
// Session rules
// ---------------------------------------------------------------------------

CF_TEST(registration_without_a_boot_identity_is_answered) {
  Server server;
  server.open();
  server.declare();
  Peer peer(server.coordinator->port());
  CF_EXPECT(peer.hello("boot-1").accepted);
  // The authority of this message names no incarnation: the session does.
  CF_EXPECT(peer.enlist("rack-1").accepted);
  CF_EXPECT_EQ(server.rack("rack-1")->reference.boot, id<RackAgentBootId>("boot-1"));
}

CF_TEST(session_keeps_the_incarnation_it_was_opened_with) {
  Server server;
  server.open();
  server.declare();
  Peer peer(server.coordinator->port());
  CF_EXPECT(peer.hello("boot-1").accepted);
  CF_EXPECT(peer.enlist("rack-1").accepted);
  HelloMessage again;
  again.cluster = id<ClusterId>("cluster-1");
  again.boot = id<RackAgentBootId>("boot-2");
  peer.send(MessageType::Hello, encode_hello(again));
  const std::optional<FrameOutcome> answer = peer.receive();
  CF_EXPECT(answer.has_value());
  CF_EXPECT_EQ(answer->header.type, MessageType::Error);
  CF_EXPECT(!peer.receive().has_value());
  until([&server]() { return server.state().is_boot_fenced(id<RackAgentBootId>("boot-1")); });
}

CF_TEST(incarnation_has_one_session) {
  Server server;
  server.open();
  server.declare();
  Peer owner(server.coordinator->port());
  CF_EXPECT(owner.hello("boot-1").accepted);
  CF_EXPECT(owner.enlist("rack-1").accepted);
  CF_EXPECT(owner.publish("rack-1", "boot-1", 2).accepted());
  {
    Peer impostor(server.coordinator->port());
    const HelloAckMessage ack = impostor.hello("boot-1");
    CF_EXPECT(!ack.accepted);
    CF_EXPECT_EQ(ack.reason, RejectionReason::NotAuthorized);
  }
  until([&server]() { return server.coordinator->stats().sessions_closed == 1; });
  // The end of the impostor changed nothing for the owner.
  CF_EXPECT(owner.publish("rack-1", "boot-1", 3).accepted());
  CF_EXPECT(server.rack("rack-1")->authoritative_current);
}

CF_TEST(session_serves_the_cluster_that_was_declared) {
  Server server;
  server.config.cluster = ClusterId{};
  server.open();
  server.declare("prod-east");
  Peer peer(server.coordinator->port());
  const HelloAckMessage ack = peer.hello("boot-1", "prod-east");
  CF_EXPECT(ack.accepted);
  CF_EXPECT_EQ(ack.cluster, id<ClusterId>("prod-east"));
}

CF_TEST(heartbeat_of_a_fenced_incarnation_is_refused) {
  Server server;
  server.open();
  server.declare();
  RackAgent agent(server.agent("rack-1"));
  CF_EXPECT(agent.connect());
  CF_EXPECT(agent.publish().accepted());
  CF_EXPECT(agent.heartbeat().accepted());
  CF_EXPECT(server.coordinator->fence_boot(agent.boot(), "operator"));
  until([&]() { return server.state().is_boot_fenced(agent.boot()); });
  const MutationResult beat = agent.heartbeat();
  CF_EXPECT_EQ(beat.reason, RejectionReason::StaleRackBoot);
}

CF_TEST(message_the_coordinator_does_not_accept_ends_the_session) {
  Server server;
  server.open();
  server.declare();
  Peer peer(server.coordinator->port());
  CF_EXPECT(peer.hello("boot-1").accepted);
  HelloAckMessage nonsense;
  nonsense.cluster = id<ClusterId>("cluster-1");
  peer.send(MessageType::HelloAck, encode_hello_ack(nonsense));
  const std::optional<FrameOutcome> answer = peer.receive();
  CF_EXPECT(answer.has_value());
  CF_EXPECT_EQ(answer->header.type, MessageType::Error);
  CF_EXPECT(!peer.receive().has_value());
}

CF_TEST(zero_frame_bound_selects_the_default) {
  Server server;
  server.config.max_frame_payload = 0;
  server.open();
  server.declare();
  Peer peer(server.coordinator->port());
  CF_EXPECT(peer.hello("boot-1").accepted);
}

CF_TEST(answer_that_does_not_fit_is_reported) {
  Server server;
  server.config.max_frame_payload = 2'048;
  server.open();
  server.declare();
  for (int i = 0; i < 100; ++i) {
    server.add_rack("rack-" + std::to_string(i));
  }
  Peer peer(server.coordinator->port());
  CF_EXPECT(peer.hello("boot-1").accepted);
  peer.ask_for_snapshot();
  const std::optional<FrameOutcome> answer = peer.receive();
  CF_EXPECT(answer.has_value());
  CF_EXPECT_EQ(answer->header.type, MessageType::Error);
  ErrorMessage error;
  CF_EXPECT(decode_error(answer->payload, error).ok());
  CF_EXPECT_EQ(error.error.reason, std::string("response_too_large"));
  // The session itself is intact.
  CF_EXPECT(peer.enlist("rack-new").accepted);
}

CF_TEST(rack_without_an_incarnation_reaches_a_peer) {
  Server server;
  server.open();
  server.declare();
  server.add_rack("rack-1");
  RackAgent agent(server.agent("rack-2"));
  CF_EXPECT(agent.connect());
  const SnapshotResponseMessage response = agent.request_snapshot();
  CF_EXPECT(response.accepted);
  CF_EXPECT_EQ(response.view.rack_count, std::size_t{2});
}

CF_TEST(address_belongs_to_one_coordinator) {
  Server server;
  server.open();
  Server second;
  second.config.port = server.coordinator->port();
  second.coordinator = std::make_unique<ClusterCoordinator>(second.config, nullptr, nullptr);
  CF_EXPECT(!second.coordinator->start().ok);
}

CF_TEST(stop_returns_while_a_peer_does_not_read) {
  Server server;
  server.open();
  server.declare();
  for (int i = 0; i < 400; ++i) {
    server.add_rack("rack-with-a-rather-long-name-" + std::to_string(i));
  }
  Peer peer(server.coordinator->port());
  CF_EXPECT(peer.hello("boot-1").accepted);
  // Far more answers than the socket buffers hold, and nobody reads them.
  for (int i = 0; i < 400; ++i) {
    peer.ask_for_snapshot();
  }
  std::uint64_t sent = 0;
  until([&]() {
    const std::uint64_t before = sent;
    sent = server.coordinator->stats().frames_out;
    std::this_thread::sleep_for(std::chrono::milliseconds(200));
    return sent > 1 && sent == before;
  });
  server.coordinator->stop();
  CF_EXPECT(!server.coordinator->running());
}

CF_TEST(unregistered_session_publishes_no_rack_evidence) {
  Server server;
  server.open();
  server.declare();
  Peer peer(server.coordinator->port());
  CF_EXPECT(peer.hello("boot-1").accepted);
  CF_EXPECT_EQ(peer.publish("rack-1", "boot-1", 1).reason, RejectionReason::NotAuthorized);
  CF_EXPECT(!server.rack("rack-1").has_value());
  CF_EXPECT(peer.enlist("rack-1").accepted);
  CF_EXPECT(peer.publish("rack-1", "boot-1", 2).accepted());
}

CF_TEST(closed_session_may_only_age_its_evidence) {
  Server server;
  server.config.fence_on_disconnect = false;
  server.open();
  server.declare();
  {
    Peer peer(server.coordinator->port());
    CF_EXPECT(peer.hello("boot-1").accepted);
    CF_EXPECT(peer.enlist("rack-1").accepted);
    CF_EXPECT(peer.publish("rack-1", "boot-1", 2).accepted());
  }
  until([&server]() { return !server.rack("rack-1")->authoritative_current; });
  const RackRecord record = *server.rack("rack-1");
  CF_EXPECT_EQ(record.reference.evidence.freshness, Freshness::Stale);
  CF_EXPECT_EQ(record.reference.health, HealthState::Degraded);
  CF_EXPECT(!server.state().is_boot_fenced(id<RackAgentBootId>("boot-1")));
  CF_EXPECT_EQ(server.state().lifecycle, ClusterLifecycle::Ready);
  until([&server]() { return server.coordinator->stats().sessions_closed == 1; });
  Peer back(server.coordinator->port());
  CF_EXPECT(back.hello("boot-1").accepted);
  CF_EXPECT(back.enlist("rack-1").accepted);
  CF_EXPECT(back.publish("rack-1", "boot-1", 3).accepted());
  CF_EXPECT(server.rack("rack-1")->authoritative_current);
}

// ---------------------------------------------------------------------------
// Rack agent
// ---------------------------------------------------------------------------

CF_TEST(agent_notices_a_lost_connection) {
  Server server;
  server.open();
  server.declare();
  RackAgent agent(server.agent("rack-1"));
  CF_EXPECT(agent.connect());
  server.coordinator->stop();
  CF_EXPECT(!agent.heartbeat().accepted());
  CF_EXPECT(!agent.status().connected);
  CF_EXPECT(!agent.status().registered);
  // Nobody listens any more, so this must not report an old success.
  CF_EXPECT(!agent.connect());
}

CF_TEST(agent_publishes_a_domain_before_the_link_that_names_it) {
  Server server;
  server.open();
  server.declare();
  server.add_rack("rack-2");
  RackAgentConfig config = server.agent("rack-1");
  FailureDomain domain;
  domain.id = id<FailureDomainId>("feed-1");
  domain.klass = FailureDomainClass::PowerFeed;
  domain.racks = {id<RackId>("rack-2")};
  domain.header.generation = DomainGeneration::from_raw(1);
  config.failure_domains.push_back(domain);
  InterRackLink link;
  link.id = id<InterRackLinkId>("link-1");
  link.source = id<RackId>("rack-1");
  link.destination = id<RackId>("rack-2");
  link.direction = LinkDirection::Bidirectional;
  link.connectivity = ConnectivityClass::DirectFabric;
  link.reachability = Reachability::Reachable;
  link.failure_domains = {domain.id};
  link.header.generation = DomainGeneration::from_raw(1);
  config.links.push_back(link);
  RackAgent agent(config);
  CF_EXPECT(agent.connect());
  CF_EXPECT(agent.publish().accepted());
  CF_EXPECT_EQ(agent.status().rejection, RejectionReason::None);
  CF_EXPECT_EQ(server.state().links.size(), std::size_t{1});
}

CF_TEST(agent_repeats_its_topology_without_a_conflict) {
  ManualClock clock(1'700'000'000'000);
  Server server;
  server.clock = &clock;
  server.open();
  server.declare();
  RackAgentConfig config = server.agent("rack-1");
  PlacementDomain domain;
  domain.id = id<PlacementDomainId>("zone-1");
  domain.klass = PlacementDomainClass::AvailabilityDomain;
  domain.racks = {config.rack};
  domain.header.generation = DomainGeneration::from_raw(1);
  config.placement_domains.push_back(domain);
  RackAgent agent(config, &clock);
  CF_EXPECT(agent.connect());
  CF_EXPECT(agent.publish().accepted());
  clock.advance_millis(20'000);
  CF_EXPECT(agent.publish().accepted());
  CF_EXPECT_EQ(agent.status().rejection, RejectionReason::None);
  clock.advance_millis(20'000);
  CF_EXPECT(server.state().placement_domains.at(domain.id).header.evidence.is_current());
}

CF_TEST(agent_revalidates_a_recovered_rack) {
  MemoryPersistenceStore store;
  Server server;
  server.store = &store;
  server.open();
  server.declare();
  {
    RackAgent agent(server.agent("rack-1"));
    CF_EXPECT(agent.connect());
    CF_EXPECT(agent.publish().accepted());
  }
  server.coordinator->stop();
  server.open();
  CF_EXPECT(!server.rack("rack-1")->authoritative_current);
  RackAgent agent(server.agent("rack-1"));
  CF_EXPECT(agent.connect());
  CF_EXPECT(agent.revalidate().accepted());
  CF_EXPECT(server.rack("rack-1")->authoritative_current);
}

CF_TEST(agent_follows_a_superseded_topology) {
  Server server;
  server.open();
  server.declare();
  RackAgent agent(server.agent("rack-1"));
  CF_EXPECT(agent.connect());
  CF_EXPECT(agent.publish().accepted());
  MutationRequest supersede = server.base(MutationKind::SupersedeTopology);
  supersede.target_topology_epoch = TopologyEpoch::from_raw(2);
  server.accept(supersede);
  CF_EXPECT(agent.publish().accepted());
  CF_EXPECT_EQ(agent.status().topology_epoch, TopologyEpoch::from_raw(2));
}

// ---------------------------------------------------------------------------
// Programs
// ---------------------------------------------------------------------------

namespace {

[[nodiscard]] std::vector<std::string> agent_arguments(const Server& server,
                                                       std::vector<std::string> more) {
  std::vector<std::string> out{"--cluster", "cluster-1", "--coordinator", server.endpoint(),
                               "--rack",    "rack-1"};
  out.insert(out.end(), more.begin(), more.end());
  return out;
}

}  // namespace

CF_TEST(agent_program_keeps_its_rack_current) {
  Server server;
  server.open();
  server.declare();
  cf_test::Child agent(CLUSTER_FABRIC_TEST_RACK_AGENT_PATH,
                       agent_arguments(server, {"--ttl", "600", "--heartbeat", "100"}));
  server.wait_until_current("rack-1");
  const Timestamp first = server.rack("rack-1")->reference.evidence.observed_at;
  until([&]() {
    const RackRecord record = *server.rack("rack-1");
    return record.authoritative_current &&
           record.reference.evidence.observed_at.millis() > first.millis() + 1'200;
  });
}

CF_TEST(agent_program_supersedes_after_n_publications) {
  Server server;
  server.open();
  server.declare();
  cf_test::Child agent(
      CLUSTER_FABRIC_TEST_RACK_AGENT_PATH,
      agent_arguments(server, {"--ttl", "600", "--heartbeat", "100", "--supersede-after", "2"}));
  server.wait_until_current("rack-1");
  until([&]() {
    return server.rack("rack-1")->reference.generation == RackGeneration::from_raw(2);
  });
}

CF_TEST(agent_program_reports_that_its_coordinator_is_gone) {
  Server server;
  server.open();
  server.declare();
  cf_test::Child agent(CLUSTER_FABRIC_TEST_RACK_AGENT_PATH,
                       agent_arguments(server, {"--heartbeat", "50"}));
  server.wait_until_current("rack-1");
  server.coordinator->stop();
  CF_EXPECT_NE(agent.wait(), 0);
}

CF_TEST(inspector_reads_any_cluster) {
  Server server;
  server.config.cluster = id<ClusterId>("prod-east");
  server.open();
  server.declare("prod-east");
  cf_test::Child inspector(CLUSTER_FABRIC_TEST_INSPECT_PATH, {"--coordinator", server.endpoint()});
  std::string text;
  CF_EXPECT_EQ(inspector.wait(&text), 0);
  CF_EXPECT(text.find("cluster           : prod-east") != std::string::npos);
}

CF_TEST(help_is_not_an_error) {
  for (const char* program :
       {CLUSTER_FABRIC_TEST_COORDINATOR_PATH, CLUSTER_FABRIC_TEST_RACK_AGENT_PATH,
        CLUSTER_FABRIC_TEST_INSPECT_PATH}) {
    cf_test::Child child(program, {"--help"});
    std::string text;
    CF_EXPECT_EQ(child.wait(&text), 0);
    const std::size_t first = text.find("[options]");
    CF_EXPECT(first != std::string::npos);
    CF_EXPECT(text.find("[options]", first + 1) == std::string::npos);
  }
}

CF_TEST(coordinator_program_ends_when_its_declaration_is_refused) {
  cf_test::Child child(CLUSTER_FABRIC_TEST_COORDINATOR_PATH,
                       {"--cluster", "cluster-1", "--min-racks", "20000", "--quiet"});
  CF_EXPECT_EQ(child.wait(), 4);
}

int main(int argc, char** argv) {
  if (argc < 2) {
    return cf_test::run("test_transport_contract");
  }
  std::vector<cf_test::TestCase>& cases = cf_test::registry();
  const std::string wanted = argv[1];
  std::vector<cf_test::TestCase> selected;
  for (const cf_test::TestCase& test : cases) {
    if (wanted == test.name) {
      selected.push_back(test);
    }
  }
  if (selected.empty()) {
    std::cerr << "no such case: " << wanted << "\n";
    return 2;
  }
  cases = selected;
  return cf_test::run("test_transport_contract");
}
