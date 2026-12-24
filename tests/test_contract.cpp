// Copyright 2026 Summon Software Labs.
// Licensed under the Apache License, Version 2.0.
//
// Contract cases: authority, evidence lifetime, recovery and the durable
// container, each through the public API. One case runs alone when its name is
// the program argument.

#include "harness.hpp"

#include <cstdint>
#include <filesystem>
#include <functional>
#include <memory>
#include <string>
#include <thread>
#include <utility>
#include <vector>

#include "cluster_fabric/cluster_fabric.hpp"

using namespace cluster_fabric;

namespace {

template <class Id>
[[nodiscard]] Id id(const std::string& text) {
  return Id::parse(text).value();
}

constexpr std::int64_t kStart = 1'700'000'000'000;
constexpr std::int64_t kTtl = 60'000;

/// Who speaks for a rack.
struct Author {
  std::string rack;
  std::string publisher;
  std::string boot;
};

const Author kOwner{"rack-a", "publisher-a", "boot-a"};
const Author kOther{"rack-b", "publisher-b", "boot-b"};

/// A coordinator with a manual clock and an in-memory container that outlives it.
class Lab {
 public:
  Lab() {
    config.cluster = id<ClusterId>("cluster-1");
    config.readiness_contract = ReadinessContract::permissive();
  }

  [[nodiscard]] CoordinatorStartOutcome start() {
    coordinator = std::make_unique<ClusterCoordinator>(config, store, &clock);
    return coordinator->start();
  }

  void open() {
    const CoordinatorStartOutcome started = start();
    if (!started.ok) {
      CF_FAIL("start failed: " + started.error.describe());
    }
  }

  void restart() {
    coordinator->stop();
    open();
  }

  [[nodiscard]] MutationRequest base(MutationKind kind) {
    const ClusterState state = coordinator->state_copy();
    MutationRequest request;
    request.kind = kind;
    request.cluster = state.id;
    request.authority.cluster_epoch = state.epoch;
    request.authority.coordinator_epoch = state.coordinator_epoch;
    request.authority.topology_epoch = state.topology_epoch;
    request.evidence = stamp();
    request.requested_at = clock.now();
    return request;
  }

  [[nodiscard]] EvidenceStamp stamp(std::int64_t ttl = kTtl) const {
    return EvidenceStamp::make(EvidenceProvenance::Measured, clock.now(), ttl);
  }

  [[nodiscard]] MutationRequest declaration() {
    MutationRequest request = base(MutationKind::DeclareCluster);
    request.cluster = id<ClusterId>("cluster-1");
    request.authority.cluster_epoch = ClusterEpoch::from_raw(1);
    request.readiness_contract = config.readiness_contract;
    return request;
  }

  void declare() { accept(declaration(), "declare"); }

  [[nodiscard]] MutationRequest by(MutationKind kind, const Author& author,
                                   std::uint64_t publication) {
    MutationRequest request = base(kind);
    request.authority.rack = id<RackId>(author.rack);
    request.authority.publisher = id<RackPublisherId>(author.publisher);
    request.authority.boot = id<RackAgentBootId>(author.boot);
    request.authority.publication = PublicationGeneration::from_raw(publication);
    request.rack_reference.rack = id<RackId>(author.rack);
    return request;
  }

  [[nodiscard]] MutationRequest add(const Author& author, std::uint64_t publication,
                                    std::uint64_t generation = 1) {
    MutationRequest request = by(MutationKind::AddRack, author, publication);
    request.authority.rack_generation = RackGeneration::from_raw(generation);
    RackReference& reference = request.rack_reference;
    reference.generation = RackGeneration::from_raw(generation);
    reference.rack_lifecycle = RackLifecycleState::Ready;
    reference.evidence = request.evidence;
    reference.publisher = request.authority.publisher;
    reference.publication = request.authority.publication;
    reference.boot = *request.authority.boot;
    reference.health = HealthState::Healthy;
    reference.origin_label = "contract-test";
    return request;
  }

  [[nodiscard]] MutationRequest link(const std::string& name, const Author& author,
                                     std::uint64_t publication = 1, std::uint64_t generation = 1) {
    MutationRequest request = by(MutationKind::PublishInterRackLink, author, publication);
    InterRackLink link;
    link.id = id<InterRackLinkId>(name);
    link.source = id<RackId>("rack-a");
    link.destination = id<RackId>("rack-b");
    link.direction = LinkDirection::Bidirectional;
    link.connectivity = ConnectivityClass::DirectFabric;
    link.reachability = Reachability::Reachable;
    link.health = HealthState::Healthy;
    link.header.generation = DomainGeneration::from_raw(generation);
    link.header.evidence = request.evidence;
    link.topology_epoch = request.authority.topology_epoch;
    link.publication = request.authority.publication;
    request.link = std::move(link);
    return request;
  }

  [[nodiscard]] MutationRequest failure_domain(const std::string& name,
                                               const std::vector<std::string>& racks,
                                               std::int64_t ttl = kTtl) {
    MutationRequest request = base(MutationKind::PublishFailureDomain);
    FailureDomain domain;
    domain.id = id<FailureDomainId>(name);
    domain.klass = FailureDomainClass::PowerFeed;
    for (const std::string& rack : racks) {
      domain.racks.push_back(id<RackId>(rack));
    }
    domain.header.generation = DomainGeneration::from_raw(1);
    domain.header.evidence = stamp(ttl);
    request.failure_domain = std::move(domain);
    return request;
  }

  [[nodiscard]] MutationRequest constraint(const std::string& name) {
    MutationRequest request = base(MutationKind::PublishConstraint);
    ClusterConstraint constraint;
    if (!name.empty()) {
      constraint.id = id<ConstraintId>(name);
    }
    constraint.kind = ConstraintKind::PlacementScope;
    constraint.racks = {id<RackId>("rack-a")};
    constraint.statement = "declared requirement";
    constraint.header.generation = DomainGeneration::from_raw(1);
    constraint.header.evidence = request.evidence;
    request.constraint = std::move(constraint);
    return request;
  }

  MutationResult accept(const MutationRequest& request, const std::string& what) {
    const MutationResult result = coordinator->submit(request);
    if (!result.accepted()) {
      CF_FAIL(what + " was refused: " + std::string(to_string(result.reason)) + " " +
              result.error.describe());
    }
    return result;
  }

  void refuse(const MutationRequest& request, RejectionReason reason, const std::string& what) {
    const MutationResult result = coordinator->submit(request);
    if (result.outcome != MutationOutcome::Rejected || result.reason != reason) {
      CF_FAIL(what + ": expected " + std::string(to_string(reason)) + ", got " +
              std::string(to_string(result.outcome)) + "/" +
              std::string(to_string(result.reason)) + " " + result.error.describe());
    }
  }

  /// Two racks, each owned by its own incarnation.
  void two_racks() {
    open();
    declare();
    accept(add(kOwner, 1), "add rack-a");
    accept(add(kOther, 1), "add rack-b");
  }

  /// Travels the commit queue behind an asynchronous fence.
  void drain() {
    MutationRequest request = base(MutationKind::PublishSnapshot);
    request.cluster = id<ClusterId>("cluster-elsewhere");
    refuse(request, RejectionReason::WrongCluster, "drain");
  }

  void fence(const std::string& boot, const std::string& reason = "test_fence") {
    CF_EXPECT(coordinator->fence_boot(id<RackAgentBootId>(boot), reason));
    drain();
  }

  [[nodiscard]] ClusterState state() { return coordinator->state_copy(); }
  [[nodiscard]] RackRecord rack(const std::string& name) {
    return coordinator->state_copy().racks.at(id<RackId>(name));
  }
  [[nodiscard]] InterRackLink link_record(const std::string& name) {
    return coordinator->state_copy().links.at(id<InterRackLinkId>(name));
  }

  CoordinatorConfig config;
  ManualClock clock{kStart};
  MemoryPersistenceStore memory;
  PersistenceStore* store = &memory;
  std::unique_ptr<ClusterCoordinator> coordinator;
};

}  // namespace

// ---------------------------------------------------------------------------
// Declaration and retirement
// ---------------------------------------------------------------------------

CF_TEST(retired_cluster_is_not_declared_again) {
  Lab lab;
  lab.two_racks();
  lab.accept(lab.base(MutationKind::RetireCluster), "retire");
  lab.refuse(lab.declaration(), RejectionReason::Retired, "declaration of a retired cluster");
  MutationRequest changed = lab.declaration();
  changed.readiness_contract.minimum_current_racks = 1;
  lab.refuse(changed, RejectionReason::Retired, "changed declaration of a retired cluster");
  CF_EXPECT_EQ(lab.state().lifecycle, ClusterLifecycle::Retired);
}

CF_TEST(retired_cluster_stays_retired_after_a_restart) {
  Lab lab;
  lab.two_racks();
  lab.accept(lab.base(MutationKind::RetireCluster), "retire");
  lab.restart();
  CF_EXPECT_EQ(lab.state().lifecycle, ClusterLifecycle::Retired);
  const Author fresh{"rack-a", "publisher-a", "boot-fresh"};
  lab.refuse(lab.add(fresh, 1), RejectionReason::Retired, "publication into a retired cluster");
}

CF_TEST(declaration_names_the_configured_cluster) {
  Lab lab;
  lab.open();
  MutationRequest request = lab.declaration();
  request.cluster = id<ClusterId>("cluster-2");
  lab.refuse(request, RejectionReason::WrongCluster, "first declaration of a foreign cluster");
  CF_EXPECT(!lab.state().epoch.known());
  lab.declare();
  lab.refuse(request, RejectionReason::WrongCluster, "later declaration of a foreign cluster");
}

CF_TEST(coordinator_without_an_identity_takes_it_from_the_declaration) {
  Lab lab;
  lab.config.cluster = ClusterId{};
  lab.open();
  lab.declare();
  CF_EXPECT_EQ(lab.state().id, id<ClusterId>("cluster-1"));
  lab.accept(lab.add(kOwner, 1), "add rack");
}

CF_TEST(stale_declaration_cannot_change_a_declared_cluster) {
  Lab lab;
  lab.open();
  lab.declare();
  MutationRequest replay = lab.declaration();
  replay.readiness_contract.minimum_current_racks = 7;
  lab.restart();
  lab.refuse(replay, RejectionReason::StaleCoordinatorEpoch, "declaration from before the restart");
  CF_EXPECT_EQ(lab.state().readiness_contract.minimum_current_racks, std::size_t{0});
}

CF_TEST(repeated_declaration_changes_nothing) {
  Lab lab;
  lab.two_racks();
  CF_EXPECT_EQ(lab.state().lifecycle, ClusterLifecycle::Ready);
  const ClusterSnapshot before = lab.coordinator->snapshot();
  CF_EXPECT_EQ(lab.coordinator->submit(lab.declaration()).outcome, MutationOutcome::NoChange);
  CF_EXPECT(lab.coordinator->validate(before).current);
}

CF_TEST(fenced_incarnation_cannot_redeclare_the_cluster) {
  Lab lab;
  lab.two_racks();
  lab.fence("boot-a");
  MutationRequest request = lab.declaration();
  request.authority.boot = id<RackAgentBootId>("boot-a");
  request.readiness_contract.minimum_current_racks = 1;
  lab.refuse(request, RejectionReason::StaleRackBoot, "declaration by a fenced incarnation");
}

CF_TEST(contract_that_no_cluster_can_meet_is_refused) {
  Lab lab;
  lab.open();
  MutationRequest request = lab.declaration();
  request.readiness_contract.minimum_current_racks = kMaxRacksPerCluster + 1;
  lab.refuse(request, RejectionReason::LimitExceeded, "contract beyond the rack bound");
  lab.declare();
  lab.restart();
  CF_EXPECT(lab.coordinator->recovery().loaded);
}

// ---------------------------------------------------------------------------
// Evidence lifetime
// ---------------------------------------------------------------------------

CF_TEST(rack_evidence_expires_with_its_ttl) {
  Lab lab;
  lab.two_racks();
  const ClusterSnapshot before = lab.coordinator->snapshot();
  CF_EXPECT_EQ(lab.state().current_rack_count(), std::size_t{2});
  lab.clock.advance_millis(kTtl);
  CF_EXPECT_EQ(lab.state().current_rack_count(), std::size_t{2});
  CF_EXPECT(lab.coordinator->validate(before).current);
  lab.clock.advance_millis(1);
  CF_EXPECT_EQ(lab.state().current_rack_count(), std::size_t{0});
  CF_EXPECT_EQ(lab.rack("rack-a").reference.evidence.freshness, Freshness::Stale);
  CF_EXPECT(!lab.coordinator->validate(before).current);
  CF_EXPECT(lab.coordinator->invariants().ok());
  // The owner is alive: its next publication makes the rack current again.
  lab.accept(lab.add(kOwner, 2), "republish");
  CF_EXPECT(lab.rack("rack-a").authoritative_current);
}

CF_TEST(link_evidence_expires_with_its_ttl) {
  Lab lab;
  lab.two_racks();
  lab.accept(lab.link("link-1", kOwner), "link");
  CF_EXPECT_EQ(reachability_between(lab.state(), id<RackId>("rack-a"), id<RackId>("rack-b")),
               Reachability::Reachable);
  lab.clock.advance_millis(kTtl + 1);
  CF_EXPECT_EQ(reachability_between(lab.state(), id<RackId>("rack-a"), id<RackId>("rack-b")),
               Reachability::Unknown);
}

CF_TEST(domain_evidence_expires_with_its_ttl) {
  Lab lab;
  lab.two_racks();
  lab.accept(lab.failure_domain("feed-1", {"rack-a", "rack-b"}), "domain");
  lab.accept(lab.failure_domain("feed-forever", {"rack-a"}, 0), "domain without a ttl");
  lab.clock.advance_millis(kTtl + 1);
  const ClusterState state = lab.state();
  CF_EXPECT_EQ(state.failure_domains.at(id<FailureDomainId>("feed-1")).header.evidence.freshness,
               Freshness::Stale);
  // A declaration without a time-to-live stands until it is superseded.
  CF_EXPECT_EQ(
      state.failure_domains.at(id<FailureDomainId>("feed-forever")).header.evidence.freshness,
      Freshness::Fresh);
}

CF_TEST(publisher_does_not_decide_that_old_evidence_is_fresh) {
  Lab lab;
  lab.open();
  lab.declare();
  MutationRequest request = lab.add(kOwner, 1);
  request.rack_reference.evidence = EvidenceStamp::make(
      EvidenceProvenance::Measured, Timestamp::from_unix_millis(kStart - 600'000), kTtl);
  CF_EXPECT_EQ(request.rack_reference.evidence.freshness, Freshness::Fresh);
  lab.accept(request, "publication with ten minute old evidence");
  CF_EXPECT(!lab.rack("rack-a").authoritative_current);
}

CF_TEST(evidence_without_a_ttl_gets_the_configured_default) {
  Lab lab;
  lab.config.default_ttl_millis = 5'000;
  lab.open();
  lab.declare();
  MutationRequest request = lab.add(kOwner, 1);
  request.rack_reference.evidence = lab.stamp(0);
  lab.accept(request, "publication without a ttl");
  CF_EXPECT(lab.rack("rack-a").authoritative_current);
  lab.clock.advance_millis(5'001);
  CF_EXPECT(!lab.rack("rack-a").authoritative_current);
}

// ---------------------------------------------------------------------------
// Rack authority
// ---------------------------------------------------------------------------

CF_TEST(generation_update_does_not_return_a_rack_to_service) {
  Lab lab;
  lab.two_racks();
  lab.accept(lab.by(MutationKind::MarkRackUnavailable, kOwner, 2), "mark unavailable");
  MutationRequest update = lab.by(MutationKind::UpdateRackGeneration, kOwner, 3);
  update.new_rack_generation = RackGeneration::from_raw(2);
  lab.accept(update, "generation update");
  CF_EXPECT_EQ(lab.rack("rack-a").membership, RackMembershipState::Unavailable);
  CF_EXPECT(!lab.rack("rack-a").authoritative_current);
}

CF_TEST(health_does_not_return_a_rack_to_service) {
  Lab lab;
  lab.two_racks();
  lab.accept(lab.by(MutationKind::WithdrawRack, kOwner, 2), "withdraw");
  lab.clock.advance_millis(1);
  MutationRequest health = lab.by(MutationKind::PublishHealthCurrentness, kOwner, 3);
  health.health = HealthState::Healthy;
  (void)lab.coordinator->submit(health);
  CF_EXPECT_EQ(lab.rack("rack-a").membership, RackMembershipState::Withdrawn);
  CF_EXPECT(!lab.rack("rack-a").authoritative_current);
}

CF_TEST(retired_rack_generation_does_not_advance) {
  Lab lab;
  lab.two_racks();
  lab.accept(lab.by(MutationKind::RetireRack, kOwner, 2), "retire");
  MutationRequest update = lab.by(MutationKind::UpdateRackGeneration, kOwner, 3);
  update.new_rack_generation = RackGeneration::from_raw(2);
  lab.refuse(update, RejectionReason::Retired, "generation update of a retired rack");
}

CF_TEST(request_without_a_counter_cannot_reset_it) {
  Lab lab;
  lab.two_racks();
  lab.accept(lab.add(kOwner, 5), "publication 5");
  MutationRequest health = lab.by(MutationKind::PublishHealthCurrentness, kOwner, 0);
  health.health = HealthState::Degraded;
  lab.refuse(health, RejectionReason::StalePublication, "health without a counter");
  // The counter still protects against a captured request.
  MutationRequest replay = lab.by(MutationKind::MarkRackUnavailable, kOwner, 3);
  lab.refuse(replay, RejectionReason::StalePublication, "replayed publication 3");
}

CF_TEST(checked_counter_is_the_recorded_counter) {
  Lab lab;
  lab.two_racks();
  MutationRequest request = lab.add(kOwner, 9);
  request.rack_reference.publication = PublicationGeneration::from_raw(2);
  lab.refuse(request, RejectionReason::Malformed, "two different counters");
  CF_EXPECT_EQ(lab.rack("rack-a").reference.publication, PublicationGeneration::from_raw(1));
}

CF_TEST(membership_change_advances_the_counter) {
  Lab lab;
  lab.two_racks();
  lab.accept(lab.by(MutationKind::WithdrawRack, kOwner, 5), "withdraw under counter 5");
  lab.refuse(lab.by(MutationKind::MarkRackUnavailable, kOwner, 3),
             RejectionReason::StalePublication, "replayed counter 3");
  CF_EXPECT_EQ(lab.rack("rack-a").membership, RackMembershipState::Withdrawn);
}

CF_TEST(incarnation_must_name_the_publisher_it_speaks_for) {
  Lab lab;
  lab.two_racks();
  lab.fence("boot-a");
  MutationRequest request =
      lab.by(MutationKind::WithdrawRack, Author{"rack-a", "publisher-a", "boot-stranger"}, 1);
  request.authority.publisher.reset();
  lab.refuse(request, RejectionReason::NotAuthorized, "withdrawal by an unnamed publisher");
  CF_EXPECT_EQ(lab.rack("rack-a").membership, RackMembershipState::Active);
}

CF_TEST(request_scoped_to_one_rack_cannot_publish_another) {
  Lab lab;
  lab.open();
  lab.declare();
  MutationRequest request = lab.add(kOwner, 1);
  request.authority.rack = id<RackId>("rack-b");
  lab.refuse(request, RejectionReason::NotAuthorized, "rack-b scope publishing rack-a");
}

CF_TEST(recovered_reference_is_canonical_and_loadable) {
  Lab lab;
  lab.two_racks();
  lab.fence("boot-a");
  const Author fresh{"rack-a", "publisher-a", "boot-fresh"};
  MutationRequest request = lab.add(fresh, 1);
  request.kind = MutationKind::RecoverRack;
  for (const char* name : {"port-2", "port-1", "port-2"}) {
    request.rack_reference.endpoints.push_back(RackEndpoint{id<RackEndpointId>(name), std::nullopt,
                                                            std::nullopt,
                                                            ConnectivityClass::DirectFabric,
                                                            lab.stamp()});
  }
  lab.accept(request, "recovery");
  const RackRecord record = lab.rack("rack-a");
  CF_EXPECT_EQ(record.reference.endpoints.size(), std::size_t{2});
  CF_EXPECT_EQ(record.reference.endpoints.front().id, id<RackEndpointId>("port-1"));
  lab.restart();
  CF_EXPECT(lab.coordinator->recovery().loaded);
  CF_EXPECT_EQ(lab.state().racks.size(), std::size_t{2});
}

CF_TEST(generation_update_validates_the_composition) {
  Lab lab;
  lab.two_racks();
  MutationRequest update = lab.by(MutationKind::UpdateRackGeneration, kOwner, 2);
  update.new_rack_generation = RackGeneration::from_raw(2);
  update.rack_reference.composition.composition_label = "bad\nlabel";
  lab.refuse(update, RejectionReason::Malformed, "composition with an invalid label");
  CF_EXPECT_EQ(lab.rack("rack-a").reference.generation, RackGeneration::from_raw(1));
}

CF_TEST(request_under_a_superseded_topology_is_refused) {
  Lab lab;
  lab.two_racks();
  MutationRequest stale_domain = lab.failure_domain("feed-1", {"rack-a"});
  MutationRequest supersede = lab.base(MutationKind::SupersedeTopology);
  supersede.target_topology_epoch = TopologyEpoch::from_raw(2);
  MutationRequest late = supersede;
  late.target_topology_epoch = TopologyEpoch::from_raw(3);
  lab.accept(supersede, "supersede");
  lab.refuse(late, RejectionReason::StaleTopologyEpoch, "supersession decided under epoch 1");
  lab.refuse(stale_domain, RejectionReason::StaleTopologyEpoch, "domain observed under epoch 1");
  CF_EXPECT_EQ(lab.state().topology_epoch, TopologyEpoch::from_raw(2));
}

// ---------------------------------------------------------------------------
// Withdrawal and health
// ---------------------------------------------------------------------------

CF_TEST(evidence_is_withdrawn_only_by_its_owner) {
  Lab lab;
  lab.two_racks();
  MutationRequest request = lab.by(MutationKind::WithdrawEvidence,
                                   Author{"rack-a", "publisher-b", "boot-b"}, 2);
  request.evidence_selector = "rack_evidence";
  lab.refuse(request, RejectionReason::NotAuthorized, "withdrawal by another incarnation");
  CF_EXPECT(lab.rack("rack-a").authoritative_current);
}

CF_TEST(withdrawn_reachability_leaves_the_rack_current) {
  Lab lab;
  lab.two_racks();
  lab.accept(lab.link("link-1", kOwner), "link");
  MutationRequest request = lab.by(MutationKind::WithdrawEvidence, kOwner, 2);
  request.evidence_selector = "reachability";
  lab.accept(request, "withdraw reachability");
  CF_EXPECT(lab.link_record("link-1").header.evidence.requires_revalidation());
  CF_EXPECT(lab.rack("rack-a").authoritative_current);
}

CF_TEST(withdrawn_health_is_unknown) {
  Lab lab;
  lab.two_racks();
  CF_EXPECT_EQ(lab.rack("rack-a").reference.health, HealthState::Healthy);
  MutationRequest request = lab.by(MutationKind::WithdrawEvidence, kOwner, 2);
  request.evidence_selector = "rack_health";
  lab.accept(request, "withdraw health");
  CF_EXPECT_EQ(lab.rack("rack-a").reference.health, HealthState::Unknown);
}

CF_TEST(reachability_changes_only_the_links_of_its_publisher) {
  Lab lab;
  lab.two_racks();
  lab.accept(lab.link("link-of-a", kOwner), "link by a");
  lab.accept(lab.link("link-of-b", kOther), "link by b");
  lab.clock.advance_millis(1);
  MutationRequest health = lab.by(MutationKind::PublishHealthCurrentness, kOwner, 2);
  health.health = HealthState::Healthy;
  health.reachability = Reachability::Unreachable;
  lab.accept(health, "health");
  CF_EXPECT_EQ(lab.link_record("link-of-a").reachability, Reachability::Unreachable);
  CF_EXPECT_EQ(lab.link_record("link-of-b").reachability, Reachability::Reachable);
}

CF_TEST(health_is_accepted_after_a_topology_supersession) {
  Lab lab;
  lab.two_racks();
  lab.accept(lab.link("link-1", kOwner), "link");
  MutationRequest supersede = lab.base(MutationKind::SupersedeTopology);
  supersede.target_topology_epoch = TopologyEpoch::from_raw(2);
  lab.accept(supersede, "supersede");
  lab.clock.advance_millis(1);
  MutationRequest health = lab.by(MutationKind::PublishHealthCurrentness, kOwner, 2);
  health.health = HealthState::Degraded;
  health.reachability = Reachability::Reachable;
  lab.accept(health, "health after the supersession");
  CF_EXPECT_EQ(lab.rack("rack-a").reference.health, HealthState::Degraded);
  CF_EXPECT_EQ(lab.link_record("link-1").reachability, Reachability::Unknown);
}

CF_TEST(reachability_is_applied_when_health_is_unchanged) {
  Lab lab;
  lab.two_racks();
  lab.accept(lab.link("link-1", kOwner), "link");
  MutationRequest health = lab.by(MutationKind::PublishHealthCurrentness, kOwner, 2);
  health.health = HealthState::Healthy;
  health.reachability = Reachability::Unreachable;
  lab.accept(health, "same health, other reachability");
  CF_EXPECT_EQ(lab.link_record("link-1").reachability, Reachability::Unreachable);
}

// ---------------------------------------------------------------------------
// Links, domains and constraints
// ---------------------------------------------------------------------------

CF_TEST(republished_link_renews_its_evidence) {
  Lab lab;
  lab.two_racks();
  lab.accept(lab.link("link-1", kOwner, 1), "link");
  lab.clock.advance_millis(50'000);
  lab.accept(lab.link("link-1", kOwner, 2), "same link, newer observation");
  CF_EXPECT_EQ(lab.link_record("link-1").header.evidence.observed_at,
               Timestamp::from_unix_millis(kStart + 50'000));
  // An older publication of the same incarnation changes nothing.
  MutationRequest replay = lab.link("link-1", kOwner, 1);
  replay.link->header.evidence = lab.stamp();
  replay.link->reachability = Reachability::Unreachable;
  (void)lab.coordinator->submit(replay);
  CF_EXPECT_EQ(lab.link_record("link-1").reachability, Reachability::Reachable);
}

CF_TEST(link_returns_with_a_fresh_incarnation) {
  Lab lab;
  lab.two_racks();
  lab.accept(lab.link("link-1", kOwner), "link");
  lab.restart();
  const Author fresh{"rack-a", "publisher-a", "boot-fresh"};
  lab.accept(lab.add(fresh, 1), "rack under a fresh incarnation");
  lab.accept(lab.link("link-1", fresh), "the same link under a fresh incarnation");
  CF_EXPECT_EQ(lab.link_record("link-1").reachability, Reachability::Reachable);
  CF_EXPECT_EQ(*lab.link_record("link-1").boot, id<RackAgentBootId>("boot-fresh"));
  CF_EXPECT(lab.coordinator->invariants().ok());
}

CF_TEST(link_of_a_live_incarnation_belongs_to_it) {
  Lab lab;
  lab.two_racks();
  lab.accept(lab.link("link-1", kOwner), "link");
  MutationRequest takeover = lab.link("link-1", kOther, 1, 2);
  takeover.link->reachability = Reachability::Unreachable;
  lab.refuse(takeover, RejectionReason::NotAuthorized, "takeover of a live link");
  MutationRequest withdraw = lab.by(MutationKind::WithdrawInterRackLink, kOther, 2);
  withdraw.link_id = id<InterRackLinkId>("link-1");
  lab.refuse(withdraw, RejectionReason::NotAuthorized, "withdrawal of a live link");
  CF_EXPECT_EQ(*lab.link_record("link-1").boot, id<RackAgentBootId>("boot-a"));
}

CF_TEST(republished_domain_renews_its_evidence) {
  Lab lab;
  lab.two_racks();
  lab.accept(lab.failure_domain("feed-1", {"rack-a", "rack-b"}), "domain");
  lab.clock.advance_millis(50'000);
  lab.accept(lab.failure_domain("feed-1", {"rack-a", "rack-b"}), "same domain, observed again");
  lab.clock.advance_millis(50'000);
  CF_EXPECT(
      lab.state().failure_domains.at(id<FailureDomainId>("feed-1")).header.evidence.is_current());
}

CF_TEST(republished_constraint_renews_its_evidence) {
  Lab lab;
  lab.two_racks();
  lab.accept(lab.constraint("constraint-1"), "constraint");
  lab.clock.advance_millis(50'000);
  lab.accept(lab.constraint("constraint-1"), "same constraint, observed again");
  CF_EXPECT_EQ(
      lab.state().constraints.at(id<ConstraintId>("constraint-1")).header.evidence.observed_at,
      Timestamp::from_unix_millis(kStart + 50'000));
}

CF_TEST(unnamed_constraint_is_refused) {
  Lab lab;
  lab.two_racks();
  lab.refuse(lab.constraint(""), RejectionReason::InvalidDomain, "constraint without identity");
}

CF_TEST(unnamed_link_is_refused) {
  Lab lab;
  lab.two_racks();
  MutationRequest request = lab.link("link-1", kOwner);
  request.link->id = InterRackLinkId{};
  lab.refuse(request, RejectionReason::InvalidRelationship, "link without identity");
}

CF_TEST(revalidation_covers_the_current_composition) {
  Lab lab;
  lab.two_racks();
  lab.accept(lab.by(MutationKind::RetireRack, kOther, 2), "retire rack-b");
  const MutationResult result =
      lab.coordinator->submit(lab.base(MutationKind::RevalidateRecoveredState));
  CF_EXPECT_EQ(result.outcome, MutationOutcome::Accepted);
}

// ---------------------------------------------------------------------------
// Fencing
// ---------------------------------------------------------------------------

CF_TEST(incarnation_without_evidence_is_fenced_too) {
  Lab lab;
  lab.two_racks();
  lab.fence("boot-later");
  CF_EXPECT(lab.state().is_boot_fenced(id<RackAgentBootId>("boot-later")));
  lab.refuse(lab.add(Author{"rack-c", "publisher-c", "boot-later"}, 1),
             RejectionReason::StaleRackBoot, "publication by a fenced incarnation");
}

CF_TEST(fence_reason_never_blocks_the_container) {
  Lab lab;
  lab.two_racks();
  lab.fence("boot-a", "");
  lab.fence("boot-b", std::string(5'000, 'x'));
  const Author fresh{"rack-a", "publisher-a", "boot-fresh"};
  lab.accept(lab.add(fresh, 1), "publication after the fences");
  lab.restart();
  CF_EXPECT(lab.coordinator->recovery().loaded);
  CF_EXPECT(lab.state().is_boot_fenced(id<RackAgentBootId>("boot-a")));
  CF_EXPECT(lab.state().is_boot_fenced(id<RackAgentBootId>("boot-b")));
}

CF_TEST(hook_after_publication_may_wait_for_a_reader) {
  class Reader final : public CommitHook {
   public:
    explicit Reader(ClusterCoordinator& target) : coordinator(target) {}
    void after_publish(MutationKind) override {
      std::thread reader([this]() { generation = coordinator.state_copy().generation; });
      reader.join();
    }
    ClusterCoordinator& coordinator;
    ClusterGeneration generation;
  };
  Lab lab;
  lab.open();
  Reader hook(*lab.coordinator);
  lab.coordinator->set_commit_hook(&hook);
  lab.declare();
  lab.coordinator->set_commit_hook(nullptr);
  CF_EXPECT_EQ(hook.generation, lab.state().generation);
}

// ---------------------------------------------------------------------------
// Answers
// ---------------------------------------------------------------------------

CF_TEST(contract_without_degraded_elements_blocks_an_unavailable_rack) {
  Lab lab;
  lab.config.readiness_contract.allow_degraded = false;
  lab.two_racks();
  CF_EXPECT(lab.coordinator->readiness().satisfied);
  lab.accept(lab.by(MutationKind::MarkRackUnavailable, kOther, 2), "mark unavailable");
  CF_EXPECT(!lab.coordinator->readiness().satisfied);
}

CF_TEST(stale_shared_domain_is_not_independence) {
  Lab lab;
  lab.two_racks();
  lab.accept(lab.failure_domain("feed-shared", {"rack-a", "rack-b"}, 10'000), "shared");
  lab.accept(lab.failure_domain("feed-a", {"rack-a"}), "a only");
  lab.accept(lab.failure_domain("feed-b", {"rack-b"}), "b only");
  ClusterState state = lab.state();
  state.failure_domains.at(id<FailureDomainId>("feed-shared")).header.evidence.freshness =
      Freshness::Stale;
  ClusterIndexes indexes;
  indexes.rebuild(state);
  CF_EXPECT_EQ(failure_domain_independence(state, indexes, id<RackId>("rack-a"),
                                           id<RackId>("rack-b"), FailureDomainClass::PowerFeed),
               DomainIndependence::Unknown);
}

CF_TEST(capacity_answer_needs_current_and_classified_evidence) {
  Lab lab;
  lab.two_racks();
  MutationRequest request = lab.base(MutationKind::PublishCapacityDomain);
  CapacityDomain domain;
  domain.id = id<CapacityDomainId>("capacity-1");
  domain.klass = CapacityDomainClass::RackGroup;
  domain.racks = {id<RackId>("rack-a")};
  CapacityQuantity measured;
  measured.unit = "devices";
  measured.value = 8.0;
  measured.provenance = EvidenceProvenance::Measured;
  CapacityQuantity unclassified = measured;
  unclassified.unit = "slots";
  unclassified.provenance = EvidenceProvenance::Unknown;
  domain.quantities = {measured, unclassified};
  domain.header.generation = DomainGeneration::from_raw(1);
  domain.header.evidence = request.evidence;
  request.capacity_domain = domain;
  lab.accept(request, "capacity domain");
  ClusterState state = lab.state();
  CF_EXPECT_EQ(aggregate_capacity(state, domain.id, "devices").status,
               CapacityAggregateStatus::Known);
  CF_EXPECT_EQ(aggregate_capacity(state, domain.id, "slots").status,
               CapacityAggregateStatus::IncompleteEvidence);
  state.capacity_domains.at(domain.id).header.evidence.freshness = Freshness::Stale;
  CF_EXPECT_EQ(aggregate_capacity(state, domain.id, "devices").status,
               CapacityAggregateStatus::IncompleteEvidence);
}

CF_TEST(matching_view_of_an_unready_cluster_is_current) {
  Lab lab;
  lab.config.readiness_contract.minimum_current_racks = 2;
  lab.open();
  lab.declare();
  const SnapshotValidation validation =
      lab.coordinator->validate(SnapshotView::from_snapshot(lab.coordinator->snapshot()));
  CF_EXPECT(validation.current);
  CF_EXPECT(!validation.consumable);
  CF_EXPECT_EQ(validation.reasons.size(), std::size_t{1});
  CF_EXPECT_EQ(validation.reasons.front(), SnapshotStaleReason::LifecycleNotConsumable);
}

CF_TEST(digest_separates_small_quantities) {
  Lab lab;
  lab.two_racks();
  ClusterState state = lab.state();
  CapacityDomain domain;
  domain.id = id<CapacityDomainId>("capacity-1");
  domain.klass = CapacityDomainClass::RackGroup;
  CapacityQuantity quantity;
  quantity.unit = "ratio";
  quantity.value = 1e-9;
  domain.quantities = {quantity};
  state.capacity_domains[domain.id] = domain;
  const std::string first = semantic_digest_of(state);
  state.capacity_domains.at(domain.id).quantities.front().value = 2e-9;
  CF_EXPECT_NE(semantic_digest_of(state), first);
}

CF_TEST(frame_type_beyond_one_byte_is_undeclared) {
  const std::string frame = encode_frame(static_cast<MessageType>(0x0101), 1, "payload");
  CF_EXPECT_EQ(decode_frame(frame).status, ProtocolStatus::UnknownMessage);
}

// ---------------------------------------------------------------------------
// Recovery and the durable container
// ---------------------------------------------------------------------------

CF_TEST(rack_without_an_incarnation_survives_a_restart) {
  Lab lab;
  lab.open();
  lab.declare();
  MutationRequest request = lab.add(kOwner, 1);
  request.authority.boot.reset();
  request.rack_reference.boot = RackAgentBootId{};
  lab.accept(request, "rack declared by an operator");
  // Its snapshot can be sent to a peer.
  const SnapshotView view = SnapshotView::from_snapshot(lab.coordinator->snapshot());
  ByteWriter writer;
  CF_EXPECT(encode_snapshot_view(view, writer));
  ByteReader reader(writer.data());
  SnapshotView decoded;
  CF_EXPECT(decode_snapshot_view(reader, decoded).ok());
  CF_EXPECT(decoded == view);

  lab.restart();
  CF_EXPECT(lab.coordinator->recovery().loaded);
  CF_EXPECT_EQ(lab.state().racks.size(), std::size_t{1});
  CF_EXPECT(!lab.rack("rack-a").reference.boot.known());
  CF_EXPECT(lab.coordinator->invariants().ok());
}

CF_TEST(every_start_has_its_own_epoch) {
  Lab lab;
  lab.open();
  lab.declare();
  lab.restart();
  const CoordinatorEpoch first = lab.state().coordinator_epoch;
  // No commit in between: the epoch alone must have reached the container.
  lab.restart();
  CF_EXPECT(lab.state().coordinator_epoch > first);
}

CF_TEST(restarted_object_does_not_reuse_its_epoch) {
  Lab lab;
  lab.store = nullptr;
  lab.open();
  const CoordinatorEpoch first = lab.state().coordinator_epoch;
  lab.coordinator->stop();
  CF_EXPECT(lab.coordinator->start().ok);
  CF_EXPECT(lab.state().coordinator_epoch > first);
}

CF_TEST(container_of_another_cluster_is_not_served) {
  Lab lab;
  lab.two_racks();
  lab.coordinator->stop();
  const std::string bytes = lab.memory.raw_bytes();
  lab.config.cluster = id<ClusterId>("cluster-2");
  CF_EXPECT(!lab.start().ok);
  CF_EXPECT(lab.memory.raw_bytes() == bytes);
}

CF_TEST(container_of_a_newer_format_is_not_replaced) {
  Lab lab;
  lab.two_racks();
  lab.coordinator->stop();
  std::string bytes = lab.memory.raw_bytes();
  bytes[4] = 2;
  lab.memory.set_raw_bytes(bytes);
  CF_EXPECT(!lab.start().ok);
  CF_EXPECT(lab.memory.raw_bytes() == bytes);
}

CF_TEST(unreadable_container_is_not_a_missing_one) {
  // A directory at the path exists but cannot be opened as a container.
  FilePersistenceStore store(std::filesystem::temp_directory_path().string());
  CF_EXPECT_EQ(store.load().status, PersistenceStatus::IoError);
  Lab lab;
  lab.store = &store;
  CF_EXPECT(!lab.start().ok);
}

CF_TEST(unloadable_state_never_replaces_a_container) {
  Lab lab;
  lab.two_racks();
  lab.coordinator->stop();
  const std::string bytes = lab.memory.raw_bytes();
  PersistedState state = lab.memory.load().state.value();
  std::swap(state.racks.front(), state.racks.back());
  CF_EXPECT(!lab.memory.save(state).ok);
  CF_EXPECT(lab.memory.raw_bytes() == bytes);
}

CF_TEST(fences_may_outnumber_the_racks) {
  Lab lab;
  lab.two_racks();
  lab.coordinator->stop();
  PersistedState state = lab.memory.load().state.value();
  state.fenced_authorities.clear();
  for (std::size_t i = 0; i <= kMaxRacksPerCluster; ++i) {
    std::string number = std::to_string(i);
    number.insert(0, 6 - number.size(), '0');
    FencedAuthority fenced;
    fenced.boot = id<RackAgentBootId>("boot-" + number);
    fenced.rack = id<RackId>("rack-a");
    fenced.reason = "session_closed";
    fenced.fenced_at = lab.clock.now();
    state.fenced_authorities.push_back(std::move(fenced));
  }
  const EncodeOutcome encoded = encode_persisted_state(state);
  CF_EXPECT(encoded.ok());
  CF_EXPECT_EQ(decode_persisted_state(encoded.bytes).status, PersistenceStatus::Ok);
}

CF_TEST(declaration_time_survives_every_restart) {
  Lab lab;
  lab.two_racks();
  const Timestamp declared = lab.rack("rack-a").membership_evidence.observed_at;
  for (int cycle = 0; cycle < 2; ++cycle) {
    lab.clock.advance_millis(1'000);
    lab.restart();
    lab.accept(lab.base(MutationKind::PublishSnapshot), "commit");
  }
  CF_EXPECT_EQ(lab.rack("rack-a").reference.evidence.observed_at, declared);
}

CF_TEST(restart_fences_the_authors_of_links) {
  Lab lab;
  lab.two_racks();
  lab.accept(lab.link("link-1", Author{"rack-a", "publisher-a", "boot-link"}), "link");
  lab.restart();
  CF_EXPECT(lab.state().is_boot_fenced(id<RackAgentBootId>("boot-link")));
}

int main(int argc, char** argv) {
  if (argc < 2) {
    return cf_test::run("test_contract");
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
  return cf_test::run("test_contract");
}
