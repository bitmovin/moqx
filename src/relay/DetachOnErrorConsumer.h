/*
 * Copyright (c) OpenMOQ contributors.
 * This source code is licensed under the Apache 2.0 license found in the
 * LICENSE file in the root directory of this source tree.
 */

#pragma once

#include "relay/SubgroupConsumerUtil.h"

#include <folly/logging/xlog.h>
#include <moxygen/MoQConsumers.h>

#include <functional>
#include <memory>
#include <string>
#include <utility>
#include <vector>

namespace openmoq::moqx {

// Feeds an optional consumer at the end of a chain and keeps its refusals out of
// the chain. The first error it returns detaches it: its open subgroups are reset,
// it is released, onDetach runs, and every call answers success from then on, so
// the stages in front of it carry on. This is what a forwarder does with a passive
// subscriber that errors, for a consumer that is a chain's last stage instead.
//
// Single-threaded: every call comes from the one executor the chain runs on.
class DetachOnErrorConsumer : public moxygen::TrackConsumer,
                              public std::enable_shared_from_this<DetachOnErrorConsumer> {
public:
  DetachOnErrorConsumer(
      std::shared_ptr<moxygen::TrackConsumer> downstream,
      std::string name,
      std::function<void()> onDetach = nullptr
  )
      : downstream_(std::move(downstream)), name_(std::move(name)), onDetach_(std::move(onDetach)) {
  }

  bool attached() const { return downstream_ != nullptr; }

  folly::Expected<folly::Unit, moxygen::MoQPublishError> setTrackAlias(moxygen::TrackAlias alias
  ) override {
    if (downstream_) {
      check(downstream_->setTrackAlias(alias));
    }
    return folly::unit;
  }

  folly::Expected<std::shared_ptr<moxygen::SubgroupConsumer>, moxygen::MoQPublishError>
  beginSubgroup(
      uint64_t groupID,
      uint64_t subgroupID,
      moxygen::Priority priority,
      moxygen::BeginSubgroupOptions options = {}
  ) override {
    std::shared_ptr<moxygen::SubgroupConsumer> sub;
    if (downstream_) {
      auto res = downstream_->beginSubgroup(groupID, subgroupID, priority, options);
      if (res.hasValue()) {
        sub = std::move(res.value());
      } else {
        detach(res.error());
      }
    }
    auto leg = std::make_shared<Subgroup>(shared_from_this(), std::move(sub));
    if (leg->attached()) {
      // Ended and released subgroups go here, so the list holds the open ones.
      std::erase_if(open_, [](const std::weak_ptr<Subgroup>& weak) {
        auto open = weak.lock();
        return !open || !open->attached();
      });
      open_.push_back(leg);
    }
    return leg;
  }

  folly::Expected<folly::SemiFuture<folly::Unit>, moxygen::MoQPublishError>
  awaitStreamCredit() override {
    if (downstream_) {
      auto res = downstream_->awaitStreamCredit();
      if (res.hasValue()) {
        return res;
      }
      detach(res.error());
    }
    return folly::makeSemiFuture();
  }

  folly::Expected<folly::Unit, moxygen::MoQPublishError> objectStream(
      const moxygen::ObjectHeader& header,
      moxygen::Payload payload,
      bool lastInGroup = false
  ) override {
    if (downstream_) {
      check(downstream_->objectStream(header, std::move(payload), lastInGroup));
    }
    return folly::unit;
  }

  folly::Expected<folly::Unit, moxygen::MoQPublishError>
  datagram(const moxygen::ObjectHeader& header, moxygen::Payload payload, bool lastInGroup = false)
      override {
    if (downstream_) {
      check(downstream_->datagram(header, std::move(payload), lastInGroup));
    }
    return folly::unit;
  }

  folly::Expected<folly::Unit, moxygen::MoQPublishError> publishDone(moxygen::PublishDone pubDone
  ) override {
    if (downstream_) {
      (void)downstream_->publishDone(std::move(pubDone));
    }
    return folly::unit;
  }

  void goaway(moxygen::Goaway goaway) override {
    if (downstream_) {
      downstream_->goaway(std::move(goaway));
    }
  }

  void setDeliveryCallback(std::shared_ptr<moxygen::DeliveryCallback> callback) override {
    if (downstream_) {
      downstream_->setDeliveryCallback(std::move(callback));
    }
  }

private:
  class Subgroup : public moxygen::SubgroupConsumer {
  public:
    Subgroup(
        std::shared_ptr<DetachOnErrorConsumer> parent,
        std::shared_ptr<moxygen::SubgroupConsumer> sub
    )
        : parent_(std::move(parent)), sub_(std::move(sub)) {}

    bool attached() const { return sub_ != nullptr; }

    // The parent detached: reset what is open downstream and let it go.
    void drop() {
      if (auto sub = std::exchange(sub_, nullptr)) {
        sub->reset(moxygen::ResetStreamErrorCode::CANCELLED);
      }
    }

    folly::Expected<folly::Unit, moxygen::MoQPublishError>
    object(uint64_t objectID, moxygen::Payload payload, moxygen::Extensions extensions, bool finSub)
        override {
      if (sub_) {
        check(sub_->object(objectID, std::move(payload), std::move(extensions), finSub));
      }
      return folly::unit;
    }

    void checkpoint() override {
      if (sub_) {
        sub_->checkpoint();
      }
    }

    folly::Expected<folly::Unit, moxygen::MoQPublishError> beginObject(
        uint64_t objectID,
        uint64_t length,
        moxygen::Payload initialPayload,
        moxygen::Extensions extensions
    ) override {
      bytes_.beginObject(length, initialPayload);
      if (sub_) {
        check(sub_->beginObject(objectID, length, std::move(initialPayload), std::move(extensions))
        );
      }
      return folly::unit;
    }

    folly::Expected<moxygen::ObjectPublishStatus, moxygen::MoQPublishError>
    objectPayload(moxygen::Payload payload, bool finSubgroup) override {
      auto status = bytes_.consume(payload);
      if (sub_) {
        auto res = sub_->objectPayload(std::move(payload), finSubgroup);
        if (res.hasValue()) {
          return res;
        }
        fail(res.error());
      }
      return status;
    }

    folly::Expected<folly::Unit, moxygen::MoQPublishError> endOfGroup(uint64_t endOfGroupObjectID
    ) override {
      if (sub_) {
        check(sub_->endOfGroup(endOfGroupObjectID));
      }
      return folly::unit;
    }

    folly::Expected<folly::Unit, moxygen::MoQPublishError>
    endOfTrackAndGroup(uint64_t endOfTrackObjectID) override {
      if (sub_) {
        check(sub_->endOfTrackAndGroup(endOfTrackObjectID));
      }
      return folly::unit;
    }

    folly::Expected<folly::Unit, moxygen::MoQPublishError> endOfSubgroup() override {
      if (auto sub = std::exchange(sub_, nullptr)) {
        auto res = sub->endOfSubgroup();
        if (res.hasError()) {
          parent_->detach(res.error());
        }
      }
      return folly::unit;
    }

    void reset(moxygen::ResetStreamErrorCode error) override {
      if (auto sub = std::exchange(sub_, nullptr)) {
        sub->reset(error);
      }
    }

  private:
    void check(const folly::Expected<folly::Unit, moxygen::MoQPublishError>& res) {
      if (res.hasError()) {
        fail(res.error());
      }
    }

    void fail(const moxygen::MoQPublishError& error) {
      // The failing subgroup handled its own error; only the others need a reset.
      sub_ = nullptr;
      parent_->detach(error);
    }

    std::shared_ptr<DetachOnErrorConsumer> parent_;
    std::shared_ptr<moxygen::SubgroupConsumer> sub_;
    ObjectPayloadByteTracker bytes_;
  };

  void check(const folly::Expected<folly::Unit, moxygen::MoQPublishError>& res) {
    if (res.hasError()) {
      detach(res.error());
    }
  }

  void detach(const moxygen::MoQPublishError& error) {
    if (!downstream_) {
      return;
    }
    XLOG(WARN) << name_ << " refused an object (" << error.describe()
               << "); it stops here and the rest of the chain carries on";
    for (auto& weak : std::exchange(open_, {})) {
      if (auto leg = weak.lock()) {
        leg->drop();
      }
    }
    downstream_.reset();
    if (auto onDetach = std::exchange(onDetach_, nullptr)) {
      onDetach();
    }
  }

  std::shared_ptr<moxygen::TrackConsumer> downstream_;
  std::string name_;
  std::function<void()> onDetach_;
  std::vector<std::weak_ptr<Subgroup>> open_;
};

} // namespace openmoq::moqx
