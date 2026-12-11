/*
 * Copyright (c) OpenMOQ contributors.
 * This source code is licensed under the Apache 2.0 license found in the
 * LICENSE file in the root directory of this source tree.
 */

#pragma once

#include <memory>

#include <moxygen/MoQFilters.h>

namespace openmoq::moqx {

// When a publisher's session closes, moxygen ends each of its tracks with
// PUBLISH_DONE status SESSION_CLOSED, a value of its own (2^32-1) that no draft
// defines, and writes it to every subscriber as it is. A subscriber may reject the
// whole message and lose its control stream. Installed where a publisher's track
// enters the relay, this hands subscribers SUBSCRIPTION_ENDED instead.
class PublishDoneWireFilter : public moxygen::TrackConsumerFilter {
public:
  explicit PublishDoneWireFilter(std::shared_ptr<moxygen::TrackConsumer> downstream)
      : moxygen::TrackConsumerFilter(std::move(downstream)) {}

  folly::Expected<folly::Unit, moxygen::MoQPublishError> publishDone(moxygen::PublishDone pubDone
  ) override {
    if (pubDone.statusCode == moxygen::PublishDoneStatusCode::SESSION_CLOSED) {
      pubDone.statusCode = moxygen::PublishDoneStatusCode::SUBSCRIPTION_ENDED;
    }
    return moxygen::TrackConsumerFilter::publishDone(std::move(pubDone));
  }
};

} // namespace openmoq::moqx
