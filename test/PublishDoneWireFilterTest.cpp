/*
 * Copyright (c) OpenMOQ contributors.
 * This source code is licensed under the Apache 2.0 license found in the
 * LICENSE file in the root directory of this source tree.
 */
#include "relay/PublishDoneWireFilter.h"

#include <folly/portability/GMock.h>
#include <folly/portability/GTest.h>
#include <moxygen/test/Mocks.h>

using namespace testing;
using namespace moxygen;
using namespace openmoq::moqx;

namespace {

PublishDoneStatusCode passedOn(PublishDoneStatusCode status) {
  auto downstream = std::make_shared<NiceMock<MockTrackConsumer>>();
  PublishDoneStatusCode seen{PublishDoneStatusCode::INTERNAL_ERROR};
  EXPECT_CALL(*downstream, publishDone(_)).WillOnce([&seen](PublishDone done) {
    seen = done.statusCode;
    return folly::makeExpected<MoQPublishError>(folly::unit);
  });
  PublishDoneWireFilter filter(downstream);
  EXPECT_TRUE(filter.publishDone(PublishDone{RequestID(1), status, 0, "done"}).hasValue());
  return seen;
}

} // namespace

// moxygen's SESSION_CLOSED is its own value, not one a draft defines: subscribers get
// SUBSCRIPTION_ENDED instead.
TEST(PublishDoneWireFilter, ASessionCloseEndsTheSubscription) {
  EXPECT_EQ(
      passedOn(PublishDoneStatusCode::SESSION_CLOSED),
      PublishDoneStatusCode::SUBSCRIPTION_ENDED
  );
}

TEST(PublishDoneWireFilter, OtherStatusesPassAsTheyAre) {
  EXPECT_EQ(passedOn(PublishDoneStatusCode::TRACK_ENDED), PublishDoneStatusCode::TRACK_ENDED);
  EXPECT_EQ(passedOn(PublishDoneStatusCode::GOING_AWAY), PublishDoneStatusCode::GOING_AWAY);
}
