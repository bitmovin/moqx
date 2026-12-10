/*
 * Copyright (c) OpenMOQ contributors.
 * This source code is licensed under the Apache 2.0 license found in the
 * LICENSE file in the root directory of this source tree.
 */
#include "relay/PeerRequests.h"

#include <folly/portability/GTest.h>

using namespace moxygen;
using namespace openmoq::moqx;

namespace {

SetupParameters withMaxRequestID(std::optional<uint64_t> maxRequestID) {
  SetupParameters params(FrameType::CLIENT_SETUP);
  if (maxRequestID) {
    params.insertParam(SetupParameter(folly::to_underlying(SetupKey::MAX_REQUEST_ID), *maxRequestID)
    );
  }
  return params;
}

} // namespace

// Before draft 18 the default grant is 0: a SETUP without MAX_REQUEST_ID refuses
// every request, as does one that grants 0.
TEST(PeerRequests, ASetupWithoutAGrantTakesNoRequests) {
  EXPECT_FALSE(peerAcceptsRequests(kVersionDraft16, withMaxRequestID(std::nullopt)));
  EXPECT_FALSE(peerAcceptsRequests(kVersionDraft14, withMaxRequestID(std::nullopt)));
  EXPECT_FALSE(peerAcceptsRequests(kVersionDraft16, withMaxRequestID(0)));
}

TEST(PeerRequests, AGrantTakesRequests) {
  EXPECT_TRUE(peerAcceptsRequests(kVersionDraft16, withMaxRequestID(100)));
}

// Draft 18 gives every request its own stream, with no grant to wait for.
TEST(PeerRequests, Draft18HasNoGrant) {
  EXPECT_TRUE(peerAcceptsRequests(kVersionDraft18, withMaxRequestID(std::nullopt)));
}

// Nothing says a peer refuses until its SETUP is known.
TEST(PeerRequests, AnUnknownSetupRefusesNothing) {
  EXPECT_TRUE(peerAcceptsRequests(kVersionDraft16, std::nullopt));
  EXPECT_TRUE(peerAcceptsRequests(std::nullopt, withMaxRequestID(std::nullopt)));
}
