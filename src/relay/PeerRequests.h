/*
 * Copyright (c) OpenMOQ contributors.
 * This source code is licensed under the Apache 2.0 license found in the
 * LICENSE file in the root directory of this source tree.
 */

#pragma once

#include <optional>

#include <folly/Utility.h>
#include <moxygen/MoQSession.h>
#include <moxygen/MoQVersions.h>

namespace openmoq::moqx {

// Whether the relay may send a peer a request (SUBSCRIBE, FETCH, REQUEST_UPDATE,
// TRACK_STATUS), given the negotiated version and the SETUP the peer sent. From
// draft 18 every request has its own stream and no limit. Before that, the peer
// grants Request IDs with MAX_REQUEST_ID, whose default is 0: a peer whose SETUP
// carried none must not be sent any request. moxygen sends one anyway, which such
// a peer may never answer. Until the peer's SETUP is known, nothing says it
// refuses.
//
// moxygen keeps the peer's current limit to itself, so a MAX_REQUEST_ID message
// that later raises a zero grant goes unseen: that peer is treated as granting
// none, and is never asked for anything.
inline bool peerAcceptsRequests(
    std::optional<uint64_t> version,
    const std::optional<moxygen::SetupParameters>& peerSetup
) {
  if (!version || !peerSetup || moxygen::useBidiRequestStreams(*version)) {
    return true;
  }
  for (const auto& param : *peerSetup) {
    if (param.key == folly::to_underlying(moxygen::SetupKey::MAX_REQUEST_ID)) {
      return param.asUint64 > 0;
    }
  }
  return false;
}

inline bool peerAcceptsRequests(const moxygen::MoQSession& session) {
  return peerAcceptsRequests(session.getNegotiatedVersion(), session.getPeerSetupParams());
}

} // namespace openmoq::moqx
