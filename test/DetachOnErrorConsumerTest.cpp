/*
 * Copyright (c) OpenMOQ contributors.
 * This source code is licensed under the Apache 2.0 license found in the
 * LICENSE file in the root directory of this source tree.
 */

#include "relay/DetachOnErrorConsumer.h"

#include <folly/portability/GMock.h>
#include <folly/portability/GTest.h>
#include <moxygen/test/Mocks.h>

using namespace testing;
using namespace moxygen;
using openmoq::moqx::DetachOnErrorConsumer;

namespace {

folly::Expected<folly::Unit, MoQPublishError> ok() {
  return folly::unit;
}

folly::Expected<folly::Unit, MoQPublishError> refused() {
  return folly::makeUnexpected(MoQPublishError(MoQPublishError::MALFORMED_TRACK, "refused"));
}

class DetachOnErrorConsumerTest : public ::testing::Test {
protected:
  void SetUp() override {
    inner_ = std::make_shared<NiceMock<MockTrackConsumer>>();
    ON_CALL(*inner_, beginSubgroup(_, _, _, _)).WillByDefault([this](auto, auto, auto, auto) {
      auto sub = std::make_shared<NiceMock<MockSubgroupConsumer>>();
      ON_CALL(*sub, object(_, _, _, _)).WillByDefault(Return(ok()));
      ON_CALL(*sub, beginObject(_, _, _, _)).WillByDefault(Return(ok()));
      ON_CALL(*sub, objectPayload(_, _))
          .WillByDefault(
              Return(folly::makeExpected<MoQPublishError>(ObjectPublishStatus::IN_PROGRESS))
          );
      ON_CALL(*sub, endOfSubgroup()).WillByDefault(Return(ok()));
      subgroups_.push_back(sub);
      return folly::makeExpected<MoQPublishError, std::shared_ptr<SubgroupConsumer>>(sub);
    });
    ON_CALL(*inner_, objectStream(_, _, _)).WillByDefault(Return(ok()));
    ON_CALL(*inner_, publishDone(_)).WillByDefault(Return(ok()));
    consumer_ = std::make_shared<DetachOnErrorConsumer>(inner_, "the test consumer");
  }

  std::shared_ptr<NiceMock<MockTrackConsumer>> inner_;
  std::vector<std::shared_ptr<NiceMock<MockSubgroupConsumer>>> subgroups_;
  std::shared_ptr<DetachOnErrorConsumer> consumer_;
};

TEST_F(DetachOnErrorConsumerTest, PassesEverythingOnWhileTheConsumerAccepts) {
  auto sg = consumer_->beginSubgroup(0, 0, 0);
  ASSERT_TRUE(sg.hasValue());
  ASSERT_EQ(subgroups_.size(), 1u);
  EXPECT_CALL(*subgroups_[0], object(3, _, _, false)).WillOnce(Return(ok()));
  EXPECT_TRUE(sg.value()->object(3, folly::IOBuf::copyBuffer("x")).hasValue());
  EXPECT_CALL(*inner_, objectStream(_, _, _)).WillOnce(Return(ok()));
  EXPECT_TRUE(consumer_->objectStream(ObjectHeader{1, 0, 0}, nullptr).hasValue());
  EXPECT_TRUE(consumer_->attached());
}

TEST_F(DetachOnErrorConsumerTest, ARefusedObjectDetachesAndResetsTheOtherOpenSubgroups) {
  auto first = consumer_->beginSubgroup(0, 0, 0);
  auto second = consumer_->beginSubgroup(1, 0, 0);
  ASSERT_TRUE(first.hasValue() && second.hasValue());
  ASSERT_EQ(subgroups_.size(), 2u);

  EXPECT_CALL(*subgroups_[0], object(0, _, _, _)).WillOnce(Return(refused()));
  EXPECT_CALL(*subgroups_[0], reset(_)).Times(0);
  EXPECT_CALL(*subgroups_[1], reset(ResetStreamErrorCode::CANCELLED)).Times(1);
  EXPECT_TRUE(first.value()->object(0, folly::IOBuf::copyBuffer("x")).hasValue())
      << "the refusal reached the caller";
  EXPECT_FALSE(consumer_->attached());

  // Nothing reaches the detached consumer, and every call still succeeds.
  EXPECT_CALL(*subgroups_[1], object(_, _, _, _)).Times(0);
  EXPECT_TRUE(second.value()->object(1, folly::IOBuf::copyBuffer("y")).hasValue());
  EXPECT_CALL(*inner_, beginSubgroup(_, _, _, _)).Times(0);
  auto later = consumer_->beginSubgroup(2, 0, 0);
  ASSERT_TRUE(later.hasValue());
  EXPECT_TRUE(later.value()->object(0, folly::IOBuf::copyBuffer("z")).hasValue());
  EXPECT_TRUE(later.value()->endOfSubgroup().hasValue());
  EXPECT_CALL(*inner_, objectStream(_, _, _)).Times(0);
  EXPECT_TRUE(consumer_->objectStream(ObjectHeader{3, 0, 0}, nullptr).hasValue());
}

TEST_F(DetachOnErrorConsumerTest, ARefusedSubgroupDetachesTheConsumer) {
  EXPECT_CALL(*inner_, beginSubgroup(_, _, _, _))
      .WillOnce(Return(folly::makeUnexpected(
          MoQPublishError(MoQPublishError::MALFORMED_TRACK, "Invalid status change")
      )));
  auto sg = consumer_->beginSubgroup(5, 0, 0);
  ASSERT_TRUE(sg.hasValue()) << "the refusal reached the caller";
  EXPECT_FALSE(consumer_->attached());
  EXPECT_TRUE(sg.value()->object(0, folly::IOBuf::copyBuffer("x")).hasValue());
  EXPECT_TRUE(sg.value()->endOfSubgroup().hasValue());
}

TEST_F(DetachOnErrorConsumerTest, PayloadStatusIsKeptAfterDetaching) {
  auto sg = consumer_->beginSubgroup(0, 0, 0);
  ASSERT_TRUE(sg.hasValue());
  ASSERT_EQ(subgroups_.size(), 1u);
  EXPECT_CALL(*subgroups_[0], beginObject(0, 6, _, _)).WillOnce(Return(refused()));
  EXPECT_TRUE(sg.value()->beginObject(0, 6, folly::IOBuf::copyBuffer("ab")).hasValue());
  EXPECT_FALSE(consumer_->attached());

  auto partial = sg.value()->objectPayload(folly::IOBuf::copyBuffer("cd"), false);
  ASSERT_TRUE(partial.hasValue());
  EXPECT_EQ(partial.value(), ObjectPublishStatus::IN_PROGRESS);
  auto done = sg.value()->objectPayload(folly::IOBuf::copyBuffer("ef"), false);
  ASSERT_TRUE(done.hasValue());
  EXPECT_EQ(done.value(), ObjectPublishStatus::DONE);
}

TEST_F(DetachOnErrorConsumerTest, OnDetachRunsOnceOnTheFirstRefusal) {
  int detached = 0;
  consumer_ =
      std::make_shared<DetachOnErrorConsumer>(inner_, "the test consumer", [&] { ++detached; });
  EXPECT_TRUE(consumer_->objectStream(ObjectHeader{0, 0, 0}, nullptr).hasValue());
  EXPECT_EQ(detached, 0);
  EXPECT_CALL(*inner_, objectStream(_, _, _)).WillOnce(Return(refused()));
  EXPECT_TRUE(consumer_->objectStream(ObjectHeader{1, 0, 0}, nullptr).hasValue());
  EXPECT_TRUE(consumer_->objectStream(ObjectHeader{2, 0, 0}, nullptr).hasValue());
  EXPECT_EQ(detached, 1);
}

} // namespace
