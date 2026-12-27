/**
 * @file server/storage/tests/epoch_image_buffer_test.cc
 * Images retained across updates, deletes and overlapping read views.
 */

#include <cstdint>
#include <vector>

#include "commit_fixture.h"

namespace helios::storage::test {
namespace {

using EpochImageTest = CommitTest;

using pax::PaxGroup;

// Reads one slot's bit out of the imaged-slot words GroupImages fills.
bool SlotBit(const uint64_t *imaged, uint32_t slot) {
  constexpr uint32_t kWordBits = PaxGroup::kVisibilityWordBits;
  return ((imaged[slot / kWordBits] >> (slot % kWordBits)) & 1u) != 0;
}

TEST_F(EpochImageTest, RepeatedRowWritesKeepTheEpochImageFromBeforeTheCommit) {
  auto *item = SeedRow("key", Version(10, 5));
  auto &image_buffer = pax::EpochImageBuffer::Global();
  const EpochNumber se = image_buffer.Open(epoch_);
  SetEpoch(11);
  const bool committed = Commit({}, {{kTable, "key", "intermediate"},
                                     {kTable, "key", "", RowOp::kDelete},
                                     {kTable, "key", "final"}});
  const auto at = item->pax_address();
  const auto images = image_buffer.SlotImages(at.group, at.slot);
  image_buffer.Close(se);
  ASSERT_TRUE(committed) << reason_;
  ASSERT_EQ(1u, images.size());
  EXPECT_TRUE(images.front().was_visible);
  EXPECT_EQ(TestHelper::Row("key"), images.front().old_row);
  EXPECT_EQ(TestHelper::Row("final"), item->CopyValue());
}

TEST_F(EpochImageTest, SecondInstallAfterTheSnapshotPreservesNothing) {
  auto *item = SeedRow("key", Version(10, 5));
  auto &image_buffer = pax::EpochImageBuffer::Global();
  const EpochNumber se = image_buffer.Open(epoch_);
  SetEpoch(12);
  const bool first = Commit({}, {{kTable, "key", "second"}});
  const auto at = item->pax_address();
  const auto after_first = image_buffer.SlotImages(at.group, at.slot);
  const bool second = Commit({}, {{kTable, "key", "third"}});
  const auto after_second = image_buffer.SlotImages(at.group, at.slot);
  SetEpoch(13);
  const bool third = Commit({}, {{kTable, "key", "fourth"}});
  const auto after_third = image_buffer.SlotImages(at.group, at.slot);
  image_buffer.Close(se);

  EXPECT_EQ(10u, se);
  ASSERT_TRUE(first && second && third) << reason_;
  ASSERT_EQ(1u, after_first.size());
  EXPECT_EQ(12u, after_first.front().writer_epoch);
  EXPECT_TRUE(after_first.front().was_visible);
  EXPECT_EQ(TestHelper::Row("key"), after_first.front().old_row);
  // The slot is already at epoch 12, so no open view reads what these
  // installs replace.
  EXPECT_EQ(1u, after_second.size());
  EXPECT_EQ(1u, after_third.size());
}

TEST_F(EpochImageTest, ClosingTheOldestViewDropsItsImagesOnTheNextPreserve) {
  auto *item = SeedRow("key", Version(10, 5));
  auto &image_buffer = pax::EpochImageBuffer::Global();
  const uint64_t preserved =
      image_buffer.GroupPreserveCount(item->pax_address().group);
  const EpochNumber v1 = image_buffer.Open(epoch_);
  SetEpoch(12);
  const bool first = Commit({}, {{kTable, "key", "a"}});
  const auto at = item->pax_address();
  const auto after_first = image_buffer.SlotImages(at.group, at.slot);
  SetEpoch(14);
  const EpochNumber v2 = image_buffer.Open(epoch_);
  SetEpoch(16);
  const bool second = Commit({}, {{kTable, "key", "b"}});
  const auto after_second = image_buffer.SlotImages(at.group, at.slot);
  image_buffer.Close(v1);
  const auto after_close = image_buffer.SlotImages(at.group, at.slot);
  SetEpoch(18);
  const EpochNumber v3 = image_buffer.Open(epoch_);
  SetEpoch(20);
  const bool third = Commit({}, {{kTable, "key", "c"}});
  const auto after_third = image_buffer.SlotImages(at.group, at.slot);
  const uint64_t count =
      image_buffer.GroupPreserveCount(item->pax_address().group);
  image_buffer.Close(v2);
  image_buffer.Close(v3);
  const auto after_last_close = image_buffer.SlotImages(at.group, at.slot);
  const uint64_t count_after_close =
      image_buffer.GroupPreserveCount(item->pax_address().group);

  EXPECT_EQ(10u, v1);
  EXPECT_EQ(14u, v2);
  EXPECT_EQ(18u, v3);
  ASSERT_TRUE(first && second && third) << reason_;
  ASSERT_EQ(1u, after_first.size());
  EXPECT_EQ(12u, after_first.front().writer_epoch);
  ASSERT_EQ(2u, after_second.size());
  EXPECT_EQ(12u, after_second.front().writer_epoch);
  EXPECT_EQ(16u, after_second.back().writer_epoch);
  // Closing v1 leaves its image in place; the next preserve drops it.
  ASSERT_EQ(2u, after_close.size());
  EXPECT_EQ(12u, after_close.front().writer_epoch);
  ASSERT_EQ(2u, after_third.size());
  EXPECT_EQ(16u, after_third.front().writer_epoch);
  EXPECT_EQ(20u, after_third.back().writer_epoch);
  EXPECT_TRUE(after_last_close.empty());
  EXPECT_EQ(preserved + 3, count);
  EXPECT_EQ(count, count_after_close);
}

TEST_F(EpochImageTest, TwoViewsAtOneSnapshotCloseOneAtATime) {
  auto *item = SeedRow("key", Version(10, 5));
  auto &image_buffer = pax::EpochImageBuffer::Global();
  const uint64_t preserved =
      image_buffer.GroupPreserveCount(item->pax_address().group);
  const EpochNumber a = image_buffer.Open(epoch_);
  const EpochNumber b = image_buffer.Open(epoch_);
  SetEpoch(11);
  const bool committed = Commit({}, {{kTable, "key", "next"}});
  const auto at = item->pax_address();
  const auto after_commit = image_buffer.SlotImages(at.group, at.slot);
  image_buffer.Close(a);
  const auto after_first_close = image_buffer.SlotImages(at.group, at.slot);
  const uint64_t count =
      image_buffer.GroupPreserveCount(item->pax_address().group);
  image_buffer.Close(b);
  const auto after_second_close = image_buffer.SlotImages(at.group, at.slot);
  const uint64_t count_after_close =
      image_buffer.GroupPreserveCount(item->pax_address().group);

  EXPECT_EQ(10u, a);
  EXPECT_EQ(10u, b);
  ASSERT_TRUE(committed) << reason_;
  EXPECT_EQ(1u, after_commit.size());
  EXPECT_EQ(1u, after_first_close.size());
  EXPECT_TRUE(after_second_close.empty());
  EXPECT_EQ(preserved + 1, count);
  EXPECT_EQ(count, count_after_close);
}

TEST_F(EpochImageTest, InsertAndReinsertAfterTheSnapshotPreserveAbsence) {
  auto &index = tables_.GetTable(kTable)->GetPrimaryIndex();
  auto &image_buffer = pax::EpochImageBuffer::Global();
  const EpochNumber se = image_buffer.Open(epoch_);
  SetEpoch(11);
  const bool inserted = Commit({}, {{kTable, "new", "value", RowOp::kInsert}});
  auto *item = static_cast<RowRecord *>(index.GetOrInsert("new"));
  const auto first = item->pax_address();
  const auto after_insert = image_buffer.SlotImages(first.group, first.slot);
  const bool deleted = Commit({}, {{kTable, "new", "", RowOp::kDelete}});
  const auto after_delete = image_buffer.SlotImages(first.group, first.slot);
  SetEpoch(12);
  const EpochNumber v2 = image_buffer.Open(epoch_);
  SetEpoch(13);
  const bool reinserted =
      Commit({}, {{kTable, "new", "again", RowOp::kInsert}});
  const auto at = item->pax_address();
  const auto after_reinsert = image_buffer.SlotImages(at.group, at.slot);
  image_buffer.Close(se);
  image_buffer.Close(v2);

  ASSERT_TRUE(inserted && deleted && reinserted) << reason_;
  ASSERT_EQ(1u, after_insert.size());
  EXPECT_EQ(11u, after_insert.front().writer_epoch);
  EXPECT_FALSE(after_insert.front().was_visible);
  // The delete replaces a version from its own epoch.
  EXPECT_EQ(1u, after_delete.size());
  // The delete detached the slot, so the reinsert preserves absence in a
  // slot of its own.
  ASSERT_EQ(1u, after_reinsert.size());
  EXPECT_EQ(13u, after_reinsert.back().writer_epoch);
  EXPECT_FALSE(after_reinsert.back().was_visible);
}

TEST_F(EpochImageTest, ReinsertingUnderOneViewKeepsOneAbsenceImage) {
  auto &index = tables_.GetTable(kTable)->GetPrimaryIndex();
  auto &image_buffer = pax::EpochImageBuffer::Global();
  // The seed row takes a slot in the group the churned key lands in.
  auto *seed = SeedRow("seed", Version(10, 1));
  const uint64_t preserved =
      image_buffer.GroupPreserveCount(seed->pax_address().group);
  const EpochNumber se = image_buffer.Open(epoch_);
  SetEpoch(11);
  bool churned = true;
  std::vector<std::vector<pax::EpochImage>> images;
  RowRecord::PaxAddress at{};
  for (int cycle = 0; cycle < 3; ++cycle) {
    churned =
        churned && Commit({}, {{kTable, "churn", "value", RowOp::kInsert}});
    at = static_cast<RowRecord *>(index.GetOrInsert("churn"))->pax_address();
    churned = churned && Commit({}, {{kTable, "churn", "", RowOp::kDelete}});
    images.push_back(image_buffer.SlotImages(at.group, at.slot));
  }
  const uint64_t count = image_buffer.GroupPreserveCount(at.group);
  image_buffer.Close(se);

  ASSERT_TRUE(churned) << reason_;
  // A delete detaches the slot, so every reinsert preserves the absence of a
  // slot of its own.
  for (const auto &slot_images : images) {
    ASSERT_EQ(1u, slot_images.size());
    EXPECT_EQ(11u, slot_images.front().writer_epoch);
    EXPECT_FALSE(slot_images.front().was_visible);
    EXPECT_TRUE(slot_images.front().old_row.empty());
  }
  EXPECT_EQ(preserved + 3, count);
}

TEST_F(EpochImageTest, TheGroupPublishesItsImageStateOnTheFirstPreserve) {
  auto *item = SeedRow("key", Version(10, 5));
  auto &image_buffer = pax::EpochImageBuffer::Global();
  EXPECT_EQ(nullptr, pax::ImageState(item->pax_address().group));
  EXPECT_EQ(0u, pax::PreserveCount(nullptr));

  const EpochNumber se = image_buffer.Open(epoch_);
  SetEpoch(12);
  const bool first = Commit({}, {{kTable, "key", "second"}});
  pax::GroupImageState *state = pax::ImageState(item->pax_address().group);
  const uint64_t after_first = pax::PreserveCount(state);
  SetEpoch(14);
  const EpochNumber later = image_buffer.Open(epoch_);
  SetEpoch(16);
  const bool second = Commit({}, {{kTable, "key", "third"}});
  image_buffer.Close(se);
  image_buffer.Close(later);

  ASSERT_TRUE(first && second) << reason_;
  ASSERT_NE(nullptr, state);
  EXPECT_EQ(state, pax::ImageState(item->pax_address().group));
  EXPECT_EQ(1u, after_first);
  EXPECT_EQ(2u, pax::PreserveCount(state));
}

TEST_F(EpochImageTest, TheBufferAccountsForTheBytesItHolds) {
  SeedRow("key", Version(10, 5));
  auto &image_buffer = pax::EpochImageBuffer::Global();
  const pax::ImageBufferStats before = pax::ImageStats();
  const EpochNumber se = image_buffer.Open(epoch_);
  SetEpoch(12);
  const bool committed = Commit({}, {{kTable, "key", "second"}});
  const pax::ImageBufferStats held = pax::ImageStats();
  image_buffer.Close(se);
  const pax::ImageBufferStats after = pax::ImageStats();

  ASSERT_TRUE(committed) << reason_;
  EXPECT_EQ(0u, before.images);
  EXPECT_EQ(0u, before.bytes);
  EXPECT_EQ(1u, held.images);
  EXPECT_EQ(1u, held.open_views);
  EXPECT_GT(held.bytes, sizeof(pax::EpochImage));
  // The last close clears every image, and the counters with them.
  EXPECT_EQ(0u, after.images);
  EXPECT_EQ(0u, after.bytes);
  EXPECT_EQ(0u, after.open_views);
}

TEST_F(EpochImageTest, TheImagedSlotBitsMirrorTheImageMapKeys) {
  auto *first = SeedRow("a", Version(10, 1));
  auto *second = SeedRow("b", Version(10, 2));
  auto &image_buffer = pax::EpochImageBuffer::Global();
  uint64_t imaged[PaxGroup::kRows / PaxGroup::kVisibilityWordBits];
  uint64_t imaged_after_close[PaxGroup::kRows / PaxGroup::kVisibilityWordBits];

  const EpochNumber se = image_buffer.Open(epoch_);
  SetEpoch(12);
  const bool committed = Commit({}, {{kTable, "a", "later"}});
  const auto first_at = first->pax_address();
  const auto second_at = second->pax_address();
  pax::GroupImageState *state = pax::ImageState(first_at.group);
  const auto images = pax::GroupImages(state, imaged);
  image_buffer.Close(se);
  const auto after_close = pax::GroupImages(state, imaged_after_close);

  ASSERT_TRUE(committed) << reason_;
  ASSERT_EQ(first_at.group, second_at.group);
  ASSERT_EQ(1u, images.size());
  EXPECT_EQ(1u, images.count(first_at.slot));
  // The bits the same locked pass filled name exactly the imaged slots.
  EXPECT_TRUE(SlotBit(imaged, first_at.slot));
  EXPECT_FALSE(SlotBit(imaged, second_at.slot));
  // The last close clears the images, and with them the bits.
  EXPECT_TRUE(after_close.empty());
  EXPECT_FALSE(SlotBit(imaged_after_close, first_at.slot));
}

TEST_F(EpochImageTest, DeletingAMissingKeyThenInsertingPreservesAbsence) {
  auto &index = tables_.GetTable(kTable)->GetPrimaryIndex();
  auto &image_buffer = pax::EpochImageBuffer::Global();
  const EpochNumber se = image_buffer.Open(epoch_);
  SetEpoch(11);
  // The delete allocates no slot; it moves the word of a blank record.
  const bool deleted = Commit({}, {{kTable, "ghost", "", RowOp::kDelete}});
  const bool inserted =
      Commit({}, {{kTable, "ghost", "value", RowOp::kInsert}});
  auto *item = static_cast<RowRecord *>(index.GetOrInsert("ghost"));
  const auto at = item->pax_address();
  const auto images = image_buffer.SlotImages(at.group, at.slot);
  image_buffer.Close(se);

  ASSERT_TRUE(deleted && inserted) << reason_;
  ASSERT_EQ(1u, images.size());
  EXPECT_EQ(11u, images.front().writer_epoch);
  EXPECT_FALSE(images.front().was_visible);
  EXPECT_TRUE(images.front().old_row.empty());
}

}  // namespace
}  // namespace helios::storage::test
