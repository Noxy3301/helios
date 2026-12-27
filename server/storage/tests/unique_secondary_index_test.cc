// Modified for Helios.

/**
 * @file server/storage/tests/unique_secondary_index_test.cc
 * That a unique secondary index rejects a duplicate secondary key.
 */

#include <string>
#include <vector>

#include "db_helper.h"

namespace {

class UniqueSecondaryIndexTest : public TestHelper::UsersTest {
 protected:
  void check_duplicate() {
    EXPECT_FALSE(TestHelper::CommitWrites(*db_, {{"users", "b", "Bob"}},
                                          {{"users", "email", "x", "b"}}));
    EXPECT_FALSE(TestHelper::Read(*db_, "users", "b"));
    EXPECT_EQ(TestHelper::ReadIndex(*db_, "users", "email", "x"),
              std::vector<std::string>{"a"});
  }
};

TEST_F(UniqueSecondaryIndexTest, RejectsDuplicatesBeforeAndAfterRecovery) {
  ASSERT_TRUE(db_->CreateSecondaryIndex(
      "users", "email", helios::storage::IndexConstraint::kUnique));
  ASSERT_TRUE(TestHelper::CommitWrites(*db_, {{"users", "a", "Alice"}},
                                       {{"users", "email", "x", "a"}}));
  check_duplicate();
  restart();
  check_duplicate();
}

}  // namespace
