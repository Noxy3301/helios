/*
 *   Copyright (C) 2020 Nippon Telegraph and Telephone Corporation.

 *   Licensed under the Apache License, Version 2.0 (the "License");
 *   you may not use this file except in compliance with the License.
 *   You may obtain a copy of the License at

 *   http://www.apache.org/licenses/LICENSE-2.0

 *   Unless required by applicable law or agreed to in writing, software
 *   distributed under the License is distributed on an "AS IS" BASIS,
 *   WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
 *   See the License for the specific language governing permissions and
 *   limitations under the License.
 */

// Modified for Helios.

/**
 * @file server/storage/tests/manipulate_secondary_index_test.cc
 * Reading and writing through secondary indexes, including the moves and
 * removals an update makes.
 */

#include <string>
#include <vector>

#include "db_helper.h"

namespace {

class ManipulateSecondaryIndexTest : public TestHelper::UsersTest {
 protected:
  void SetUp() override {
    ASSERT_NO_FATAL_FAILURE(UsersTest::SetUp());
    ASSERT_TRUE(db_->CreateSecondaryIndex(
        "users", "age", helios::storage::IndexConstraint::kNone));
  }

  std::vector<std::string> lookup(const std::string &age) {
    return TestHelper::ReadIndex(*db_, "users", "age", age);
  }
};

TEST_F(ManipulateSecondaryIndexTest, MovingOneKeyKeepsItsNeighbor) {
  ASSERT_TRUE(TestHelper::CommitWrites(
      *db_, {{"users", "a", "Alice"}, {"users", "b", "Bob"}},
      {{"users", "age", "25", "b"},
       {"users", "age", "25", "a"},
       {"users", "age", "25", "a"}}));
  EXPECT_EQ(lookup("25"), (std::vector<std::string>{"a", "b"}));

  ASSERT_TRUE(TestHelper::CommitWrites(*db_, {},
                                       {{"users", "age", "25", "a", true},
                                        {"users", "age", "26", "a"},
                                        {"users", "age", "26", "a", true},
                                        {"users", "age", "27", "a"}}));
  EXPECT_EQ(lookup("25"), std::vector<std::string>{"b"});
  EXPECT_TRUE(lookup("26").empty());
  const auto moved = lookup("27");
  ASSERT_EQ(moved, std::vector<std::string>{"a"});
  EXPECT_EQ(TestHelper::Read(*db_, "users", moved.front()), "Alice");
}

TEST_F(ManipulateSecondaryIndexTest, MissingDeleteAndRepeatedInsert) {
  const TestHelper::IndexOp add{"users", "age", "25", "a"};
  const TestHelper::IndexOp remove{"users", "age", "25", "a", true};
  ASSERT_TRUE(
      TestHelper::CommitWrites(*db_, {{"users", "a", "Alice"}}, {remove, add}));
  EXPECT_EQ(lookup("25"), std::vector<std::string>{"a"});
  ASSERT_TRUE(TestHelper::CommitWrites(*db_, {}, {add}));
  EXPECT_EQ(lookup("25"), std::vector<std::string>{"a"});
  ASSERT_TRUE(TestHelper::CommitWrites(*db_, {}, {remove}));
  EXPECT_TRUE(lookup("25").empty());
  ASSERT_TRUE(TestHelper::CommitWrites(*db_, {}, {add}));
  EXPECT_EQ(lookup("25"), std::vector<std::string>{"a"});
}

}  // namespace
