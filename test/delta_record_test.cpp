/*
 * Copyright 2021 Database Group, Nagoya University
 *
 * Licensed under the Apache License, Version 2.0 (the "License");
 * you may not use this file except in compliance with the License.
 * You may obtain a copy of the License at
 *
 *     http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing, software
 * distributed under the License is distributed on an "AS IS" BASIS,
 * WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
 * See the License for the specific language governing permissions and
 * limitations under the License.
 */

// the corresponding header
#include "dbgroup/index/bw_tree/component/delta_record.hpp"

// C++ standard libraries
#include <algorithm>
#include <array>
#include <cstddef>
#include <memory>
#include <random>
#include <vector>

// external libraries
#include <gtest/gtest.h>

// our libraries
#include <dbgroup/index_fixtures/utility.hpp>

// local sources
#include "dbgroup/index/bw_tree/component/common.hpp"
#include "dbgroup/index/bw_tree/utility.hpp"

namespace dbgroup::index::bw_tree::component::test
{
/*############################################################################*
 * Global constants
 *############################################################################*/

/// @brief The number of records that fills a sorting array.
constexpr size_t kFullNum = kMaxDeltaRecordNum;

/// @brief The half number of records in a sorting array.
constexpr size_t kHalfNum = kFullNum / 2;

/*############################################################################*
 * Fixture class definition
 *############################################################################*/

template <class KeyType, class PayloadType>
struct Target {
  using Key = KeyType;
  using Payload = PayloadType;
};

template <class Target>
class DeltaRecordFixture : public testing::Test
{
  /*##########################################################################*
   * Type aliases
   *##########################################################################*/

  // extract key-payload types
  using Key = typename Target::Key::Data;
  using Payload = typename Target::Payload::Data;
  using KeyComp = typename Target::Key::Comp;

  // define type aliases for simplicity
  using Delta = DeltaRecord<Key, KeyComp>;
  using Record = typename Delta::Record;
  using Records = std::array<Record, kMaxDeltaRecordNum>;

  /**
   * @brief A deleter for pages allocated by `AllocPage`.
   */
  struct PageDeleter {
    /*########################################################################*
     * Public APIs
     *########################################################################*/

    void
    operator()(  //
        Delta* page) const
    {
      ::operator delete(page);
    }
  };

  using DeltaPtr = std::unique_ptr<Delta, PageDeleter>;

 protected:
  /*##########################################################################*
   * Internal constants
   *##########################################################################*/

  static constexpr size_t kRandomSeed = DBGROUP_TEST_RANDOM_SEED;

  /*##########################################################################*
   * Setup/Teardown
   *##########################################################################*/

  void
  SetUp() override
  {
    keys_ = ::dbgroup::index::test::PrepareTestData<Key>(kFullNum);
    payloads_ = ::dbgroup::index::test::PrepareTestData<Payload>(kFullNum);
    for (size_t i = 0; i + 1 < kFullNum; ++i) {
      ASSERT_TRUE(KeyComp{}(keys_[i], keys_[i + 1]));  // keys must be sorted
    }
  }

  void
  TearDown() override
  {
    deltas_.clear();
    ::dbgroup::index::test::ReleaseTestData(keys_);
    ::dbgroup::index::test::ReleaseTestData(payloads_);
  }

  /*##########################################################################*
   * Utilities for testing
   *##########################################################################*/

  /**
   * @brief Create a leaf delta record and keep it until the end of a test.
   *
   * @param type The type of a delta record.
   * @param id The ID of a key/payload.
   * @return The address of the created delta record.
   */
  auto
  CreateDelta(  //
      const DeltaType type,
      const size_t id)  //
      -> const Delta*
  {
    const auto& key = keys_[id];
    const auto key_len = ::dbgroup::index::test::GetLength(key);
    auto* page = ::operator new(Delta::template GetMaxDeltaSize<Payload>());
    auto* delta = (type == kDelete)
                      ? new (page) Delta{key, key_len}
                      : new (page) Delta{type, key, key_len, &payloads_[id], sizeof(Payload)};
    deltas_.emplace_back(delta);
    return delta;
  }

  /**
   * @brief Add delta records with given key IDs into a sorting array.
   *
   * @param ids The IDs of keys to be added in this order.
   * @param type The type of delta records.
   * @return The created delta records for each key ID.
   */
  auto
  AddDeltas(  //
      const std::vector<size_t>& ids,
      const DeltaType type = kInsert)  //
      -> std::vector<const Delta*>
  {
    std::vector<const Delta*> created(kFullNum, nullptr);
    for (const auto id : ids) {
      const auto* delta = CreateDelta(type, id);
      delta->AddByInsertionSortTo(records_, count_);
      if (!created[id]) {
        created[id] = delta;
      }
    }
    return created;
  }

  /**
   * @param begin The first ID.
   * @param end The ID following the last one.
   * @return The sequence of IDs in [begin, end).
   */
  [[nodiscard]]
  static auto
  CreateIDs(  //
      const size_t begin,
      const size_t end)  //
      -> std::vector<size_t>
  {
    std::vector<size_t> ids{};
    for (size_t i = begin; i < end; ++i) {
      ids.emplace_back(i);
    }
    return ids;
  }

  /*##########################################################################*
   * Functions for verification
   *##########################################################################*/

  /**
   * @brief Check that the sorting array has the expected records.
   *
   * @param exp_ids The expected key IDs in ascending order.
   * @param exp_deltas The expected delta records for each key ID.
   */
  void
  VerifyRecords(  //
      const std::vector<size_t>& exp_ids,
      const std::vector<const Delta*>& exp_deltas)
  {
    ASSERT_EQ(exp_ids.size(), count_);
    for (size_t i = 0; i < count_; ++i) {
      const auto id = exp_ids[i];
      EXPECT_TRUE(::dbgroup::index::IsEqual<KeyComp>(keys_[id], records_[i].key));
      EXPECT_EQ(exp_deltas[id], records_[i].ptr);
    }
  }

  /*##########################################################################*
   * Internal member variables
   *##########################################################################*/

  /// @brief Actual keys.
  std::vector<Key> keys_{};

  /// @brief Actual payloads.
  std::vector<Payload> payloads_{};

  /// @brief Delta records referred by sorted records.
  std::vector<DeltaPtr> deltas_{};

  /// @brief An array for sorting records.
  Records records_{};

  /// @brief The number of sorted records.
  size_t count_{};
};

/*############################################################################*
 * Preparation for typed testing
 *############################################################################*/

using UInt8 = ::dbgroup::index::test::UInt8;
using UInt4 = ::dbgroup::index::test::UInt4;
using Var = ::dbgroup::index::test::Var;
using Ptr = ::dbgroup::index::test::Ptr;

using TestTargets = ::testing::Types<  //
    Target<UInt8, UInt8>,              // fixed-length keys
    Target<UInt4, UInt8>,              // small keys
    Target<UInt8, UInt4>,              // small payloads
    Target<UInt4, UInt4>,              // small keys/payloads
    Target<Var, UInt8>,                // variable-length keys
    Target<Ptr, Ptr>                   // pointer key/payload
    >;
TYPED_TEST_SUITE(DeltaRecordFixture, TestTargets);

/*############################################################################*
 * Unit test definitions
 *############################################################################*/

TYPED_TEST(DeltaRecordFixture, AddToEmptyArrayStoresOneRecord)
{
  const std::vector<size_t> ids{kHalfNum};
  const auto deltas = TestFixture::AddDeltas(ids);

  TestFixture::VerifyRecords(ids, deltas);
}

TYPED_TEST(DeltaRecordFixture, AddInAscendingOrderFillsArray)
{
  const auto ids = TestFixture::CreateIDs(0, kFullNum);
  const auto deltas = TestFixture::AddDeltas(ids);

  TestFixture::VerifyRecords(ids, deltas);
}

TYPED_TEST(DeltaRecordFixture, AddInDescendingOrderFillsArray)
{
  auto ids = TestFixture::CreateIDs(0, kFullNum);
  std::reverse(ids.begin(), ids.end());
  const auto deltas = TestFixture::AddDeltas(ids);

  TestFixture::VerifyRecords(TestFixture::CreateIDs(0, kFullNum), deltas);
}

TYPED_TEST(DeltaRecordFixture, AddInRandomOrderFillsArray)
{
  auto ids = TestFixture::CreateIDs(0, kFullNum);
  std::mt19937_64 rand{TestFixture::kRandomSeed};
  std::shuffle(ids.begin(), ids.end(), rand);
  const auto deltas = TestFixture::AddDeltas(ids);

  TestFixture::VerifyRecords(TestFixture::CreateIDs(0, kFullNum), deltas);
}

TYPED_TEST(DeltaRecordFixture, AddLowestKeyToAlmostFullArrayShiftsAllRecords)
{
  auto deltas = TestFixture::AddDeltas(TestFixture::CreateIDs(1, kFullNum));
  deltas[0] = TestFixture::AddDeltas({0})[0];

  TestFixture::VerifyRecords(TestFixture::CreateIDs(0, kFullNum), deltas);
}

TYPED_TEST(DeltaRecordFixture, AddHighestKeyToAlmostFullArrayAppendsRecord)
{
  auto deltas = TestFixture::AddDeltas(TestFixture::CreateIDs(0, kFullNum - 1));
  deltas[kFullNum - 1] = TestFixture::AddDeltas({kFullNum - 1})[kFullNum - 1];

  TestFixture::VerifyRecords(TestFixture::CreateIDs(0, kFullNum), deltas);
}

TYPED_TEST(DeltaRecordFixture, AddDuplicateKeysKeepsFirstAddedRecords)
{
  auto ids = TestFixture::CreateIDs(0, kHalfNum);
  std::mt19937_64 rand{TestFixture::kRandomSeed};
  std::shuffle(ids.begin(), ids.end(), rand);

  // the first (i.e., latest) records must survive regardless of delta types
  const auto deltas = TestFixture::AddDeltas(ids, kDelete);
  std::shuffle(ids.begin(), ids.end(), rand);
  TestFixture::AddDeltas(ids, kInsert);
  std::shuffle(ids.begin(), ids.end(), rand);
  TestFixture::AddDeltas(ids, kModify);

  TestFixture::VerifyRecords(TestFixture::CreateIDs(0, kHalfNum), deltas);
}

TYPED_TEST(DeltaRecordFixture, AddDuplicateKeysToFullArrayIgnoresThem)
{
  const auto ids = TestFixture::CreateIDs(0, kFullNum);
  const auto deltas = TestFixture::AddDeltas(ids, kInsert);

  // duplicate keys at the lowest, middle, and highest positions
  TestFixture::AddDeltas({0, kHalfNum, kFullNum - 1}, kDelete);

  TestFixture::VerifyRecords(ids, deltas);
}

}  // namespace dbgroup::index::bw_tree::component::test
