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

// C++ standard libraries
#include <algorithm>
#include <bit>
#include <memory>
#include <random>
#include <vector>

// external libraries
#include <gtest/gtest.h>

// our libraries
#include <dbgroup/constants.hpp>
#include <dbgroup/index_fixtures/common.hpp>

// local sources
#include "dbgroup/index/bw_tree/component/common.hpp"
#include "dbgroup/index/bw_tree/component/delta_record.hpp"
#include "dbgroup/index/bw_tree/component/leaf_node.hpp"
#include "dbgroup/index/bw_tree/utility.hpp"

namespace dbgroup::index::bw_tree::component::test
{
/*######################################################################################
 * Classes for templated testing
 *####################################################################################*/

template <template <class K, class C> class DeltaType, class KeyType, class PayloadType>
struct Target {
  using Key = KeyType;
  using Payload = PayloadType;
  using Delta = DeltaType<typename Key::Data, typename Key::Comp>;
};

/*######################################################################################
 * Fixture class definition
 *####################################################################################*/

template <class Target>
class DeltaRecordFixture : public testing::Test
{
  /*####################################################################################
   * Type aliases
   *##################################################################################*/

  // extract key-payload types
  using Key = typename Target::Key::Data;
  using Payload = typename Target::Payload::Data;
  using KeyComp = typename Target::Key::Comp;
  using PayComp = typename Target::Payload::Comp;

  // define type aliases for simplicity
  using Delta_t = typename Target::Delta;
  using LeafNode_t = LeafNode<Key, KeyComp>;
  using Record = typename Delta_t::Record;
  using KeyWOPtr = std::remove_pointer_t<Key>;

  /// a deleter for pages allocated by `GetPage`.
  struct PageDeleter {
    void
    operator()(Delta_t* page) const
    {
      ::operator delete(page);
    }
  };

  using DeltaPtr = std::unique_ptr<Delta_t, PageDeleter>;

 protected:
  /*####################################################################################
   * Internal constants
   *##################################################################################*/

  static constexpr size_t kKeyNumForTest = 64;
  static constexpr size_t kRandomSeed = DBGROUP_TEST_RANDOM_SEED;

  /*####################################################################################
   * Setup/Teardown
   *##################################################################################*/

  void
  SetUp() override
  {
    keys_ = ::dbgroup::index::test::PrepareTestData<Key>(kKeyNumForTest);
    payloads_ = ::dbgroup::index::test::PrepareTestData<Payload>(kKeyNumForTest);
  }

  void
  TearDown() override
  {
    ::dbgroup::index::test::ReleaseTestData(keys_);
    ::dbgroup::index::test::ReleaseTestData(payloads_);
  }

  /*####################################################################################
   * Utilities for testing
   *##################################################################################*/

  static auto
  GetPage()  //
      -> void*
  {
    return ::operator new(Delta_t::template GetMaxDeltaSize<Payload>());
  }

  static auto
  CreateLeafInsertModifyDelta(  //
      const DeltaType type,
      const Key& key,
      const Payload& payload)  //
      -> DeltaPtr
  {
    const auto key_len = ::dbgroup::index::test::GetLength(key);
    auto* raw_p = new (GetPage())
        Delta_t{type, key, key_len, std::bit_cast<const void*>(&payload), sizeof(Payload)};
    return DeltaPtr{raw_p};
  }

  static auto
  CreateLeafDeleteDelta(const Key& key)  //
      -> DeltaPtr
  {
    const auto key_len = ::dbgroup::index::test::GetLength(key);
    auto* raw_p = new (GetPage()) Delta_t{key, key_len};

    return DeltaPtr{raw_p};
  }

  static auto
  CreateSplitMergeDelta(  //
      const DeltaType type,
      const DeltaPtr& dummy_d,
      const PageID dummy_pid)  //
      -> DeltaPtr
  {
    // prepare a non-leftmost node whose lowest key is the key of a given delta
    constexpr bool kLeftmost = true;
    auto* page = ::operator new(kDefaultPageSize, GetAlignValOnVirtualPages(kDefaultPageSize));
    auto* node = new (page) LeafNode_t{kDefaultPageSize, !kLeftmost};
    LeafNode_t* r_node = nullptr;
    LeafNode_t::CopyRecordFrom(node, dummy_d.get(), r_node);

    auto* raw_p = new (GetPage()) Delta_t{type, node, dummy_pid};
    ::operator delete(page, GetAlignValOnVirtualPages(kDefaultPageSize));
    return DeltaPtr{raw_p};
  }

  static void
  CheckLowKey(  //
      const DeltaPtr& delta,
      const Key& key)
  {
    EXPECT_TRUE(delta->HasSameKey(key));
    EXPECT_TRUE(::dbgroup::index::IsEqual<KeyComp>(key, delta->GetKey()));
  }

  static auto
  CreateTempRecords()
  {
    thread_local std::array<Record, kMaxDeltaRecordNum> arr{};

    if constexpr (IsVarLenData<Key>()) {
      thread_local std::unique_ptr<KeyWOPtr, std::function<void(void*)>>  //
          page{::dbgroup::memory::Allocate<KeyWOPtr>(kMaxVarDataSize * kMaxDeltaRecordNum),
               ::dbgroup::memory::Release<KeyWOPtr>};

      const auto* top_addr = page.get();
      for (size_t i = 0; i < kMaxDeltaRecordNum; ++i) {
        arr[i].key = reinterpret_cast<Key>(ShiftAddr(top_addr, i * kMaxVarDataSize));
      }
    }

    return arr;
  }

  /*####################################################################################
   * Functions for verification
   *##################################################################################*/

  void
  VerifyLeafInsertModifyConstructor(const DeltaType type)
  {
    const auto& key = keys_[0];
    const auto& payload = payloads_[0];
    const auto& delta = CreateLeafInsertModifyDelta(type, key, payload);
    const auto& act_pay = delta->template GetPayload<Payload>();

    EXPECT_TRUE(delta->IsLeaf());
    EXPECT_EQ(type, delta->GetDeltaType());
    EXPECT_EQ(nullptr, delta->GetNext());
    EXPECT_TRUE(::dbgroup::index::IsEqual<PayComp>(payload, act_pay));

    CheckLowKey(delta, key);
  }

  void
  VerifyLeafDeleteConstructor()
  {
    const auto& key = keys_[0];
    const auto& delta = CreateLeafDeleteDelta(key);

    EXPECT_TRUE(delta->IsLeaf());
    EXPECT_EQ(kDelete, delta->GetDeltaType());
    EXPECT_EQ(nullptr, delta->GetNext());

    CheckLowKey(delta, key);
  }

  void
  VerifySplitMergeConstructor(const DeltaType type)
  {
    const auto& key = keys_[0];
    const auto& payload = payloads_[0];
    const auto& dummy_d = CreateLeafInsertModifyDelta(kInsert, key, payload);

    const PageID dummy_pid = kNullPtr;
    const auto& delta = CreateSplitMergeDelta(type, dummy_d, dummy_pid);

    EXPECT_TRUE(delta->IsLeaf());
    EXPECT_EQ(type, delta->GetDeltaType());
    EXPECT_EQ(nullptr, delta->GetNext());
    EXPECT_EQ(dummy_pid, delta->template GetPayload<PageID>());

    CheckLowKey(delta, key);
  }

  void
  VerifyRemoveNodeConstructor()
  {
    constexpr size_t kLeafLevel = 0;
    DeltaPtr delta{new (GetPage()) Delta_t{kRemoveNode, kLeafLevel}};

    EXPECT_TRUE(delta->IsLeaf());
    EXPECT_EQ(kRemoveNode, delta->GetDeltaType());
    EXPECT_EQ(nullptr, delta->GetNext());
  }

  void
  VerifyAddByInsertionSortTo()
  {
    constexpr auto kHalfDeltaNum = kMaxDeltaRecordNum / 2;

    std::vector<size_t> ids{};
    std::vector<DeltaPtr> entities{};
    std::mt19937_64 rand{kRandomSeed};
    auto&& records = CreateTempRecords();

    for (size_t i = 0; i < kHalfDeltaNum; ++i) {
      ids.emplace_back(i);
    }
    std::shuffle(ids.begin(), ids.end(), rand);

    size_t count = 0;
    for (const auto& id : ids) {
      auto&& delta = CreateLeafInsertModifyDelta(kDelete, keys_[id], payloads_[id]);
      delta->AddByInsertionSortTo(records, count);
      entities.emplace_back(std::move(delta));
    }
    for (const auto& id : ids) {
      auto&& delta = CreateLeafInsertModifyDelta(kInsert, keys_[id], payloads_[id]);
      delta->AddByInsertionSortTo(records, count);
      entities.emplace_back(std::move(delta));
    }

    ASSERT_EQ(kHalfDeltaNum, count);
    for (size_t i = 0; i < kHalfDeltaNum - 1; ++i) {
      EXPECT_TRUE(KeyComp{}(records.at(i).key, records.at(i + 1).key));
    }
  }

  /*####################################################################################
   * Internal member variables
   *##################################################################################*/

  /// actual keys
  std::vector<Key> keys_{};

  /// actual payloads
  std::vector<Payload> payloads_{};
};

/*######################################################################################
 * Preparation for typed testing
 *####################################################################################*/

using UInt8 = ::dbgroup::index::test::UInt8;
using UInt4 = ::dbgroup::index::test::UInt4;
using Int8 = ::dbgroup::index::test::Int8;
using Var = ::dbgroup::index::test::Var;
using Ptr = ::dbgroup::index::test::Ptr;

using TestTargets = ::testing::Types<   //
    Target<DeltaRecord, UInt8, UInt8>,  // fixed-length keys
    Target<DeltaRecord, UInt4, UInt8>,  // small keys
    Target<DeltaRecord, UInt8, UInt4>,  // small payloads
    Target<DeltaRecord, UInt4, UInt4>,  // small keys/payloads
    Target<DeltaRecord, Var, UInt8>,    // variable-length keys
    Target<DeltaRecord, Ptr, Ptr>       // pointer key/payload
    >;
TYPED_TEST_SUITE(DeltaRecordFixture, TestTargets);

/*######################################################################################
 * Unit test definitions
 *####################################################################################*/

/*--------------------------------------------------------------------------------------
 * Constructor tests
 *------------------------------------------------------------------------------------*/

TYPED_TEST(DeltaRecordFixture, ConstructedLeafInsertModifyDeltasHaveExpectedValues)
{
  TestFixture::VerifyLeafInsertModifyConstructor(kInsert);
  TestFixture::VerifyLeafInsertModifyConstructor(kModify);
}

TYPED_TEST(DeltaRecordFixture, ConstructedLeafDeleteDeltasHaveExpectedValues)
{
  TestFixture::VerifyLeafDeleteConstructor();
}

TYPED_TEST(DeltaRecordFixture, ConstructedSplitMergeDeltasHaveExpectedValues)
{
  TestFixture::VerifySplitMergeConstructor(kMerge);
}

TYPED_TEST(DeltaRecordFixture, ConstructedRemoveNodeDeltasHaveExpectedValues)
{
  TestFixture::VerifyRemoveNodeConstructor();
}

/*--------------------------------------------------------------------------------------
 * Utility tests
 *------------------------------------------------------------------------------------*/

TYPED_TEST(DeltaRecordFixture, InsertionSortOrderGivenRecordsAndRemoveDuplication)
{
  TestFixture::VerifyAddByInsertionSortTo();
}

}  // namespace dbgroup::index::bw_tree::component::test
