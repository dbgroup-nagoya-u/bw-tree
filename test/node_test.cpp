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
#include <cstddef>
#include <new>

// external libraries
#include <gtest/gtest.h>

// our libraries
#include <dbgroup/constants.hpp>
#include <dbgroup/index_fixtures/common.hpp>

// local sources
#include "dbgroup/index/bw_tree/component/common.hpp"
#include "dbgroup/index/bw_tree/component/inner_node.hpp"
#include "dbgroup/index/bw_tree/component/leaf_node.hpp"
#include "dbgroup/index/bw_tree/utility.hpp"

namespace dbgroup::index::bw_tree::component::test
{
/*######################################################################################
 * Classes for templated testing
 *####################################################################################*/

template <class KeyType, class PayloadType>
struct Target {
  using Key = KeyType;
  using Payload = PayloadType;
  using Leaf = LeafNode<typename Key::Data, typename Key::Comp>;
  using Inner = InnerNode<typename Key::Data, typename Key::Comp>;
};

/*######################################################################################
 * Fixture class definition
 *####################################################################################*/

template <class Target>
class NodeFixture : public testing::Test
{
  /*####################################################################################
   * Type aliases
   *##################################################################################*/

  // define type aliases for simplicity
  using LeafNode_t = typename Target::Leaf;
  using InnerNode_t = typename Target::Inner;

 protected:
  /*####################################################################################
   * Internal constants
   *##################################################################################*/

  static constexpr size_t kPageSize = kDefaultPageSize;

  /*####################################################################################
   * Setup/Teardown
   *##################################################################################*/

  void
  SetUp() override
  {
  }

  void
  TearDown() override
  {
  }

  /*####################################################################################
   * Utilities for testing
   *##################################################################################*/

  static auto
  GetPage()  //
      -> void*
  {
    return ::operator new(kPageSize, GetAlignValOnVirtualPages(kPageSize));
  }

  static void
  ReleasePage(void* page)
  {
    ::operator delete(page, GetAlignValOnVirtualPages(kPageSize));
  }

  /*####################################################################################
   * Functions for verification
   *##################################################################################*/

  void
  VerifyInitialRootConstructor()
  {
    auto* node = new (GetPage()) LeafNode_t{kPageSize};

    EXPECT_TRUE(node->IsLeaf());
    EXPECT_EQ(DeltaType::kNotDelta, node->GetDeltaType());
    EXPECT_EQ(0, node->GetRecordCount());
    EXPECT_EQ(nullptr, node->GetNext());
    EXPECT_EQ(0, node->GetLowKeyLen());
    EXPECT_FALSE(node->GetHighKey());

    ReleasePage(node);
  }

  void
  VerifyEmptyInnerConstructor()
  {
    constexpr bool kLeftmost = true;
    constexpr size_t kLevel = 1;
    auto* node = new (GetPage()) InnerNode_t{kPageSize, kLeftmost, kLevel};

    EXPECT_FALSE(node->IsLeaf());
    EXPECT_EQ(DeltaType::kNotDelta, node->GetDeltaType());
    EXPECT_EQ(0, node->GetRecordCount());
    EXPECT_EQ(nullptr, node->GetNext());
    EXPECT_EQ(0, node->GetLowKeyLen());
    EXPECT_FALSE(node->GetHighKey());

    ReleasePage(node);
  }

  /*####################################################################################
   * Internal member variables
   *##################################################################################*/
};

/*######################################################################################
 * Preparation for typed testing
 *####################################################################################*/

using UInt8 = ::dbgroup::index::test::UInt8;
using UInt4 = ::dbgroup::index::test::UInt4;
using Int8 = ::dbgroup::index::test::Int8;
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
TYPED_TEST_SUITE(NodeFixture, TestTargets);

/*######################################################################################
 * Unit test definitions
 *####################################################################################*/

/*--------------------------------------------------------------------------------------
 * Constructor tests
 *------------------------------------------------------------------------------------*/

TYPED_TEST(NodeFixture, ConstructedInitialRootHasExpectedValues)
{  //
  TestFixture::VerifyInitialRootConstructor();
}

TYPED_TEST(NodeFixture, ConstructedEmptyInnerNodeHasExpectedValues)
{  //
  TestFixture::VerifyEmptyInnerConstructor();
}

}  // namespace dbgroup::index::bw_tree::component::test
