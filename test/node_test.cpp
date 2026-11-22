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
#include "dbgroup/index/bw_tree/component/node.hpp"
#include "dbgroup/index/bw_tree/utility.hpp"

namespace dbgroup::index::bw_tree::component::test
{
/*######################################################################################
 * Classes for templated testing
 *####################################################################################*/

template <template <class K, class C> class NodeType, class KeyType, class PayloadType>
struct Target {
  using Key = KeyType;
  using Payload = PayloadType;
  using Node = NodeType<typename Key::Data, typename Key::Comp>;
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
  using Node_t = typename Target::Node;

 protected:
  /*####################################################################################
   * Internal constants
   *##################################################################################*/

  static constexpr size_t kPageSize = kDefaultPageSize;
  static constexpr bool kIsInner = true;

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
    auto* node = new (GetPage()) Node_t{!kIsInner, kPageSize};

    EXPECT_TRUE(node->IsLeaf());
    EXPECT_EQ(0, node->GetRecordCount());
    EXPECT_EQ(nullptr, node->GetNext());
    EXPECT_EQ(0, node->GetLowKeyLen());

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
    Target<Node, UInt8, UInt8>,        // fixed-length keys
    Target<Node, UInt4, UInt8>,        // small keys
    Target<Node, UInt8, UInt4>,        // small payloads
    Target<Node, UInt4, UInt4>,        // small keys/payloads
    Target<Node, Var, UInt8>,          // variable-length keys
    Target<Node, Ptr, Ptr>             // pointer key/payload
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

}  // namespace dbgroup::index::bw_tree::component::test
