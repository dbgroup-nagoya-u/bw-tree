/*
 * Copyright 2026 Database Group, Nagoya University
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
#include "dbgroup/index/bw_tree/bw_tree.hpp"

// external libraries
#include <gtest/gtest.h>

// our libraries
#include <dbgroup/index/utility.hpp>
#include <dbgroup/index_fixtures/index_fixture_multi_thread.hpp>
#include <dbgroup/index_fixtures/utility.hpp>

// local sources
#include "dbgroup/index/bw_tree/utility.hpp"

namespace dbgroup::index::test
{
/*############################################################################*
 * Global classes
 *############################################################################*/

/**
 * @brief Variable-length keys that are compared without copying.
 *
 */
struct InPlaceVar {
  using Data = char*;
  using Comp = CompareAsCString;
};
static_assert(InPlaceComparable<InPlaceVar::Comp, InPlaceVar::Data>);
static_assert(!InPlaceComparable<Var::Comp, Var::Data>);

/*############################################################################*
 * Instantiation of type-parameterized tests
 *############################################################################*/

template <class K, class V, class C, class... Others>
using Index = ::dbgroup::index::bw_tree::BwTree<K, V, C, Others...>;

/**
 * @brief An index with pages for variable-length keys and payloads.
 *
 * The default pages are too small for records in which both keys and payloads
 * have the maximum size.
 */
template <class K, class V, class C>
class LargePageIndex : public Index<K, V, C>
{
 public:
  /*##########################################################################*
   * Public classes
   *##########################################################################*/

  /// @brief A builder that uses large pages by default.
  struct Builder : public Index<K, V, C>::template BuilderFor<LargePageIndex> {
    Builder() { this->SetPageSize(2 * ::dbgroup::index::bw_tree::kDefaultPageSize); }
  };

  /*##########################################################################*
   * Public constructors and assignment operators
   *##########################################################################*/

  using Index<K, V, C>::Index;
};

using TestTargets = ::testing::Types<        //
    IndexInfo<Index, Var, UInt8>,            // varlen keys
    IndexInfo<Index, UInt8, VarPay>,         // varlen payloads
    IndexInfo<LargePageIndex, Var, VarPay>,  // varlen keys/payloads
    IndexInfo<Index, InPlaceVar, UInt8>      // varlen keys compared in place
    >;
INSTANTIATE_TYPED_TEST_SUITE_P(BwTreeVarlen, IndexMultiThreadFixture, TestTargets);

}  // namespace dbgroup::index::test
