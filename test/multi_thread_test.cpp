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
#include "dbgroup/index/bw_tree/bw_tree.hpp"

// external libraries
#include <gtest/gtest.h>

// our libraries
#include <dbgroup/index_fixtures/index_fixture_multi_thread.hpp>
#include <dbgroup/index_fixtures/utility.hpp>

namespace dbgroup::index::test
{
/*############################################################################*
 * Instantiation of type-parameterized tests
 *############################################################################*/

template <class K, class V, class C, class... Others>
using Index = ::dbgroup::index::bw_tree::BwTree<K, V, C, Others...>;

template <class K, class V, class C, class... Others>
using FixLenIndex = ::dbgroup::index::bw_tree::BwTreeFixLen<K, V, C, Others...>;

using TestTargets = ::testing::Types<  //
    IndexInfo<Index, UInt8, UInt8>,    // fixed-length keys
    IndexInfo<Index, UInt4, UInt8>,    // small keys
    IndexInfo<Index, Var, UInt8>,      // varlen keys
    IndexInfo<Index, UInt8, UInt4>,    // small payloads
    IndexInfo<Index, UInt8, UInt16>,   // long payloads
    IndexInfo<Index, UInt8, VarPay>,   // varlen payloads
    IndexInfo<Index, Var, VarPay>      // varlen keys/payloads
    >;
INSTANTIATE_TYPED_TEST_SUITE_P(BwTree, IndexMultiThreadFixture, TestTargets);

}  // namespace dbgroup::index::test
