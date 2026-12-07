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

// C++ standard libraries
#include <cstddef>
#include <cstdint>
#include <stdexcept>
#include <tuple>
#include <utility>
#include <vector>

// external libraries
#include <gtest/gtest.h>

// our libraries
#include <dbgroup/index/bulkload.hpp>

// local sources
#include "dbgroup/index/bw_tree/utility.hpp"

namespace dbgroup::index::bw_tree::test
{
/*############################################################################*
 * Global constants
 *############################################################################*/

/// @brief The number of records for bulkloading.
constexpr size_t kRecNum = 100'000;

/// @brief The number of threads for multi-threaded bulkloading.
constexpr size_t kBulkThreadNum = 4;

/// @brief The number of entries for each thread to use all the given threads.
constexpr size_t kMinEntriesPerThread = 1;

/*############################################################################*
 * Global type aliases
 *############################################################################*/

/// @brief A Bw-tree with fixed-length keys and payloads.
using Index = BwTree<uint64_t, uint64_t>;

/// @brief An entry for bulkloading.
using Entry = std::tuple<uint64_t, uint64_t>;

/*############################################################################*
 * Global utilities
 *############################################################################*/

/**
 * @param n The number of entries.
 * @return Sorted entries whose payloads are equal to their keys.
 */
auto
MakeEntries(         //
    const size_t n)  //
    -> std::vector<Entry>
{
  std::vector<Entry> entries{};
  entries.reserve(n);
  for (uint64_t key = 0; key < n; ++key) {
    entries.emplace_back(key, key);
  }
  return entries;
}

/**
 * @brief Bulkload entries with all the given threads.
 *
 * @param index A target index.
 * @param entries All entries for bulkload.
 * @param thread_num The number of threads used for bulkload.
 */
void
BulkloadWithThreads(  //
    Index& index,
    const std::vector<Entry>& entries,
    const size_t thread_num)
{
  index.Bulkload(entries, thread_num, kDefaultLeafFillFactor, kDefaultInnerFillFactor,
                 kMinEntriesPerThread);
}

/**
 * @brief Check that an index has just the records given by `MakeEntries`.
 *
 * @param index A target index.
 * @param n The number of records.
 */
void
VerifyRecords(  //
    Index& index,
    const size_t n)
{
  Index::PayloadBuf buf{};
  for (uint64_t key = 0; key < n; ++key) {
    ASSERT_TRUE(index.Read(key, sizeof(uint64_t), &buf));
    ASSERT_EQ(buf.Get(), key);
  }
  EXPECT_FALSE(index.Read(n, sizeof(uint64_t), &buf));
}

/**
 * @brief Check that an index has no records and only a root node.
 *
 * @param index A target index.
 */
void
VerifyEmptiness(  //
    Index& index)
{
  Index::PayloadBuf buf{};
  EXPECT_EQ(index.MemoryUsageDetailed().size(), 1UL);
  EXPECT_FALSE(index.Read(0, sizeof(uint64_t), &buf));
}

/*############################################################################*
 * Test definitions
 *############################################################################*/

TEST(BwTreeBulkloadTest, EntriesCanBeBulkloadedWithMultipleThreads)
{
  for (const size_t thread_num : {1UL, 2UL, kBulkThreadNum}) {
    Index index{};
    BulkloadWithThreads(index, MakeEntries(kRecNum), thread_num);
    VerifyRecords(index, kRecNum);
  }
}

TEST(BwTreeBulkloadTest, ThreadsAreLimitedByEntriesPerThread)
{
  // the default number of entries for each thread limits the threads to one
  static_assert(kRecNum < bulkload::kDefaultEntriesPerThread);
  Index index{};
  index.Bulkload(MakeEntries(kRecNum), kBulkThreadNum);
  VerifyRecords(index, kRecNum);

  // two threads are used for the entries more than the limit
  constexpr size_t kEntriesPerThread = (kRecNum / 2) + 1;
  Index limited{};
  limited.Bulkload(MakeEntries(kRecNum), kBulkThreadNum, kDefaultLeafFillFactor,
                   kDefaultInnerFillFactor, kEntriesPerThread);
  VerifyRecords(limited, kRecNum);
}

TEST(BwTreeBulkloadTest, ZeroEntriesPerThreadThrowsException)
{
  Index index{};
  EXPECT_THROW(index.Bulkload(MakeEntries(kRecNum), kBulkThreadNum, kDefaultLeafFillFactor,
                              kDefaultInnerFillFactor, 0),
               std::invalid_argument);
  VerifyEmptiness(index);
}

TEST(BwTreeBulkloadTest, UnsortedEntriesThrowExceptionAndKeepIndexEmpty)
{
  auto entries = MakeEntries(kRecNum);
  std::swap(entries[kRecNum - 2], entries[kRecNum - 1]);  // after constructing many nodes
  for (const size_t thread_num : {1UL, kBulkThreadNum}) {
    Index index{};
    EXPECT_THROW(BulkloadWithThreads(index, entries, thread_num), std::invalid_argument);
    VerifyEmptiness(index);

    // the index remains available for bulkloading
    BulkloadWithThreads(index, MakeEntries(kRecNum), thread_num);
    VerifyRecords(index, kRecNum);
  }
}

TEST(BwTreeBulkloadTest, DuplicateKeysAtPartitionBoundaryThrowException)
{
  constexpr size_t kPartSize = kRecNum / kBulkThreadNum;
  auto entries = MakeEntries(kRecNum);
  std::get<0>(entries[kPartSize]) = std::get<0>(entries[kPartSize - 1]);
  Index index{};
  EXPECT_THROW(BulkloadWithThreads(index, entries, kBulkThreadNum), std::invalid_argument);
  VerifyEmptiness(index);

  BulkloadWithThreads(index, MakeEntries(kRecNum), kBulkThreadNum);
  VerifyRecords(index, kRecNum);
}

}  // namespace dbgroup::index::bw_tree::test
