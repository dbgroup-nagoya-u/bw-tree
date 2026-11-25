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

#ifndef BW_TREE_DBGROUP_INDEX_BW_TREE_UTILITY_HPP_
#define BW_TREE_DBGROUP_INDEX_BW_TREE_UTILITY_HPP_

// C++ standard libraries
#include <chrono>
#include <cstddef>

// our libraries
#include <dbgroup/index/utility.hpp>

namespace dbgroup::index::bw_tree
{
/*############################################################################*
 * Global constants
 *############################################################################*/

/// @brief The default time interval for garbage collection [ms].
constexpr size_t kDefaultGCTime = 10;

/// @brief The default number of worker threads for garbage collection.
constexpr size_t kDefaultGCThreadNum = 1;

/// @brief The default fill factor of leaf nodes for bulkloading.
constexpr double kDefaultLeafFillFactor = 0.9;

/// @brief The default fill factor of inner nodes for bulkloading.
constexpr double kDefaultInnerFillFactor = 0.9;

/**
 * @brief Compute the binary logarithm of a given value.
 *
 * @param val A target value.
 * @return The binary logarithm of a given value (rounded down).
 */
constexpr auto
Log2(                  //
    const size_t val)  //
    -> size_t
{
  if (val == 0) return 0;
  return (val == 1) ? 0 : Log2(val >> 1UL) + 1;
}

/*############################################################################*
 * Tuning parameters for Bw-tree
 *############################################################################*/

/// @brief The default page size of each node.
constexpr size_t kDefaultPageSize = BW_TREE_DEFAULT_PAGE_SIZE;

/// @brief The maximum number of delta records in a chain (threads wait for
/// other threads if a chain reaches this threshold).
constexpr size_t kMaxDeltaRecordNum = BW_TREE_MAX_DELTA_RECORD_NUM;

/// @brief The maximum size of variable-length keys.
constexpr size_t kMaxVarKeySize = BW_TREE_MAX_VARLEN_KEY_SIZE;

/// @brief The maximum size of variable-length payloads.
constexpr size_t kMaxVarPaySize = BW_TREE_MAX_VARLEN_PAYLOAD_SIZE;

/// @brief The maximum number of retries for preventing busy loops.
constexpr size_t kRetryNum = BW_TREE_RETRY_THRESHOLD;

/// @brief A sleep time for preventing busy loops [us].
constexpr auto kShortSleep = std::chrono::microseconds{BW_TREE_SLEEP_TIME};

/**
 * @param page_size The page size of nodes.
 * @return The number of delta records for invoking consolidation.
 * @note `BW_TREE_DELTA_RECORD_NUM_THRESHOLD` can be an expression of
 * `page_size`.
 */
constexpr auto
GetDeltaRecordThreshold(                      //
    [[maybe_unused]] const size_t page_size)  //
    -> size_t
{
  return BW_TREE_DELTA_RECORD_NUM_THRESHOLD;
}

/**
 * @param page_size The page size of nodes.
 * @return The size threshold for invoking a merge-operation.
 * @note `BW_TREE_MIN_NODE_SIZE` can be an expression of `page_size`.
 */
constexpr auto
GetMinNodeSize(                               //
    [[maybe_unused]] const size_t page_size)  //
    -> size_t
{
  return BW_TREE_MIN_NODE_SIZE;
}

/**
 * @param page_size The page size of nodes.
 * @return The maximum size of a merged node.
 * @note `BW_TREE_MAX_MERGED_SIZE` can be an expression of `page_size`.
 */
constexpr auto
GetMaxMergedSize(                             //
    [[maybe_unused]] const size_t page_size)  //
    -> size_t
{
  return BW_TREE_MAX_MERGED_SIZE;
}

}  // namespace dbgroup::index::bw_tree

#endif  // BW_TREE_DBGROUP_INDEX_BW_TREE_UTILITY_HPP_
