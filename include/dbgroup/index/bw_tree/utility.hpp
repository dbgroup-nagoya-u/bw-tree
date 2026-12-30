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
#include <cstddef>
#include <limits>

namespace dbgroup::index::bw_tree
{
/*############################################################################*
 * Global constants
 *############################################################################*/

/// @brief The default page size of each node.
constexpr size_t kDefaultPageSize = 1024;

/// @brief The minimum page size of nodes.
constexpr size_t kMinNodePageSize = 512;

/// @brief The default ratio of the size threshold for invoking a
/// merge-operation to page sizes.
constexpr double kDefaultMinNodeSizeRatio = 0.125;

/// @brief The default ratio of the maximum size of merged nodes to page sizes.
constexpr double kDefaultMaxMergedSizeRatio = 0.5;

/// @brief The maximum number of delta records in a chain (threads wait for
/// other threads or help them if a chain reaches this threshold).
constexpr size_t kMaxDeltaRecordNum = 64;

/// @brief The default time for waiting for other threads before helping their
/// SMOs [us].
constexpr size_t kDefaultHelpingWaitTime = 500;

/// @brief The default fill factor of leaf nodes for bulkloading.
constexpr double kDefaultLeafFillFactor = 0.9;

/// @brief The default fill factor of inner nodes for bulkloading.
constexpr double kDefaultInnerFillFactor = 0.9;

/// @brief The default time interval for garbage collection [ms].
constexpr size_t kDefaultGCTime = 10;

/// @brief The default number of worker threads for garbage collection.
constexpr size_t kDefaultGCThreadNum = 8;

/// @brief A capacity for keeping all the garbage-collected pages for reuse.
constexpr size_t kUnlimitedReuseCapacity = std::numeric_limits<size_t>::max();

/// @brief The default maximum number of reusable pages for each thread and page
/// type (i.e., base nodes and delta records).
constexpr size_t kDefaultReuseCapacity = kUnlimitedReuseCapacity;

/*############################################################################*
 * Tuning parameters for Bw-tree
 *############################################################################*/

/// @brief The maximum size of variable-length keys.
constexpr size_t kMaxVarKeySize = (BW_TREE_MAX_VARLEN_KEY_SIZE);

/// @brief The maximum size of variable-length payloads.
constexpr size_t kMaxVarPaySize = (BW_TREE_MAX_VARLEN_PAYLOAD_SIZE);

}  // namespace dbgroup::index::bw_tree

#endif  // BW_TREE_DBGROUP_INDEX_BW_TREE_UTILITY_HPP_
