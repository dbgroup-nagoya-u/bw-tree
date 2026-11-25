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

#ifndef BW_TREE_DBGROUP_INDEX_BW_TREE_COMPONENT_DELTA_CHAIN_HPP_
#define BW_TREE_DBGROUP_INDEX_BW_TREE_COMPONENT_DELTA_CHAIN_HPP_

// C++ standard libraries
#include <array>
#include <vector>

// local sources
#include "dbgroup/index/bw_tree/component/common.hpp"

namespace dbgroup::index::bw_tree::component
{
/**
 * @brief A class for managing procedures for delta-chains.
 *
 * @tparam DeltaRecord A class of delta records.
 * @tparam Node A class of base nodes.
 */
template <class DeltaRecord, class Node>
class DeltaChain
{
 public:
  /*##########################################################################*
   * Type aliases
   *##########################################################################*/

  using Key = typename DeltaRecord::Key;
  using Comp = typename DeltaRecord::Comp;
  using Record = typename DeltaRecord::Record;
  using Header = typename DeltaRecord::Header;

  /*##########################################################################*
   * Public utilities
   *##########################################################################*/

  /**
   * @brief Traverse a delta-chain to search a child node with a given key.
   *
   * @param delta The head record in a delta-chain.
   * @param key A target key to be searched.
   * @param closed A flag for indicating closed/open intervals (false searches
   * a child node for keys just less than a given key).
   * @param out_ptr An output pointer if needed.
   * @retval kRecordFound If an index-entry/index-delete delta (in out_ptr)
   * indicates a corresponding child.
   * @retval kReachBaseNode If a base node (in out_ptr) has a corresponding
   * child.
   * @retval kKeyIsInSibling If the target key is not in this node due to other
   * SMOs (out_ptr has the page ID of a node to be searched next).
   */
  static auto
  SearchChildNode(  //
      const DeltaRecord* delta,
      const Key& key,
      const bool closed,
      uintptr_t& out_ptr)  //
      -> ReturnCode
  {
    auto aborted = false;

    for (; true; delta = delta->GetNext()) {
      switch (delta->GetDeltaType()) {
        case kInsert:
        case kDelete: {
          if (delta->Include(key, closed)) {
            out_ptr = reinterpret_cast<uintptr_t>(delta);
            return kRecordFound;
          }
          break;
        }
        case kRemoveNode: {
          out_ptr = delta->template GetPayload<uintptr_t>();
          return kKeyIsInSibling;
        }
        case kMerge: {
          const auto* merged_node = delta->template GetPayload<const Header*>();
          if (delta->IsInSibling(key, closed)) {
            out_ptr = merged_node->template GetNext<uintptr_t>();
            return kKeyIsInSibling;
          }
          if (delta->Include(key, closed)) {
            out_ptr = reinterpret_cast<uintptr_t>(merged_node);
            return kReachBaseNode;
          }
          break;  // a target key is in the left part
        }
        case kAbortMerge: {
          aborted = true;
          break;
        }
        case kReserveMerge: {
          if (WaitMerging(delta, key, closed, aborted)) {
            out_ptr = delta->template GetPayload<uintptr_t>();
            return kKeyIsInSibling;
          }
          break;
        }
        case kNotDelta: {
          if (AsNode(delta)->IsInSibling(key, closed)) {
            out_ptr = delta->template GetNext<uintptr_t>();
            return kKeyIsInSibling;
          }
          out_ptr = reinterpret_cast<uintptr_t>(delta);
          return kReachBaseNode;
        }
        default: {
          break;
        }
      }
    }
  }

  /**
   * @brief Traverse a delta-chain to search a record with a given key.
   *
   * @param delta The head record in a delta-chain.
   * @param key A target key to be searched.
   * @param out_ptr An output pointer if needed.
   * @retval kRecordFound If a delta record (in out_ptr) has the given key.
   * @retval kRecordNotFound If a delete-delta record (in out_ptr) indicates
   * that the given key has been deleted.
   * @retval kReachBaseNode If a base node (in out_ptr) may have the given key.
   * @retval kReachMergedNode If a merged base node (in out_ptr) may have the
   * given key.
   * @retval kKeyIsInSibling If the target key is not in this node due to other
   * SMOs (out_ptr has the page ID of a node to be searched next).
   */
  static auto
  SearchRecord(  //
      const DeltaRecord* delta,
      const Key& key,
      uintptr_t& out_ptr)  //
      -> ReturnCode
  {
    auto aborted = false;

    for (; true; delta = delta->GetNext()) {
      switch (delta->GetDeltaType()) {
        case kInsert:
        case kModify: {
          if (delta->HasSameKey(key)) {
            out_ptr = reinterpret_cast<uintptr_t>(delta);
            return kRecordFound;
          }
          break;
        }
        case kDelete: {
          if (delta->HasSameKey(key)) {
            out_ptr = reinterpret_cast<uintptr_t>(delta);
            return kRecordNotFound;
          }
          break;
        }
        case kRemoveNode: {
          out_ptr = delta->template GetPayload<uintptr_t>();
          return kKeyIsInSibling;
        }
        case kMerge: {
          const auto* merged_node = delta->template GetPayload<const Header*>();
          if (delta->IsInSibling(key, kClosed)) {
            out_ptr = merged_node->template GetNext<uintptr_t>();
            return kKeyIsInSibling;
          }
          if (delta->Include(key, kClosed)) {
            out_ptr = reinterpret_cast<uintptr_t>(merged_node);
            return kReachMergedNode;
          }
          break;  // a target key is in the left part
        }
        case kAbortMerge: {
          aborted = true;
          break;
        }
        case kReserveMerge: {
          if (WaitMerging(delta, key, kClosed, aborted)) {
            out_ptr = delta->template GetPayload<uintptr_t>();
            return kKeyIsInSibling;
          }
          break;
        }
        case kNotDelta:
        default: {
          if (AsNode(delta)->IsInSibling(key, kClosed)) {
            out_ptr = delta->template GetNext<uintptr_t>();
            return kKeyIsInSibling;
          }
          out_ptr = reinterpret_cast<uintptr_t>(delta);
          return kReachBaseNode;
        }
      }
    }
  }

  /**
   * @brief Traverse a delta-chain to search a live index-entry with a given
   * key.
   *
   * @param[in] delta The head record in a valid delta-chain.
   * @param[in] key A separator key to be searched.
   * @param[out] out_ptr A delta record or a base node that may have the entry.
   * @retval kRecordFound If a delta record (in out_ptr) has the given key.
   * @retval kRecordNotFound If the index-entry has been deleted.
   * @retval kReachBaseNode If a base node (in out_ptr) may have the given key.
   */
  static auto
  SearchIndexEntry(  //
      const DeltaRecord* delta,
      const Key& key,
      uintptr_t& out_ptr)  //
      -> ReturnCode
  {
    for (; true; delta = delta->GetNext()) {
      switch (delta->GetDeltaType()) {
        case kInsert: {
          if (delta->HasSameKey(key)) {
            out_ptr = reinterpret_cast<uintptr_t>(delta);
            return kRecordFound;
          }
          break;
        }
        case kDelete: {
          if (delta->HasSameKey(key)) return kRecordNotFound;
          break;
        }
        case kMerge: {
          if (delta->Include(key, kClosed)) {
            out_ptr = delta->template GetPayload<uintptr_t>();
            return kReachBaseNode;
          }
          break;
        }
        case kReserveMerge:
        case kAbortMerge: {
          break;  // these deltas do not have any index-entry
        }
        case kNotDelta:
        default: {
          out_ptr = reinterpret_cast<uintptr_t>(delta);
          return kReachBaseNode;
        }
      }
    }
  }

  /**
   * @brief Traverse a delta-chain to check whether this node is valid for
   * modifying this tree.
   *
   * @param delta The head record in a delta-chain.
   * @param key A target key to be searched.
   * @param closed A flag for indicating closed/open intervals (false checks
   * keys just less than a given key).
   * @param out_ptr An output pointer if needed.
   * @retval kReachBaseNode If this node is valid for the given key.
   * @retval kKeyIsInSibling If the target key is not in this node due to other
   * SMOs (out_ptr has the page ID of a node to be searched next).
   */
  static auto
  Validate(  //
      const DeltaRecord* delta,
      const Key& key,
      const bool closed,
      uintptr_t& out_ptr)  //
      -> ReturnCode
  {
    auto aborted = false;

    for (; true; delta = delta->GetNext()) {
      switch (delta->GetDeltaType()) {
        case kRemoveNode: {
          out_ptr = delta->template GetPayload<uintptr_t>();
          return kKeyIsInSibling;
        }
        case kMerge: {
          if (delta->IsInSibling(key, closed)) {
            const auto* merged_node = delta->template GetPayload<const Header*>();
            out_ptr = merged_node->template GetNext<uintptr_t>();
            return kKeyIsInSibling;
          }
          return kReachBaseNode;
        }
        case kAbortMerge: {
          aborted = true;
          break;
        }
        case kReserveMerge: {
          if (WaitMerging(delta, key, closed, aborted)) {
            out_ptr = delta->template GetPayload<uintptr_t>();
            return kKeyIsInSibling;
          }
          break;
        }
        case kNotDelta: {
          if (AsNode(delta)->IsInSibling(key, closed)) {
            out_ptr = delta->template GetNext<uintptr_t>();
            return kKeyIsInSibling;
          }
          return kReachBaseNode;
        }
        default: {
          break;  // do nothing
        }
      }
    }
  }

  /**
   * @brief Traverse a delta-chain to search the rightmost child node or check
   * whether this node is rightmost.
   *
   * @param delta The head record in a delta-chain.
   * @param out_ptr An output pointer if needed.
   * @retval kRecordFound If an index-entry/index-delete delta (in out_ptr)
   * indicates the rightmost child.
   * @retval kReachBaseNode If a base node (in out_ptr) has the rightmost child
   * (or is rightmost in leaf levels).
   * @retval kKeyIsInSibling If this node is not rightmost due to other SMOs
   * (out_ptr has the page ID of a node to be searched next).
   */
  static auto
  SearchRightmost(  //
      const DeltaRecord* delta,
      uintptr_t& out_ptr)  //
      -> ReturnCode
  {
    const auto is_inner = delta->GetLevel() > 0;
    auto aborted = false;

    for (; true; delta = delta->GetNext()) {
      switch (delta->GetDeltaType()) {
        case kInsert:
        case kDelete: {
          if (is_inner && delta->IsRightmost()) {
            out_ptr = reinterpret_cast<uintptr_t>(delta);
            return kRecordFound;
          }
          break;
        }
        case kRemoveNode: {
          out_ptr = delta->template GetPayload<uintptr_t>();
          return kKeyIsInSibling;
        }
        case kMerge: {
          const auto* merged_node = delta->template GetPayload<const Header*>();
          if (!delta->IsRightmost()) {
            out_ptr = merged_node->template GetNext<uintptr_t>();
            return kKeyIsInSibling;
          }
          out_ptr = reinterpret_cast<uintptr_t>(merged_node);
          return kReachBaseNode;
        }
        case kAbortMerge: {
          aborted = true;
          break;
        }
        case kReserveMerge: {
          if (!aborted) {  // the reserved range is always in the right side
            out_ptr = delta->template GetPayload<uintptr_t>();
            return kKeyIsInSibling;
          }
          break;
        }
        case kNotDelta: {
          if (AsNode(delta)->GetHighKeyLen() > 0) {
            out_ptr = delta->template GetNext<uintptr_t>();
            return kKeyIsInSibling;
          }
          out_ptr = reinterpret_cast<uintptr_t>(delta);
          return kReachBaseNode;
        }
        default: {
          break;
        }
      }
    }
  }

  /**
   * @brief Check whether a given node is reserved for merging its right
   * sibling.
   *
   * @param delta The head record in a delta-chain.
   * @retval true If the node is reserved and merging has not been completed
   * yet.
   * @retval false Otherwise.
   */
  static auto
  IsReserved(                    //
      const DeltaRecord* delta)  //
      -> bool
  {
    for (; true; delta = delta->GetNext()) {
      switch (delta->GetDeltaType()) {
        case kReserveMerge: {
          return true;
        }
        case kMerge:
        case kAbortMerge:
        case kRemoveNode:
        case kNotDelta: {
          return false;
        }
        default: {
          break;  // check the next delta record
        }
      }
    }
  }

  /**
   * @brief Sort delta records for consolidation.
   *
   * @param delta The head record in a delta-chain.
   * @param arr An array for storing sorted records.
   * @param nodes A vector for storing base nodes (including merged ones).
   * @return The number of delta records.
   */
  static auto
  Sort(  //
      const DeltaRecord* delta,
      std::array<Record, kMaxDeltaRecordNum>& arr,
      std::vector<const Header*>& nodes)  //
      -> size_t
  {
    size_t rec_num = 0;
    for (; true; delta = delta->GetNext()) {
      switch (delta->GetDeltaType()) {
        case kInsert:
        case kModify:
        case kDelete: {
          delta->AddByInsertionSortTo(arr, rec_num);
          break;
        }
        case kMerge: {
          // keep the merged node and the corresponding separator key
          nodes.emplace_back(delta->template GetPayload<const Header*>());
          break;
        }
        case kReserveMerge:
        case kAbortMerge: {
          break;  // these deltas do not have any record
        }
        case kNotDelta:
        default: {
          nodes.emplace_back(delta);
          return rec_num;
        }
      }
    }
  }

 private:
  /*##########################################################################*
   * Internal utilities
   *##########################################################################*/

  /**
   * @brief Check whether a search must wait for an ongoing merge.
   *
   * @param delta A reserve-merge delta.
   * @param key A target key to be searched.
   * @param closed A flag for indicating closed/open intervals (false checks
   * keys just less than a given key).
   * @param aborted A flag for indicating an abort-merge delta above.
   * @retval true If a target key is in the reserved range of an ongoing merge.
   * @retval false Otherwise.
   * @note A reserve-merge delta is always installed on a consolidated base
   * node.
   */
  static auto
  WaitMerging(  //
      const DeltaRecord* delta,
      const Key& key,
      const bool closed,
      const bool aborted)  //
      -> bool
  {
    return !aborted && AsNode(delta->GetNext())->IsInSibling(key, closed);
  }

  /**
   * @brief Cast a given page to a base node.
   *
   * @param page A page that has reached the end of a delta chain.
   * @return The base node of a delta chain.
   */
  static constexpr auto
  AsNode(                       //
      const DeltaRecord* page)  //
      -> const Node*
  {
    return static_cast<const Node*>(static_cast<const Header*>(page));
  }
};

}  // namespace dbgroup::index::bw_tree::component

#endif  // BW_TREE_DBGROUP_INDEX_BW_TREE_COMPONENT_DELTA_CHAIN_HPP_
