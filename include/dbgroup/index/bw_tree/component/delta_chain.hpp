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
        [[unlikely]] case kRemoveNode: {
          out_ptr = delta->template GetPayload<uintptr_t>();
          return kKeyIsInSibling;
        }
        [[unlikely]] case kMerge: {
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
        [[unlikely]] case kAbortMerge: {
          aborted = true;
          break;
        }
        [[unlikely]] case kReserveMerge: {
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
        [[unlikely]] case kRemoveNode: {
          out_ptr = delta->template GetPayload<uintptr_t>();
          return kKeyIsInSibling;
        }
        [[unlikely]] case kMerge: {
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
        [[unlikely]] case kAbortMerge: {
          aborted = true;
          break;
        }
        [[unlikely]] case kReserveMerge: {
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
   * @brief Traverse a delta-chain to check whether the index-entry of a
   * removed node can be deleted from its parent.
   *
   * @tparam InnerNode A class of inner nodes.
   * @param delta The head record in a valid delta-chain of a parent node.
   * @param del_key The lowest key of the removed node.
   * @param removed_node A consolidated node to be removed.
   * @param removed_pid The page ID of the removed node.
   * @retval true If the parent has a live and deletable index-entry for the
   * removed node and does not route the highest key of the removed node to it.
   * @retval false Otherwise.
   * @note The index-delete delta of the removed node only covers its current
   * key range. If the parent still routes the keys beyond the range to the
   * removed node (e.g., the index-entry of its split-right node has not been
   * inserted yet, or an index-entry delta keeps a stale key range), removing
   * the node lets the parent route them to the released page ID.
   */
  template <class InnerNode>
  static auto
  CanDeleteIndexEntry(  //
      const DeltaRecord* delta,
      const Key& del_key,
      const Node* removed_node,
      const PageID removed_pid)  //
      -> bool
  {
    const auto& high_key = removed_node->GetHighKey();
    const auto* high = high_key ? &(*high_key) : nullptr;  // null if checked
    auto del_found = false;
    const auto has_entry = [&](const InnerNode* node) -> bool {
      const auto [rc, pos] = node->SearchRecord(del_key);
      return rc == kRecordFound                  //
             && (pos > 0 || node->IsLeftmost())  //
             && node->GetChild(pos) == removed_pid;
    };
    const auto routes_high_key = [&](const InnerNode* node) -> bool {
      return node->GetChild(node->SearchChild(*high, kClosed)) == removed_pid;
    };

    for (; true; delta = delta->GetNext()) {
      switch (delta->GetDeltaType()) {
        case kInsert:
        case kDelete: {
          const auto child = delta->template GetPayload<PageID>();
          if (!del_found && delta->HasSameKey(del_key)) {
            if (delta->GetDeltaType() == kDelete || child != removed_pid) return false;
            del_found = true;
          }
          if (high && delta->Include(*high, kClosed)) {
            if (child == removed_pid) return false;
            high = nullptr;
          }
          break;
        }
        case kMerge: {
          const auto* node = delta->template GetPayload<const InnerNode*>();
          if (!del_found && delta->Include(del_key, kClosed)) {
            if (!has_entry(node)) return false;
            del_found = true;
          }
          if (high && delta->IsInSibling(*high, kClosed)) {
            high = nullptr;
          } else if (high && delta->Include(*high, kClosed)) {
            if (routes_high_key(node)) return false;
            high = nullptr;
          }
          break;
        }
        case kNotDelta: {
          const auto* node = static_cast<const InnerNode*>(AsNode(delta));
          if (high && !node->IsInSibling(*high, kClosed) && routes_high_key(node)) {
            return false;
          }
          return del_found || has_entry(node);
        }
        default: {
          break;  // the other deltas do not have any index-entry
        }
      }
      if (del_found && !high) return true;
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
        [[unlikely]] case kRemoveNode: {
          out_ptr = delta->template GetPayload<uintptr_t>();
          return kKeyIsInSibling;
        }
        [[unlikely]] case kMerge: {
          if (delta->IsInSibling(key, closed)) {
            const auto* merged_node = delta->template GetPayload<const Header*>();
            out_ptr = merged_node->template GetNext<uintptr_t>();
            return kKeyIsInSibling;
          }
          return kReachBaseNode;
        }
        [[unlikely]] case kAbortMerge: {
          aborted = true;
          break;
        }
        [[unlikely]] case kReserveMerge: {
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
      uintptr_t& out_ptr) noexcept  //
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
   * @brief Traverse a delta-chain to collect the child nodes of an inner node.
   *
   * @tparam InnerNode A class of inner nodes.
   * @param[in] delta The head record in a delta-chain of an inner node.
   * @param[out] pids A container for storing the page IDs of child nodes.
   * @note Logically deleted index-entries hide removed nodes, which have been
   * already released by GC.
   */
  template <class InnerNode>
  static void
  CollectChildren(  //
      const DeltaRecord* delta,
      std::vector<PageID>& pids)
  {
    std::vector<const Header*> nodes{};
    std::array<Record, kMaxDeltaRecordNum> records;
    const auto rec_num = Sort(delta, records, nodes);
    for (size_t j = 0; j < rec_num; ++j) {
      const auto* rec = records[j].ptr;
      if (rec->GetDeltaType() == kInsert) {
        pids.emplace_back(rec->template GetPayload<PageID>());
      }
    }

    for (const auto* page : nodes) {
      const auto* node = static_cast<const InnerNode*>(page);
      size_t i = 0;
      if (node->IsLeftmost()) {
        pids.emplace_back(node->GetChild(i++));  // the leftmost child does not have a key
      }
      for (; i < node->GetRecordCount(); ++i) {
        const auto& key = node->GetKey(i);
        auto updated = false;
        for (size_t j = 0; j < rec_num && !updated; ++j) {
          updated = !kLess(key, records[j].key) && !kLess(records[j].key, key);
        }
        if (!updated) {
          pids.emplace_back(node->GetChild(i));
        }
      }
    }
  }

  /**
   * @brief Traverse a delta-chain to get its bottom base node.
   *
   * @param delta The head record in a delta-chain.
   * @return The bottom base node (i.e., the one that has the lowest key of a
   * logical node).
   * @note This function skips the base nodes held by merge deltas (i.e., the
   * right parts of a logical node).
   */
  [[nodiscard]]
  static auto
  GetBaseNode(                            //
      const DeltaRecord* delta) noexcept  //
      -> const Node*
  {
    while (delta->GetDeltaType() != kNotDelta) {
      delta = delta->GetNext();
    }
    return AsNode(delta);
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
  IsReserved(                             //
      const DeltaRecord* delta) noexcept  //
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
   * Internal constants
   *##########################################################################*/

  /// @brief A comparator for keys.
  static constexpr Comp kLess{};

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
  AsNode(                                //
      const DeltaRecord* page) noexcept  //
      -> const Node*
  {
    return static_cast<const Node*>(static_cast<const Header*>(page));
  }
};

}  // namespace dbgroup::index::bw_tree::component

#endif  // BW_TREE_DBGROUP_INDEX_BW_TREE_COMPONENT_DELTA_CHAIN_HPP_
