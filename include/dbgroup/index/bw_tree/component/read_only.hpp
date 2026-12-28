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

#ifndef BW_TREE_DBGROUP_INDEX_BW_TREE_COMPONENT_READ_ONLY_HPP_
#define BW_TREE_DBGROUP_INDEX_BW_TREE_COMPONENT_READ_ONLY_HPP_

// C++ standard libraries
#include <atomic>
#include <cstddef>
#include <cstdint>
#include <vector>

// our libraries
#include <dbgroup/constants.hpp>
#include <dbgroup/memory/mapping_table.hpp>

// local sources
#include "dbgroup/index/bw_tree/component/common.hpp"
#include "dbgroup/index/bw_tree/component/delta_chain.hpp"
#include "dbgroup/index/bw_tree/component/delta_record.hpp"
#include "dbgroup/index/bw_tree/component/inner_node.hpp"
#include "dbgroup/index/bw_tree/component/node_header.hpp"
#include "dbgroup/index/bw_tree/component/page_header.hpp"

namespace dbgroup::index::bw_tree::component
{
/**
 * @brief A struct for counting horizontal moves via side links in a search.
 *
 * If a search moves horizontally more than `kMaxSiblingMoves` times, it
 * traverses the tree from the root again only once (e.g., because
 * index-entries of split nodes have not been inserted yet).
 */
struct SiblingMoves {
  /*##########################################################################*
   * Public APIs
   *##########################################################################*/

  /**
   * @brief Count a horizontal move.
   *
   */
  constexpr void
  AddMove() noexcept
  {
    ++count;
  }

  /**
   * @retval true If the search should traverse the tree from the root again.
   * @retval false Otherwise.
   */
  [[nodiscard]]
  constexpr auto
  NeedTraverseFromRoot() const noexcept  //
      -> bool
  {
    return !traversed_from_root && count > kMaxSiblingMoves;
  }

  /*##########################################################################*
   * Public member variables
   *##########################################################################*/

  /// @brief The number of horizontal moves.
  size_t count{};

  /// @brief A flag for indicating that the search has traversed the tree from
  /// the root again.
  bool traversed_from_root{};
};

/**
 * @brief A class for managing read-only procedures for traversing Bw-trees.
 *
 * The procedures in this class neither wait for nor help other threads, and
 * so they may return a frozen delta chain or a consolidated node under a
 * remove-node delta.
 *
 * @tparam Key A target key class.
 * @tparam Comp A comparator class for keys.
 * @tparam GC A class of garbage collectors containing the targets of Bw-trees.
 */
template <class Key, class Comp, class GC>
class ReadOnly
{
  /*##########################################################################*
   * Type aliases
   *##########################################################################*/

  using Delta = DeltaRecord<Key, Comp>;
  using Header = PageHeader<Key, Comp>;
  using Node = NodeHeader<Key, Comp>;
  using Inner = InnerNode<Key, Comp>;
  using Chain = DeltaChain<Key, Comp>;
  using MappingTable = ::dbgroup::memory::MappingTable<GC>;

 public:
  /*##########################################################################*
   * Public utilities
   *##########################################################################*/

  /**
   * @brief Search a node in a given level that may have a target key.
   *
   * If a given stack is empty, this function searches a target node from the
   * root. Otherwise, this function resumes searching from the top node in the
   * stack.
   *
   * @param[in] mapping_table A mapping table of a tree.
   * @param[in] root The page ID of the root node of a tree.
   * @param[in,out] stack A stack of traversed nodes.
   * @param[in] key A search key.
   * @param[in] key_len The length of the search key.
   * @param[in] closed A flag for indicating closed/open-interval.
   * @param[in,out] moves The horizontal moves of this search.
   * @param[in] level The level of a target node.
   * @retval true If the top node in the stack is in the target level.
   * @retval false If the tree does not have the target level (the stack is
   * empty).
   */
  static auto
  SearchNode(  //
      const MappingTable& mapping_table,
      const std::atomic_uint64_t& root,
      std::vector<PageID>& stack,
      const Key& key,
      const size_t key_len,
      const bool closed,
      SiblingMoves& moves,
      const size_t level = 0)  //
      -> bool
  {
    while (true) {
      if (stack.empty()) {
        const auto root_pid = root.load(kRelaxed);
        if (mapping_table.template Load<Header>(root_pid)->GetLevel() < level) return false;
        stack.emplace_back(root_pid);
      }

      const auto cur_level = mapping_table.template Load<Header>(stack.back())->GetLevel();
      if (cur_level == level) return true;
      if (cur_level < level) {  // the tree structure has been modified
        stack.clear();
        continue;
      }
      SearchChild(mapping_table, key, key_len, closed, stack, moves);
    }
  }

  /**
   * @brief Get the head pointer of a logical node for reading it.
   *
   * @param mapping_table A mapping table of a tree.
   * @param root The page ID of the root node of a tree.
   * @param key A search key.
   * @param key_len The length of the search key.
   * @param closed A flag for indicating closed/open-interval.
   * @param stack A stack of traversed nodes.
   * @param moves The horizontal moves of this search.
   * @return The head of this logical node.
   */
  static auto
  GetHead(  //
      const MappingTable& mapping_table,
      const std::atomic_uint64_t& root,
      const Key& key,
      const size_t key_len,
      const bool closed,
      std::vector<PageID>& stack,
      SiblingMoves& moves)  //
      -> const Delta*
  {
    const auto* head = mapping_table.template Load<Delta>(stack.back());
    for (uintptr_t out_ptr{}; true;) {
      if (Chain::Validate(head, key, key_len, closed, out_ptr) != ReturnCode::kKeyIsInSibling)
          [[likely]] {
        return head;
      }
      const auto level = head->GetLevel();
      head = MoveToSibling(mapping_table, out_ptr, &key, key_len, closed, stack, moves);
      if (!head) {
        if (stack.empty()) {
          SearchNode(mapping_table, root, stack, key, key_len, closed, moves, level);
        }
        head = mapping_table.template Load<Delta>(stack.back());
      }
    }
  }

  /**
   * @brief Move a read-only search to a sibling node without waiting for or
   * helping other threads.
   *
   * @param mapping_table A mapping table of a tree.
   * @param pid The page ID of a node to be searched next.
   * @param key A search key (`nullptr` for searching the rightmost node).
   * @param key_len The length of the search key (ignored if `key` is `nullptr`).
   * @param closed A flag for indicating closed/open-interval.
   * @param stack A stack of traversed nodes.
   * @param moves The horizontal moves of this search.
   * @return A consolidated node to be read instead of the top node in the
   * stack (`nullptr` if the search has moved to the sibling node or the stack
   * has been cleared to traverse the tree from the root again).
   * @note While a node is reserved for merging or its merging has been aborted
   * without restoring the right sibling, writes for the right sibling wait, and
   * so the consolidated node under the remove-node delta is the latest version
   * of the right sibling.
   */
  static auto
  MoveToSibling(  //
      const MappingTable& mapping_table,
      const PageID pid,
      const Key* key,
      const size_t key_len,
      const bool closed,
      std::vector<PageID>& stack,
      SiblingMoves& moves)  //
      -> const Delta*
  {
    const auto cur_pid = stack.back();
    const auto* head = mapping_table.template Load<Delta>(cur_pid);
    auto next_pid = pid;
    if (pid == cur_pid) {  // the node is merging its right sibling
      const auto* reserve_d = Chain::GetReservation(head);
      if (!reserve_d) return nullptr;  // merging has been completed or aborted

      // read the right sibling directly instead of waiting for merging
      next_pid = reserve_d->template GetNext<const Node*>()->template GetNext<PageID>();
      const auto* r_head = mapping_table.template Load<Delta>(next_pid);
      if (r_head->GetDeltaType() == DeltaType::kRemoveNode
          && r_head->template GetPayload<PageID>() == cur_pid) {
        return r_head->GetNext();
      }
    } else if (head->GetDeltaType() == DeltaType::kRemoveNode  //
               && head->template GetPayload<PageID>() == pid   //
               && IsMergeAborted(mapping_table, cur_pid, head, key, key_len, closed)) {
      return head->GetNext();  // read the removed node without restoring it
    }

    MoveTo(next_pid, stack, moves);
    return nullptr;
  }

  /**
   * @brief Move a search to a given node and count the horizontal move.
   *
   * @param pid The page ID of a node to be searched next.
   * @param stack A stack of traversed nodes.
   * @param moves The horizontal moves of this search.
   * @retval true If the search should traverse the tree from the root again
   * (the stack is cleared).
   * @retval false Otherwise.
   */
  static auto
  MoveTo(  //
      const PageID pid,
      std::vector<PageID>& stack,
      SiblingMoves& moves)  //
      -> bool
  {
    moves.AddMove();
    if (moves.NeedTraverseFromRoot()) {
      moves.traversed_from_root = true;  // traverse from the root only once
      stack.clear();
      return true;
    }
    stack.back() = pid;
    return false;
  }

  /**
   * @brief Check whether the merge-operation of a removed node has been
   * aborted.
   *
   * This function follows side links for a given key from the left node of
   * the removed node. Since no side link points to a node whose merging has
   * been committed, reaching the removed node means that merging has been
   * aborted.
   *
   * @param mapping_table A mapping table of a tree.
   * @param r_pid The page ID of a removed node.
   * @param remove_d The remove-node delta of the node.
   * @param key A search key (`nullptr` for searching the rightmost node).
   * @param key_len The length of the search key (ignored if `key` is `nullptr`).
   * @param closed A flag for indicating closed/open-interval.
   * @retval true If merging has been aborted.
   * @retval false If merging has been committed, it is in progress, or this
   * function gives up following side links.
   */
  static auto
  IsMergeAborted(  //
      const MappingTable& mapping_table,
      const PageID r_pid,
      const Delta* remove_d,
      const Key* key,
      const size_t key_len,
      const bool closed)  //
      -> bool
  {
    auto pid = remove_d->template GetPayload<PageID>();
    for (size_t i = 0; i <= kMaxSiblingMoves; ++i) {
      const auto* head = mapping_table.template Load<Delta>(pid);
      uintptr_t out_ptr{};
      const auto rc = key ? Chain::Validate(head, *key, key_len, closed, out_ptr)
                          : Chain::SearchRightmost(head, out_ptr);
      if (rc != ReturnCode::kKeyIsInSibling || out_ptr == pid) return false;
      if (out_ptr == r_pid) return true;
      pid = out_ptr;
    }
    return false;  // the caller will check the removed node again
  }

 private:
  /*##########################################################################*
   * Internal utilities
   *##########################################################################*/

  /**
   * @brief Search a child node of the top node in a given stack.
   *
   * If the top node has been removed by other SMOs, this function resumes
   * searching from its left sibling node. If the top node is merging its right
   * sibling and the key is in the right sibling, this function reads the right
   * sibling instead of waiting for merging.
   *
   * @param mapping_table A mapping table of a tree.
   * @param key A search key.
   * @param key_len The length of the search key.
   * @param closed A flag for indicating closed/open-interval.
   * @param stack A stack of traversed nodes.
   * @param moves The horizontal moves of this search.
   * @note A logically deleted index-entry redirects this search to the left
   * node that has merged the removed node.
   * @note If this search moves horizontally too many times, this function
   * clears the stack to traverse the tree from the root again.
   */
  static void
  SearchChild(  //
      const MappingTable& mapping_table,
      const Key& key,
      const size_t key_len,
      const bool closed,
      std::vector<PageID>& stack,
      SiblingMoves& moves)
  {
    const auto* head = mapping_table.template Load<Delta>(stack.back());
    for (uintptr_t out_ptr{}; true;) {
      const auto rc = Chain::SearchChildNode(head, key, key_len, closed, out_ptr);
      if (rc == ReturnCode::kKeyIsInSibling) [[unlikely]] {
        head = MoveToSibling(mapping_table, out_ptr, &key, key_len, closed, stack, moves);
        if (stack.empty()) return;  // traverse the tree from the root again
        if (!head) {
          head = mapping_table.template Load<Delta>(stack.back());
        }
        continue;
      }

      if (rc == ReturnCode::kRecordFound) {
        const auto* entry_d = reinterpret_cast<const Delta*>(out_ptr);
        stack.emplace_back(entry_d->template GetPayload<PageID>());
      } else {  // reach a base node
        const auto* node = reinterpret_cast<const Inner*>(out_ptr);
        stack.emplace_back(node->GetChild(node->SearchChild(key, key_len, closed)));
      }
      return;
    }
  }
};

}  // namespace dbgroup::index::bw_tree::component

#endif  // BW_TREE_DBGROUP_INDEX_BW_TREE_COMPONENT_READ_ONLY_HPP_
