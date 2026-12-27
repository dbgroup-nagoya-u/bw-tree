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

#ifndef BW_TREE_DBGROUP_INDEX_BW_TREE_COMPONENT_INNER_NODE_HPP_
#define BW_TREE_DBGROUP_INDEX_BW_TREE_COMPONENT_INNER_NODE_HPP_

// C++ standard libraries
#include <cstddef>
#include <cstdint>

// local sources
#include "dbgroup/index/bw_tree/component/common.hpp"
#include "dbgroup/index/bw_tree/component/node_header.hpp"

namespace dbgroup::index::bw_tree::component
{
/**
 * @brief A class for representing inner nodes in Bw-tree.
 *
 * Note that the first record has a lowest key (i.e., a separator key in its
 * parent node), and the first record in the leftmost node does not have a key.
 *
 * @tparam Key A target key class.
 * @tparam Comp A comparator class for keys.
 */
template <class Key, class Comp>
class InnerNode : public NodeHeader<Key, Comp>
{
  /*##########################################################################*
   * Type aliases
   *##########################################################################*/

  using Base = NodeHeader<Key, Comp>;
  using Base::CompareRecordKey;
  using Base::meta_arr_;
  using Base::rec_num_;

 public:
  /*##########################################################################*
   * Public constructors and assignment operators
   *##########################################################################*/

  /**
   * @brief Construct an empty inner node.
   *
   * @param page_size The page size of this node.
   * @param leftmost A flag for indicating leftmost nodes.
   * @param level The level where this node is.
   */
  constexpr InnerNode(  //
      const size_t page_size,
      const bool leftmost,
      const size_t level) noexcept
      : Base{page_size, level, leftmost}
  {
  }

  /**
   * @brief Construct a new root node.
   *
   * @tparam DeltaT A class of delta records.
   * @param entry_d An index-entry delta record for a split-right node.
   * @param left_pid The page ID of a split-left child.
   * @param page_size The page size of this node.
   */
  template <class DeltaT>
  InnerNode(  //
      const DeltaT* entry_d,
      const PageID left_pid,
      const size_t page_size) noexcept
      : Base{page_size, entry_d->GetLevel(), kLeftmost}
  {
    const auto key = entry_d->GetKey();
    this->AddRecord(key, 0, left_pid);  // the leftmost child does not have a key
    this->AddRecord(key, entry_d->GetKeyLength(), entry_d->template GetPayload<PageID>());
  }

  InnerNode(const InnerNode&) = delete;
  InnerNode(InnerNode&&) = delete;

  auto operator=(const InnerNode&) -> InnerNode& = delete;
  auto operator=(InnerNode&&) -> InnerNode& = delete;

  /*##########################################################################*
   * Public destructors
   *##########################################################################*/

  ~InnerNode() = default;

  /*##########################################################################*
   * Public getters
   *##########################################################################*/

  /**
   * @retval true If this node has only one child.
   * @retval false Otherwise.
   */
  [[nodiscard]]
  constexpr auto
  IsAlmostEmpty() const noexcept  //
      -> bool
  {
    return this->GetLiveRecordCount() <= 1;
  }

  /**
   * @param pos The position of a target record.
   * @return The page ID of a child node in a target record.
   */
  [[nodiscard]]
  auto
  GetChild(                             //
      const size_t pos) const noexcept  //
      -> PageID
  {
    return this->template GetPayload<PageID>(meta_arr_[pos]);
  }

  /**
   * @return The page ID of the leftmost child node.
   */
  [[nodiscard]]
  auto
  GetLeftmostChild() const noexcept  //
      -> PageID
  {
    return GetChild(0);
  }

  /*##########################################################################*
   * Public utilities
   *##########################################################################*/

  /**
   * @brief Get the position of the index-entry that corresponds to a specified
   * key.
   *
   * The returned entry has the maximum key that is less than (or equal to if
   * `closed` is true) the specified key.
   *
   * @param key A target key.
   * @param key_len The length of the search key.
   * @param closed A flag for including the same key.
   * @return The position of the searched index-entry.
   */
  [[nodiscard]]
  auto
  SearchChild(  //
      const Key& key,
      const size_t key_len,
      const bool closed) const  //
      -> size_t
  {
    int64_t begin_pos = 1;
    auto end_pos = static_cast<int64_t>(rec_num_) - 1;
    while (begin_pos <= end_pos) {
      const auto pos = static_cast<size_t>(begin_pos + end_pos) >> 1UL;
      const auto cmp = CompareRecordKey(key, key_len, meta_arr_[pos]);
      if (cmp < 0) {  // a target key is in a left side
        end_pos = static_cast<int64_t>(pos) - 1;
      } else if (cmp > 0) {  // a target key is in a right side
        begin_pos = static_cast<int64_t>(pos) + 1;
      } else {  // find an equivalent key
        begin_pos = static_cast<int64_t>(pos + static_cast<size_t>(closed));
        break;
      }
    }

    return static_cast<size_t>(begin_pos - 1);
  }

 private:
  /*##########################################################################*
   * Internal constants
   *##########################################################################*/

  /// @brief A flag for indicating leftmost nodes.
  static constexpr bool kLeftmost = true;
};

}  // namespace dbgroup::index::bw_tree::component

#endif  // BW_TREE_DBGROUP_INDEX_BW_TREE_COMPONENT_INNER_NODE_HPP_
