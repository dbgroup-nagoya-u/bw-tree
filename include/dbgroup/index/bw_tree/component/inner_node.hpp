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
#include <cstring>

// local sources
#include "dbgroup/index/bw_tree/component/common.hpp"
#include "dbgroup/index/bw_tree/component/metadata.hpp"
#include "dbgroup/index/bw_tree/component/node_header.hpp"

namespace dbgroup::index::bw_tree::component
{
/**
 * @brief A class for representing inner nodes in Bw-tree.
 *
 * NOTE: inner nodes have a lowest key in their record region (i.e., the first record
 * has a lowest key), and the leftmost record in the leftmost node does not have a key.
 *
 * @tparam Key a target key class.
 * @tparam Comp a comparator class for keys.
 */
template <class Key, class Comp>
class InnerNode : public NodeHeader<Key, Comp>
{
  /*####################################################################################
   * Type aliases
   *##################################################################################*/

  using Base = NodeHeader<Key, Comp>;
  using Header = typename Base::Header;
  using Base::GetBottomOffset;
  using Base::GetKeyAddrOf;
  using Base::GetMetaOf;
  using Base::GetRecordKey;
  using Base::kMetaLen;
  using Base::kPtrLen;
  using Base::meta_;
  using Base::meta_array_;
  using Base::node_size_;
  using Base::rec_count_;
  using Base::SetPayload;

 public:
  /*####################################################################################
   * Public constructors and assignment operators
   *##################################################################################*/

  /**
   * @brief Construct an empty inner node.
   *
   * @param page_size the page size of this node.
   */
  constexpr explicit InnerNode(const size_t page_size)
      : Base{kIsInner, page_size}
  {
  }

  /**
   * @brief Construct a new root node.
   *
   * @param split_d an index-entry delta record for a split-right node.
   * @param left_pid the page ID of a split-left child.
   * @param page_size the page size of this node.
   */
  InnerNode(  //
      const Header* split_d,
      const PageID left_pid,
      const size_t page_size)
      : Base{kIsInner, page_size}
  {
    // set a split-left page
    auto offset = SetPayload(page_size, left_pid);
    meta_array_[0] = Metadata{offset, 0, kPtrLen};

    // set a split-right page
    const auto meta = GetMetaOf(split_d);
    const auto key_len = meta.key_len;
    const auto right_pid = Base::template GetPayloadOf<PageID>(split_d, meta);
    offset = SetPayload(offset, right_pid);
    offset -= key_len;
    memcpy(ShiftAddr(this, offset), GetKeyAddrOf(split_d, meta), key_len);
    meta_array_[1] = Metadata{offset, key_len, key_len + kPtrLen};

    rec_count_ = 2;
    node_size_ += 2 * kMetaLen + page_size - offset;
  }

  InnerNode(const InnerNode&) = delete;
  InnerNode(InnerNode&&) = delete;

  auto operator=(const InnerNode&) -> InnerNode& = delete;
  auto operator=(InnerNode&&) -> InnerNode& = delete;

  /*####################################################################################
   * Public destructors
   *##################################################################################*/

  ~InnerNode() = default;

  /*####################################################################################
   * Public getters
   *##################################################################################*/

  /**
   * @param pos the position of a target record.
   * @return the page ID of a child node in a target record.
   */
  [[nodiscard]] auto
  GetChild(const size_t pos) const  //
      -> PageID
  {
    return this->template GetPayload<PageID>(meta_array_[pos]);
  }

  /**
   * @return the page ID of the leftmost child node.
   */
  [[nodiscard]] auto
  GetLeftmostChild() const  //
      -> PageID
  {
    return GetChild(0);
  }

  /*####################################################################################
   * Public utilities
   *##################################################################################*/

  /**
   * @brief Get the corresponding child node with a specified key.
   *
   * If there is no specified key in this node, this returns the child in the minimum
   * position that is greater than the specified key.
   *
   * @param key a target key.
   * @param closed a flag for including the same key.
   * @return the page ID of searched child node.
   */
  [[nodiscard]] auto
  SearchChild(  //
      const Key& key,
      const bool closed) const  //
      -> PageID
  {
    int64_t begin_pos = 1;
    auto end_pos = static_cast<int64_t>(rec_count_) - 1;
    while (begin_pos <= end_pos) {
      const auto pos = static_cast<size_t>(begin_pos + end_pos) >> 1UL;
      const auto& index_key = GetRecordKey(meta_array_[pos]);

      if (Comp{}(key, index_key)) {  // a target key is in a left side
        end_pos = static_cast<int64_t>(pos) - 1;
      } else if (Comp{}(index_key, key)) {  // a target key is in a right side
        begin_pos = static_cast<int64_t>(pos) + 1;
      } else {  // find an equivalent key
        begin_pos = static_cast<int64_t>(pos + static_cast<size_t>(closed));
        break;
      }
    }

    return GetChild(static_cast<size_t>(begin_pos - 1));
  }

  /*####################################################################################
   * Public utilities for consolidation
   *##################################################################################*/

  /**
   * @brief Set a lowest key for consolidation.
   *
   * Inner nodes have a lowest key in their record region, so this function only
   * refers the first record.
   *
   * @param node an original node (unused for inner nodes).
   * @return an initial offset.
   */
  auto
  CopyLowKeyFrom([[maybe_unused]] const InnerNode* node)  //
      -> size_t
  {
    meta_ = meta_array_[0];
    meta_.rec_len = meta_.key_len;
    return GetBottomOffset();
  }

 private:
  /*####################################################################################
   * Internal constants
   *##################################################################################*/

  /// a flag for indicating inner nodes.
  static constexpr bool kIsInner = true;
};

}  // namespace dbgroup::index::bw_tree::component

#endif  // BW_TREE_DBGROUP_INDEX_BW_TREE_COMPONENT_INNER_NODE_HPP_
