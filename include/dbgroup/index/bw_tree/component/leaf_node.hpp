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

#ifndef BW_TREE_DBGROUP_INDEX_BW_TREE_COMPONENT_LEAF_NODE_HPP_
#define BW_TREE_DBGROUP_INDEX_BW_TREE_COMPONENT_LEAF_NODE_HPP_

// C++ standard libraries
#include <cassert>
#include <cstddef>
#include <cstring>

// local sources
#include "dbgroup/index/bw_tree/component/node_header.hpp"

namespace dbgroup::index::bw_tree::component
{
/**
 * @brief A class for representing leaf nodes in Bw-tree.
 *
 * @tparam Key A target key class.
 * @tparam Comp A comparator class for keys.
 */
template <class Key, class Comp>
class LeafNode : public NodeHeader<Key, Comp>
{
  /*##########################################################################*
   * Type aliases
   *##########################################################################*/

  using Base = NodeHeader<Key, Comp>;
  using Base::GetKeyAddr;
  using Base::GetPayloadAddr;
  using Base::meta_arr_;

 public:
  /*##########################################################################*
   * Public constructors and assignment operators
   *##########################################################################*/

  /**
   * @brief Construct an empty leaf node.
   *
   * @param page_size The page size of this node.
   * @param leftmost A flag for indicating leftmost nodes.
   * @param level The level where this node is (must be zero).
   */
  constexpr explicit LeafNode(  //
      const size_t page_size,
      const bool leftmost = true,
      [[maybe_unused]] const size_t level = 0)
      : Base{page_size, 0, leftmost}
  {
    assert(level == 0);
  }

  LeafNode(const LeafNode&) = delete;
  LeafNode(LeafNode&&) = delete;

  auto operator=(const LeafNode&) -> LeafNode& = delete;
  auto operator=(LeafNode&&) -> LeafNode& = delete;

  /*##########################################################################*
   * Public destructors
   *##########################################################################*/

  ~LeafNode() = default;

  /*##########################################################################*
   * Public getters
   *##########################################################################*/

  /**
   * @brief Copy a payload in a target record into a given buffer.
   *
   * @param pos The position of a target record.
   * @param out An output buffer that has sufficient capacity.
   * @return The length of the copied payload.
   */
  auto
  CopyPayload(  //
      const size_t pos,
      void* out) const  //
      -> size_t
  {
    const auto meta = meta_arr_[pos];
    const auto pay_len = meta.GetPayloadLength();
    std::memcpy(out, GetPayloadAddr(meta), pay_len);
    return pay_len;
  }

  /**
   * @brief Copy the key and payload in a target record into given buffers.
   *
   * @param[in] pos The position of a target record.
   * @param[out] key_buf An output buffer for a key.
   * @param[out] key_len The length of the copied key.
   * @param[out] pay_buf An output buffer for a payload.
   * @param[out] pay_len The length of the copied payload.
   * @retval true If the record is live.
   * @retval false If the record is logically deleted (nothing is copied).
   */
  auto
  CopyRecordTo(  //
      const size_t pos,
      void* key_buf,
      size_t& key_len,
      void* pay_buf,
      size_t& pay_len) const  //
      -> bool
  {
    const auto meta = meta_arr_[pos];
    if (meta.deleted) return false;

    key_len = meta.key_len;
    pay_len = meta.GetPayloadLength();
    std::memcpy(key_buf, GetKeyAddr(meta), key_len);
    std::memcpy(pay_buf, GetPayloadAddr(meta), pay_len);
    return true;
  }
};

}  // namespace dbgroup::index::bw_tree::component

#endif  // BW_TREE_DBGROUP_INDEX_BW_TREE_COMPONENT_LEAF_NODE_HPP_
