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
#include <cstddef>
#include <cstring>
#include <optional>
#include <tuple>
#include <utility>

// local sources
#include "dbgroup/index/bw_tree/component/common.hpp"
#include "dbgroup/index/bw_tree/component/metadata.hpp"
#include "dbgroup/index/bw_tree/component/node_header.hpp"

namespace dbgroup::index::bw_tree::component
{
/**
 * @brief A class for representing leaf nodes in Bw-tree.
 *
 * @tparam Key a target key class.
 * @tparam Comp a comparator class for keys.
 */
template <class Key, class Comp>
class LeafNode : public NodeHeader<Key, Comp>
{
  /*####################################################################################
   * Type aliases
   *##################################################################################*/

  using Base = NodeHeader<Key, Comp>;
  using Base::GetBottomOffset;
  using Base::GetKeyAddr;
  using Base::GetPayloadAddr;
  using Base::GetRecordKey;
  using Base::high_meta_;
  using Base::meta_;
  using Base::meta_array_;
  using Base::node_size_;
  using Base::rec_count_;

 public:
  /*####################################################################################
   * Public type aliases
   *##################################################################################*/

  using ScanKey = std::optional<std::tuple<const Key&, size_t, bool>>;

  /*####################################################################################
   * Public constructors and assignment operators
   *##################################################################################*/

  /**
   * @brief Construct an empty leaf node.
   *
   * @param page_size the page size of this node.
   */
  constexpr explicit LeafNode(const size_t page_size)
      : Base{!kIsInner, page_size}
  {
  }

  LeafNode(const LeafNode&) = delete;
  LeafNode(LeafNode&&) = delete;

  auto operator=(const LeafNode&) -> LeafNode& = delete;
  auto operator=(LeafNode&&) -> LeafNode& = delete;

  /*####################################################################################
   * Public destructors
   *##################################################################################*/

  ~LeafNode() = default;

  /*####################################################################################
   * Public getters
   *##################################################################################*/

  /**
   * @brief Copy a payload in a target record into a given buffer.
   *
   * @param pos the position of a target record.
   * @param out an output buffer that has sufficient capacity.
   * @return the length of the copied payload.
   */
  auto
  CopyPayload(  //
      const size_t pos,
      void* out) const  //
      -> size_t
  {
    const auto meta = meta_array_[pos];
    const auto pay_len = meta.GetPayloadLength();
    memcpy(out, GetPayloadAddr(meta), pay_len);
    return pay_len;
  }

  /**
   * @tparam T a class of a target payload.
   * @param pos the position of a target record.
   * @retval 1st: a key in a target record.
   * @retval 2nd: a payload in a target record.
   */
  template <class T>
  [[nodiscard]] auto
  GetRecord(const size_t pos) const  //
      -> std::pair<Key, T>
  {
    const auto meta = meta_array_[pos];
    return {GetRecordKey(meta), this->template GetPayload<T>(meta)};
  }

  /*####################################################################################
   * Public utilities
   *##################################################################################*/

  /**
   * @brief Get the end position of records for scanning and check it has been finished.
   *
   * @param end_key a pair of a target key and its closed/open-interval flag.
   * @retval 1st: true if this node is end of scanning.
   * @retval 2nd: the end position for scanning.
   */
  [[nodiscard]] auto
  SearchEndPositionFor(const ScanKey& end_key) const  //
      -> std::pair<bool, size_t>
  {
    const auto is_end = IsRightmostOf(end_key);
    size_t end_pos{};
    if (is_end && end_key) {
      const auto& [e_key, e_key_len, e_closed] = *end_key;
      const auto [rc, pos] = this->SearchRecord(e_key);
      end_pos = (rc == kRecordFound && e_closed) ? pos + 1 : pos;
    } else {
      end_pos = rec_count_;
    }

    return {is_end, end_pos};
  }

  /*####################################################################################
   * Public utilities for consolidation
   *##################################################################################*/

  /**
   * @brief Copy a lowest key for consolidation or set an initial used page size for
   * splitting.
   *
   * @param node an original node that has a lowest key (this node for a split-right
   * node).
   * @return an initial offset.
   */
  auto
  CopyLowKeyFrom(const LeafNode* node)  //
      -> size_t
  {
    auto offset = GetBottomOffset();
    const auto meta = (node == this) ? meta_array_[0] : node->meta_;

    // copy the lowest key
    const auto key_len = meta.key_len;
    offset -= key_len;
    memcpy(ShiftAddr(this, offset), node->GetKeyAddr(meta), key_len);
    meta_ = Metadata{offset, key_len, key_len};
    node_size_ += key_len;

    return offset;
  }

 private:
  /*####################################################################################
   * Internal constants
   *##################################################################################*/

  /// a flag for indicating inner nodes.
  static constexpr bool kIsInner = true;

  /*####################################################################################
   * Internal utilities
   *##################################################################################*/

  /**
   * @param end_key a pair of a target key and its closed/open-interval flag.
   * @retval true if this node is a rightmost node for the given key.
   * @retval false otherwise.
   */
  [[nodiscard]] auto
  IsRightmostOf(const ScanKey& end_key) const  //
      -> bool
  {
    if (high_meta_.key_len == 0) return true;  // the rightmost node
    if (!end_key) return false;                // perform full scan

    const auto& high_k = GetRecordKey(high_meta_);
    const auto& [end_k, dummy, closed] = *end_key;
    return Comp{}(end_k, high_k) || (!closed && !Comp{}(high_k, end_k));
  }
};

}  // namespace dbgroup::index::bw_tree::component

#endif  // BW_TREE_DBGROUP_INDEX_BW_TREE_COMPONENT_LEAF_NODE_HPP_
