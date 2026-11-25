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

#ifndef BW_TREE_DBGROUP_INDEX_BW_TREE_COMPONENT_NODE_HEADER_HPP_
#define BW_TREE_DBGROUP_INDEX_BW_TREE_COMPONENT_NODE_HEADER_HPP_

// C++ standard libraries
#include <bit>
#include <cassert>
#include <cstddef>
#include <cstdint>
#include <cstring>
#include <optional>
#include <utility>

// our libraries
#include <dbgroup/constants.hpp>

// local sources
#include "dbgroup/index/bw_tree/component/common.hpp"
#include "dbgroup/index/bw_tree/component/metadata.hpp"
#include "dbgroup/index/bw_tree/component/page_header.hpp"

namespace dbgroup::index::bw_tree::component
{
/**
 * @brief A common base class of leaf/inner nodes in Bw-tree.
 *
 * Nodes use a slotted-page layout: record metadata grows from the top of a
 * page, and records grow from the bottom of a page. A highest key is stored at
 * the end of a page, and the first record (`meta_arr_[0]`) has a lowest key
 * unless this node is leftmost in its level.
 *
 * @tparam Key A target key class.
 * @tparam Comp A comparator class for keys.
 */
template <class Key, class Comp>
class NodeHeader : public PageHeader<Key, Comp>
{
 protected:
  /*##########################################################################*
   * Type aliases
   *##########################################################################*/

  using Header = PageHeader<Key, Comp>;
  using Header::level_;
  using Header::next_;
  using Header::rec_num_;
  using Header::usage_;

 public:
  /*##########################################################################*
   * Public constants
   *##########################################################################*/

  /// @brief Header length in bytes.
  static constexpr size_t kHeaderLen = sizeof(Header) + 2 * sizeof(uint32_t);

  /*##########################################################################*
   * Public constructors and assignment operators
   *##########################################################################*/

  NodeHeader(const NodeHeader&) = delete;
  NodeHeader(NodeHeader&&) = delete;

  auto operator=(const NodeHeader&) -> NodeHeader& = delete;
  auto operator=(NodeHeader&&) -> NodeHeader& = delete;

  /*##########################################################################*
   * Public destructors
   *##########################################################################*/

  ~NodeHeader() = default;

  /*##########################################################################*
   * Public getters/setters
   *##########################################################################*/

  /**
   * @retval true If this node is leftmost in its level.
   * @retval false Otherwise.
   */
  [[nodiscard]]
  constexpr auto
  IsLeftmost() const  //
      -> bool
  {
    return leftmost_;
  }

  /**
   * @return The byte length to be added to a left sibling node by merging.
   */
  [[nodiscard]]
  constexpr auto
  GetNodeDiff() const  //
      -> size_t
  {
    const auto meta = meta_arr_[0];
    return !meta.deleted ? usage_ - meta.key_len  // only the highest will be removed
                         : usage_ - meta.key_len - (kMetaLen + meta.rec_len);
  }

  /**
   * @return The length of a lowest key (zero for leftmost nodes).
   */
  [[nodiscard]]
  constexpr auto
  GetLowKeyLen() const  //
      -> size_t
  {
    return leftmost_ ? 0 : meta_arr_[0].key_len;
  }

  /**
   * @brief Get the lowest key in this node.
   *
   * @return The lowest key.
   * @note This function does not check the existence of a lowest key.
   */
  [[nodiscard]]
  auto
  GetLowKey() const  //
      -> Key
  {
    const auto meta = meta_arr_[0];
    return LoadKey<Key, kNodeLowKey>(GetKeyAddr(meta), meta.key_len);
  }

  /**
   * @return The length of a highest key (zero for rightmost nodes).
   */
  [[nodiscard]]
  constexpr auto
  GetHighKeyLen() const  //
      -> size_t
  {
    return hk_len_;
  }

  /**
   * @return The highest key if it exists.
   */
  [[nodiscard]]
  auto
  GetHighKey() const  //
      -> std::optional<Key>
  {
    if (hk_len_ == 0) return std::nullopt;
    return LoadKey<Key, kNodeHighKey>(GetHighKeyAddr(), hk_len_);
  }

  /**
   * @brief Copy the highest key into a given buffer.
   *
   * @param out An output buffer that has sufficient capacity.
   * @return The length of the copied key (zero for rightmost nodes).
   */
  auto
  CopyHighKeyTo(        //
      void* out) const  //
      -> size_t
  {
    std::memcpy(out, GetHighKeyAddr(), hk_len_);
    return hk_len_;
  }

  /**
   * @brief Copy the lowest key into a given buffer.
   *
   * @param out An output buffer that has sufficient capacity.
   * @return The length of the copied key.
   * @note This function does not check the existence of a lowest key.
   */
  auto
  CopyLowKeyTo(         //
      void* out) const  //
      -> size_t
  {
    const auto meta = meta_arr_[0];
    std::memcpy(out, GetKeyAddr(meta), meta.key_len);
    return meta.key_len;
  }

  /**
   * @param pos The position of a target record.
   * @return A key in a target record.
   */
  [[nodiscard]]
  auto
  GetKey(                      //
      const size_t pos) const  //
      -> Key
  {
    return GetRecordKey(meta_arr_[pos]);
  }

  /**
   * @brief Set a sibling node.
   *
   * @param pid The page ID of the sibling node.
   */
  void
  SetNext(  //
      const PageID pid)
  {
    next_ = pid;
  }

  /*##########################################################################*
   * Public utilities for comparing keys
   *##########################################################################*/

  /**
   * @param key A target key to be compared.
   * @retval true If the lowest key is the same as a given one.
   * @retval false Otherwise.
   */
  [[nodiscard]]
  auto
  HasSameKey(                //
      const Key& key) const  //
      -> bool
  {
    if (leftmost_) return false;

    const auto meta = meta_arr_[0];
    const auto& low_key = LoadKey<Key, kNodeCompKey>(GetKeyAddr(meta), meta.key_len);
    return !kLess(key, low_key) && !kLess(low_key, key);
  }

  /**
   * @brief Check whether a given key is beyond the key range of this node.
   *
   * @param key A target key to be compared.
   * @param closed A flag for indicating closed/open intervals (false checks
   * keys just less than a given key).
   * @retval true If a given key is greater than or equal to (or greater than
   * for open intervals) the highest key.
   * @retval false Otherwise.
   */
  [[nodiscard]]
  auto
  IsInSibling(  //
      const Key& key,
      const bool closed) const  //
      -> bool
  {
    if (hk_len_ == 0) return false;

    const auto& high_key = LoadKey<Key, kNodeCompKey>(GetHighKeyAddr(), hk_len_);
    return closed ? !kLess(key, high_key) : kLess(high_key, key);
  }

  /*##########################################################################*
   * Public utilities
   *##########################################################################*/

  /**
   * @brief Get the position of a specified key by using binary search.
   *
   * If there is no specified key in this node, this returns the minimum
   * position that is greater than the specified key.
   *
   * @param key A target key.
   * @return The pair of record's existence and the searched position.
   * @note This function assumes that the given key must be in the range of
   * this node. If the given key is greater than the highest key of this node,
   * this function will return incorrect results.
   */
  [[nodiscard]]
  auto
  SearchRecord(              //
      const Key& key) const  //
      -> std::pair<ReturnCode, size_t>
  {
    // the leftmost record in the leftmost inner node does not have a key
    auto begin_pos = static_cast<int64_t>(level_ > 0 && leftmost_);
    auto end_pos = static_cast<int64_t>(rec_num_) - 1;
    while (begin_pos <= end_pos) {
      const auto pos = static_cast<size_t>(begin_pos + end_pos) >> 1UL;
      const auto& index_key = GetRecordKey(meta_arr_[pos]);

      if (kLess(key, index_key)) {  // a target key is in a left side
        end_pos = static_cast<int64_t>(pos) - 1;
      } else if (kLess(index_key, key)) {  // a target key is in a right side
        begin_pos = static_cast<int64_t>(pos) + 1;
      } else {  // find an equivalent key
        // a logically deleted record only remains as a lowest key
        return {meta_arr_[pos].deleted ? kRecordNotFound : kRecordFound, pos};
      }
    }

    return {kRecordNotFound, static_cast<size_t>(begin_pos)};
  }

  /*##########################################################################*
   * Public utilities for consolidation
   *##########################################################################*/

  /**
   * @brief Copy a highest key from a given node.
   *
   * This function must be called before copying records because a highest key
   * is stored at the end of a page.
   *
   * @param node An original node that has a highest key.
   */
  void
  CopyHighKeyFrom(  //
      const NodeHeader* node)
  {
    assert(offset_ == page_size_);

    next_ = node->next_;
    SetHighKey(node->GetHighKeyAddr(), node->hk_len_);
  }

  /**
   * @brief Reserve the space for a highest key that is determined after copying
   * records (i.e., a split-left node).
   *
   */
  void
  ReserveHighKey()
  {
    assert(offset_ == page_size_);

    offset_ = page_size_ - kMaxKeyLen;
  }

  /**
   * @brief Set the lowest key of a given node as a highest key in this node.
   *
   * @param r_node A split-right node.
   * @note A highest key region must be reserved by `ReserveHighKey`.
   */
  void
  CopyHighKeyFromLowKeyOf(  //
      const NodeHeader* r_node)
  {
    const auto meta = r_node->meta_arr_[0];
    hk_len_ = meta.key_len;
    std::memcpy(GetHighKeyAddr(), r_node->GetKeyAddr(meta), meta.key_len);
    usage_ += meta.key_len;
  }

  /**
   * @brief Copy the lowest record of a base node as the lowest key of a new
   * node.
   *
   * The lowest key of a non-leftmost node must remain even if it has been
   * logically deleted, so this function copies the record as is.
   *
   * @param node An empty target base node.
   * @param orig_node An original base node.
   */
  static void
  CopyLowestKeyFromBase(  //
      NodeHeader* node,
      const NodeHeader* orig_node)
  {
    const auto meta = orig_node->meta_arr_[0];
    CopyLowestKey(node, orig_node->GetKeyAddr(meta), meta);
  }

  /**
   * @brief Copy a delta record as the lowest key of a new node.
   *
   * The lowest key of a non-leftmost node must remain even if it has been
   * logically deleted, so a delete-delta record is copied as a logically
   * deleted record.
   *
   * @tparam DeltaT A class of delta records.
   * @param node An empty target base node.
   * @param rec An original delta record.
   */
  template <class DeltaT>
  static void
  CopyLowestKeyFromDelta(  //
      NodeHeader* node,
      const DeltaT* rec)
  {
    auto meta = rec->GetRecordMeta();
    if (rec->GetDeltaType() == kDelete) {
      constexpr bool kDeleted = true;
      meta = Metadata{kDeleted, 0, meta.key_len, meta.key_len};
    }
    CopyLowestKey(node, rec->GetRecordAddr(), meta);
  }

  /**
   * @brief Copy a live record from a base node.
   *
   * A logically deleted record is physically removed (i.e., not copied).
   *
   * @tparam NodeT A class of nodes.
   * @param node A target base node.
   * @param orig_node An original base node.
   * @param pos The position of a target record.
   * @param r_node A split-right node for switching.
   */
  template <class NodeT>
  static void
  CopyRecordFrom(  //
      NodeT*& node,
      const NodeHeader* orig_node,
      const size_t pos,
      NodeT*& r_node)
  {
    const auto meta = orig_node->meta_arr_[pos];
    if (meta.deleted) return;
    CopyRecord(node, orig_node->GetKeyAddr(meta), meta, r_node);
  }

  /**
   * @brief Copy a live record from a delta record.
   *
   * A delete-delta record is physically removed (i.e., not copied).
   *
   * @tparam NodeT A class of nodes.
   * @tparam DeltaT A class of delta records.
   * @param node A target base node.
   * @param rec An original delta record.
   * @param r_node A split-right node for switching.
   */
  template <class NodeT, class DeltaT>
  static void
  CopyRecordFrom(  //
      NodeT*& node,
      const DeltaT* rec,
      NodeT*& r_node)
  {
    if (rec->GetDeltaType() == kDelete) return;

    // the target record is insert/modify delta
    CopyRecord(node, rec->GetRecordAddr(), rec->GetRecordMeta(), r_node);
  }

// disabled until updating to the latest page layout
#if 0  // NOLINT(readability-avoid-unconditional-preprocessor-if)
  /*##########################################################################*
   * Public bulkload API
   *##########################################################################*/

  /**
   * @brief Create a node with the maximum number of records for bulkloading.
   *
   * @tparam Entry A container of a key/payload pair.
   * @param iter The begin position of target records.
   * @param iter_end The end position of target records.
   * @param prev_node A left sibling node.
   * @param this_pid The logical ID of a this node.
   * @param nodes The container of constructed nodes.
   * @param is_inner A flag for indicating inner nodes.
   * @param page_size The page size of nodes.
   */
  template <class Entry>
  void
  Bulkload(  //
      BulkIter<Entry>& iter,
      const BulkIter<Entry>& iter_end,
      NodeHeader* prev_node,
      PageID this_pid,
      std::vector<NodeEntry>& nodes,
      const bool is_inner,
      const size_t page_size)
  {
    using Payload = std::tuple_element_t<1, Entry>;

    constexpr auto kMaxKeyLen = (IsVarLenData<Key>()) ? kMaxVarDataSize : sizeof(Key);
    const size_t is_leaf = (!is_inner) ? 0 : 1;
    const auto& [leftmost_key, leftmost_key_len] = ParseKey(*iter);

    // extract and insert entries into this node
    const auto capacity = page_size * 9 / 10;  // leave free space for later modifications
    auto offset = page_size - kMaxKeyLen;      // reserve the space for a highest key
    auto node_size = kHeaderLen + kMaxKeyLen + is_leaf * kMaxKeyLen;
    for (; iter < iter_end; ++iter) {
      const auto& [key, payload, key_len, pay_len] = ParseEntry(*iter);
      const auto rec_len = key_len + sizeof(Payload);
      const auto total_len = rec_len + kMetaLen;

      // check whether the node has sufficient space
      node_size += total_len;
      if (node_size > capacity) break;

      // insert an entry into this node
      offset = SetPayload(offset, payload);
      offset = SetKey(offset, key, key_len);
      meta_array_[rec_count_++] = Metadata{offset, key_len, rec_len};
      node_size_ += total_len;
    }

    // set a lowest key
    meta_ = meta_array_[0];
    meta_.rec_len = meta_.key_len;
    node_size_ += is_leaf * meta_.key_len;

    // link the sibling nodes if exist
    if (prev_node) {
      prev_node->LinkNext(this_pid, this, page_size);
    }

    nodes.emplace_back(leftmost_key, this_pid, leftmost_key_len);
  }

  /**
   * @brief Link border nodes between partial trees.
   *
   * @tparam MappingTable A class for representing mapping tables.
   * @param left_pid The page ID of a highest border node in a left tree.
   * @param right_pid The page ID of a highest border node in a right tree.
   * @param m_table A mapping table to resolve page IDs.
   * @param page_size The page size of nodes.
   */
  template <class MappingTable>
  static void
  LinkVerticalBorderNodes(  //
      PageID left_pid,
      PageID right_pid,
      const MappingTable& m_table,
      const size_t page_size)
  {
    if (left_pid == kNullPtr) return;

    while (true) {
      auto* left_node = m_table.template Load<NodeHeader>(left_pid);
      auto* right_node = m_table.template Load<NodeHeader>(right_pid);

      left_node->LinkNext(right_pid, right_node, page_size);
      if (left_node->is_inner_ == kLeaf) return;  // all the border nodes are linked

      // go down to the lower level
      right_pid = right_node->template GetPayload<PageID>(right_node->meta_array_[0]);
      left_pid =
          left_node->template GetPayload<PageID>(left_node->meta_array_[left_node->rec_count_ - 1]);
    }
  }

  /**
   * @brief Remove the leftmost keys from the leftmost nodes.
   *
   * @tparam MappingTable A class for representing mapping tables.
   * @param pid The logical ID of a root node.
   * @param m_table A mapping table to resolve page IDs.
   * @param page_size The page size of nodes.
   */
  template <class MappingTable>
  static void
  RemoveLeftmostKeys(  //
      PageID pid,
      const MappingTable& m_table,
      const size_t page_size)
  {
    while (true) {
      // remove the lowest key
      auto* node = m_table.template Load<NodeHeader>(pid);
      node->meta_ = Metadata{page_size, 0, 0};
      if (node->is_inner_ == kLeaf) return;

      // remove the leftmost key in a record region of an inner node
      const auto meta = node->meta_array_[0];
      const auto key_len = meta.key_len;
      const size_t rec_len = meta.rec_len - key_len;
      node->meta_array_[0] = Metadata{meta.offset + key_len, 0, rec_len};

      // go down to the lower level
      pid = node->template GetPayload<PageID>(node->meta_array_[0]);
    }
  }

  /**
   * @brief Link this node and a right sibling node.
   *
   * @param right_pid The page ID of a right sibling node.
   * @param right_node The right sibling node.
   * @param page_size The page size of nodes.
   */
  void
  LinkNext(  //
      const PageID right_pid,
      NodeHeader* right_node,
      const size_t page_size)
  {
    // set a sibling link
    next_ = right_pid;

    // copy the lowest key in the right node as a highest key in this node
    const auto low_meta = right_node->meta_;
    const auto key_len = low_meta.key_len;
    const auto offset = page_size - key_len;
    std::memcpy(ShiftAddr(this, offset), right_node->GetKeyAddr(low_meta), key_len);
    high_meta_ = Metadata{offset, key_len, key_len};
    node_size_ += key_len;
  }
#endif

 protected:
  /*##########################################################################*
   * Internal constants
   *##########################################################################*/

  /// @brief The maximum length of keys.
  static constexpr size_t kMaxKeyLen = IsVarLenData<Key>() ? kMaxVarDataSize : sizeof(Key);

  /// @brief The length of child pointers.
  static constexpr size_t kPtrLen = sizeof(PageID);

  /// @brief The length of record metadata.
  static constexpr size_t kMetaLen = sizeof(Metadata);

  /// @brief A comparator for keys.
  static constexpr Comp kLess{};

  /*##########################################################################*
   * Internal constructors
   *##########################################################################*/

  /**
   * @brief Construct an empty node.
   *
   * @param page_size The page size of this node.
   * @param level The level where this node is.
   * @param leftmost A flag for indicating leftmost nodes.
   */
  constexpr NodeHeader(  //
      const size_t page_size,
      const size_t level,
      const bool leftmost)
      : Header{level, kNotDelta}
      , page_size_{static_cast<uint32_t>(page_size)}
      , offset_{static_cast<uint32_t>(page_size)}
      , leftmost_{static_cast<uint32_t>(leftmost)}
  {
    static_assert(sizeof(NodeHeader) == kHeaderLen);
  }

  /*##########################################################################*
   * Internal getters/setters
   *##########################################################################*/

  /**
   * @param meta Metadata of a corresponding record.
   * @return An address of a target key.
   */
  [[nodiscard]]
  constexpr auto
  GetKeyAddr(                     //
      const Metadata meta) const  //
      -> const void*
  {
    return ShiftAddr(this, meta.offset);
  }

  /**
   * @param meta Metadata of a corresponding record.
   * @return An address of a target payload.
   */
  [[nodiscard]]
  constexpr auto
  GetPayloadAddr(                 //
      const Metadata meta) const  //
      -> const void*
  {
    return ShiftAddr(this, meta.offset + meta.key_len);
  }

  /**
   * @return An address of a highest key.
   */
  [[nodiscard]]
  constexpr auto
  GetHighKeyAddr()  //
      -> void*
  {
    return ShiftAddr(this, page_size_ - hk_len_);
  }

  /**
   * @return An address of a highest key.
   */
  [[nodiscard]]
  constexpr auto
  GetHighKeyAddr() const  //
      -> const void*
  {
    return ShiftAddr(this, page_size_ - hk_len_);
  }

  /**
   * @param meta Metadata of a corresponding record.
   * @return A target key.
   * @note For variable-length keys, the returned key refers to a thread-local
   * buffer.
   */
  [[nodiscard]]
  auto
  GetRecordKey(                   //
      const Metadata meta) const  //
      -> Key
  {
    return LoadKey<Key, kNodeRecKey>(GetKeyAddr(meta), meta.key_len);
  }

  /**
   * @tparam T A class of a target payload.
   * @param meta Metadata of a corresponding record.
   * @return A target payload.
   */
  template <class T>
  [[nodiscard]]
  auto
  GetPayload(                     //
      const Metadata meta) const  //
      -> T
  {
    T payload;
    std::memcpy(std::bit_cast<void*>(&payload), GetPayloadAddr(meta), sizeof(T));
    return payload;
  }

  /**
   * @brief Set a highest key at the end of this page.
   *
   * @param key_addr The address of a highest key.
   * @param key_len The length of a highest key.
   */
  void
  SetHighKey(  //
      const void* key_addr,
      const size_t key_len)
  {
    hk_len_ = key_len;
    offset_ = page_size_ - key_len;
    std::memcpy(GetHighKeyAddr(), key_addr, key_len);
    usage_ += key_len;
  }

  /**
   * @brief Add a record into the bottom of a record block.
   *
   * @tparam T A class of payloads.
   * @param key A target key (ignored if `key_len` is zero).
   * @param key_len The length of a target key.
   * @param payload A target payload.
   */
  template <class T>
  void
  AddRecord(  //
      const Key& key,
      const size_t key_len,
      const T& payload)
  {
    const auto rec_len = key_len + sizeof(T);
    offset_ -= rec_len;
    if (key_len > 0) {
      StoreKey(ShiftAddr(this, offset_), key, key_len);
    }
    std::memcpy(ShiftAddr(this, offset_ + key_len), std::bit_cast<const void*>(&payload),
                sizeof(T));
    meta_arr_[rec_num_++] = Metadata{offset_, key_len, rec_len};
    usage_ += kMetaLen + rec_len;
  }

  /*##########################################################################*
   * Internal member variables
   *##########################################################################*/

  /// @brief The page size of this node.
  uint32_t page_size_ : 17 {};

  /// @brief The length of a highest key (stored at the end of a page).
  uint32_t hk_len_ : 15 {};

  /// @brief The bottom offset of a record block.
  uint32_t offset_ : 17 {};

  /// @brief A flag for indicating the leftmost node in its level.
  uint32_t leftmost_ : 1 {};

  /// @brief A reserved region.
  uint32_t : 14;

  /// @brief An actual data block (it starts with record metadata).
  Metadata meta_arr_[0];

 private:
  /*##########################################################################*
   * Internal utilities
   *##########################################################################*/

  /**
   * @brief Copy a record into an empty node as its lowest key.
   *
   * @param node An empty target base node.
   * @param src The address of a source record.
   * @param meta Metadata of a source record.
   */
  static void
  CopyLowestKey(  //
      NodeHeader* node,
      const void* src,
      const Metadata meta)
  {
    assert(node->rec_num_ == 0);
    NodeHeader* no_split = nullptr;
    CopyRecord(node, src, meta, no_split);
  }

  /**
   * @brief Copy a record into a given node.
   *
   * If a split-right node is given and the current node is more than half full,
   * this function switches to the split-right node before copying the record.
   *
   * @tparam NodeT A class of nodes.
   * @param node A target base node.
   * @param src The address of a source record.
   * @param meta Metadata of a source record.
   * @param r_node A split-right node for switching.
   */
  template <class NodeT>
  static void
  CopyRecord(  //
      NodeT*& node,
      const void* src,
      const Metadata meta,
      NodeT*& r_node)
  {
    const auto rec_len = meta.rec_len;
    NodeHeader* dest = node;
    if (r_node && dest->usage_ > (dest->page_size_ - kHeaderLen) / 2) {
      // switch to the split-right node
      node = r_node;
      r_node = nullptr;
      dest = node;
    }

    // copy a record into the bottom of a record block
    dest->offset_ -= rec_len;
    std::memcpy(ShiftAddr(dest, dest->offset_), src, rec_len);
    dest->meta_arr_[dest->rec_num_++] =
        Metadata{static_cast<bool>(meta.deleted), dest->offset_, meta.key_len, rec_len};
    dest->usage_ += kMetaLen + rec_len;
  }
};

}  // namespace dbgroup::index::bw_tree::component

#endif  // BW_TREE_DBGROUP_INDEX_BW_TREE_COMPONENT_NODE_HEADER_HPP_
