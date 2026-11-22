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
#include <cstddef>
#include <cstdint>
#include <cstring>
#include <functional>
#include <memory>
#include <tuple>
#include <utility>
#include <vector>

// our libraries
#include <dbgroup/memory/utility.hpp>

// local sources
#include "dbgroup/index/bw_tree/component/common.hpp"
#include "dbgroup/index/bw_tree/component/metadata.hpp"
#include "dbgroup/index/bw_tree/component/page_header.hpp"

namespace dbgroup::index::bw_tree::component
{
/**
 * @brief A common base class of leaf/inner nodes in Bw-tree.
 *
 * NOTE: nodes fill their pages from bottom to top (i.e., records are stored in the
 * reverse order from the end of a page).
 *
 * @tparam Key a target key class.
 * @tparam Comp a comparator class for keys.
 */
template <class Key, class Comp>
class NodeHeader : public PageHeader<Key, Comp>
{
 protected:
  /*####################################################################################
   * Type aliases
   *##################################################################################*/

  using Header = PageHeader<Key, Comp>;
  using Header::GetKeyAddr;
  using Header::GetPayload;
  using Header::GetPayloadAddr;
  using Header::high_meta_;
  using Header::is_inner_;
  using Header::kMetaLen;
  using Header::kPtrLen;
  using Header::meta_;
  using Header::next_;
  using Header::node_size_;
  using Header::rec_count_;
  using typename Header::KeyWOPtr;

 public:
  /*####################################################################################
   * Public type aliases
   *##################################################################################*/

  template <class Entry>
  using BulkIter = typename std::vector<Entry>::const_iterator;
  using NodeEntry = std::tuple<Key, PageID, size_t>;

  /*####################################################################################
   * Public constructors and assignment operators
   *##################################################################################*/

  NodeHeader(const NodeHeader&) = delete;
  NodeHeader(NodeHeader&&) = delete;

  auto operator=(const NodeHeader&) -> NodeHeader& = delete;
  auto operator=(NodeHeader&&) -> NodeHeader& = delete;

  /*####################################################################################
   * Public destructors
   *##################################################################################*/

  ~NodeHeader() = default;

  /*####################################################################################
   * Public getters/setters
   *##################################################################################*/

  /**
   * @return the byte length to be modified by SMOs.
   */
  [[nodiscard]] constexpr auto
  GetNodeDiff() const  //
      -> size_t
  {
    const auto is_leaf = static_cast<size_t>(!static_cast<bool>(is_inner_));
    return node_size_ - kHeaderLen - meta_.key_len * (1 + is_leaf);
  }

  /**
   * @return The length of a lowest key.
   */
  [[nodiscard]] constexpr auto
  GetLowKeyLen() const  //
      -> size_t
  {
    return meta_.key_len;
  }

  /**
   * @brief Get the lowest key in this node.
   *
   * NOTE: this function does not check the existence of a lowest key.
   *
   * @return the lowest key.
   */
  [[nodiscard]] auto
  GetLowKey() const  //
      -> Key
  {
    Key key;
    if constexpr (IsVarLenData<Key>()) {
      thread_local const std::unique_ptr<KeyWOPtr, std::function<void(void*)>>  //
          tls_key{::dbgroup::memory::Allocate<KeyWOPtr>(kMaxVarDataSize),
                  ::dbgroup::memory::Release<KeyWOPtr>};

      key = tls_key.get();
      memcpy(key, GetKeyAddr(meta_), meta_.key_len);
    } else {
      memcpy(std::bit_cast<void*>(&key), GetKeyAddr(meta_), sizeof(Key));
    }
    return key;
  }

  /**
   * @param pos the position of a target record.
   * @return a key in a target record.
   */
  [[nodiscard]] auto
  GetKey(const size_t pos) const  //
      -> Key
  {
    return GetRecordKey(meta_array_[pos]);
  }

  /**
   * @brief Set the size of this node for scanning.
   *
   * @param page_size the page size of this node.
   */
  void
  SetNodeSizeForScan(const size_t page_size)
  {
    node_size_ = 2 * page_size;
  }

  /**
   * @brief Set a sibling node.
   *
   * @param pid the page ID of the sibling node.
   */
  void
  SetNext(const PageID pid)
  {
    next_ = pid;
  }

  /*####################################################################################
   * Public utilities
   *##################################################################################*/

  /**
   * @brief Get the position of a specified key by using binary search.
   *
   * If there is no specified key in this node, this returns the minimum position that
   * is greater than the specified key.
   *
   * NOTE: This function assumes that the given key must be in the range of this node.
   * If the given key is greater than the highest key of this node, this function will
   * returns incorrect results.
   *
   * @param key a target key.
   * @return the pair of record's existence and the searched position.
   */
  [[nodiscard]] auto
  SearchRecord(const Key& key) const  //
      -> std::pair<DeltaRC, size_t>
  {
    // the leftmost record in the leftmost inner node does not have a key
    auto begin_pos = static_cast<int64_t>(is_inner_ & static_cast<size_t>(meta_.key_len == 0));
    auto end_pos = static_cast<int64_t>(rec_count_) - 1;
    while (begin_pos <= end_pos) {
      const auto pos = static_cast<size_t>(begin_pos + end_pos) >> 1UL;
      const auto& index_key = GetRecordKey(meta_array_[pos]);

      if (Comp{}(key, index_key)) {  // a target key is in a left side
        end_pos = static_cast<int64_t>(pos) - 1;
      } else if (Comp{}(index_key, key)) {  // a target key is in a right side
        begin_pos = static_cast<int64_t>(pos) + 1;
      } else {  // find an equivalent key
        return {kRecordFound, pos};
      }
    }

    return {kRecordNotFound, static_cast<size_t>(begin_pos)};
  }

  /*####################################################################################
   * Public utilities for consolidation
   *##################################################################################*/

  /**
   * @brief Copy a highest key from a given consolidated node.
   *
   * @param node an original node that has a highest key.
   * @param offset an offset to the bottom of free space.
   * @param is_split_left a flag for indicating this node is a split-left one.
   */
  void
  CopyHighKeyFrom(  //
      const NodeHeader* node,
      size_t offset,
      const bool is_split_left = false)
  {
    // prepare a node that has the highest key, and copy the next logical ID
    const auto meta = (is_split_left) ? node->meta_array_[0] : node->high_meta_;
    next_ = node->next_;

    // copy the highest key
    const auto key_len = meta.key_len;
    offset -= key_len;
    memcpy(ShiftAddr(this, offset), node->GetKeyAddr(meta), key_len);
    high_meta_ = Metadata{offset, key_len, key_len};
    node_size_ += key_len;
  }

  /**
   * @brief Copy a record from a base node.
   *
   * @tparam NodeT a class of nodes.
   * @param node a target base node.
   * @param orig_node an original base node.
   * @param pos the position of a target record.
   * @param offset an offset to the bottom of free space.
   * @param r_node a split-right node for switching.
   * @param page_size the page size of nodes.
   * @return an offset to the copied record.
   */
  template <class NodeT>
  static auto
  CopyRecordFrom(  //
      NodeT*& node,
      const NodeHeader* orig_node,
      const size_t pos,
      const size_t offset,
      NodeT*& r_node,
      const size_t page_size)  //
      -> size_t
  {
    const auto meta = orig_node->meta_array_[pos];
    return CopyRecord(node, orig_node->GetKeyAddr(meta), meta, offset, r_node, page_size);
  }

  /**
   * @brief Copy a record from a delta record.
   *
   * @tparam NodeT a class of nodes.
   * @param node a target base node.
   * @param rec an original delta record.
   * @param offset an offset to the bottom of free space.
   * @param r_node a split-right node for switching.
   * @param page_size the page size of nodes.
   * @return an offset to the copied record.
   */
  template <class NodeT>
  static auto
  CopyRecordFrom(  //
      NodeT*& node,
      const Header* rec,
      const size_t offset,
      NodeT*& r_node,
      const size_t page_size)  //
      -> size_t
  {
    if (rec->delta_type_ == kDelete) return offset;

    // the target record is insert/modify delta
    const auto meta = rec->meta_;
    return CopyRecord(node, rec->GetKeyAddr(meta), meta, offset, r_node, page_size);
  }

  /*####################################################################################
   * Public bulkload API
   *##################################################################################*/

  /**
   * @brief Create a node with the maximum number of records for bulkloading.
   *
   * @tparam Entry a container of a key/payload pair.
   * @param iter the begin position of target records.
   * @param iter_end the end position of target records.
   * @param prev_node a left sibling node.
   * @param this_pid the logical ID of a this node.
   * @param nodes the container of construcred nodes.
   * @param is_inner a flag for indicating inner nodes.
   * @param page_size the page size of nodes.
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
    if (prev_node != nullptr) {
      prev_node->LinkNext(this_pid, this, page_size);
    }

    nodes.emplace_back(leftmost_key, this_pid, leftmost_key_len);
  }

  /**
   * @brief Link border nodes between partial trees.
   *
   * @tparam MappingTable a class for representing mapping tables.
   * @param left_pid the page ID of a highest border node in a left tree.
   * @param right_pid the page ID of a highest border node in a right tree.
   * @param m_table a mapping table to resolve page IDs.
   * @param page_size the page size of nodes.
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
   * @tparam MappingTable a class for representing mapping tables.
   * @param pid the logical ID of a root node.
   * @param m_table a mapping table to resolve page IDs.
   * @param page_size the page size of nodes.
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

 protected:
  /*####################################################################################
   * Internal constants
   *##################################################################################*/

  /// Header length in bytes.
  static constexpr size_t kHeaderLen = sizeof(Header);

  /*####################################################################################
   * Internal constructors
   *##################################################################################*/

  /**
   * @brief Construct an empty node.
   *
   * @param is_inner a flag for indicating inner nodes.
   * @param page_size the page size of this node.
   */
  constexpr NodeHeader(  //
      const bool is_inner,
      const size_t page_size)
      : Header{is_inner, kNotDelta, kHeaderLen, Metadata{page_size, 0, 0},
               Metadata{page_size, 0, 0}}
  {
    static_assert(sizeof(NodeHeader) == kHeaderLen);
  }

  /*####################################################################################
   * Internal getters/setters
   *##################################################################################*/

  /**
   * @return the offset to the bottom of used space in a record region.
   */
  [[nodiscard]] constexpr auto
  GetBottomOffset() const  //
      -> size_t
  {
    // an empty node has a highest key metadata that indicates the end of a page
    return (rec_count_ > 0) ? meta_array_[rec_count_ - 1].offset : high_meta_.offset;
  }

  /**
   * @param meta metadata of a corresponding record.
   * @return a target key.
   * @note For variable-length keys, the returned key refers to a thread-local buffer.
   */
  [[nodiscard]] auto
  GetRecordKey(const Metadata meta) const  //
      -> Key
  {
    Key key;
    if constexpr (IsVarLenData<Key>()) {
      thread_local const std::unique_ptr<KeyWOPtr, std::function<void(void*)>>  //
          tls_key{::dbgroup::memory::Allocate<KeyWOPtr>(kMaxVarDataSize),
                  ::dbgroup::memory::Release<KeyWOPtr>};

      key = tls_key.get();
      memcpy(key, GetKeyAddr(meta), meta.key_len);
    } else {
      memcpy(std::bit_cast<void*>(&key), GetKeyAddr(meta), sizeof(Key));
    }
    return key;
  }

  /**
   * @brief Set a target key directly.
   *
   * @tparam T a class of keys.
   * @param offset an offset to the bottom of free space.
   * @param key a target key to be set.
   * @param key_len the length of a target key.
   * @return an offset to the set key.
   */
  template <class T>
  auto
  SetKey(  //
      size_t offset,
      const T& key,
      const size_t key_len)  //
      -> size_t
  {
    offset -= key_len;
    if constexpr (IsVarLenData<T>()) {
      memcpy(ShiftAddr(this, offset), key, key_len);
    } else {
      memcpy(ShiftAddr(this, offset), &key, key_len);
    }
    return offset;
  }

  /**
   * @brief Set a target payload directly.
   *
   * @tparam T a class of payloads.
   * @param offset an offset to the bottom of free space.
   * @param payload a target payload to be set.
   * @return an offset to the set payload.
   */
  template <class T>
  auto
  SetPayload(  //
      size_t offset,
      const T& payload)  //
      -> size_t
  {
    offset -= sizeof(T);
    memcpy(ShiftAddr(this, offset), &payload, sizeof(T));
    return offset;
  }

  /*####################################################################################
   * Internal utilities for accessing other pages
   *##################################################################################*/

  /**
   * @param page a target page.
   * @return metadata of a lowest key (base nodes) or a record (delta records).
   */
  [[nodiscard]] static constexpr auto
  GetMetaOf(const Header* page)  //
      -> Metadata
  {
    return page->meta_;
  }

  /**
   * @param page a target page.
   * @param meta metadata of a corresponding record.
   * @return an address of a target key in a given page.
   */
  [[nodiscard]] static constexpr auto
  GetKeyAddrOf(  //
      const Header* page,
      const Metadata meta)  //
      -> void*
  {
    return page->GetKeyAddr(meta);
  }

  /**
   * @tparam T a class of a target payload.
   * @param page a target page.
   * @param meta metadata of a corresponding record.
   * @return a target payload in a given page.
   */
  template <class T>
  [[nodiscard]] static auto
  GetPayloadOf(  //
      const Header* page,
      const Metadata meta)  //
      -> T
  {
    return page->template GetPayload<T>(meta);
  }

  /*####################################################################################
   * Internal member variables
   *##################################################################################*/

  /// an actual data block (it starts with record metadata).
  Metadata meta_array_[0];

 private:
  /*####################################################################################
   * Internal utilities
   *##################################################################################*/

  /**
   * @brief Copy a record into a given node.
   *
   * @tparam NodeT a class of nodes.
   * @param node a target base node.
   * @param src the address of a source record.
   * @param meta metadata of a source record.
   * @param offset an offset to the bottom of free space.
   * @param r_node a split-right node for switching.
   * @param page_size the page size of nodes.
   * @return an offset to the copied record.
   */
  template <class NodeT>
  static auto
  CopyRecord(  //
      NodeT*& node,
      const void* src,
      const Metadata meta,
      size_t offset,
      NodeT*& r_node,
      const size_t page_size)  //
      -> size_t
  {
    const auto rec_len = meta.rec_len;

    // copy a record from the given node
    NodeHeader* dest = node;
    offset -= rec_len;
    memcpy(ShiftAddr(dest, offset), src, rec_len);
    dest->meta_array_[dest->rec_count_++] = Metadata{offset, meta.key_len, rec_len};
    dest->node_size_ += kMetaLen + rec_len;

    if (r_node != nullptr && dest->node_size_ > (page_size - kHeaderLen) / 2) {
      // switch to the split-right node
      node = r_node;
      r_node = nullptr;
      offset = page_size;
    }

    return offset;
  }

  /**
   * @brief Link this node and a right sibling node.
   *
   * @param right_pid the page ID of a right sibling node.
   * @param right_node the right sibling node.
   * @param page_size the page size of nodes.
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
    memcpy(ShiftAddr(this, offset), right_node->GetKeyAddr(low_meta), key_len);
    high_meta_ = Metadata{offset, key_len, key_len};
    node_size_ += key_len;
  }
};

}  // namespace dbgroup::index::bw_tree::component

#endif  // BW_TREE_DBGROUP_INDEX_BW_TREE_COMPONENT_NODE_HEADER_HPP_
