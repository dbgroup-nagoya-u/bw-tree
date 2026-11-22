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

#ifndef BW_TREE_DBGROUP_INDEX_BW_TREE_COMPONENT_DELTA_RECORD_HPP_
#define BW_TREE_DBGROUP_INDEX_BW_TREE_COMPONENT_DELTA_RECORD_HPP_

// C++ standard libraries
#include <algorithm>
#include <array>
#include <atomic>
#include <bit>
#include <cstddef>
#include <cstdint>
#include <cstring>
#include <thread>
#include <utility>

// our libraries
#include <dbgroup/lock/utility.hpp>

// local sources
#include "dbgroup/index/bw_tree/component/common.hpp"
#include "dbgroup/index/bw_tree/component/metadata.hpp"
#include "dbgroup/index/bw_tree/component/node_header.hpp"
#include "dbgroup/index/bw_tree/component/page_header.hpp"

namespace dbgroup::index::bw_tree::component
{
/**
 * @brief A class for representing delta records in Bw-tree.
 *
 * NOTE: this class fills a page from top to bottom (key => payload => highest key),
 * and each delta record has a variable length (see `GetDeltaSize` functions).
 *
 * @tparam Key a target key class.
 * @tparam Comp a comparator class for keys.
 */
template <class Key_t, class Comp_t>
class DeltaRecord : public PageHeader<Key_t, Comp_t>
{
 public:
  /*####################################################################################
   * Type aliases
   *##################################################################################*/

  using Key = Key_t;
  using Comp = Comp_t;
  using Header = PageHeader<Key, Comp>;
  using Node = NodeHeader<Key, Comp>;

 private:
  using Header::delta_type_;
  using Header::next_;
  using Header::rec_num_;
  using Header::usage_;

 public:
  /*####################################################################################
   * Public classes
   *##################################################################################*/

  /**
   * @brief A class to sort delta records.
   *
   */
  struct Record {
    Key key;
    const DeltaRecord* ptr;
  };

  /*####################################################################################
   * Public constants
   *##################################################################################*/

  /// Header length in bytes.
  static constexpr size_t kHeaderLen = sizeof(Header) + 2 * sizeof(Metadata);

  /*####################################################################################
   * Public constructors for inserting/deleting records in leaf nodes
   *##################################################################################*/

  /**
   * @brief Construct a new delta record for inserting/modifying a record.
   *
   * @param delta_type an insert or modify delta.
   * @param key a key to be inserted.
   * @param key_len the length of a key.
   * @param payload the address of a payload to be inserted.
   * @param pay_len the length of a payload.
   * @note The page of this record must have `GetDeltaSize(key_len, pay_len)` bytes.
   */
  DeltaRecord(  //
      const DeltaType delta_type,
      const Key& key,
      const size_t key_len,
      const void* payload,
      const size_t pay_len)
      : Header{kLeafLevel, delta_type}
      , meta_{kHeaderLen, key_len, key_len + pay_len}
  {
    StoreKey(ShiftAddr(this, kHeaderLen), key, key_len);
    memcpy(ShiftAddr(this, kHeaderLen + key_len), payload, pay_len);
  }

  /**
   * @brief Construct a new delta record for deleting a record.
   *
   * @param key a key to be deleted.
   * @param key_len the length of a key.
   * @note The page of this record must have `GetDeltaSize(key_len, 0)` bytes.
   */
  DeltaRecord(  //
      const Key& key,
      const size_t key_len)
      : Header{kLeafLevel, kDelete}
      , meta_{kHeaderLen, key_len, key_len}
  {
    StoreKey(ShiftAddr(this, kHeaderLen), key, key_len);
  }

  /*####################################################################################
   * Public constructors for performing SMOs
   *##################################################################################*/

  /**
   * @brief Construct a new delta record for insert-entry/merging a node.
   *
   * @param d_type a insert-entry or merge delta.
   * @param r_node a split/merged right node.
   * @param r_pid the page ID of a split/merged right node.
   * @note The page of this record must have `GetDeltaSize(r_node)` bytes.
   */
  DeltaRecord(  //
      const DeltaType d_type,
      const Node* r_node,
      const PageID r_pid)
      : Header{r_node->GetLevel() + static_cast<size_t>(d_type == kInsert), d_type}
  {
    // copy a lowest key
    const auto low_len = r_node->GetLowKeyLen();
    meta_ = Metadata{kHeaderLen, low_len, low_len + kPtrLen};
    if (low_len > 0) {
      StoreKey(ShiftAddr(this, kHeaderLen), r_node->GetLowKey(), low_len);
    }

    // set a sibling node
    const auto offset = kHeaderLen + low_len;
    memcpy(ShiftAddr(this, offset), &r_pid, kPtrLen);

    // copy a highest key
    SetHighKey(offset + kPtrLen, r_node);
  }

  /**
   * @brief Construct a new delta record for deleting an index-entry.
   *
   * @param removed_node a removed node.
   * @note The page of this record must have `GetDeltaSize(removed_node)` bytes.
   */
  explicit DeltaRecord(const Node* removed_node)
      : Header{removed_node->GetLevel() + 1, kDelete}
  {
    // copy a lowest key (a sibling page ID is aligned for atomic updates)
    const auto low_len = removed_node->GetLowKeyLen();
    auto offset = ((kHeaderLen + kWordAlign + low_len) & ~kWordAlign) - low_len;
    meta_ = Metadata{offset, low_len, low_len + kPtrLen};
    if (low_len > 0) {
      StoreKey(ShiftAddr(this, offset), removed_node->GetLowKey(), low_len);
    }

    // set a sibling node
    offset += low_len;
    auto* payload = reinterpret_cast<std::atomic<PageID>*>(ShiftAddr(this, offset));
    payload->store(kNullPtr, std::memory_order_relaxed);

    // copy a highest key
    SetHighKey(offset + kPtrLen, removed_node);
  }

  /**
   * @brief Construct a new delta record for removing a node.
   *
   * @param d_type a remove-node delta.
   * @param level the level of a removed node.
   * @note The page of this record must have `GetDeltaSize()` bytes.
   */
  DeltaRecord(  //
      [[maybe_unused]] const DeltaType d_type,
      const size_t level)
      : Header{level, kRemoveNode}
  {
  }

  DeltaRecord(const DeltaRecord&) = delete;
  DeltaRecord(DeltaRecord&&) noexcept = delete;

  auto operator=(const DeltaRecord&) -> DeltaRecord& = delete;
  auto operator=(DeltaRecord&&) noexcept -> DeltaRecord& = delete;

  /*####################################################################################
   * Public destructors
   *##################################################################################*/

  ~DeltaRecord() = default;

  /*####################################################################################
   * Public utilities for computing page sizes
   *##################################################################################*/

  /**
   * @param key_len the length of a key.
   * @param pay_len the length of a payload (zero for delete-deltas).
   * @return the size of a delta record in the leaf level.
   */
  [[nodiscard]] static constexpr auto
  GetDeltaSize(  //
      const size_t key_len,
      const size_t pay_len)  //
      -> size_t
  {
    return kHeaderLen + key_len + pay_len;
  }

  /**
   * @param node a target node.
   * @return the size of an index-entry/merge/index-delete delta record for a node.
   */
  [[nodiscard]] static constexpr auto
  GetDeltaSize(const Node* node)  //
      -> size_t
  {
    return kHeaderLen + kWordAlign + node->GetLowKeyLen() + kPtrLen + node->GetHighKeyLen();
  }

  /**
   * @return the size of a remove-node delta record.
   */
  [[nodiscard]] static constexpr auto
  GetDeltaSize()  //
      -> size_t
  {
    return kHeaderLen;
  }

  /**
   * @tparam Payload a class of payloads.
   * @return the maximum size of delta records in bytes.
   */
  template <class Payload>
  [[nodiscard]] static constexpr auto
  GetMaxDeltaSize()  //
      -> size_t
  {
    constexpr auto kKeyLen = IsVarLenData<Key>() ? kMaxVarDataSize : sizeof(Key);
    constexpr auto kPayLen = IsVarLenData<Payload>() ? kMaxVarDataSize : sizeof(Payload);
    constexpr auto kLeafLen = kHeaderLen + kKeyLen + kPayLen;
    constexpr auto kIndexLen = kHeaderLen + kWordAlign + 2 * kKeyLen + kPtrLen;
    return (std::max(kLeafLen, kIndexLen) + kCacheAlign) & ~kCacheAlign;
  }

  /*####################################################################################
   * Public getters/setters for a header
   *##################################################################################*/

  /**
   * @param threshold the number of delta records for invoking consolidation.
   * @param max_usage the maximum byte usage of nodes (without a header).
   * @retval true if this delta chain should be consolidated.
   * @retval false otherwise.
   */
  [[nodiscard]] constexpr auto
  NeedConsolidation(  //
      const size_t threshold,
      const size_t max_usage) const  //
      -> bool
  {
    return delta_type_ != kNotDelta && (rec_num_ >= threshold || usage_ > max_usage);
  }

  /**
   * @param max_usage the maximum byte usage of nodes (without a header).
   * @retval true if threads should wait for other threads performing SMOs.
   * @retval false otherwise.
   */
  [[nodiscard]] constexpr auto
  NeedWaitSMOs(const size_t max_usage) const  //
      -> bool
  {
    return delta_type_ != kNotDelta && (rec_num_ >= kMaxDeltaRecordNum || usage_ > max_usage);
  }

  /**
   * @retval 1st: the data usage of this node.
   * @retval 2nd: the number of delta records in this node.
   */
  [[nodiscard]] constexpr auto
  GetNodeUsage() const  //
      -> std::pair<size_t, size_t>
  {
    size_t delta_num = 0;
    const auto* cur = this;
    for (; cur->delta_type_ != kNotDelta; cur = cur->GetNext()) {
      ++delta_num;
    }

    return {cur->usage_, delta_num};
  }

  /**
   * @brief Get the next pointer of a delta record or a base node.
   *
   * @tparam T an expected class to be loaded.
   * @return a pointer to the next object.
   */
  template <class T = DeltaRecord*>
  [[nodiscard]] constexpr auto
  GetNext() const  //
      -> T
  {
    return reinterpret_cast<T>(next_);
  }

  /**
   * @brief Update the delta-modification type of this record with a given one.
   *
   * @param type a modification type to be updated.
   */
  void
  SetDeltaType(const DeltaType type)
  {
    delta_type_ = type;
  }

  /**
   * @brief Set a given pointer as the next one.
   *
   * @param next a pointer to be set as the next one.
   * @param diff the difference in node usage.
   */
  void
  SetNext(  //
      const Header* next,
      const int64_t diff)
  {
    rec_num_ = (next->GetDeltaType() == kNotDelta) ? 1 : next->GetRecordCount() + 1;
    usage_ = next->GetUsage() + diff;
    next_ = reinterpret_cast<uintptr_t>(next);
  }

  /*####################################################################################
   * Public getters/setters for records
   *##################################################################################*/

  /**
   * @return the length of a key in this record.
   */
  [[nodiscard]] constexpr auto
  GetKeyLength() const  //
      -> size_t
  {
    return meta_.key_len;
  }

  /**
   * @return a key in this record.
   * @note For variable-length keys, the returned key refers to a thread-local buffer.
   */
  [[nodiscard]] auto
  GetKey() const  //
      -> Key
  {
    return LoadKey<Key, kDeltaRecKey>(GetKeyAddr(meta_), meta_.key_len);
  }

  /**
   * @tparam T a class of expected payloads.
   * @return a payload in this record.
   */
  template <class T = void*>
  [[nodiscard]] auto
  GetPayload() const  //
      -> T
  {
    T payload{};
    memcpy(std::bit_cast<void*>(&payload), GetPayloadAddr(), sizeof(T));
    return payload;
  }

  /**
   * @brief Copy a payload in this record into a given buffer.
   *
   * @param out an output buffer that has sufficient capacity.
   * @return the length of the copied payload.
   */
  auto
  CopyPayload(void* out) const  //
      -> size_t
  {
    const auto pay_len = meta_.GetPayloadLength();
    memcpy(out, GetPayloadAddr(), pay_len);
    return pay_len;
  }

  /**
   * @return metadata of an embedded record.
   */
  [[nodiscard]] constexpr auto
  GetRecordMeta() const  //
      -> Metadata
  {
    return meta_;
  }

  /**
   * @return the address of an embedded record.
   */
  [[nodiscard]] constexpr auto
  GetRecordAddr() const  //
      -> const void*
  {
    return GetKeyAddr(meta_);
  }

  /**
   * @return a payload in this record.
   */
  [[nodiscard]] auto
  GetPayloadAtomically() const  //
      -> uintptr_t
  {
    const auto* payload_addr = reinterpret_cast<std::atomic_uintptr_t*>(GetPayloadAddr());
    while (true) {
      for (size_t i = 1; true; ++i) {
        const auto payload = payload_addr->load(std::memory_order_relaxed);
        if (payload != kNullPtr) return payload;
        if (i >= kRetryNum) break;
        CPP_UTILITY_SPINLOCK_HINT
      }
      std::this_thread::sleep_for(kShortSleep);
    }
  }

  /**
   * @brief Set a merged-left child node to complete deleting an index-entry.
   *
   * @param left_pid the page ID of a mereged-left child node.
   */
  void
  SetSiblingPID(const PageID left_pid)
  {
    auto* payload = reinterpret_cast<std::atomic<PageID>*>(GetPayloadAddr());
    payload->store(left_pid, std::memory_order_relaxed);
  }

  /*####################################################################################
   * Public utilities for comparing keys
   *##################################################################################*/

  /**
   * @param key a target key to be compared.
   * @retval true if the key of this record is the same as a given one.
   * @retval false otherwise.
   */
  [[nodiscard]] auto
  HasSameKey(const Key& key) const  //
      -> bool
  {
    const auto& rec_key = LoadKey<Key, kDeltaCompKey>(GetKeyAddr(meta_), meta_.key_len);
    return !Comp{}(key, rec_key) && !Comp{}(rec_key, key);
  }

  /**
   * @param key a target key to be compared.
   * @param closed a flag for including the same key.
   * @retval true if the key of this record is less than or equal to a given key.
   * @retval false otherwise.
   */
  [[nodiscard]] auto
  LowKeyIsLE(  //
      const Key& key,
      const bool closed) const  //
      -> bool
  {
    const auto& low_key = LoadKey<Key, kDeltaCompKey>(GetKeyAddr(meta_), meta_.key_len);
    return Comp{}(low_key, key) || (closed && !Comp{}(key, low_key));
  }

  /**
   * @param key a target key to be compared.
   * @param closed a flag for including the same key.
   * @retval true if the highest key is greater than a given key.
   * @retval false otherwise.
   */
  [[nodiscard]] auto
  HighKeyIsGE(  //
      const Key& key,
      const bool closed) const  //
      -> bool
  {
    const auto key_len = high_meta_.key_len;
    if (key_len == 0) return true;

    const auto& high_key = LoadKey<Key, kDeltaCompKey>(GetKeyAddr(high_meta_), key_len);
    return Comp{}(key, high_key) || (closed && !Comp{}(high_key, key));
  }

  /*####################################################################################
   * Public utilities for consolidation
   *##################################################################################*/

  /**
   * @brief Insert this delta record to a given container.
   *
   * @param arr a set of records to be inserted this delta record.
   * @param[in,out] count The number of delta records.
   */
  void
  AddByInsertionSortTo(  //
      std::array<Record, kMaxDeltaRecordNum>& arr,
      size_t& count) const
  {
    // copy a current key
    Record cur{Key{}, this};
    if constexpr (IsVarLenData<Key>()) {
      cur.key = arr[count].key;
      memcpy(cur.key, GetKeyAddr(meta_), meta_.key_len);
    } else {
      cur.key = GetKey();
    }

    // search an inserting position
    size_t i = 0;
    for (; i < count && Comp{}(arr[i].key, cur.key); ++i) {
      // skip lower keys
    }

    // shift upper records if needed
    if (i >= count) {  // push back a new record
      ++count;
    } else if (Comp{}(cur.key, arr[i].key)) {  // insert a new record
      memmove(&(arr[i + 1]), &(arr[i]), sizeof(Record) * (count - i));
      ++count;
    } else {  // there is the latest record
      return;
    }
    arr[i] = std::move(cur);
  }

 private:
  /*####################################################################################
   * Internal constants
   *##################################################################################*/

  /// the level of leaf nodes.
  static constexpr size_t kLeafLevel = 0;

  /// the length of child pointers.
  static constexpr size_t kPtrLen = sizeof(PageID);

  /*####################################################################################
   * Internal getters/setters
   *##################################################################################*/

  /**
   * @param meta metadata of a corresponding record.
   * @return an address of a target key.
   */
  [[nodiscard]] constexpr auto
  GetKeyAddr(const Metadata meta) const  //
      -> void*
  {
    return ShiftAddr(this, meta.offset);
  }

  /**
   * @return an address of the payload of an embedded record.
   */
  [[nodiscard]] constexpr auto
  GetPayloadAddr() const  //
      -> void*
  {
    return ShiftAddr(this, meta_.offset + meta_.key_len);
  }

  /**
   * @brief Copy the highest key of a given node.
   *
   * @param offset an offset to the highest key.
   * @param node a node that has a highest key.
   */
  void
  SetHighKey(  //
      const size_t offset,
      const Node* node)
  {
    const auto& high_key = node->GetHighKey();
    if (!high_key) return;

    const auto key_len = node->GetHighKeyLen();
    high_meta_ = Metadata{offset, key_len, key_len};
    StoreKey(ShiftAddr(this, offset), *high_key, key_len);
  }

  /*####################################################################################
   * Internal member variables
   *##################################################################################*/

  /// metadata of an embedded record.
  Metadata meta_;

  /// metadata of a highest key (only for index-entry/merge/index-delete deltas).
  Metadata high_meta_;

  /// an actual data block for records.
  std::byte data_block_[0]{};
};

}  // namespace dbgroup::index::bw_tree::component

#endif  // BW_TREE_DBGROUP_INDEX_BW_TREE_COMPONENT_DELTA_RECORD_HPP_
