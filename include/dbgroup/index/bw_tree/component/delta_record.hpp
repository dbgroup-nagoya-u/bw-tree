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

#ifndef BW_TREE_DBGROUP_INDEX_BW_TREE_COMPONENT_DELTA_RECORD_HPP_
#define BW_TREE_DBGROUP_INDEX_BW_TREE_COMPONENT_DELTA_RECORD_HPP_

// C++ standard libraries
#include <optional>
#include <thread>
#include <utility>
#include <vector>

// our libraries
#include <dbgroup/lock/utility.hpp>

// local sources
#include "dbgroup/index/bw_tree/component/common.hpp"
#include "dbgroup/index/bw_tree/component/metadata.hpp"

namespace dbgroup::index::bw_tree::component
{
/**
 * @brief A class for representing delta records in Bw-tree.
 *
 * NOTE: this class fill a page from top to bottom (low_key => payload => high_key).
 *
 * @tparam Key a target key class.
 * @tparam Comp a comparetor class for keys.
 */
template <class Key_t, class Comp_t>
class DeltaRecord
{
 public:
  /*####################################################################################
   * Type aliases
   *##################################################################################*/

  using Key = Key_t;
  using KeyWOPtr = std::remove_pointer_t<Key>;
  using Comp = Comp_t;

  /*####################################################################################
   * Public classes
   *##################################################################################*/

  /**
   * @brief A class to sort delta records.
   *
   */
  struct Record {
    Key key;
    const void* ptr;
  };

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
   */
  DeltaRecord(  //
      const DeltaType delta_type,
      const Key& key,
      const size_t key_len,
      const void* payload,
      const size_t pay_len)
      : is_inner_{kLeaf}
      , delta_type_{delta_type}
      , meta_{kHeaderLen, key_len, key_len + pay_len}
  {
    const auto offset = SetKey(kHeaderLen, key, key_len);
    memcpy(ShiftAddr(this, offset), payload, pay_len);
  }

  /**
   * @brief Construct a new delta record for deleting a record.
   *
   * @param key a key to be deleted.
   * @param key_len the length of a key.
   */
  DeltaRecord(  //
      const Key& key,
      const size_t key_len)
      : is_inner_{kLeaf}
      , delta_type_{kDelete}
      , meta_{kHeaderLen, key_len, key_len}
  {
    SetKey(kHeaderLen, key, key_len);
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
   */
  DeltaRecord(  //
      const DeltaType d_type,
      const DeltaRecord* r_node,
      const PageID r_pid)
      : is_inner_{d_type == kInsert ? static_cast<uint16_t>(kInner) : r_node->is_inner_}
      , delta_type_{d_type}
  {
    // copy a lowest key
    auto key_len = r_node->meta_.key_len;
    meta_ = Metadata{kHeaderLen, key_len, key_len + kPtrLen};
    memcpy(&data_block_, r_node->GetKeyAddr(r_node->meta_), key_len);

    // set a sibling node
    const auto offset = SetPayload(kHeaderLen + key_len, r_pid);

    // copy a highest key
    key_len = r_node->high_key_meta_.key_len;
    high_key_meta_ = Metadata{offset, key_len, key_len};
    memcpy(ShiftAddr(this, offset), r_node->GetKeyAddr(r_node->high_key_meta_), key_len);
  }

  /**
   * @brief Construct a new delta record for deleting an index-entry.
   *
   * @param removed_node a removed node.
   */
  explicit DeltaRecord(const DeltaRecord* removed_node)
      : is_inner_{kInner}
      , delta_type_{kDelete}
  {
    // copy a lowest key
    const auto low_meta = removed_node->meta_;
    const auto low_key_len = low_meta.key_len;
    auto offset = ((kHeaderLen + kWordAlign + low_key_len) & ~kWordAlign) - low_key_len;
    meta_ = Metadata{offset, low_key_len, low_key_len + kPtrLen};
    memcpy(ShiftAddr(this, offset), removed_node->GetKeyAddr(low_meta), low_key_len);

    // set a sibling node
    offset += low_key_len;
    auto* payload = reinterpret_cast<std::atomic<PageID>*>(ShiftAddr(this, offset));
    payload->store(kNullPtr, std::memory_order_relaxed);
    offset += kPtrLen;

    // copy a highest key
    const auto high_meta = removed_node->high_key_meta_;
    const auto high_key_len = high_meta.key_len;
    high_key_meta_ = Metadata{offset, high_key_len, high_key_len};
    memcpy(ShiftAddr(this, offset), removed_node->GetKeyAddr(high_meta), high_key_len);
  }

  /**
   * @brief Construct a new delta record for removing a node.
   *
   * @param is_leaf a flag for indicating leaf nodes.
   */
  explicit DeltaRecord(const bool is_leaf)
      : is_inner_{static_cast<uint16_t>(!is_leaf)}
      , delta_type_{kRemoveNode}
  {
  }

  /*####################################################################################
   * Public assignment operators
   *##################################################################################*/

  DeltaRecord(const DeltaRecord&) = delete;
  DeltaRecord(DeltaRecord&&) noexcept = delete;

  auto operator=(const DeltaRecord&) -> DeltaRecord& = delete;
  auto operator=(DeltaRecord&&) noexcept -> DeltaRecord& = delete;

  /*####################################################################################
   * Public destructors
   *##################################################################################*/

  ~DeltaRecord() = default;

  /*####################################################################################
   * Public getters/setters for a header
   *##################################################################################*/

  /**
   * @retval true if this is a leaf node.
   * @retval false otherwise.
   */
  [[nodiscard]] constexpr auto
  IsLeaf() const  //
      -> bool
  {
    return is_inner_ == kLeaf;
  }

  /**
   * @retval true if this node is leftmost in its tree level.
   * @retval false otherwise.
   */
  [[nodiscard]] constexpr auto
  IsLeftmost() const  //
      -> bool
  {
    return meta_.key_len == 0;
  }

  /**
   * @param key a target key to be compared.
   * @retval true if this record has the same key with a given one.
   * @retval false otherwise.
   */
  [[nodiscard]] auto
  HasSameKey(const Key& key) const  //
      -> bool
  {
    const auto& rec_key = GetKey();
    return !Comp{}(key, rec_key) && !Comp{}(rec_key, key);
  }

  /**
   * @param key a target key to be compared.
   * @param closed a flag for including the same key.
   * @retval true if the lowest key is less than or equal to a given key.
   * @retval false otherwise.
   */
  [[nodiscard]] auto
  LowKeyIsLE(  //
      const Key& key,
      const bool closed) const  //
      -> bool
  {
    const auto& low_key = GetKey();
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
    const auto& high_key = GetHighKey();
    return !high_key || Comp{}(key, *high_key) || (closed && !Comp{}(*high_key, key));
  }

  /**
   * @param threshold the number of delta records for invoking consolidation.
   * @param page_size the page size of nodes.
   * @retval true if this delta chain should be consolidated.
   * @retval false otherwise.
   */
  [[nodiscard]] constexpr auto
  NeedConsolidation(  //
      const size_t threshold,
      const size_t page_size) const  //
      -> bool
  {
    return delta_type_ != kNotDelta && (rec_count_ >= threshold || node_size_ > page_size);
  }

  /**
   * @param page_size the page size of nodes.
   * @retval true if threads should wait for other threads performing SMOs.
   * @retval false otherwise.
   */
  [[nodiscard]] constexpr auto
  NeedWaitSMOs(const size_t page_size) const  //
      -> bool
  {
    return delta_type_ != kNotDelta && (rec_count_ >= kMaxDeltaRecordNum || node_size_ > page_size);
  }

  /**
   * @return the modification type of this delta record.
   */
  [[nodiscard]] constexpr auto
  GetDeltaType() const  //
      -> DeltaType
  {
    return static_cast<DeltaType>(delta_type_);
  }

  /**
   * @return the byte length of this node.
   */
  [[nodiscard]] constexpr auto
  GetNodeSize() const  //
      -> size_t
  {
    return node_size_;
  }

  /**
   * @return the number of delta records in this chain.
   */
  [[nodiscard]] constexpr auto
  GetRecordCount() const  //
      -> size_t
  {
    return rec_count_;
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

    return {cur->node_size_, delta_num};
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
   * @return a highest key in a target record if exist.
   */
  [[nodiscard]] auto
  GetHighKey() const  //
      -> std::optional<Key>
  {
    const auto key_len = high_key_meta_.key_len;
    if (key_len == 0) return std::nullopt;

    Key key;
    if constexpr (IsVarLenData<Key>()) {
      thread_local std::unique_ptr<KeyWOPtr, std::function<void(void*)>>  //
          tls_key{::dbgroup::memory::Allocate<KeyWOPtr>(kMaxVarDataSize),
                  ::dbgroup::memory::Release<KeyWOPtr>};

      key = tls_key.get();
      memcpy(key, GetKeyAddr(high_key_meta_), key_len);
    } else {
      memcpy(&key, GetKeyAddr(high_key_meta_), sizeof(Key));
    }
    return key;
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
   * @param diff the difference in node sizes.
   */
  void
  SetNext(  //
      const DeltaRecord* next,
      const int64_t diff)
  {
    rec_count_ = (next->delta_type_ == kNotDelta) ? 1 : next->rec_count_ + 1;
    node_size_ = next->node_size_ + diff;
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
   */
  [[nodiscard]] auto
  GetKey() const  //
      -> Key
  {
    Key key;
    if constexpr (IsVarLenData<Key>()) {
      thread_local std::unique_ptr<KeyWOPtr, std::function<void(void*)>>  //
          tls_key{::dbgroup::memory::Allocate<KeyWOPtr>(kMaxVarDataSize),
                  ::dbgroup::memory::Release<KeyWOPtr>};

      key = tls_key.get();
      memcpy(key, GetKeyAddr(meta_), meta_.key_len);
    } else {
      memcpy(&key, GetKeyAddr(meta_), sizeof(Key));
    }
    return key;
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
    memcpy(&payload, GetPayloadAddr(), sizeof(T));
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
   * Public utilities
   *##################################################################################*/

  /**
   * @brief Compute the maximum size of delta records with given template classes.
   *
   * @tparam Payload a class of payloads.
   * @return the maximum size of delta records in bytes.
   */
  template <class Payload>
  [[nodiscard]] static constexpr auto
  GetMaxDeltaSize()  //
      -> size_t
  {
    constexpr auto kKeyLen = (IsVarLenData<Key>()) ? kMaxVarDataSize : sizeof(Key);
    constexpr auto kMaxPayLen = (IsVarLenData<Payload>()) ? kMaxVarDataSize : sizeof(Payload);
    constexpr auto kPayLen = (kMaxPayLen > kPtrLen) ? kMaxPayLen : kPtrLen;
    return (kHeaderLen + 2 * kKeyLen + kPayLen + kCacheAlign) & ~kCacheAlign;
  }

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

  /// Header length in bytes.
  static constexpr size_t kHeaderLen = sizeof(DeltaRecord);

  /// the length of keys.
  static constexpr size_t kKeyLen = sizeof(Key);

  /// the length of child pointers.
  static constexpr size_t kPtrLen = sizeof(PageID);

  /// the length of record metadata.
  static constexpr size_t kMetaLen = sizeof(Metadata);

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
   * @return an address of a target payload.
   */
  [[nodiscard]] constexpr auto
  GetPayloadAddr() const  //
      -> void*
  {
    return ShiftAddr(this, meta_.offset + meta_.key_len);
  }

  /**
   * @brief Set a target key directly.
   *
   * @param offset an offset to set a target key.
   * @param key a target key to be set.
   * @param key_len the length of a target key.
   * @return an offset to the top of free space.
   */
  auto
  SetKey(  //
      size_t offset,
      const Key& key,
      [[maybe_unused]] const size_t key_len)  //
      -> size_t
  {
    if constexpr (IsVarLenData<Key>()) {
      memcpy(ShiftAddr(this, offset), key, key_len);
      offset += key_len;
    } else {
      memcpy(ShiftAddr(this, offset), &key, sizeof(Key));
      offset += sizeof(Key);
    }

    return offset;
  }

  /**
   * @brief Set a target payload directly.
   *
   * @tparam T a class of expected payloads.
   * @param offset an offset to set a target payload.
   * @param payload a target payload to be set.
   * @return an offset to the top of free space.
   */
  template <class T>
  auto
  SetPayload(  //
      size_t offset,
      const T& payload)  //
      -> size_t
  {
    memcpy(ShiftAddr(this, offset), &payload, sizeof(T));
    offset += sizeof(T);
    return offset;
  }

  /*####################################################################################
   * Internal member variables
   *##################################################################################*/

  /// a flag for indicating whether this node is a leaf or internal node.
  uint16_t is_inner_ : 1;

  /// a flag for indicating the types of delta records.
  uint16_t delta_type_ : 3;

  /// a blank block for alignment.
  uint16_t : 0;

  /// the number of delta records in this chain.
  uint16_t rec_count_{0};

  /// the size of this logical node in bytes.
  uint32_t node_size_{0};

  /// the pointer to the next node or delta record.
  uintptr_t next_{kNullPtr};

  /// metadata of an embedded record.
  Metadata meta_{};

  /// metadata of a highest key.
  Metadata high_key_meta_{};

  /// an actual data block for records.
  std::byte data_block_[0]{};
};

}  // namespace dbgroup::index::bw_tree::component

#endif  // BW_TREE_DBGROUP_INDEX_BW_TREE_COMPONENT_DELTA_RECORD_HPP_
