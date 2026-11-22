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

#ifndef BW_TREE_DBGROUP_INDEX_BW_TREE_BW_TREE_HPP_
#define BW_TREE_DBGROUP_INDEX_BW_TREE_BW_TREE_HPP_

// C++ standard libraries
#include <array>
#include <bit>
#include <cassert>
#include <functional>
#include <future>
#include <memory>
#include <new>
#include <stdexcept>
#include <tuple>
#include <utility>
#include <vector>

// our libraries
#include <dbgroup/constants.hpp>
#include <dbgroup/index/utility.hpp>
#include <dbgroup/lock/utility.hpp>
#include <dbgroup/memory/epoch_based_gc.hpp>
#include <dbgroup/memory/mapping_table.hpp>

// local sources
#include "dbgroup/index/bw_tree/component/common.hpp"
#include "dbgroup/index/bw_tree/component/delta_chain.hpp"
#include "dbgroup/index/bw_tree/component/delta_record.hpp"
#include "dbgroup/index/bw_tree/component/inner_node.hpp"
#include "dbgroup/index/bw_tree/component/leaf_node.hpp"
#include "dbgroup/index/bw_tree/component/node_header.hpp"
#include "dbgroup/index/bw_tree/component/page_header.hpp"
#include "dbgroup/index/bw_tree/utility.hpp"

namespace dbgroup::index::bw_tree
{
/**
 * @brief A class for representing Bw-trees.
 *
 * This class provides the standard APIs, which accept both fixed-length and
 * variable-length payloads and output payloads via `PayloadBuf`.
 *
 * @tparam Key a class of stored keys.
 * @tparam Payload a class of stored payloads.
 * @tparam Comp a class for ordering keys.
 */
template <class Key, class Payload, class Comp = ::std::less<Key>>
class BwTree
{
 public:
  /*####################################################################################
   * Type aliases
   *##################################################################################*/

  using KeyWOPtr = std::remove_pointer_t<Key>;
  using PageID = uint64_t;
  using DeltaPage = component::DeltaPage<!IsVarLenData<Key>() && !IsVarLenData<Payload>()>;
  using DeltaRC = component::DeltaRC;
  using DeltaType = component::DeltaType;
  using Header_t = component::PageHeader<Key, Comp>;
  using NodeHeader_t = component::NodeHeader<Key, Comp>;
  using LeafNode_t = component::LeafNode<Key, Comp>;
  using InnerNode_t = component::InnerNode<Key, Comp>;
  using Delta_t = component::DeltaRecord<Key, Comp>;
  using Record = typename Delta_t::Record;
// disabled until updating to the latest APIs
#if 0  // NOLINT(readability-avoid-unconditional-preprocessor-if)
  using RecordIterator_t = component::RecordIterator<Key, Payload, Comp>;
  friend RecordIterator_t;  // call sibling scan from iterators
#endif
  using MappingTable = ::dbgroup::memory::MappingTable;
  using DC = component::DeltaChain<Delta_t, NodeHeader_t>;
  using NodeGC_t = ::dbgroup::memory::EpochBasedGC<DeltaPage>;
// disabled until updating to the latest APIs
#if 0  // NOLINT(readability-avoid-unconditional-preprocessor-if)
  using ScanKey = std::optional<std::tuple<const Key&, size_t, bool>>;

  template <class Entry>
  using BulkIter = typename std::vector<Entry>::const_iterator;
  using NodeEntry = std::tuple<Key, PageID, size_t>;
  using BulkResult = std::pair<size_t, std::vector<NodeEntry>>;
  using BulkPromise = std::promise<BulkResult>;
  using BulkFuture = std::future<BulkResult>;
#endif

  /*####################################################################################
   * Public type declarations
   *##################################################################################*/

  /// @brief A class of keys.
  using KeyType = Key;

  /// @brief A class of payloads.
  using PayloadType = Payload;

  /// @brief A buffer for receiving payloads from this index.
  using PayloadBuf = ::dbgroup::index::PayloadBuf<Payload, kMaxVarDataSize>;

  /*####################################################################################
   * Public constructors and assignment operators
   *##################################################################################*/

  /**
   * @brief Construct a new BwTree object.
   *
   * @param page_size the page size for each node.
   * @param gc_interval_ms GC internal [ms] (default: 10ms).
   * @param gc_thread_num the number of GC threads (default: 1).
   * @throws std::invalid_argument if the page size is invalid.
   */
  explicit BwTree(  //
      const size_t page_size = kDefaultPageSize,
      const size_t gc_interval_ms = kDefaultGCTime,
      const size_t gc_thread_num = kDefaultGCThreadNum)
      : page_size_{VerifyPageSize(page_size)}
      , gc_{gc_interval_ms, gc_thread_num}
  {
    // create an empty Bw-tree
    auto* root_node = new (GetNodePage()) LeafNode_t{page_size_};
    const auto root_id = mapping_table_.ReservePageID();
    mapping_table_.Store(root_id, root_node);
    root_.store(root_id, std::memory_order_relaxed);
  }

  BwTree(const BwTree&) = delete;
  BwTree(BwTree&&) = delete;

  auto operator=(const BwTree&) -> BwTree& = delete;
  auto operator=(BwTree&&) -> BwTree& = delete;

  /*####################################################################################
   * Public destructors
   *##################################################################################*/

  /**
   * @brief Destroy the BwTree object.
   *
   * This destructor releases delta records, and the mapping table releases the
   * remaining base nodes.
   */
  ~BwTree()
  {
    std::vector<PageID> pids{root_.load(std::memory_order_relaxed)};
    while (!pids.empty()) {
      const auto pid = pids.back();
      pids.pop_back();

      // release delta records
      const auto* page = mapping_table_.Load<Header_t>(pid);
      while (page->GetDeltaType() != DeltaType::kNotDelta) {
        const auto* rec = static_cast<const Delta_t*>(page);
        if (rec->GetDeltaType() == DeltaType::kInsert && !rec->IsLeaf()) {
          pids.emplace_back(rec->template GetPayload<PageID>());  // a split-right child
        } else if (rec->GetDeltaType() == DeltaType::kMerge) {
          FreePage(rec->template GetPayload<void*>());
        }
        page = rec->GetNext();
        ::dbgroup::memory::Release<DeltaPage>(rec);
      }

      // leave a base node in the mapping table and check its children
      mapping_table_.Store(pid, page);
      if (page->IsLeaf()) continue;
      const auto* node = static_cast<const InnerNode_t*>(page);
      for (size_t i = 0; i < node->GetRecordCount(); ++i) {
        pids.emplace_back(node->GetChild(i));
      }
    }
  }

  /*####################################################################################
   * Public read APIs
   *##################################################################################*/

  /**
   * @brief Read the payload corresponding to a given key if it exists.
   *
   * @param[in] key a search key.
   * @param[in] key_len the length of a target key.
   * @param[out] out a buffer for storing a read payload (ignored if nullptr).
   * @retval true if the key exists.
   * @retval false otherwise.
   * @note If this function returns false, the contents of `out` are unspecified.
   */
  auto
  Read(  //
      const Key& key,
      [[maybe_unused]] const size_t key_len,
      PayloadBuf* const out)  //
      -> bool
  {
    [[maybe_unused]] const auto& guard = gc_.CreateEpochGuard();

    // check whether the leaf node has a target key
    auto&& stack = SearchLeafNode(key, kClosed);
    return ReadPayload(key, stack, out);
  }

// disabled until updating to the latest APIs
#if 0  // NOLINT(readability-avoid-unconditional-preprocessor-if)
  /**
   * @brief Perform a range scan with given keys.
   *
   * @param begin_key a pair of a begin key and its openness (true=closed).
   * @param end_key a pair of an end key and its openness (true=closed).
   * @return an iterator to access scanned records.
   */
  auto
  Scan(  //
      const ScanKey& begin_key = std::nullopt,
      const ScanKey& end_key = std::nullopt)  //
      -> RecordIterator_t
  {
    [[maybe_unused]] const auto& guard = gc_.CreateEpochGuard();
    thread_local std::unique_ptr<void, std::function<void(void*)>>  //
        page{::dbgroup::memory::Allocate<NodePage>(2 * kPageSize),
             ::dbgroup::memory::Release<NodePage>};

    auto* node = new (page.get()) Node_t{};
    size_t begin_pos{};
    if (begin_key) {
      // traverse to a leaf node and sort records for scanning
      const auto& [b_key, b_key_len, b_closed] = *begin_key;
      auto&& stack = SearchLeafNode(b_key, b_closed);
      begin_pos = ConsolidateForScan(node, b_key, b_closed, stack);
    } else {
      Node_t* dummy_node = nullptr;
      // traverse to the leftmost leaf node directly
      auto&& stack = SearchLeftmostLeaf();
      while (true) {
        const auto* head = mapping_table_.Load<Delta_t>(stack.back());
        if (head->GetDeltaType() == DeltaType::kRemoveNode) continue;
        TryConsolidate(head, node, dummy_node, kIsScan);
        break;
      }
      begin_pos = 0;
    }

    // check the end position of scanning
    const auto [is_end, end_pos] = node->SearchEndPositionFor(end_key);

    return RecordIterator_t{this, node, begin_pos, end_pos, end_key, is_end};
  }

#endif
  /*####################################################################################
   * Public write APIs
   *##################################################################################*/

// disabled until updating to the latest APIs
#if 0  // NOLINT(readability-avoid-unconditional-preprocessor-if)
  /**
   * @brief Write (i.e., put) a given key/payload pair.
   *
   * This function always overwrites a payload and can be optimized for that purpose;
   * the procedure may omit the key uniqueness check.
   *
   * @param key a target key.
   * @param payload a target payload.
   * @param key_len the length of the target key.
   * @param pay_len the length of the target payload.
   * @return kSuccess.
   */
  auto
  Write(  //
      const Key& key,
      const Payload& payload,
      const size_t key_len = sizeof(Key),
      [[maybe_unused]] const size_t pay_len = sizeof(Payload))  //
      -> ReturnCode
  {
    [[maybe_unused]] const auto& guard = gc_.CreateEpochGuard();

    // traverse to a target leaf node
    auto&& stack = SearchLeafNode(key, kClosed);

    // insert a delta record
    const auto rec_len = key_len + kPayLen + kMetaLen;
    auto* write_d = new (GetRecPage()) Delta_t{DeltaType::kInsert, key, key_len, payload};
    while (true) {
      // check whether the target node includes incomplete SMOs
      auto [head, rc] = GetHeadWithKeyCheck(key, stack);
      if (rc == DeltaRC::kRecordFound) {
        write_d->SetDeltaType(DeltaType::kModify);
        write_d->SetNext(head, 0);
      } else {
        write_d->SetDeltaType(DeltaType::kInsert);
        write_d->SetNext(head, rec_len);
      }

      // try to insert the delta record
      if (mapping_table_.CAS(stack.back(), head, write_d)) break;
    }

    if (write_d->NeedConsolidation(delta_threshold_, max_usage_)) {
      TrySMOs(write_d, stack);
    }

    return kSuccess;
  }

#endif
  /**
   * @brief Insert a given key/payload pair.
   *
   * This function performs a uniqueness check on its processing. If the given key does
   * not exist in this tree, this function inserts a target payload into this tree. If
   * the given key exists in this tree, this function does nothing and returns false.
   *
   * @param[in] key a target key.
   * @param[in] key_len the length of a target key.
   * @param[in] payload a target payload.
   * @param[in] pay_len the length of a target payload.
   * @param[out] old a buffer for storing an existing payload (ignored if nullptr).
   * @retval true if a new record is inserted.
   * @retval false if the key exists.
   */
  auto
  Insert(  //
      const Key& key,
      const size_t key_len,
      const Payload& payload,
      const size_t pay_len,
      PayloadBuf* const old = nullptr)  //
      -> bool
  {
    assert(pay_len <= kMaxPayLen);
    [[maybe_unused]] const auto& guard = gc_.CreateEpochGuard();

    // traverse to a target leaf node
    auto&& stack = SearchLeafNode(key, kClosed);

    // insert a delta record
    const auto rec_len = key_len + pay_len + kMetaLen;
    auto* insert_d = new (GetRecPage(Delta_t::GetDeltaSize(key_len, pay_len)))
        Delta_t{DeltaType::kInsert, key, key_len, GetSrcAddr(payload), pay_len};
    while (true) {
      // check target record's existence and get a head pointer
      auto [head, existence] = GetHeadWithKeyCheck(key, stack);
      if (existence == DeltaRC::kRecordFound) {
        ReleaseRecPage(insert_d);
        if (old) {
          ReadPayload(key, stack, old);
        }
        return false;
      }

      // try to insert the delta record
      insert_d->SetNext(head, rec_len);
      if (mapping_table_.CAS(stack.back(), head, insert_d)) {
        if (insert_d->NeedConsolidation(delta_threshold_, max_usage_)) {
          TrySMOs(insert_d, stack);
        }
        return true;
      }
    }
  }

// disabled until updating to the latest APIs
#if 0  // NOLINT(readability-avoid-unconditional-preprocessor-if)
  /**
   * @brief Update the record corresponding to a given key with a given payload.
   *
   * This function performs a uniqueness check on its processing. If the given key
   * exists in this tree, this function updates the corresponding payload. If the given
   * key does not exist in this tree, this function does nothing and returns
   * kKeyNotExist.
   *
   * @param key a target key.
   * @param payload a target payload.
   * @param key_len the length of the target key.
   * @param pay_len the length of the target payload.
   * @retval kSuccess if updated.
   * @retval kKeyNotExist otherwise.
   */
  auto
  Update(  //
      const Key& key,
      const Payload& payload,
      const size_t key_len = sizeof(Key),
      [[maybe_unused]] const size_t pay_len = sizeof(Payload))  //
  {
    [[maybe_unused]] const auto& guard = gc_.CreateEpochGuard();

    // traverse to a target leaf node
    auto&& stack = SearchLeafNode(key, kClosed);

    // insert a delta record
    auto* modify_d = new (GetRecPage()) Delta_t{DeltaType::kModify, key, key_len, payload};
    auto rc = kSuccess;
    while (true) {
      // check target record's existence and get a head pointer
      auto [head, existence] = GetHeadWithKeyCheck(key, stack);
      if (existence == DeltaRC::kRecordNotFound) {
        rc = kKeyNotExist;
        ReleaseRecPage(modify_d);
        break;
      }

      // try to insert the delta record
      modify_d->SetNext(head, 0);
      if (mapping_table_.CAS(stack.back(), head, modify_d)) {
        if (modify_d->NeedConsolidation(delta_threshold_, max_usage_)) {
          TrySMOs(modify_d, stack);
        }
        break;
      }
    }

    return rc;
  }

  /**
   * @brief Delete the record corresponding to a given key from this tree.
   *
   * This function performs a uniqueness check on its processing. If the given key
   * exists in this tree, this function deletes it. If the given key does not exist in
   * this tree, this function does nothing and returns kKeyNotExist.
   *
   * @param key a target key.
   * @param key_len the length of the target key.
   * @retval kSuccess if deleted.
   * @retval kKeyNotExist otherwise.
   */
  auto
  Delete(const Key& key,
         const size_t key_len = sizeof(Key))  //
      -> ReturnCode
  {
    [[maybe_unused]] const auto& guard = gc_.CreateEpochGuard();

    // traverse to a target leaf node
    auto&& stack = SearchLeafNode(key, kClosed);

    // insert a delta record
    const auto rec_len = key_len + kPayLen + kMetaLen;
    auto* delete_d = new (GetRecPage()) Delta_t{key, key_len};
    auto rc = kSuccess;
    while (true) {
      // check target record's existence and get a head pointer
      auto [head, existence] = GetHeadWithKeyCheck(key, stack);
      if (existence == DeltaRC::kRecordNotFound) {
        rc = kKeyNotExist;
        ReleaseRecPage(delete_d);
        break;
      }

      // try to insert the delta record
      delete_d->SetNext(head, -rec_len);
      if (mapping_table_.CAS(stack.back(), head, delete_d)) {
        if (delete_d->NeedConsolidation(delta_threshold_, max_usage_)) {
          TrySMOs(delete_d, stack);
        }
        break;
      }
    }

    return rc;
  }

  /*####################################################################################
   * Public bulkload API
   *##################################################################################*/

  /**
   * @brief Bulkload specified kay/payload pairs.
   *
   * This function loads the given entries into this index, assuming that the entries
   * are given as a vector of key/payload pairs (or the tuples key/payload/key-length
   * for variable-length keys). Note that keys in records are assumed to be unique and
   * sorted.
   *
   * @tparam Entry a container of a key/payload pair.
   * @param entries the vector of entries to be bulkloaded.
   * @param thread_num the number of threads used for bulk loading.
   * @return kSuccess.
   */
  template <class Entry>
  auto
  Bulkload(  //
      const std::vector<Entry>& entries,
      const size_t thread_num = 1)  //
      -> ReturnCode
  {
    if (entries.empty()) return ReturnCode::kSuccess;

    std::vector<NodeEntry> nodes{};
    auto&& iter = entries.cbegin();
    const auto rec_num = entries.size();
    if (thread_num <= 1 || rec_num < thread_num) {
      // bulkloading with a single thread
      nodes = BulkloadWithSingleThread<Entry>(iter, rec_num).second;
    } else {
      // bulkloading with multi-threads
      std::vector<BulkFuture> futures{};
      futures.reserve(thread_num);

      // a lambda function for bulkloading with multi-threads
      auto loader = [&](BulkPromise p, BulkIter<Entry> iter, size_t n) {
        p.set_value(BulkloadWithSingleThread<Entry>(iter, n));
      };

      // create threads to construct partial BzTrees
      for (size_t i = 0; i < thread_num; ++i) {
        // create a partial BzTree
        BulkPromise p{};
        futures.emplace_back(p.get_future());
        const size_t n = (rec_num + i) / thread_num;
        std::thread{loader, std::move(p), iter, n}.detach();

        // forward the iterator to the next begin position
        iter += n;
      }

      // wait for the worker threads to create partial trees
      std::vector<BulkResult> partial_trees{};
      partial_trees.reserve(thread_num);
      size_t height = 1;
      for (auto&& future : futures) {
        partial_trees.emplace_back(future.get());
        const auto partial_height = partial_trees.back().first;
        height = (partial_height > height) ? partial_height : height;
      }

      // align the height of partial trees
      nodes.reserve(kInnerNodeCap * thread_num);
      PageID prev_pid = kNullPtr;
      for (auto&& [p_height, p_nodes] : partial_trees) {
        while (p_height < height) {  // NOLINT
          p_nodes = ConstructSingleLayer<NodeEntry>(p_nodes.cbegin(), p_nodes.size(), kIsInner);
          ++p_height;
        }
        nodes.insert(nodes.end(), p_nodes.begin(), p_nodes.end());

        // link partial trees
        Node_t::LinkVerticalBorderNodes(prev_pid, std::get<1>(p_nodes.front()), mapping_table_);
        prev_pid = std::get<1>(p_nodes.back());
      }
    }

    // create upper layers until a root node is created
    while (nodes.size() > 1) {
      nodes = ConstructSingleLayer<NodeEntry>(nodes.cbegin(), nodes.size(), kIsInner);
    }
    const auto new_pid = std::get<1>(nodes.front());
    Node_t::RemoveLeftmostKeys(new_pid, mapping_table_);

    // set a new root
    const auto old_pid = root_.exchange(new_pid, std::memory_order_release);
    gc_.AddGarbage<NodePage>(mapping_table_.Load(old_pid));
    mapping_table_.Store(old_pid, nullptr);

    return ReturnCode::kSuccess;
  }

  /*####################################################################################
   * Public utilities
   *##################################################################################*/

  /**
   * @brief Collect statistical data of this tree.
   *
   * @retval 1st: the number of nodes.
   * @retval 2nd: the actual usage in bytes.
   * @retval 3rd: the virtual usage (i.e., reserved memory) in bytes.
   */
  auto
  CollectStatisticalData()  //
      -> std::vector<std::tuple<size_t, size_t, size_t>>
  {
    std::vector<std::tuple<size_t, size_t, size_t>> stat_data{};
    const auto pid = root_.load(std::memory_order_acquire);

    CollectStatisticalData(pid, 0, stat_data);
    stat_data.emplace_back(mapping_table_.CollectStatisticalData());

    return stat_data;
  }
#endif

 private:
  /*####################################################################################
   * Internal constants
   *##################################################################################*/

  /// an expected maximum height of a tree.
  static constexpr size_t kExpectedTreeHeight = 8;

  /// the NULL value for uintptr_t
  static constexpr uintptr_t kNullPtr = 0;

  /// the maximum length of keys.
  static constexpr size_t kMaxKeyLen = (IsVarLenData<Key>()) ? kMaxVarDataSize : sizeof(Key);

  /// the length of payloads.
  static constexpr size_t kPayLen = sizeof(Payload);

  /// the maximum length of payloads.
  static constexpr size_t kMaxPayLen = (IsVarLenData<Payload>()) ? kMaxVarDataSize : kPayLen;

  /// the length of child pointers.
  static constexpr size_t kPtrLen = sizeof(PageID);

  /// the length of record metadata.
  static constexpr size_t kMetaLen = sizeof(component::Metadata);

  /// Header length in bytes.
  static constexpr size_t kHeaderLen = NodeHeader_t::kHeaderLen;

  /// the maximum size of delta records.
  static constexpr size_t kDeltaRecSize = Delta_t::template GetMaxDeltaSize<Payload>();

// disabled until updating to the latest APIs
#if 0  // NOLINT(readability-avoid-unconditional-preprocessor-if)
  /// the expected length of keys for bulkloading.
  static constexpr size_t kBulkKeyLen = sizeof(Key);

  /// the expected length of records in leaf nodes for bulkloading.
  static constexpr size_t kLeafRecLen = kBulkKeyLen + kPayLen;

  /// the expected capacity of leaf nodes for bulkloading.
  static constexpr size_t kLeafNodeCap =
      (kPageSize - kHeaderLen - kBulkKeyLen) / (kLeafRecLen + kMetaLen);

  /// the expected length of records in internal nodes for bulkloading.
  static constexpr size_t kInnerRecLen = kBulkKeyLen + kPtrLen;

  /// the expected capacity of internal nodes for bulkloading.
  static constexpr size_t kInnerNodeCap =
      (kPageSize - kHeaderLen - kBulkKeyLen) / (kInnerRecLen + kMetaLen);

#endif
  /// a flag for preventing a consolidate-operation from splitting a node.
  static constexpr bool kIsScan = true;

  /// a flag for indicating leaf nodes.
  static constexpr bool kIsLeaf = false;

  /// a flag for indicating inner nodes.
  static constexpr auto kIsInner = true;

  /**
   * @brief An internal enum for distinguishing a partial SMO status.
   *
   */
  enum SMOsRC {
    kConsolidate,
    kTrySplit,
    kTryMerge,
    kAlreadyConsolidated,
  };

  /*####################################################################################
   * Internal utility functions
   *##################################################################################*/

  /**
   * @brief Allocate or reuse a memory region for a base node.
   *
   * @returns the reserved memory page.
   */
  [[nodiscard]] auto
  GetNodePage()  //
      -> void*
  {
    auto* page = gc_.GetPageIfPossible(page_size_);
    if (!page) {
      page = ::operator new(page_size_, GetAlignValOnVirtualPages(page_size_));
    }
    return page;
  }

  /**
   * @brief Release a memory region for a base node.
   *
   * @param page a page to be released.
   */
  void
  FreePage(void* page) const
  {
    ::operator delete(page, GetAlignValOnVirtualPages(page_size_));
  }

  /**
   * @brief Allocate or reuse a memory region for a delta record.
   *
   * @param size the size of a delta record.
   * @returns the reserved memory page.
   * @note For fixed-length keys/payloads, this function always reserves the maximum
   * size of delta records to reuse them.
   */
  [[nodiscard]] auto
  GetRecPage(                              //
      [[maybe_unused]] const size_t size)  //
      -> void*
  {
    if constexpr (DeltaPage::kReusePages) {
      // reuse delta records only for fixed-length keys/payloads
      assert(size <= kDeltaRecSize);
      if (tls_delta_page_) return tls_delta_page_.release();
      auto* page = gc_.template GetPageIfPossible<DeltaPage>();
      if (page) return page;
      return ::dbgroup::memory::Allocate<DeltaPage>(kDeltaRecSize);
    } else {
      return ::dbgroup::memory::Allocate<DeltaPage>(size);
    }
  }

  /**
   * @brief Release a memory region for an unused (i.e., not installed) delta record.
   *
   * For fixed-length keys/payloads, this function retains the region for the next
   * delta record in this thread.
   *
   * @param page a memory region to be released.
   */
  void
  ReleaseRecPage(void* page)
  {
    if constexpr (DeltaPage::kReusePages) {
      tls_delta_page_.reset(page);
    } else {
      ::dbgroup::memory::Release<DeltaPage>(page);
    }
  }

  /**
   * @brief Add a given delta-chain to GC targets.
   *
   * If a given delta-chain has multiple delta records and base nodes, this function
   * adds all of them to GC.
   *
   * @param head the head pointer of a target delta-chain.
   */
  void
  AddToGC(const Header_t* head)
  {
    // delete delta records
    const auto* garbage = head;
    while (garbage->GetDeltaType() != DeltaType::kNotDelta) {
      // register this delta record with GC
      const auto* rec = static_cast<const Delta_t*>(garbage);
      gc_.template AddGarbage<DeltaPage>(rec);

      // if the delta record is merge-delta, delete the merged sibling node
      if (rec->GetDeltaType() == DeltaType::kMerge) {
        gc_.AddGarbage(rec->template GetPayload<const Header_t*>(), page_size_);
      }

      // check the next delta record or base node
      garbage = rec->GetNext();
      if (!garbage) return;
    }

    // register a base node with GC
    gc_.AddGarbage(garbage, page_size_);
  }

// disabled until updating to the latest APIs
#if 0  // NOLINT(readability-avoid-unconditional-preprocessor-if)
  /**
   * @brief Collect statistical data recursively.
   *
   * @param pid the page ID of a target node.
   * @param level the current level in the tree.
   * @param stat_data an output statistical data.
   */
  void
  CollectStatisticalData(  //
      const PageID pid,
      const size_t level,
      std::vector<std::tuple<size_t, size_t, size_t>>& stat_data)
  {
    // add an element for a new level
    if (stat_data.size() <= level) {
      stat_data.emplace_back(0, 0, 0);
    }

    // get the head of the current logical ID
    const auto* head = LoadValidHead(pid);
    while (head->GetDeltaType() == DeltaType::kRemoveNode) {
      head = LoadValidHead(pid);
    }

    // add statistical data of this node
    auto& [node_num, actual_usage, virtual_usage] = stat_data.at(level);
    const auto [node_size, delta_num] = head->GetNodeUsage();
    const auto delta_size = delta_num * kDeltaRecSize;
    ++node_num;
    actual_usage += node_size + delta_size;
    virtual_usage += kPageSize + delta_size;

    // collect data recursively
    if (!head->IsLeaf()) {
      // consolidate the node to traverse child nodes
      auto* page = ::dbgroup::memory::Allocate<NodePage>(2 * kPageSize);
      auto* consolidated = new (page) Node_t{!kIsLeaf};
      Node_t* dummy_node = nullptr;
      TryConsolidate(head, consolidated, dummy_node, kIsScan);

      for (size_t i = 0; i < consolidated->GetRecordCount(); ++i) {
        const auto child_pid = consolidated->template GetPayload<PageID>(i);
        CollectStatisticalData(child_pid, level + 1, stat_data);
      }

      ::dbgroup::memory::Release<NodePage>(consolidated);
    }
  }

#endif
  /**
   * @brief Search a child node of the top node in a given stack.
   *
   * @param key a search key.
   * @param closed a flag for indicating closed/open-interval.
   * @param stack a stack of traversed nodes.
   * @param target_pid an optional node to prevent this function from searching a child.
   * @retval true if the search for the target node is successful.
   * @retval false otherwise.
   */
  auto
  SearchChildNode(  //
      const Key& key,
      const bool closed,
      std::vector<PageID>& stack,
      const PageID target_pid = kNullPtr) const  //
      -> bool
  {
    for (uintptr_t out_ptr{}; true;) {
      const auto* head = mapping_table_.Load<Delta_t>(stack.back());
      switch (DC::SearchChildNode(head, key, closed, out_ptr)) {
        case DeltaRC::kRecordFound:
          stack.emplace_back(out_ptr);
          break;

        case DeltaRC::kKeyIsInSibling: {
          // swap a current node in a stack and retry
          if (out_ptr == target_pid) return true;
          stack.back() = out_ptr;
          continue;
        }

        case DeltaRC::kNodeRemoved:
          // retry from the parent node
          stack.pop_back();
          if (stack.empty()) {
            if (target_pid != kNullPtr) return false;
            stack.emplace_back(root_.load(std::memory_order_relaxed));
          } else {
            if (SearchChildNode(key, closed, stack, target_pid)) return true;
            if (stack.empty()) return false;  // the tree structure has modified
          }
          continue;

        case DeltaRC::kReachBaseNode:
        default: {
          // search a child node in a base node
          const auto* node = reinterpret_cast<const InnerNode_t*>(out_ptr);
          stack.emplace_back(node->SearchChild(key, closed));
          break;
        }
      }

      return false;
    }
  }

  /**
   * @brief Search a leaf node that may have a target key.
   *
   * @param key a search key.
   * @param closed a flag for indicating closed/open-interval.
   * @return a stack of traversed nodes.
   */
  [[nodiscard]] auto
  SearchLeafNode(  //
      const Key& key,
      const bool closed) const  //
      -> std::vector<PageID>
  {
    std::vector<PageID> stack{};
    stack.reserve(kExpectedTreeHeight);
    stack.emplace_back(root_.load(std::memory_order_relaxed));

    // traverse a Bw-tree
    while (true) {
      const auto* node = mapping_table_.Load<Header_t>(stack.back());
      if (node->IsLeaf()) return stack;
      SearchChildNode(key, closed, stack);
    }
  }

// disabled until updating to the latest APIs
#if 0  // NOLINT(readability-avoid-unconditional-preprocessor-if)
  /**
   * @brief Search a leftmost leaf node in this tree.
   *
   * @return a stack of traversed nodes.
   */
  [[nodiscard]] auto
  SearchLeftmostLeaf() const  //
      -> std::vector<PageID>
  {
    std::vector<PageID> stack{};
    stack.reserve(kExpectedTreeHeight);
    stack.emplace_back(root_.load(std::memory_order_relaxed));

    // traverse a Bw-tree
    while (true) {
      const auto* node = mapping_table_.Load<Header_t>(stack.back());
      if (node->IsLeaf()) break;
      stack.emplace_back(node->GetLeftmostChild());
    }

    return stack;
  }

#endif
  /**
   * @brief Search a target node to trace a current node path.
   *
   * @param stack a stack of traversed nodes.
   * @param key a search key.
   * @param target_pid the page ID of a target node.
   */
  void
  SearchTargetNode(  //
      std::vector<PageID>& stack,
      const Key& key,
      const PageID target_pid)
  {
    do {
      auto pid = root_.load(std::memory_order_relaxed);
      const auto* node = mapping_table_.Load<Header_t>(pid);
      stack.emplace_back(pid);

      while (!node->IsLeaf()) {
        if (SearchChildNode(key, kClosed, stack, target_pid)) return;
        if (stack.empty()) break;
        node = mapping_table_.Load<Header_t>(stack.back());
      }
    } while (stack.empty());
  }

  /**
   * @brief Load a head of a delta chain in a given logical node.
   *
   * This function waits for other threads if the given logical node in SMOs.
   *
   * @param pid the page ID of a target node.
   * @return a head of a delta chain.
   */
  auto
  LoadValidHead(const PageID pid)  //
      -> const Delta_t*
  {
    while (true) {
      for (size_t i = 1; true; ++i) {
        const auto* head = mapping_table_.Load<Delta_t>(pid);
        if (!head->NeedWaitSMOs(max_usage_)) return head;
        if (i >= kRetryNum) break;
        CPP_UTILITY_SPINLOCK_HINT
      }
      std::this_thread::sleep_for(kShortSleep);
    }
  }

  /**
   * @brief Get the head pointer of a logical node.
   *
   * @param key a search key.
   * @param closed a flag for indicating closed/open-interval.
   * @param stack a stack of traversed nodes.
   * @param target_pid an optional node to prevent this function from searching a head.
   * @return the head of this logical node.
   */
  auto
  GetHead(  //
      const Key& key,
      const bool closed,
      std::vector<PageID>& stack,
      const PageID target_pid = kNullPtr)  //
      -> const Delta_t*
  {
    for (uintptr_t out_ptr{}; true;) {
      // check whether the node is active and can include a target key
      const auto* head = LoadValidHead(stack.back());
      switch (DC::Validate(head, key, closed, out_ptr)) {
        case DeltaRC::kKeyIsInSibling: {
          // swap a current node in a stack and retry
          if (out_ptr == target_pid) return head;
          stack.back() = out_ptr;
          continue;
        }

        case DeltaRC::kNodeRemoved:
          // retry from the parent node
          stack.pop_back();
          if (stack.empty()) {
            if (target_pid != kNullPtr) return nullptr;
            stack = SearchLeafNode(key, closed);
          } else {
            SearchChildNode(key, closed, stack, target_pid);
            if (stack.empty()) return nullptr;
          }
          continue;

        case DeltaRC::kReachBaseNode:
        default:
          break;  // do nothing
      }

      return head;
    }
  }

  /**
   * @brief Search a record with a given key in a leaf node and copy its payload.
   *
   * @param[in] key a search key.
   * @param[in,out] stack a stack of traversed nodes.
   * @param[out] out a buffer for storing a read payload (ignored if nullptr).
   * @retval true if the key exists.
   * @retval false otherwise.
   */
  auto
  ReadPayload(  //
      const Key& key,
      std::vector<PageID>& stack,
      PayloadBuf* const out)  //
      -> bool
  {
    for (uintptr_t out_ptr{}; true;) {
      // check whether the node is active and has a target key
      const auto* head = mapping_table_.Load<Delta_t>(stack.back());
      switch (DC::SearchRecord(head, key, out_ptr)) {
        case DeltaRC::kRecordFound:
          if (out) {
            const auto* delta = reinterpret_cast<const Delta_t*>(out_ptr);
            out->len = static_cast<uint32_t>(delta->CopyPayload(out->data));
          }
          return true;

        case DeltaRC::kRecordNotFound:
          return false;

        case DeltaRC::kKeyIsInSibling:
          // swap a current node in a stack and retry
          stack.back() = out_ptr;
          continue;

        case DeltaRC::kNodeRemoved:
          // retry from the parent node
          stack.pop_back();
          SearchChildNode(key, kClosed, stack);
          continue;

        case DeltaRC::kReachBaseNode:
        default: {
          // search a target key in the base node
          const auto* node = reinterpret_cast<const LeafNode_t*>(out_ptr);
          const auto [rc, pos] = node->SearchRecord(key);
          if (rc != DeltaRC::kRecordFound) return false;
          if (out) {
            out->len = static_cast<uint32_t>(node->CopyPayload(pos, out->data));
          }
          return true;
        }
      }
    }
  }

  /**
   * @brief Get the head pointer of a logical node and check key existence.
   *
   * @param key a search key.
   * @param stack a stack of traversed nodes.
   * @retval 1st: the head of this logical node.
   * @retval 2nd: key existence.
   */
  auto
  GetHeadWithKeyCheck(  //
      const Key& key,
      std::vector<PageID>& stack)  //
      -> std::pair<const Delta_t*, DeltaRC>
  {
    for (uintptr_t out_ptr{}; true;) {
      // check whether the node is active and has a target key
      const auto* head = LoadValidHead(stack.back());
      auto rc = DC::SearchRecord(head, key, out_ptr);
      switch (rc) {
        case DeltaRC::kRecordFound:
        case DeltaRC::kRecordNotFound:
          break;

        case DeltaRC::kKeyIsInSibling:
          // swap a current node in a stack and retry
          stack.back() = out_ptr;
          continue;

        case DeltaRC::kNodeRemoved:
          // retry from the parent node
          stack.pop_back();
          if (stack.empty()) {  // the tree structure has modified
            stack = SearchLeafNode(key, kClosed);
          } else {
            SearchChildNode(key, kClosed, stack);
          }
          continue;

        case DeltaRC::kReachBaseNode:
        default: {
          // search a target key in the base node
          rc = reinterpret_cast<const LeafNode_t*>(out_ptr)->SearchRecord(key).first;
          break;
        }
      }

      return {head, rc};
    }
  }

  /**
   * @brief Get the head pointer of a logical node and check keys existence.
   *
   * @param key a search key.
   * @param sib_key a separator key of a right-sibling node.
   * @param stack a stack of traversed nodes.
   * @retval 1st: the head of this logical node.
   * @retval 2nd: key existence.
   */
  auto
  GetHeadForMerge(  //
      const Key& key,
      const std::optional<Key>& sib_key,
      std::vector<PageID>& stack)  //
      -> std::pair<const Delta_t*, DeltaRC>
  {
    for (uintptr_t out_ptr{}; true;) {
      // check whether the node is active and has a target key
      const auto* head = LoadValidHead(stack.back());
      auto key_found = false;
      auto sib_key_found = !sib_key;
      auto rc = DC::SearchForMerge(head, key, sib_key, out_ptr, key_found, sib_key_found);
      switch (rc) {
        case DeltaRC::kRecordFound:
        case DeltaRC::kAbortMerge:
          break;

        case DeltaRC::kKeyIsInSibling:
          // swap a current node in a stack and retry
          stack.back() = out_ptr;
          continue;

        case DeltaRC::kNodeRemoved:
          rc = DeltaRC::kAbortMerge;
          break;

        case DeltaRC::kReachBaseNode:
        default: {
          const auto* node = reinterpret_cast<const InnerNode_t*>(out_ptr);
          if (!key_found) {
            if (node->SearchRecord(key).first == DeltaRC::kRecordFound) {
              key_found = true;
            }
          }
          if (!sib_key_found) {
            if (node->SearchRecord(*sib_key).first != DeltaRC::kRecordFound) {
              rc = DeltaRC::kAbortMerge;
              break;
            }
            sib_key_found = true;
          }
          rc = (key_found && sib_key_found) ? DeltaRC::kRecordFound : DeltaRC::kAbortMerge;
          break;
        }
      }

      return {head, rc};
    }
  }

// disabled until updating to the latest APIs
#if 0  // NOLINT(readability-avoid-unconditional-preprocessor-if)
  /*####################################################################################
   * Internal scan utilities
   *##################################################################################*/

  /**
   * @brief Perform consolidation for scanning.
   *
   * @param node a node page to store records.
   * @param begin_key a search key.
   * @param closed a flag for indicating closed/open-interval.
   * @param stack a stack of traversed nodes.
   * @return the begin position for scanning.
   */
  auto
  ConsolidateForScan(  //
      Node_t*& node,
      const Key& begin_key,
      const bool closed,
      std::vector<PageID>& stack)  //
      -> size_t
  {
    Node_t* dummy_node = nullptr;

    while (true) {
      const auto* head = GetHead(begin_key, closed, stack);
      if (head->GetDeltaType() == DeltaType::kRemoveNode) continue;
      TryConsolidate(head, node, dummy_node, kIsScan);
      break;
    }

    // check the begin position for scanning
    const auto [rc, pos] = node->SearchRecord(begin_key);

    return (rc == DeltaRC::kRecordNotFound || closed) ? pos : pos + 1;
  }

  /**
   * @brief Perform scanning with a given sibling node.
   *
   * @param sib_pid the page ID of a sibling node.
   * @param node a node page to store records.
   * @param begin_key a begin key (i.e., the highest key of the previous node).
   * @param end_key an optional end key for scanning.
   * @return the next iterator for scanning.
   */
  auto
  SiblingScan(  //
      const PageID sib_pid,
      Node_t* node,
      const Key& begin_key,
      const ScanKey& end_key)  //
      -> RecordIterator_t
  {
    // consolidate a sibling node
    std::vector<PageID> stack{sib_pid};
    stack.reserve(kExpectedTreeHeight);
    const auto begin_pos = ConsolidateForScan(node, begin_key, kClosed, stack);

    // check the end position of scanning
    const auto [is_end, end_pos] = node->SearchEndPositionFor(end_key);

    return RecordIterator_t{node, begin_pos, end_pos, is_end};
  }

#endif
  /*####################################################################################
   * Internal structure modifications
   *##################################################################################*/

  /**
   * @brief Create a temporary array for sorting delta records.
   *
   */
  static auto
  CreateTempRecords()
  {
    thread_local std::array<Record, kMaxDeltaRecordNum> arr{};

    if constexpr (IsVarLenData<Key>()) {
      thread_local std::unique_ptr<KeyWOPtr, std::function<void(void*)>>  //
          page{::dbgroup::memory::Allocate<KeyWOPtr>(kMaxVarDataSize * kMaxDeltaRecordNum),
               ::dbgroup::memory::Release<KeyWOPtr>};

      const auto* top_addr = page.get();
      for (size_t i = 0; i < kMaxDeltaRecordNum; ++i) {
        arr[i].key = reinterpret_cast<Key>(component::ShiftAddr(top_addr, i * kMaxVarDataSize));
      }
    }

    return arr;
  }

  /**
   * @brief Try consolidation of a given node.
   *
   * This function will perform splitting/merging if needed.
   *
   * @param head a head delta record of a target delta chain.
   * @param stack a stack of traversed nodes.
   */
  void
  TrySMOs(  //
      Delta_t* head,
      std::vector<PageID>& stack)
  {
    NodeHeader_t* new_node = nullptr;
    NodeHeader_t* r_node = nullptr;

    // recheck other threads have modified this delta chain
    const auto pid = stack.back();
    if (head != mapping_table_.Load<Delta_t>(pid)) return;

    // prepare a consolidated node
    switch (TryConsolidate(head, new_node, r_node)) {
      case kTrySplit:
        // we use fixed-length pages, and so splitting a node must succeed
        Split(new_node, r_node, stack);
        break;

      case kTryMerge:
        if (!TryMerge(head, new_node, stack)) {
          FreePage(new_node);
          return;
        }
        break;

      case kConsolidate:
      default:
        // install a consolidated node
        if (!mapping_table_.CASStrong(pid, head, new_node)) {
          FreePage(new_node);
          return;
        }
        break;
    }
    AddToGC(head);
  }

  /**
   * @brief Consolidate a given node.
   *
   * @param[in] head the head pointer of a terget node.
   * @param[out] new_node a consolidated node (or a split-left node).
   * @param[out] r_node a split-right node if splitting is needed.
   * @return the status of a consolidation result.
   */
  auto
  TryConsolidate(  //
      const Delta_t* head,
      NodeHeader_t*& new_node,
      NodeHeader_t*& r_node)  //
      -> SMOsRC
  {
    thread_local std::vector<const Header_t*> nodes{};
    nodes.reserve(delta_threshold_);
    nodes.clear();
    auto&& records = CreateTempRecords();

    // sort delta records
    const auto rec_num = DC::Sort(head, records, nodes);

    // check whether splitting is needed
    const auto usage = head->GetUsage();
    const auto do_split = usage > max_usage_;

    // consolidate a target node
    if (head->IsLeaf()) {
      Consolidate<LeafNode_t>(new_node, r_node, nodes, records, rec_num, do_split);
    } else {
      Consolidate<InnerNode_t>(new_node, r_node, nodes, records, rec_num, do_split);
    }

    if (do_split) return kTrySplit;
    if (usage <= min_node_size_) return kTryMerge;
    return kConsolidate;
  }

  /**
   * @brief Consolidate given nodes and delta records.
   *
   * @tparam NodeT a class of nodes to be consolidated.
   * @param[out] new_node a consolidated node (or a split-left node).
   * @param[out] r_node a split-right node if splitting is needed.
   * @param[in] nodes the set of base nodes to be consolidated.
   * @param[in] arr insert/modify/delete-delta records.
   * @param[in] new_rec_num The number of delta records.
   * @param[in] do_split a flag for splitting a node.
   */
  template <class NodeT>
  void
  Consolidate(  //
      NodeHeader_t*& new_node,
      NodeHeader_t*& r_node,
      const std::vector<const Header_t*>& nodes,
      const std::array<Record, kMaxDeltaRecordNum>& arr,
      const size_t new_rec_num,
      const bool do_split)
  {
    constexpr auto kLeftmost = true;
    const auto* low_node = static_cast<const NodeT*>(nodes.back());
    const auto* high_node = static_cast<const NodeT*>(nodes.front());
    const auto level = low_node->GetLevel();

    // prepare nodes (highest keys are stored before records)
    auto* node_t = new (GetNodePage()) NodeT{page_size_, low_node->IsLeftmost(), level};
    NodeT* r_node_t = nullptr;
    if (do_split) {
      r_node_t = new (GetNodePage()) NodeT{page_size_, !kLeftmost, level};
      r_node_t->CopyHighKeyFrom(high_node);
      node_t->ReserveHighKey();  // a separator key is determined after splitting
    } else {
      node_t->CopyHighKeyFrom(high_node);
    }
    new_node = node_t;
    r_node = r_node_t;

    // perform merge-sort to consolidate a node
    size_t j = 0;
    for (int64_t k = nodes.size() - 1; k >= 0; --k) {
      const auto* node = static_cast<const NodeT*>(nodes[k]);
      const auto node_rec_num = node->GetRecordCount();

      // check a null key for inner nodes
      size_t i = 0;
      if (!node->IsLeaf() && node->IsLeftmost()) {
        NodeT::CopyRecordFrom(node_t, node, i++, r_node_t);
      }
      for (; i < node_rec_num; ++i) {
        // copy new records
        const auto& node_key = node->GetKey(i);
        for (; j < new_rec_num && Comp{}(arr[j].key, node_key); ++j) {
          NodeT::CopyRecordFrom(node_t, arr[j].ptr, r_node_t);
        }

        // check a new record is updated one
        if (j < new_rec_num && !Comp{}(node_key, arr[j].key)) {
          NodeT::CopyRecordFrom(node_t, arr[j++].ptr, r_node_t);
        } else {
          NodeT::CopyRecordFrom(node_t, node, i, r_node_t);
        }
      }
    }

    // copy remaining new records
    for (; j < new_rec_num; ++j) {
      NodeT::CopyRecordFrom(node_t, arr[j].ptr, r_node_t);
    }

    if (do_split) {
      // the lowest key of the split-right node is a separator key
      new_node->CopyHighKeyFromLowKeyOf(r_node);
    }
  }

  /**
   * @brief Try splitting a target node.
   *
   * @param l_node a split-left node to be updated.
   * @param r_node a split-right node to be inserted to this tree.
   * @param stack a stack of traversed nodes.
   */
  void
  Split(  //
      NodeHeader_t* l_node,
      const NodeHeader_t* r_node,
      std::vector<PageID>& stack)
  {
    // install the split nodes
    const auto r_pid = mapping_table_.ReservePageID();
    mapping_table_.Store(r_pid, r_node);
    l_node->SetNext(r_pid);
    const auto l_pid = stack.back();
    mapping_table_.Store(l_pid, l_node);
    stack.pop_back();  // remove the split child node to modify its parent node

    // create an index-entry delta record to complete split
    auto* entry_d =
        new (GetRecPage(Delta_t::GetDeltaSize(r_node))) Delta_t{DeltaType::kInsert, r_node, r_pid};
    const auto& key = r_node->GetLowKey();
    const auto rec_len = r_node->GetLowKeyLen() + kPtrLen + kMetaLen;

    while (true) {
      // check the current node is a root node
      if (stack.empty()) {
        if (TryRootSplit(entry_d, l_pid)) {
          ReleaseRecPage(entry_d);
          return;
        }
        SearchTargetNode(stack, key, r_pid);
        stack.pop_back();  // remove the split node
        continue;
      }

      // insert the delta record into a parent node
      while (true) {
        const auto* head = GetHead(key, kClosed, stack, r_pid);
        if (!head) break;  // the tree structure has modified, so retry

        // try to insert the index-entry delta record
        entry_d->SetNext(head, rec_len);
        if (mapping_table_.CAS(stack.back(), head, entry_d)) {
          if (entry_d->NeedConsolidation(delta_threshold_, max_usage_)) {
            TrySMOs(entry_d, stack);
          }
          return;
        }
      }
    }
  }

  /**
   * @brief Perform splitting a root node.
   *
   * @param entry_d a insert-entry delta record.
   * @param old_pid a logical node ID of an old root node.
   * @retval true if splitting succeeds.
   * @retval false otherwise.
   */
  auto
  TryRootSplit(  //
      const Delta_t* entry_d,
      const PageID old_pid)  //
      -> bool
  {
    if (root_.load(std::memory_order_relaxed) != old_pid) return false;

    // create a new root node
    auto* new_root = new (GetNodePage()) InnerNode_t{entry_d, old_pid, page_size_};
    const auto new_pid = mapping_table_.ReservePageID();
    mapping_table_.Store(new_pid, new_root);

    // install a new root page
    root_.store(new_pid, std::memory_order_relaxed);
    return true;
  }

  /**
   * @brief
   *
   * @param head the head pointer of a target node.
   * @param removed_node a removed (i.e., merged) node.
   * @param stack a stack of traversed nodes.
   * @retval true if partial merging succeeds.
   * @retval false otherwise.
   */
  auto
  TryMerge(  //
      const Delta_t* head,
      NodeHeader_t* removed_node,
      std::vector<PageID>& stack)  //
      -> bool
  {
    // insert a remove-node delta to prevent other threads from modifying this node
    auto* remove_d = new (GetRecPage(Delta_t::GetDeltaSize()))
        Delta_t{DeltaType::kRemoveNode, removed_node->GetLevel()};
    const auto rem_pid = stack.back();
    if (!mapping_table_.CASStrong(rem_pid, head, remove_d)) {
      ReleaseRecPage(remove_d);
      return false;
    }
    stack.pop_back();  // remove the child node

    // remove the index entry before merging
    const auto del_key_len = removed_node->GetLowKeyLen();
    const auto& del_key = component::DeepCopy<Key>(removed_node->GetLowKey(), del_key_len);
    auto* delete_d = TryDeleteIndexEntry(removed_node, del_key, del_key_len, stack);
    if (!delete_d) {
      // check this tree should be shrinked
      if (!TryRemoveRoot(removed_node, rem_pid, stack)) {
        // merging has failed, but consolidation succeeds
        mapping_table_.Store(rem_pid, removed_node);
        AddToGC(remove_d);
      }
      if constexpr (IsVarLenData<Key>()) {
        ::dbgroup::memory::Release<KeyWOPtr>(del_key);
      }
      return true;
    }

    // insert a merge delta into the left sibling node
    const auto rem_uintptr = reinterpret_cast<uintptr_t>(removed_node);
    auto* merge_d = new (GetRecPage(Delta_t::GetDeltaSize(removed_node)))
        Delta_t{DeltaType::kMerge, removed_node, rem_uintptr};
    const auto diff = removed_node->GetNodeDiff();
    while (true) {
      if (stack.empty()) {
        // concurrent SMOs have modified the tree structure, so reconstruct a stack
        SearchTargetNode(stack, del_key, rem_pid);
      } else {
        SearchChildNode(del_key, kOpen, stack, rem_pid);
        if (stack.empty()) continue;
      }

      while (true) {  // continue until insertion succeeds
        const auto* sib_head = GetHead(del_key, kOpen, stack, rem_pid);
        if (!sib_head) break;  // retry from searching the left sibling node

        // try to insert the merge-delta record
        merge_d->SetNext(sib_head, diff);
        if (mapping_table_.CAS(stack.back(), sib_head, merge_d)) {
          delete_d->SetSiblingPID(stack.back());  // set a shortcut
          if (merge_d->NeedConsolidation(delta_threshold_, max_usage_)) {
            TrySMOs(merge_d, stack);
          }
          if constexpr (IsVarLenData<Key>()) {
            ::dbgroup::memory::Release<KeyWOPtr>(del_key);
          }
          return true;
        }
      }
    }
  }

  /**
   * @brief Complete partial merging by deleting index-entry from this tree.
   *
   * @param removed_node a consolidated node to be removed.
   * @param del_key a lowest key of a removed node.
   * @param del_key_len the length of the lowest key.
   * @param stack a copied stack of traversed nodes.
   * @retval the delete-delta record if successful.
   * @retval nullptr otherwise.
   */
  auto
  TryDeleteIndexEntry(  //
      const NodeHeader_t* removed_node,
      const Key& del_key,
      const size_t del_key_len,
      std::vector<PageID> stack)  //
      -> Delta_t*
  {
    // check a current node can be merged
    if (stack.empty()) return nullptr;     // a root node cannot be merged
    if (del_key_len == 0) return nullptr;  // the leftmost nodes cannot be merged

    // insert the delta record into a parent node
    auto* delete_d = new (GetRecPage(Delta_t::GetDeltaSize(removed_node))) Delta_t{removed_node};
    const auto rec_len = delete_d->GetKeyLength() + kPtrLen + kMetaLen;
    const auto& sib_key = removed_node->GetHighKey();
    while (true) {
      // check the removed node is not leftmost in its parent node
      auto [head, rc] = GetHeadForMerge(del_key, sib_key, stack);
      if (rc == DeltaRC::kAbortMerge) {
        // the leftmost nodes cannot be merged
        ReleaseRecPage(delete_d);
        return nullptr;
      }

      // try to insert the index-delete delta record
      delete_d->SetNext(head, -rec_len);
      if (mapping_table_.CAS(stack.back(), head, delete_d)) break;
    }

    if (delete_d->NeedConsolidation(delta_threshold_, max_usage_)) {
      TrySMOs(delete_d, stack);
    }
    return delete_d;
  }

  /**
   * @brief Remove a root node and shrink a tree.
   *
   * @param root an old root node to be removed.
   * @param old_pid the page ID of an old root node.
   * @param stack a stack of ancestor nodes.
   * @retval true if a root node is removed.
   * @return false otherwise.
   */
  auto
  TryRemoveRoot(  //
      const NodeHeader_t* root,
      PageID old_pid,
      std::vector<PageID>& stack)  //
      -> bool
  {
    // check a given node can be shrinked
    if (!stack.empty() || root->GetRecordCount() > 1 || root->IsLeaf()) return false;

    // shrink the tree by removing a useless root node
    const auto new_pid = static_cast<const InnerNode_t*>(root)->GetLeftmostChild();
    if (mapping_table_.Load<Header_t>(new_pid)->IsLeaf()
        || !root_.compare_exchange_strong(old_pid, new_pid, std::memory_order_relaxed)) {
      return false;
    }
    AddToGC(root);
    return true;
  }

// disabled until updating to the latest APIs
#if 0  // NOLINT(readability-avoid-unconditional-preprocessor-if)
  /*####################################################################################
   * Internal bulkload utilities
   *##################################################################################*/

  /**
   * @brief Bulkload specified kay/payload pairs with a single thread.
   *
   * Note that this function does not create a root node. The main process must create a
   * root node by using the nodes constructed by this function.
   *
   * @tparam Entry a container of a key/payload pair.
   * @param iter the begin position of target records.
   * @param n the number of entries to be bulkloaded.
   * @retval 1st: the height of a constructed tree.
   * @retval 2nd: constructed nodes in the top layer.
   */
  template <class Entry>
  auto
  BulkloadWithSingleThread(  //
      BulkIter<Entry> iter,
      const size_t n)  //
      -> BulkResult
  {
    // construct a data layer (leaf nodes)
    auto&& nodes = ConstructSingleLayer<Entry>(iter, n, kIsLeaf);

    // construct index layers (inner nodes)
    size_t height = 1;
    for (auto n = nodes.size(); n > kInnerNodeCap; n = nodes.size(), ++height) {
      // continue until the number of inner nodes is sufficiently small
      nodes = ConstructSingleLayer<NodeEntry>(nodes.cbegin(), n, kIsInner);
    }

    return {height, std::move(nodes)};
  }

  /**
   * @brief Construct nodes based on given entries.
   *
   * @tparam Entry a container of a key/payload pair.
   * @param iter the begin position of target records.
   * @param n the number of entries to be bulkloaded.
   * @param is_inner a flag for indicating inner nodes.
   * @return constructed nodes.
   */
  template <class Entry>
  auto
  ConstructSingleLayer(  //
      BulkIter<Entry> iter,
      const size_t n,
      const bool is_inner)  //
      -> std::vector<NodeEntry>
  {
    // reserve space for nodes in the upper layer
    std::vector<NodeEntry> nodes{};
    nodes.reserve((n / (is_inner ? kInnerNodeCap : kLeafNodeCap)) + 1);

    // load child nodes into parent nodes
    const auto& iter_end = iter + n;
    for (Node_t* prev_node = nullptr; iter < iter_end;) {
      auto* node = new (GetNodePage()) Node_t{is_inner};
      const auto pid = mapping_table_.ReservePageID();
      mapping_table_.Store(pid, node);
      node->template Bulkload<Entry>(iter, iter_end, prev_node, pid, nodes, is_inner);
      prev_node = node;
    }

    return nodes;
  }

#endif
  /*####################################################################################
   * Internal verifiers
   *##################################################################################*/

  /**
   * @brief Verify a given page size.
   *
   * @param page_size the page size for each node.
   * @return the verified page size.
   * @throws std::invalid_argument if the page size is invalid.
   * @note This function is called in the member initializer list so that the
   * page size is verified before initializing the other members.
   */
  [[nodiscard]]
  static auto
  VerifyPageSize(              //
      const size_t page_size)  //
      -> uint32_t
  {
    if (page_size < k512 || k64Ki < page_size || !std::has_single_bit(page_size)) {
      throw std::invalid_argument{"The page size must be 512, 1024, 2048, ..., or 65536."};
    }
    if (page_size / 4 < kMaxKeyLen + kMaxPayLen) {
      throw std::invalid_argument{"The page size is too small for keys and payloads."};
    }
    const auto threshold = GetDeltaRecordThreshold(page_size);
    if (threshold == 0 || kMaxDeltaRecordNum < threshold) {
      throw std::invalid_argument{"The threshold of delta records is out of range."};
    }
    return static_cast<uint32_t>(page_size);
  }

  /*####################################################################################
   * Static assertions
   *##################################################################################*/

  // target keys must be trivially copyable.
  static_assert(IsTriviallyCopyable<Key>());

  // target payloads must be trivially copyable.
  static_assert(IsTriviallyCopyable<Payload>());

  /*####################################################################################
   * Internal member variables
   *##################################################################################*/

  /// the page size for each node.
  const uint32_t page_size_{};

  /// the number of delta records for invoking consolidation.
  const size_t delta_threshold_{GetDeltaRecordThreshold(page_size_)};

  /// the size threshold for invoking a merge-operation.
  const size_t min_node_size_{GetMinNodeSize(page_size_)};

  /// the maximum byte usage of nodes (without a header) for invoking a split-operation.
  const size_t max_usage_{page_size_ - NodeHeader_t::kHeaderLen};

  /// a root node of this Bw-tree.
  std::atomic_uint64_t root_{};

  /// a table to map logical IDs with physical pointers.
  MappingTable mapping_table_{page_size_};

  /// a garbage collector of base nodes and delta records.
  NodeGC_t gc_{};

  /// a thread-local delta-record page to reuse (only for fixed-length keys/payloads)
  inline static thread_local std::unique_ptr<void, std::function<void(void*)>>  //
      tls_delta_page_{nullptr, ::dbgroup::memory::Release<DeltaPage>};          // NOLINT
};

}  // namespace dbgroup::index::bw_tree

#endif  // BW_TREE_DBGROUP_INDEX_BW_TREE_BW_TREE_HPP_
