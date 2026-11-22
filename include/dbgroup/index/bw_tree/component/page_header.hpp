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

#ifndef BW_TREE_DBGROUP_INDEX_BW_TREE_COMPONENT_PAGE_HEADER_HPP_
#define BW_TREE_DBGROUP_INDEX_BW_TREE_COMPONENT_PAGE_HEADER_HPP_

// C++ standard libraries
#include <cstddef>
#include <cstdint>

// local sources
#include "dbgroup/index/bw_tree/component/common.hpp"

namespace dbgroup::index::bw_tree::component
{
/**
 * @brief A common header of pages (i.e., base nodes and delta records).
 *
 * Base nodes and delta records are stored in the same slots of a mapping table, so
 * they share this header to check their types without knowing their actual classes.
 * Note that some fields have different meanings for base nodes and delta records
 * (see each field).
 *
 * @tparam Key a target key class.
 * @tparam Comp a comparator class for keys.
 */
template <class Key, class Comp>
class PageHeader
{
 public:
  /*####################################################################################
   * Public constructors and assignment operators
   *##################################################################################*/

  PageHeader(const PageHeader&) = delete;
  PageHeader(PageHeader&&) = delete;

  auto operator=(const PageHeader&) -> PageHeader& = delete;
  auto operator=(PageHeader&&) -> PageHeader& = delete;

  /*####################################################################################
   * Public destructors
   *##################################################################################*/

  ~PageHeader() = default;

  /*####################################################################################
   * Public getters
   *##################################################################################*/

  /**
   * @retval true if this is a leaf node or a delta record in the leaf level.
   * @retval false otherwise.
   */
  [[nodiscard]] constexpr auto
  IsLeaf() const  //
      -> bool
  {
    return level_ == 0;
  }

  /**
   * @return the level where this page is (zero for the leaf level).
   */
  [[nodiscard]] constexpr auto
  GetLevel() const  //
      -> size_t
  {
    return level_;
  }

  /**
   * @return the modification type of this page (`kNotDelta` for base nodes).
   */
  [[nodiscard]] constexpr auto
  GetDeltaType() const  //
      -> DeltaType
  {
    return static_cast<DeltaType>(delta_type_);
  }

  /**
   * @return the byte usage of the logical node (without a header) including delta
   * records.
   */
  [[nodiscard]] constexpr auto
  GetUsage() const  //
      -> size_t
  {
    return usage_;
  }

  /**
   * @return the number of records in a base node or delta records in a chain.
   */
  [[nodiscard]] constexpr auto
  GetRecordCount() const  //
      -> size_t
  {
    return rec_num_;
  }

  /**
   * @brief Get the next pointer of a delta record or the sibling of a base node.
   *
   * @tparam T an expected class to be loaded.
   * @return the address of the next page in a delta chain (delta records) or the
   * page ID of a right sibling node (base nodes).
   */
  template <class T = const PageHeader*>
  [[nodiscard]] constexpr auto
  GetNext() const  //
      -> T
  {
    return reinterpret_cast<T>(next_);
  }

 protected:
  /*####################################################################################
   * Internal constructors
   *##################################################################################*/

  /**
   * @brief Construct a new header.
   *
   * @param level the level where this page is.
   * @param delta_type the type of this page.
   * @param usage the byte usage of a logical node (without a header).
   */
  constexpr PageHeader(  //
      const size_t level,
      const DeltaType delta_type,
      const size_t usage = 0)
      : delta_type_{static_cast<uint8_t>(delta_type)}
      , level_{static_cast<uint8_t>(level)}
      , usage_{static_cast<uint32_t>(usage)}
  {
  }

  /*####################################################################################
   * Internal member variables
   *##################################################################################*/

  /// the type of delta records (`kNotDelta` for base nodes).
  uint8_t delta_type_{};

  /// the level where this page is (zero for the leaf level).
  uint8_t level_{};

  /// the number of records in a base node or delta records in a chain.
  uint16_t rec_num_{};

  /// the byte usage of the logical node (without a header) including delta records.
  uint32_t usage_{};

  /// the next page in a delta chain (delta records) or the page ID of a right sibling
  /// node (base nodes).
  uintptr_t next_{kNullPtr};
};

}  // namespace dbgroup::index::bw_tree::component

#endif  // BW_TREE_DBGROUP_INDEX_BW_TREE_COMPONENT_PAGE_HEADER_HPP_
