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

#ifndef BW_TREE_DBGROUP_INDEX_BW_TREE_COMPONENT_METADATA_HPP_
#define BW_TREE_DBGROUP_INDEX_BW_TREE_COMPONENT_METADATA_HPP_

// C++ standard libraries
#include <cstddef>
#include <cstdint>

// local sources
#include "dbgroup/index/bw_tree/component/common.hpp"

namespace dbgroup::index::bw_tree::component
{
/**
 * @brief A class for representing record metadata.
 *
 */
class Metadata
{
 public:
  /*####################################################################################
   * Public constructors and assignment operators
   *##################################################################################*/

  /**
   * @brief Construct a new metadata object.
   *
   */
  constexpr Metadata() = default;

  /**
   * @brief Construct a new metadata object.
   *
   * @param offset an offset to a corresponding record.
   * @param key_len the length of a key in a corresponding record.
   * @param rec_len the total length of a corresponding record.
   */
  constexpr Metadata(  //
      const size_t offset,
      const size_t key_len,
      const size_t rec_len)
      : offset{static_cast<uint32_t>(offset)}
      , key_len{static_cast<uint32_t>(key_len)}
      , rec_len{static_cast<uint32_t>(rec_len)}
  {
  }

  /**
   * @brief Construct a new metadata object.
   *
   * @param deleted a flag for indicating a deleted record.
   * @param offset an offset to a corresponding record.
   * @param key_len the length of a key in a corresponding record.
   * @param rec_len the total length of a corresponding record.
   */
  constexpr Metadata(  //
      const bool deleted,
      const size_t offset,
      const size_t key_len,
      const size_t rec_len)
      : deleted{static_cast<uint32_t>(deleted)}
      , offset{static_cast<uint32_t>(offset)}
      , key_len{static_cast<uint32_t>(key_len)}
      , rec_len{static_cast<uint32_t>(rec_len)}
  {
  }

  constexpr Metadata(const Metadata&) = default;
  constexpr Metadata(Metadata&&) = default;

  constexpr auto operator=(const Metadata&) -> Metadata& = default;
  constexpr auto operator=(Metadata&&) -> Metadata& = default;

  /*####################################################################################
   * Public destructors
   *##################################################################################*/

  /**
   * @brief Destroy the metadata object.
   *
   */
  ~Metadata() = default;

  /*####################################################################################
   * Public getters/setters
   *##################################################################################*/

  /**
   * @return the length of a payload in a corresponding record.
   */
  [[nodiscard]] constexpr auto
  GetPayloadLength() const  //
      -> size_t
  {
    return rec_len - key_len;
  }

  /*####################################################################################
   * Public member variables
   *##################################################################################*/

  /// a flag for indicating whether a corresponding record is deleted.
  uint32_t deleted : 1 {};

  /// an offset to a corresponding record.
  uint32_t offset : 17 {};

  /// the length of a key in a corresponding record.
  uint32_t key_len : 16 {};

  /// the total length of a corresponding record.
  uint32_t rec_len : 16 {};
};

}  // namespace dbgroup::index::bw_tree::component

#endif  // BW_TREE_DBGROUP_INDEX_BW_TREE_COMPONENT_METADATA_HPP_
