cmake_minimum_required(VERSION "3.11")

# decline in-source build
if("${CMAKE_SOURCE_DIR}" STREQUAL "${CMAKE_BINARY_DIR}")
  message(FATAL_ERROR "In-source builds are not allowed.")
endif()

# project information
project(
  bw_tree
  VERSION "0.1.0"
  DESCRIPTION "An open-source Bw-tree library."
  LANGUAGES "CXX"
)

if(NOT TARGET dbgroup::${PROJECT_NAME})
  # enable features
  include(FetchContent)

  #----------------------------------------------------------------------------#
  # Build parameters
  #----------------------------------------------------------------------------#

  set(
    BW_TREE_DEFAULT_PAGE_SIZE
    "1024" CACHE STRING
    "The default page size in bytes."
  )

  set(
    BW_TREE_DELTA_RECORD_NUM_THRESHOLD
    "(2UL * std::countr_zero(page_size >> 8UL))" CACHE STRING
    "Invoking consolidation if the number of delta records exceeds this threshold (an expression of page_size)."
  )

  set(
    BW_TREE_MAX_DELTA_RECORD_NUM
    "64" CACHE STRING
    "Waiting for other threads if the number of delta records exceeds this threshold."
  )

  set(
    BW_TREE_MIN_NODE_SIZE
    "(page_size / 16)" CACHE STRING
    "Invoking a merge-operation if the size of a node becomes lower than this threshold (an expression of page_size)."
  )

  set(
    BW_TREE_MAX_MERGED_SIZE
    "(page_size / 2)" CACHE STRING
    "Merging a node with its right sibling only if their total size does not exceed this threshold (an expression of page_size)."
  )

  set(
    BW_TREE_MAX_VARLEN_KEY_SIZE
    "128" CACHE STRING
    "The expected maximum size of a variable-length key."
  )

  set(
    BW_TREE_MAX_VARLEN_PAYLOAD_SIZE
    "128" CACHE STRING
    "The expected maximum size of a variable-length payload."
  )

  set(
    BW_TREE_RETRY_THRESHOLD
    "10" CACHE STRING
    "The maximum number of retries for preventing busy loops."
  )

  set(
    BW_TREE_SLEEP_TIME
    "10" CACHE STRING
    "A sleep time for preventing busy loops [us]."
  )

  #----------------------------------------------------------------------------#
  # Configurations
  #----------------------------------------------------------------------------#

  # use multi-threads
  find_package(Threads)

  # use our C++ utilities
  FetchContent_Declare(
    cpp-utility
    GIT_REPOSITORY "https://github.com/dbgroup-nagoya-u/cpp-utility"
    GIT_TAG "097928cece0ec53b873fffb2c0df3ef005887ec8" # v0.21.0
  )
  FetchContent_MakeAvailable(cpp-utility)

  # use our local GC
  FetchContent_Declare(
    memory-manager
    GIT_REPOSITORY "https://github.com/dbgroup-nagoya-u/memory-manager"
    GIT_TAG "241dfe8d449e7f463a16ac5a18e9e4898f256fe0" # v0.8.0
  )
  FetchContent_MakeAvailable(memory-manager)

  #----------------------------------------------------------------------------#
  # Build targets
  #----------------------------------------------------------------------------#

  add_library(${PROJECT_NAME} INTERFACE)
  add_library(dbgroup::${PROJECT_NAME} ALIAS ${PROJECT_NAME})
  target_compile_features(${PROJECT_NAME} INTERFACE
    "cxx_std_20"
  )
  target_compile_definitions(${PROJECT_NAME} INTERFACE
    BW_TREE_DEFAULT_PAGE_SIZE=${BW_TREE_DEFAULT_PAGE_SIZE}
    BW_TREE_DELTA_RECORD_NUM_THRESHOLD=${BW_TREE_DELTA_RECORD_NUM_THRESHOLD}
    BW_TREE_MAX_DELTA_RECORD_NUM=${BW_TREE_MAX_DELTA_RECORD_NUM}
    BW_TREE_MIN_NODE_SIZE=${BW_TREE_MIN_NODE_SIZE}
    BW_TREE_MAX_MERGED_SIZE=${BW_TREE_MAX_MERGED_SIZE}
    BW_TREE_MAX_VARLEN_KEY_SIZE=${BW_TREE_MAX_VARLEN_KEY_SIZE}
    BW_TREE_MAX_VARLEN_PAYLOAD_SIZE=${BW_TREE_MAX_VARLEN_PAYLOAD_SIZE}
    BW_TREE_RETRY_THRESHOLD=${BW_TREE_RETRY_THRESHOLD}
    BW_TREE_SLEEP_TIME=${BW_TREE_SLEEP_TIME}
  )
  target_include_directories(${PROJECT_NAME} INTERFACE
    "${CMAKE_CURRENT_SOURCE_DIR}/include"
  )
  target_link_libraries(${PROJECT_NAME} INTERFACE
    dbgroup::cpp_utility
    dbgroup::memory_manager
  )

  #----------------------------------------------------------------------------#
  # Build unit tests if required
  #----------------------------------------------------------------------------#

  option(BW_TREE_BUILD_TESTS "Building unit tests for this library if ON." OFF)
  if(${BW_TREE_BUILD_TESTS})
    # enable CTest
    enable_testing()
    # include unit tests
    add_subdirectory("${CMAKE_CURRENT_SOURCE_DIR}/test")
  endif()
endif()
