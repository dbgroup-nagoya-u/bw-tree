cmake_minimum_required(VERSION "3.11")

# decline in-source build
if("${CMAKE_SOURCE_DIR}" STREQUAL "${CMAKE_BINARY_DIR}")
  message(FATAL_ERROR "In-source builds are not allowed.")
endif()

# project information
project(
  bw_tree
  VERSION "0.5.0"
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
    BW_TREE_MAX_VARLEN_KEY_SIZE
    "256" CACHE STRING
    "The expected maximum size of a variable-length key."
  )

  set(
    BW_TREE_MAX_VARLEN_PAYLOAD_SIZE
    "256" CACHE STRING
    "The expected maximum size of a variable-length payload."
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
    GIT_TAG "7f799c1b3f01914b0d9415eda5adfcfc26119460" # v0.25.0
  )
  FetchContent_MakeAvailable(cpp-utility)

  # use our local GC
  FetchContent_Declare(
    memory-manager
    GIT_REPOSITORY "https://github.com/dbgroup-nagoya-u/memory-manager"
    GIT_TAG "f57cc527833bc97f17abafd0637952a1591d5b45" # v0.9.1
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
    BW_TREE_MAX_VARLEN_KEY_SIZE=${BW_TREE_MAX_VARLEN_KEY_SIZE}
    BW_TREE_MAX_VARLEN_PAYLOAD_SIZE=${BW_TREE_MAX_VARLEN_PAYLOAD_SIZE}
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
