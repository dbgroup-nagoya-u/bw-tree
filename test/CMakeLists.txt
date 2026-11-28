#------------------------------------------------------------------------------#
# Configuration: sanitizers
#------------------------------------------------------------------------------#

set(
  BW_TREE_TEST_SANITIZER
  "none" CACHE STRING
  "Sanitizers for unit tests and their dependencies (none, thread, or address)."
)
set_property(CACHE BW_TREE_TEST_SANITIZER PROPERTY STRINGS none thread address)

if(BW_TREE_TEST_SANITIZER STREQUAL "thread")
  set(DBGROUP_SANITIZER_FLAGS -fsanitize=thread)
  if(CMAKE_CXX_COMPILER_ID STREQUAL "GNU")
    message(WARNING
      "[bw_tree] GCC's ThreadSanitizer may abort with \"unexpected memory mapping\" "
      "under address space layout randomization. Use Clang 18 or later, or run "
      "tests via \"setarch $(uname -m) -R\".")
  endif()
elseif(BW_TREE_TEST_SANITIZER STREQUAL "address")
  # make UBSan errors fail unit tests
  set(DBGROUP_SANITIZER_FLAGS
    -fsanitize=address,undefined
    -fno-sanitize-recover=undefined
    -fno-omit-frame-pointer
  )
elseif(NOT BW_TREE_TEST_SANITIZER STREQUAL "none")
  message(FATAL_ERROR
    "[bw_tree] BW_TREE_TEST_SANITIZER must be none, thread, or address.")
endif()

if(DBGROUP_SANITIZER_FLAGS)
  if(DBGROUP_TEST_OVERRIDE_MIMALLOC)
    message(FATAL_ERROR
      "[bw_tree] Sanitizers cannot be used with DBGROUP_TEST_OVERRIDE_MIMALLOC.")
  endif()

  # instrument test fixtures and libraries fetched below
  add_compile_options(${DBGROUP_SANITIZER_FLAGS})
  string(REPLACE ";" " " DBGROUP_SANITIZER_LINK_FLAGS "${DBGROUP_SANITIZER_FLAGS}")
  set(CMAKE_EXE_LINKER_FLAGS "${CMAKE_EXE_LINKER_FLAGS} ${DBGROUP_SANITIZER_LINK_FLAGS}")

  # instrument our dependencies built in the parent directory
  foreach(DBGROUP_DEP_TARGET cpp_utility memory_manager)
    if(TARGET ${DBGROUP_DEP_TARGET})
      target_compile_options(${DBGROUP_DEP_TARGET} PRIVATE ${DBGROUP_SANITIZER_FLAGS})
    endif()
  endforeach()
endif()

#------------------------------------------------------------------------------#
# Configuration: our libraries
#------------------------------------------------------------------------------#

include(FetchContent)

# overwrite variable data size (used for both keys and payloads)
if(BW_TREE_MAX_VARLEN_KEY_SIZE LESS BW_TREE_MAX_VARLEN_PAYLOAD_SIZE)
  set(DBGROUP_TEST_VARLEN_SIZE "${BW_TREE_MAX_VARLEN_KEY_SIZE}")
else()
  set(DBGROUP_TEST_VARLEN_SIZE "${BW_TREE_MAX_VARLEN_PAYLOAD_SIZE}")
endif()
set(
  DBGROUP_TEST_MAX_VARLEN_DATA_SIZE
  "${DBGROUP_TEST_VARLEN_SIZE}" CACHE STRING "" FORCE
)

FetchContent_Declare(
  index_fixtures
  GIT_REPOSITORY "https://github.com/dbgroup-nagoya-u/index-fixtures"
  GIT_TAG "97c859f2583c65e64fc2429d0a060b16bafdeaa6" # v0.4.0
)
FetchContent_MakeAvailable(index_fixtures)

#------------------------------------------------------------------------------#
# Build Unit Tests
#------------------------------------------------------------------------------#

# define function to add unit tests in the same format
function(ADD_DBGROUP_TEST DBGROUP_TEST_TARGET)
  add_executable(${DBGROUP_TEST_TARGET}
    "${CMAKE_CURRENT_SOURCE_DIR}/${DBGROUP_TEST_TARGET}.cpp"
  )
  target_compile_features(${DBGROUP_TEST_TARGET} PRIVATE
    "cxx_std_20"
  )
  target_compile_options(${DBGROUP_TEST_TARGET} PRIVATE
    $<$<STREQUAL:"${CMAKE_BUILD_TYPE}","Release">:-march=native>
    $<$<STREQUAL:"${CMAKE_BUILD_TYPE}","Debug">:-g3>
    -Wall
    -Wextra
  )
  target_link_libraries(${DBGROUP_TEST_TARGET} PRIVATE
    dbgroup::${PROJECT_NAME}
    dbgroup::index_fixtures
  )
  add_test(NAME ${DBGROUP_TEST_TARGET} COMMAND $<TARGET_FILE:${DBGROUP_TEST_TARGET}>)
endfunction()

# add unit tests to build targets
ADD_DBGROUP_TEST("metadata_test")
ADD_DBGROUP_TEST("delta_record_test")
ADD_DBGROUP_TEST("node_test")
ADD_DBGROUP_TEST("single_thread_test")
ADD_DBGROUP_TEST("multi_thread_test")
