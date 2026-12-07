/*
 * Copyright (c) Facebook, Inc. and its affiliates.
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

#include "velox/dwio/common/FlatMapHelper.h"
#include "velox/vector/tests/utils/VectorTestBase.h"

#include <gtest/gtest.h>
#include <algorithm>

namespace facebook::velox::dwio::common::flatmap {
namespace {

class FlatMapCopyTest : public testing::Test,
                        public velox::test::VectorTestBase {
 protected:
  static void SetUpTestSuite() {
    memory::MemoryManager::testingSetInstance({});
  }
};

TEST_F(FlatMapCopyTest, appendDictionaryArrays) {
  auto alphabet =
      makeArrayVectorFromJson<int64_t>({"[10, null, 11]", "[]", "[30, 31]"});
  auto source = BaseVector::wrapInDictionary(
      makeNulls({false, false, false, true, true}),
      makeIndices({2, 0, 1, 2, 0}),
      5,
      alphabet);
  auto prefix = makeArrayVectorFromJson<int64_t>({"null", "[99]"});
  auto suffix = makeArrayVectorFromJson<int64_t>({"[42]"});
  const auto& type = source->type();
  VectorPtr result;
  initializeVector(
      result, type, *pool(), {prefix.get(), source.get(), suffix.get()});

  copy(type, *result, 0, *prefix, 0, 2);
  copy(type, *result, 2, *source, 0, 5);
  ASSERT_EQ(result->size(), 7);
  copyOne(type, *result, 7, *suffix, 0);

  velox::test::assertEqualVectors(
      makeArrayVectorFromJson<int64_t>({
          "null",
          "[99]",
          "[30, 31]",
          "[10, null, 11]",
          "[]",
          "null",
          "null",
          "[42]",
      }),
      result);
}

TEST_F(FlatMapCopyTest, dictionaryArraySliceAcrossNullWords) {
  auto alphabet = makeArrayVectorFromJson<int64_t>({"[10]", "[20]"});
  auto source = BaseVector::wrapInDictionary(
      makeNulls(72, [](auto row) { return row == 65 || row == 67; }),
      makeIndices(72, [](auto row) { return row % 2; }),
      72,
      alphabet);
  const auto& type = source->type();
  VectorPtr result;
  initializeVector(result, type, *pool(), {source.get()});
  // Initialize unused null words so an incorrect index cannot pass by chance.
  std::fill_n(
      result->mutableNulls(source->size())->asMutable<uint64_t>(),
      bits::nwords(source->size()),
      bits::kNotNull64);

  copy(type, *result, 0, *source, 64, 4);

  velox::test::assertEqualVectors(
      makeArrayVectorFromJson<int64_t>({"[10]", "null", "[10]", "null"}),
      result);
}

TEST_F(FlatMapCopyTest, dictionaryArraysWithoutNulls) {
  auto alphabet = makeArrayVectorFromJson<int64_t>({"[10]", "[]", "[30]"});
  alphabet->resetNulls();
  auto source = BaseVector::wrapInDictionary(
      nullptr, makeIndices({2, 0, 1, 2}), 4, alphabet);
  const auto& type = source->type();
  VectorPtr result;
  initializeVector(result, type, *pool(), {source.get()});
  ASSERT_EQ(result->rawNulls(), nullptr);

  copy(type, *result, 0, *source, 0, 4);

  velox::test::assertEqualVectors(
      makeArrayVectorFromJson<int64_t>({"[30]", "[10]", "[]", "[30]"}), result);
}

} // namespace
} // namespace facebook::velox::dwio::common::flatmap
