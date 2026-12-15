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
#include "velox/functions/sparksql/Murmur3Hash.h"

#include <folly/lang/Bits.h>

#include "velox/type/DecimalUtil.h"

namespace facebook::velox::functions::sparksql {

uint32_t Murmur3Hash::hashBytes(const StringView& input, uint32_t seed) {
  const char* i = input.data();
  const char* const end = input.data() + input.size();
  uint32_t h1 = seed;
  for (; i <= end - 4; i += 4) {
    h1 = mixH1(h1, mixK1(folly::loadUnaligned<uint32_t>(i)));
  }
  for (; i != end; ++i) {
    // Preserve Spark's signed-byte semantics when plain char is unsigned:
    // 0x80 must become 0xffffff80, not 0x00000080, before mixing.
    h1 = mixH1(h1, mixK1(static_cast<int8_t>(*i)));
  }
  return fmix(h1, input.size());
}

uint32_t Murmur3Hash::hashLongDecimal(int128_t input, uint32_t seed) {
  char out[sizeof(int128_t)];
  int32_t length = DecimalUtil::toByteArray(input, out);
  return hashBytes(StringView(out, length), seed);
}

} // namespace facebook::velox::functions::sparksql
