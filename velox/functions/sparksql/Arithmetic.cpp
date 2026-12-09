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

#include "velox/functions/sparksql/Arithmetic.h"

#include <fast_float/fast_float.h>
#include <fmt/format.h>
#include <algorithm>
#include <array>

namespace facebook::velox::functions::sparksql::detail {

double roundLargeScale(double value, int32_t scale) {
  const double magnitude = std::abs(value);
  if (scale < -308 || magnitude == 0) {
    return 0;
  }
  // At this magnitude, even the spacing toward zero exceeds 10^-309.
  constexpr double kIdentityThreshold = std::numeric_limits<double>::min() /
      std::numeric_limits<double>::epsilon();
  if (scale >= 324 || (scale > 308 && magnitude >= kIdentityThreshold)) {
    return value;
  }

  // The longest output is "0." followed by 323 fractional digits. Negative
  // scales need at most 309 integral digits and a leading carry digit.
  std::array<char, 326> buffer;
  char* end;
  if (scale < 0) {
    if (magnitude < 1e22) {
      return 0;
    }

    // Every remaining input is an exact integer. Fixed formatting preserves
    // all its digits, unlike shortest-round-trip or Java decimal formatting.
    buffer[0] = '0';
    auto* digits = buffer.data() + 1;
    end = fmt::format_to(digits, "{:.0f}", magnitude);
    const auto retained = end - digits + scale;
    if (retained < 0) {
      return 0;
    }
    if (digits[retained] >= '5') {
      auto* position = digits + retained - 1;
      while (*position == '9') {
        *position-- = '0';
      }
      ++*position;
    }
    std::fill(digits + retained, end, '0');
  } else {
    // The remaining tiny values cannot be exact decimal halfway values at
    // these scales, so HALF_EVEN formatting also gives the HALF_UP result.
    end = fmt::format_to(buffer.data(), "{:.{}f}", magnitude, scale);
  }

  double rounded;
  const auto [parsedEnd, error] =
      fast_float::from_chars(buffer.data(), end, rounded);
  VELOX_CHECK_EQ(parsedEnd - buffer.data(), end - buffer.data());
  // A rounded multiple such as 2e308 legitimately overflows to infinity.
  VELOX_CHECK(
      error == std::errc{} ||
          (error == std::errc::result_out_of_range && std::isinf(rounded)),
      "Failed to parse rounded floating-point value: {}",
      static_cast<int>(error));
  return std::copysign(rounded, value);
}

} // namespace facebook::velox::functions::sparksql::detail
