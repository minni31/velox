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

#include "velox/functions/sparksql/DateTimePattern.h"

#include <array>

#include "velox/common/base/Exceptions.h"

namespace facebook::velox::functions::sparksql {
namespace {

constexpr std::string_view kWeekBasedLetters{"YWwuec"};
constexpr std::string_view kUnsupportedLetters{"ABnNp"};
constexpr std::string_view kUnsupportedLettersForParsing{"EFqQ"};
constexpr std::array<std::string_view, 7> kTooManyLetters{
    "GGGGG",
    "MMMMM",
    "LLLLL",
    "EEEEE",
    "QQQQQ",
    "qqqqq",
    "yyyyyyy",
};

// Letters that java.time.format.DateTimeFormatter recognizes.
constexpr std::string_view kRecognizedLetters{
    "GuyDMLdQqYwWEecFahKkHmsSAnNVvzOXxZpBg"};
constexpr std::string_view kReservedCharacters{"#{}"};

bool contains(std::string_view letters, char letter) {
  return letters.find(letter) != std::string_view::npos;
}

bool isAsciiLetter(char c) {
  return (c >= 'a' && c <= 'z') || (c >= 'A' && c <= 'Z');
}

// Calls 'func' with each section of 'pattern' that is outside single quotes.
// Each single quote toggles between unquoted and quoted text, so an escaped
// quote ('') is an empty quoted section. Text after an unclosed quote is
// quoted.
template <typename TFunc>
void forEachUnquotedSection(std::string_view pattern, TFunc&& func) {
  bool quoted{false};
  size_t sectionStart{0};
  for (size_t i = 0; i <= pattern.size(); ++i) {
    if (i == pattern.size() || pattern[i] == '\'') {
      if (!quoted) {
        func(pattern.substr(sectionStart, i - sectionStart));
      }
      quoted = !quoted;
      sectionStart = i + 1;
    }
  }
}

// Applies Spark's own letter checks to one unquoted section. The categories are
// checked in the same order as in Spark.
void validateLetters(std::string_view text, bool isParsing) {
  for (const auto letter : text) {
    if (contains(kWeekBasedLetters, letter)) {
      VELOX_USER_FAIL(
          "Week-based datetime pattern letter is not supported: {}", letter);
    }
  }
  for (const auto letter : text) {
    if (contains(kUnsupportedLetters, letter)) {
      VELOX_USER_FAIL("Datetime pattern letter is not supported: {}", letter);
    }
    if (isParsing && contains(kUnsupportedLettersForParsing, letter)) {
      VELOX_USER_FAIL(
          "Datetime pattern letter is not supported for parsing: {}", letter);
    }
  }
  for (const auto letters : kTooManyLetters) {
    if (text.find(letters) != std::string_view::npos) {
      VELOX_USER_FAIL("Too many letters in datetime pattern: {}", letters);
    }
  }
}

// Applies the checks of java.time.format.DateTimeFormatterBuilder, which Spark
// uses to build the formatter, to one unquoted section. 'optionalDepth' is the
// number of optional sections ('[') open before 'text'.
void validateFormatterSyntax(std::string_view text, int32_t& optionalDepth) {
  for (const auto c : text) {
    if (isAsciiLetter(c) && !contains(kRecognizedLetters, c)) {
      VELOX_USER_FAIL("Unrecognized datetime pattern letter: {}", c);
    }
    if (contains(kReservedCharacters, c)) {
      VELOX_USER_FAIL("Datetime pattern contains reserved character: {}", c);
    }
    if (c == '[') {
      ++optionalDepth;
    } else if (c == ']') {
      if (optionalDepth == 0) {
        VELOX_USER_FAIL("Datetime pattern contains ']' without previous '['");
      }
      --optionalDepth;
    }
  }
}

} // namespace

void validateDateTimePattern(std::string_view pattern, bool isParsing) {
  forEachUnquotedSection(pattern, [&](std::string_view text) {
    validateLetters(text, isParsing);
  });
  // Spark applies its letter checks before it builds the java.time formatter,
  // which then rejects the pattern if the syntax is invalid.
  int32_t optionalDepth{0};
  forEachUnquotedSection(pattern, [&](std::string_view text) {
    validateFormatterSyntax(text, optionalDepth);
  });
}

} // namespace facebook::velox::functions::sparksql
