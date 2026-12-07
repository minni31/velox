# Copyright (c) Facebook, Inc. and its affiliates.
#
# Licensed under the Apache License, Version 2.0 (the "License");
# you may not use this file except in compliance with the License.
# You may obtain a copy of the License at
#
#     http://www.apache.org/licenses/LICENSE-2.0
#
# Unless required by applicable law or agreed to in writing, software
# distributed under the License is distributed on an "AS IS" BASIS,
# WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
# See the License for the specific language governing permissions and
# limitations under the License.

import json
import os
import tempfile
import unittest
from pathlib import Path
from unittest.mock import patch

from scripts.ci import signature


class AggregateSignaturesTest(unittest.TestCase):
    def setUp(self):
        directory = tempfile.TemporaryDirectory()
        self.addCleanup(directory.cleanup)
        self.directory = Path(directory.name)
        self.output = self.directory / "github_output"
        self.bias_path = self.directory / "bias_functions"
        self.error_path = self.directory / "errors"
        environment = patch.dict(os.environ, {"GITHUB_OUTPUT": str(self.output)})
        environment.start()
        self.addCleanup(environment.stop)
        self.histogram_signatures = {
            "histogram_numeric": ["(double,integer) -> array(row(x double,y double))"],
            "histogram_numeric_partial": ["(double,integer) -> varbinary"],
            "histogram_numeric_merge": ["(varbinary) -> varbinary"],
            "histogram_numeric_merge_extract_array_row_double_double_endrow": [
                "(varbinary) -> array(row(x double,y double))"
            ],
        }

    def run_bias(self, base, contender, exclude):
        unchanged = {
            "avg": ["(double) -> double"],
            "min": ["(bigint) -> bigint"],
            "max": ["(bigint) -> bigint"],
            "first": ["(bigint) -> bigint"],
        }
        base_path = self.directory / "base.json"
        contender_path = self.directory / "contender.json"
        base_path.write_text(json.dumps({**unchanged, **base}))
        contender_path.write_text(json.dumps({**unchanged, **contender}))
        arguments = [
            "bias_aggregates",
            "--group",
            "spark",
            str(base_path),
            str(contender_path),
            str(self.bias_path),
            str(self.error_path),
        ]
        for function in exclude:
            arguments.extend(["--exclude", function])
        return signature.bias_aggregates(signature.parse_args(arguments))

    def test_excludes_aggregate_and_companions(self):
        self.assertEqual(
            self.run_bias({}, self.histogram_signatures, ["histogram_numeric"]), 0
        )
        self.assertEqual(
            self.output.read_text(),
            "spark_aggregate_error=false\nspark_aggregate_functions=false\n",
        )
        self.assertFalse(self.bias_path.exists())

    def test_keeps_supported_aggregates(self):
        contender = {
            **self.histogram_signatures,
            "count": ["(bigint) -> bigint"],
            "sum": ["(bigint) -> bigint"],
        }
        self.assertEqual(
            self.run_bias({}, contender, ["histogram_numeric", "count"]), 0
        )
        self.assertEqual(self.bias_path.read_text(), "sum")
        self.assertIn("spark_aggregate_functions=true\n", self.output.read_text())

    def test_default_excludes_nothing(self):
        self.assertEqual(self.run_bias({}, self.histogram_signatures, []), 0)
        self.assertEqual(self.bias_path.read_text(), "histogram_numeric")
        self.assertIn("spark_aggregate_functions=true\n", self.output.read_text())

    def test_exclusions_preserve_signature_errors(self):
        self.assertEqual(
            self.run_bias(self.histogram_signatures, {}, ["histogram_numeric"]), 0
        )
        self.assertEqual(
            self.output.read_text(),
            "spark_aggregate_error=true\nspark_aggregate_functions=false\n",
        )
        self.assertIn(
            "Function 'histogram_numeric' has been removed.",
            self.error_path.read_text(),
        )
        self.assertFalse(self.bias_path.exists())


if __name__ == "__main__":
    unittest.main()
