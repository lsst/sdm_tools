# This file is part of sdm_tools.
#
# LSST Data Management System
# This product includes software developed by the
# LSST Project (http://www.lsst.org/).
# See COPYRIGHT file at the top of the source tree.
#
# This program is free software: you can redistribute it and/or modify
# it under the terms of the GNU General Public License as published by
# the Free Software Foundation, either version 3 of the License, or
# (at your option) any later version.
#
# This program is distributed in the hope that it will be useful,
# but WITHOUT ANY WARRANTY; without even the implied warranty of
# MERCHANTABILITY or FITNESS FOR A PARTICULAR PURPOSE. See the
# GNU General Public License for more details.
#
# You should have received a copy of the LSST License Statement and
# the GNU General Public License along with this program.  If not,
# see <https://www.lsstcorp.org/LegalNotices/>.

import unittest

from felis import Schema

from lsst.sdm.tools._build_datalink_metadata import filter_columns


class BuildDatalinkMetadataTestCase(unittest.TestCase):
    """Tests for DataLink metadata."""

    def test_filter_columns_order(self) -> None:
        """Test that columns are sorted on index, and those without index are
        last.
        """
        indexes = {"no_index1": None, "two": 2, "zero": 0, "no_index2": None, "one": 1}
        columns = [
            {
                "name": name,
                "@id": f"#{name}",
                "datatype": "int",
                "description": "Test column",
                "tap:principal": 1,
                "tap:column_index": index,
            }
            for name, index in indexes.items()
        ]
        table = {"name": "table", "@id": "#table", "description": "Test table", "columns": columns}
        schema = Schema.model_validate({"name": "schema", "@id": "#schema", "tables": [table]})
        self.assertEqual(
            filter_columns(schema.tables[0], "tap:principal"),
            ["zero", "one", "two", "no_index1", "no_index2"],
        )


if __name__ == "__main__":
    unittest.main()
