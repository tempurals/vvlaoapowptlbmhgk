import unittest

import parity


class ShapeComparisonTests(unittest.TestCase):
    def test_one_empty_collection_does_not_match_a_populated_collection(self):
        differences = parity.compare({"data": []}, {"data": [{"id": "one"}]})
        self.assertTrue(any(differences))

    def test_matching_empty_collections_cover_only_container_shape(self):
        self.assertEqual(parity.compare({"data": []}, {"data": []}), ([], [], []))
        self.assertEqual(parity.shape({"data": []}), {".data": "empty[]"})

    def test_required_fields_are_not_ignored(self):
        differences = parity.compare({"data": {"id": "one"}}, {"data": {}})
        self.assertIn(".data.id", differences[0])

    def test_value_types_are_compared(self):
        self.assertEqual(parity.compare({"data": {"id": "one"}}, {"data": {"id": 1}})[2], [".data.id"])
