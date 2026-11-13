import unittest

from pyobiee.functions import get_schema

SCHEMA_XML = (
    '<RowsetSchema xmlns="urn:schemas-microsoft-com:xml-analysis:rowset">'
    '<Column columnHeading="Year"/><Column columnHeading="Revenue"/>'
    '</RowsetSchema>'
)


class FakeResults:
    def __init__(self, rowset, error=None):
        self.rowset = rowset
        self.error = error


class FakeViewService:
    def __init__(self):
        self.xml_calls = []
        self.sql_calls = []

    def execute_xml_query(self, report_ref, output_format, report_params=None):
        self.xml_calls.append({'report_ref': report_ref,
                               'output_format': output_format,
                               'report_params': report_params})
        return FakeResults(rowset=SCHEMA_XML)

    def execute_sql_query(self, sql, output_format):
        self.sql_calls.append({'sql': sql, 'output_format': output_format})
        return FakeResults(rowset=SCHEMA_XML)


class GetSchemaTests(unittest.TestCase):

    def test_forwards_report_params_to_schema_query(self):
        # Without this the schema of a prompted report is computed un-prompted,
        # so the header count can disagree with the SAWRowsetData rows.
        service = FakeViewService()
        params = {'saw0': {'name': 'Period', 'QualifierValue': {'values': ['2026']}}}
        headers = get_schema(service, 'report', '/shared/My Report', report_params=params)
        self.assertEqual(headers, ['Year', 'Revenue'])
        self.assertEqual(len(service.xml_calls), 1)
        self.assertEqual(service.xml_calls[0]['output_format'], 'SAWRowsetSchema')
        self.assertEqual(service.xml_calls[0]['report_params'], params)

    def test_report_params_default_to_none(self):
        service = FakeViewService()
        headers = get_schema(service, 'report', '/shared/My Report')
        self.assertEqual(headers, ['Year', 'Revenue'])
        self.assertIsNone(service.xml_calls[0]['report_params'])

    def test_sql_schema_query_unaffected(self):
        service = FakeViewService()
        headers = get_schema(service, 'sql', 'SELECT 1 FROM X')
        self.assertEqual(headers, ['Year', 'Revenue'])
        self.assertEqual(service.xml_calls, [])
        self.assertEqual(service.sql_calls[0]['output_format'], 'SAWRowsetSchema')


if __name__ == '__main__':
    unittest.main()
