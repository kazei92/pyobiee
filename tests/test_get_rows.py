import unittest
from unittest import mock

from pyobiee.functions import QueryError, get_rows

NS = 'urn:schemas-microsoft-com:xml-analysis:rowset'


class FakeResults:
    def __init__(self, rowset, finished=True, queryID='q1', error=None):
        self.rowset = rowset
        self.finished = finished
        self.queryID = queryID
        self.error = error


ROW_FULL = '<rowset xmlns="{ns}"><Row><Column0>a</Column0><Column1>b</Column1></Row></rowset>'.format(ns=NS)
ROW_PARTIAL = '<rowset xmlns="{ns}"><Row><Column0>c</Column0></Row></rowset>'.format(ns=NS)


class FakeViewService:
    """Stands in for XMLViewService; serves canned responses for a 'sql' query."""

    def __init__(self, responses):
        self.responses = list(responses)
        self.execute_calls = 0

    def _next(self):
        self.execute_calls += 1
        if self.responses:
            return self.responses.pop(0)
        return FakeResults(rowset=None)  # never run out; retries simply exhaust

    def execute_sql_query(self, sql, output_format):
        return self._next()

    def execute_xml_query(self, report_ref, output_format, report_params=None):
        return self._next()

    def fetch_next(self, query_id):
        return self._next()


class GetRowsTests(unittest.TestCase):

    def test_raises_immediately_on_server_error(self):
        service = FakeViewService([FakeResults(rowset=None, error='User is not allowed')])
        with mock.patch('pyobiee.functions.time.sleep'):
            with self.assertRaises(QueryError) as ctx:
                get_rows(service, 'sql', 'SELECT 1', ['a', 'b'], None)
        self.assertIn('User is not allowed', ctx.exception.message)
        # A server-side error must not burn through the 30-attempt retry loop
        self.assertEqual(service.execute_calls, 1)

    def test_raises_query_error_when_retries_exhausted(self):
        service = FakeViewService([FakeResults(rowset=None)] * 30)
        with mock.patch('pyobiee.functions.time.sleep'):
            with self.assertRaises(QueryError) as ctx:
                get_rows(service, 'sql', 'SELECT 1', ['a', 'b'], None)
        self.assertEqual(service.execute_calls, 30)
        self.assertIn('timeout', ctx.exception.message)

    def test_fetch_next_error_raises(self):
        service = FakeViewService([
            FakeResults(rowset=ROW_FULL, finished=False),
            FakeResults(rowset=None, error='Session expired'),
        ])
        with self.assertRaises(QueryError) as ctx:
            get_rows(service, 'sql', 'SELECT 1', ['a', 'b'], None)
        self.assertIn('Session expired', ctx.exception.message)

    def test_happy_path_paginates_until_finished(self):
        service = FakeViewService([
            FakeResults(rowset=ROW_FULL, finished=False),
            FakeResults(rowset=ROW_PARTIAL, finished=True),
        ])
        data = get_rows(service, 'sql', 'SELECT 1', ['a', 'b'], None)
        self.assertEqual(data, [['a', 'b'], ['c', None]])


if __name__ == '__main__':
    unittest.main()
