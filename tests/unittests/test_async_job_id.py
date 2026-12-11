import unittest
from unittest import mock

from tap_twitter_ads.exceptions import TwitterAdsClientError
from tap_twitter_ads.streams import Reports


class TestAsyncJobId(unittest.TestCase):
    """Verify async stats job id extraction and validation."""

    def test_get_job_id_prefers_id_str(self):
        self.assertEqual(Reports.get_job_id({'id_str': '123', 'id': 456}), '123')

    def test_get_job_id_falls_back_to_id(self):
        self.assertEqual(Reports.get_job_id({'id': 456}), '456')

    def test_get_job_id_missing(self):
        self.assertIsNone(Reports.get_job_id({'status': 'QUEUED'}))
        self.assertIsNone(Reports.get_job_id(None))

    def _post(self, response):
        stream = Reports()
        with mock.patch.object(Reports, 'post_resource', return_value=response):
            return stream.post_queued_async_jobs(
                mock.Mock(), 'acc', 'rep', 'CAMPAIGN', ['a'], 'DAY', None,
                ['ENGAGEMENT'], 'ALL_ON_TWITTER', 's', 'e', None, None)

    def test_post_queued_jobs_uses_id_fallback(self):
        self.assertEqual(self._post({'data': {'id': 789}}), ['789'])

    def test_post_queued_jobs_raises_without_id(self):
        with self.assertRaises(TwitterAdsClientError):
            self._post({'data': {'status': 'QUEUED'}})

    @mock.patch('tap_twitter_ads.streams.time.sleep')
    def test_polling_matches_status_with_numeric_id_only(self, mocked_sleep):
        """Status response has numeric `id` and no `id_str`: URL returned, queued id removed."""
        stream = Reports()
        status = {'id': 789, 'status': 'SUCCESS', 'url': 'https://example.com/result.json.gz'}
        queued_job_ids = ['789']
        with mock.patch.object(Reports, 'get_resource', return_value=[status]), \
                mock.patch.object(Reports, 'obj_to_dict', side_effect=lambda x: x):
            urls = stream.get_async_results_urls(mock.Mock(), 'acc', 'rep', queued_job_ids)
        self.assertEqual(urls, ['https://example.com/result.json.gz'])
        self.assertEqual(queued_job_ids, [])
