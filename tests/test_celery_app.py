from ap_explanation.celery_app import celery_app
from ap_explanation.settings import settings


def test_task_result_expiry_matches_cache_ttl():
    assert celery_app.conf.result_expires == settings.cache_ttl_seconds
