"""Sentry starts with the installed sentry-sdk.

The module skips init under pytest, so nothing else exercises sentry_sdk.init: an option the
installed sentry-sdk no longer takes (3.0 dropped send_default_pii, and the 0.14.7 image crashed
at import on every run) would only show in production.
"""

import sentry_sdk

from compose_runner import sentry


def test_sentry_initialises_with_the_installed_sentry_sdk():
    try:
        sentry.init_sentry()  # sends nothing until an event is captured
        client = sentry_sdk.get_client()
        assert client.is_active()
        assert client.options["dsn"] == sentry.DSN
        # what send_default_pii=True turned on in sentry-sdk 2
        assert client.options["data_collection"]["user_info"] is True
    finally:
        sentry_sdk.get_client().close(timeout=0)
        sentry_sdk.init()  # an inactive client for the tests after this one
