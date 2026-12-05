import os
import sentry_sdk

DSN = "https://9385c05482031864cf4cff4761d714f0@o4505036784992256.ingest.us.sentry.io/4509758855970816"


def init_sentry():
    # sentry-sdk 3 collects user and request data by default (its data_collection
    # option); sentry-sdk 2 needed send_default_pii=True for that, and 3.0 removed it.
    sentry_sdk.init(dsn=DSN)


if not (
    os.environ.get("PYTEST_CURRENT_TEST")
    or os.environ.get("CI")
    or os.environ.get("DISABLE_SENTRY")
):
    init_sentry()
