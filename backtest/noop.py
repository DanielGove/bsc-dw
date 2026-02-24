"""Reference no-op strategy for harness smoke tests."""
from backtest.feeds import execution_feed_name
from backtest.strategy import OutputFeed, Subscription


class Noop:
    def __init__(self):
        self.tag = "DEFAULT"
        self.base_path = "data/bsc-main"
        self.io_base_path = "data/bsc-io"

    def subscriptions(self):
        return [
            Subscription(feed=f"BSC-PEV-{self.tag}", base_path=self.base_path, method="on_market"),
            Subscription(feed=execution_feed_name(self.__class__.__name__), base_path=self.io_base_path, method="on_status"),
        ]

    def outputs(self):
        return [
            OutputFeed(
                role="intent",
                feed=f"STRAT-INTENT-{self.__class__.__name__.upper()}",
                base_path=self.io_base_path,
                product_id="BSC-SWAP",
            )
        ]

    def on_market(self, _record):
        return []

    def on_status(self, _record):
        return []
